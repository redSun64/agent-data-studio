package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redSun64/agent-data-studio/internal/cdc"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: cdcbench <run|recover|crash-worker> [flags]")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "run":
		os.Exit(runBench(os.Args[2:]))
	case "recover":
		os.Exit(runRecover(os.Args[2:]))
	case "crash-worker":
		os.Exit(runCrashWorker(os.Args[2:]))
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", os.Args[1])
		os.Exit(2)
	}
}

type latencyStats struct {
	Count int     `json:"count"`
	P50Ms float64 `json:"p50Ms"`
	P95Ms float64 `json:"p95Ms"`
	P99Ms float64 `json:"p99Ms"`
	AvgMs float64 `json:"avgMs"`
	MaxMs float64 `json:"maxMs"`
}

func quantiles(samples []float64) latencyStats {
	if len(samples) == 0 {
		return latencyStats{}
	}
	cp := append([]float64(nil), samples...)
	sort.Float64s(cp)
	at := func(p float64) float64 {
		idx := int(math.Ceil(p*float64(len(cp)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(cp) {
			idx = len(cp) - 1
		}
		return round3(cp[idx])
	}
	var sum float64
	for _, v := range cp {
		sum += v
	}
	return latencyStats{Count: len(cp), P50Ms: at(0.50), P95Ms: at(0.95), P99Ms: at(0.99), AvgMs: round3(sum / float64(len(cp))), MaxMs: round3(cp[len(cp)-1])}
}

func round3(v float64) float64 { return math.Round(v*1000) / 1000 }

func queryKinds(f benchFlags) []string {
	kinds := []string{"sql_agg", "mcp_param", "independent_build"}
	if f.dbtCommand != "" {
		kinds = append(kinds, "dbt_build")
	}
	return kinds
}

func runDBTWithManifest(ctx context.Context, f benchFlags, m *cdc.Manifest) error {
	dir, err := os.MkdirTemp(f.dir, "dbt-run-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	dbPath := filepath.Join(dir, "snapshot.duckdb")
	if err := cdc.CreateSnapshotDatabase(ctx, f.dir, dbPath, m); err != nil {
		return err
	}
	runCtx, cancel := context.WithTimeout(ctx, f.dbtTimeout)
	defer cancel()
	cmd := exec.CommandContext(runCtx, f.dbtCommand, "build",
		"--profiles-dir", f.dbtProjectDir, "--project-dir", f.dbtProjectDir,
		"--target-path", filepath.Join(dir, "target"), "--log-path", filepath.Join(dir, "logs"),
		"--no-partial-parse")
	cmd.Dir = f.dbtProjectDir
	cmd.Env = append(os.Environ(),
		"DBT_DUCKDB_PATH="+dbPath,
		"DBT_PROFILES_DIR="+f.dbtProjectDir,
		"DBT_SEND_ANONYMOUS_USAGE_STATS=false",
		"DO_NOT_TRACK=1",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		tail := strings.TrimSpace(string(out))
		if len(tail) > 2000 {
			tail = tail[len(tail)-2000:]
		}
		return fmt.Errorf("dbt build failed: %w: %s", err, tail)
	}
	return nil
}

func runQueryOnce(ctx context.Context, eng *cdc.Engine, f benchFlags, kind, target string) error {
	m, release, err := eng.AcquireCurrent(ctx)
	if err != nil {
		return err
	}
	defer release()
	switch kind {
	case "sql_agg":
		_, _, err = cdc.QuerySnapshot(ctx, f.dir, m, `SELECT region, SUM(amount) AS total FROM ads_state WHERE status='paid' GROUP BY region ORDER BY region`, nil, 100, f.queryThreads)
	case "mcp_param":
		_, _, err = cdc.QuerySnapshot(ctx, f.dir, m, `SELECT SUM(amount) AS gmv, COUNT(*) AS cnt FROM ads_state WHERE region = ? AND status = 'paid'`, []any{"p0"}, 10, f.queryThreads)
	case "independent_build":
		_, err = cdc.QueryBuildRewrite(ctx, f.dir, m, target, f.queryThreads)
	case "dbt_build":
		err = runDBTWithManifest(ctx, f, m)
	default:
		err = fmt.Errorf("unknown query kind %s", kind)
	}
	return err
}

func measureBaselineQueries(ctx context.Context, eng *cdc.Engine, f benchFlags) map[string]queryStats {
	out := map[string]queryStats{}
	target := filepath.Join(f.dir, "baseline-build.parquet")
	for _, kind := range queryKinds(f) {
		var samples []float64
		errs := 0
		lastErr := ""
		n := f.baselineSamples
		if kind == "dbt_build" && n > 1 {
			n = 1 // real dbt builds are expensive; one baseline sample is enough to see contention
		}
		for i := 0; i < n; i++ {
			start := time.Now()
			err := runQueryOnce(ctx, eng, f, kind, target)
			dur := time.Since(start).Seconds() * 1000
			if err != nil {
				errs++
				if lastErr == "" {
					lastErr = err.Error()
				}
				continue
			}
			samples = append(samples, dur)
		}
		out[kind] = queryStats{Count: len(samples), Errors: errs, LastError: lastErr, Stats: quantiles(samples)}
	}
	return out
}

type concurrentQueryRunner struct {
	mu        sync.Mutex
	byKind    map[string][]float64
	errs      map[string]int
	lastErr   map[string]string
	stop      chan struct{}
	wg        sync.WaitGroup
	target    string
	cancelAll context.CancelFunc
}

func startConcurrentQueries(eng *cdc.Engine, f benchFlags, targetBase string) (*concurrentQueryRunner, func()) {
	r := &concurrentQueryRunner{byKind: map[string][]float64{}, errs: map[string]int{}, lastErr: map[string]string{}, stop: make(chan struct{})}
	ctx, cancelAll := context.WithCancel(context.Background())
	r.cancelAll = cancelAll
	kinds := queryKinds(f)
	for i, kind := range kinds {
		r.wg.Add(1)
		go func(kind string, worker int) {
			defer r.wg.Done()
			target := fmt.Sprintf("%s-%s-%d.parquet", targetBase, kind, worker)
			for {
				select {
				case <-r.stop:
					return
				default:
				}
				start := time.Now()
				err := runQueryOnce(ctx, eng, f, kind, target)
				dur := time.Since(start).Seconds() * 1000
				r.mu.Lock()
				if err != nil {
					r.errs[kind]++
					if r.lastErr[kind] == "" {
						r.lastErr[kind] = err.Error()
					}
				} else {
					r.byKind[kind] = append(r.byKind[kind], dur)
				}
				r.mu.Unlock()
				select {
				case <-r.stop:
					return
				case <-time.After(f.queryInterval):
				}
			}
		}(kind, i)
	}
	cancel := func() { close(r.stop) }
	return r, cancel
}

func (r *concurrentQueryRunner) wait() {
	r.wg.Wait()
	if r.cancelAll != nil {
		r.cancelAll()
	}
}

func (r *concurrentQueryRunner) stats() map[string]queryStats {
	out := map[string]queryStats{}
	r.mu.Lock()
	defer r.mu.Unlock()
	for k := range r.byKind {
		out[k] = queryStats{Count: len(r.byKind[k]), Errors: r.errs[k], LastError: r.lastErr[k], Stats: quantiles(r.byKind[k])}
	}
	for k, e := range r.errs {
		if _, ok := out[k]; !ok {
			out[k] = queryStats{Count: 0, Errors: e, LastError: r.lastErr[k]}
		}
	}
	return out
}

func collectResources(dir string, initial *cdc.Manifest) resourceReport {
	host, _ := os.Hostname()
	var totalBytes int64
	parquetFiles := 0
	walFiles := 0
	var walBytes int64
	_ = filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		totalBytes += info.Size()
		if strings.HasSuffix(path, ".parquet") {
			parquetFiles++
		}
		if strings.HasSuffix(path, ".wal") {
			walFiles++
			walBytes += info.Size()
		}
		return nil
	})
	res := resourceReport{
		Hostname: host, NumCPU: runtime.NumCPU(), GoVersion: runtime.Version(),
		PublishedBytes: currentPublishedBytesFromManifest(initial),
		TotalDirBytes:  totalBytes, ParquetFiles: parquetFiles, WALFiles: walFiles, WALBytes: walBytes,
	}
	res.CgroupCPUMax = readTrim("/sys/fs/cgroup/cpu.max")
	res.CgroupMemMax = readTrim("/sys/fs/cgroup/memory.max")
	res.CgroupMemPeak = readTrim("/sys/fs/cgroup/memory.peak")
	res.ProcessPeakRSS = procStatusValue("VmHWM")
	if ru, ok := readProcSelfStat(); ok {
		res.ProcessCPUSec = ru
	}
	res.ReadBytes, res.WriteBytes = procIO()
	return res
}

func currentPublishedBytesFromManifest(m *cdc.Manifest) int64 {
	if m == nil {
		return 0
	}
	var total int64
	for _, p := range m.Partitions {
		total += p.SizeBytes
	}
	return total
}

func readTrim(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

func procStatusValue(key string) string {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, key+":") {
			return strings.TrimSpace(strings.TrimPrefix(line, key+":"))
		}
	}
	return ""
}

func readProcSelfStat() (float64, bool) {
	b, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return 0, false
	}
	// comm may contain spaces; split after last ')'
	idx := strings.LastIndex(string(b), ")")
	if idx < 0 {
		return 0, false
	}
	fields := strings.Fields(string(b)[idx+2:])
	if len(fields) < 13 {
		return 0, false
	}
	utime, _ := strconv.ParseFloat(fields[11], 64)
	stime, _ := strconv.ParseFloat(fields[12], 64)
	// Linux USER_HZ is normally 100.
	return (utime + stime) / 100.0, true
}

func procIO() (int64, int64) {
	b, err := os.ReadFile("/proc/self/io")
	if err != nil {
		return 0, 0
	}
	var r, w int64
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "read_bytes:") {
			r, _ = strconv.ParseInt(strings.TrimSpace(strings.TrimPrefix(line, "read_bytes:")), 10, 64)
		}
		if strings.HasPrefix(line, "write_bytes:") {
			w, _ = strconv.ParseInt(strings.TrimSpace(strings.TrimPrefix(line, "write_bytes:")), 10, 64)
		}
	}
	return r, w
}

// ---------- crash recovery evidence ----------

const (
	crashRows   = 1000
	crashEvents = 200
	crashSeed   = 42
	crashParts  = 4
)

func crashSpec() cdc.TableSpec {
	return cdc.TableSpec{Key: "id", Partition: "region", Columns: []cdc.ColumnSpec{
		{Name: "region", Type: "VARCHAR"}, {Name: "amount", Type: "BIGINT"}, {Name: "status", Type: "VARCHAR"}, {Name: "note", Type: "VARCHAR"},
	}}
}

func crashConfig(dir string) cdc.Config {
	return cdc.Config{Dir: dir, Spec: crashSpec(), Stream: "bench", DefinitionVersion: "v1", PublishInterval: time.Second, KeepVersions: 0}
}

func scenarioEvents() []cdc.Event {
	gen := cdc.NewGenerator(cdc.GenConfig{Seed: crashSeed, InitialRows: crashRows, Partitions: crashParts, Distribution: cdc.DistMixed, HotspotRatio: 0.8, HotKeyFraction: 0.01, RegionMoveRatio: 0.05})
	events := make([]cdc.Event, 0, crashEvents)
	for i := 0; i < crashEvents; i++ {
		ev := gen.Next()
		ev.Stream = "bench"
		ev.Seq = int64(i + 1)
		gen.Accept(ev)
		events = append(events, ev)
	}
	return events
}

func runCrashWorker(args []string) int {
	fs := flag.NewFlagSet("crash-worker", flag.ExitOnError)
	dir := fs.String("dir", "", "scenario dir")
	crashAt := fs.String("crash-at", "", "crash point")
	fresh := fs.Bool("fresh", true, "fresh dir")
	_ = fs.Parse(args)
	if *dir == "" {
		return 2
	}
	if *fresh {
		_ = os.RemoveAll(*dir)
	}
	if err := os.MkdirAll(*dir, 0o755); err != nil {
		return 2
	}
	bg := context.Background()
	cfg := crashConfig(*dir)
	eng, err := cdc.NewEngine(bg, cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "worker engine:", err)
		return 1
	}
	if err := eng.Initialize(bg, crashRows, func(i int64) cdc.Row { return cdc.InitialRow(i, crashParts) }); err != nil {
		fmt.Fprintln(os.Stderr, "worker init:", err)
		return 1
	}
	point := *crashAt
	if point == "tail_corruption" {
		point = "after_log_persisted"
	}
	eng.SetCrashHook(func(p string) {
		if p == point {
			fmt.Fprintf(os.Stderr, "[crash-worker] simulated abrupt exit at %s\n", p)
			os.Exit(137)
		}
	})
	events := scenarioEvents()
	batch := &cdc.Batch{
		Stream: "bench", BatchKey: cdc.MakeBatchKey("bench", 1, int64(len(events)), "v1"),
		StartSeq: 1, EndSeq: int64(len(events)), Events: events, CreatedAt: time.Now().UTC(),
	}
	if _, _, err := eng.ProcessBatch(bg, batch); err != nil {
		fmt.Fprintln(os.Stderr, "worker process:", err)
		return 1
	}
	if _, _, err := eng.Publish(bg); err != nil {
		fmt.Fprintln(os.Stderr, "worker publish:", err)
		return 1
	}
	// Should not reach here when a crash point matched.
	_ = eng.Close()
	fmt.Fprintln(os.Stderr, "[crash-worker] no crash point matched")
	return 0
}

type crashCaseReport struct {
	Point                  string              `json:"point"`
	ChildExitCode          int                 `json:"childExitCode"`
	CrashTriggered         bool                `json:"crashTriggered"`
	Recovery               *cdc.RecoveryReport `json:"recovery"`
	Position               cdc.Position        `json:"position"`
	OldVersionV1Rows       int64               `json:"oldVersionV1Rows"`
	CurrentLiveRows        int64               `json:"currentLiveRows"`
	SnapshotLiveRows       int64               `json:"snapshotLiveRows"`
	SecondRecoveryReplayed int                 `json:"secondRecoveryReplayed"`
	Verified               bool                `json:"verified"`
	Detail                 string              `json:"detail"`
	TailCorruptBytes       int64               `json:"tailCorruptBytes,omitempty"`
}

func lastWALSegment(walDir string) (string, error) {
	entries, err := os.ReadDir(walDir)
	if err != nil {
		return "", err
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".wal") {
			names = append(names, e.Name())
		}
	}
	if len(names) == 0 {
		return "", fmt.Errorf("no wal segment")
	}
	sort.Strings(names)
	return filepath.Join(walDir, names[len(names)-1]), nil
}

func runRecover(args []string) int {
	fs := flag.NewFlagSet("recover", flag.ExitOnError)
	dir := fs.String("dir", "", "directory for crash scenarios")
	out := fs.String("out", "", "JSON report path")
	_ = fs.Parse(args)
	if *dir == "" {
		return 2
	}
	_ = os.RemoveAll(*dir)
	if err := os.MkdirAll(*dir, 0o755); err != nil {
		return 2
	}
	self, err := os.Executable()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	points := []string{"after_log_persisted", "after_merge_committed", "after_version_switched", "tail_corruption"}
	var reports []crashCaseReport
	allOK := true
	for _, point := range points {
		caseDir := filepath.Join(*dir, point)
		cmd := exec.Command(self, "crash-worker", "--dir", caseDir, "--crash-at", point, "--fresh")
		cmd.Stderr = os.Stderr
		err := cmd.Run()
		exitCode := 0
		if err != nil {
			if ee, ok := err.(*exec.ExitError); ok {
				exitCode = ee.ExitCode()
			} else {
				fmt.Fprintln(os.Stderr, "spawn worker:", err)
				return 1
			}
		}
		rep := crashCaseReport{Point: point, ChildExitCode: exitCode, CrashTriggered: exitCode == 137}
		if point == "tail_corruption" {
			walDir := filepath.Join(caseDir, "wal")
			if seg, err := lastWALSegment(walDir); err == nil {
				f, err := os.OpenFile(seg, os.O_APPEND|os.O_WRONLY, 0o644)
				if err == nil {
					bad := []byte{0x40, 0, 0, 0, 0xde, 0xad, 0xbe, 0xef, 0x7f}
					_, _ = f.Write(bad)
					_ = f.Close()
					rep.TailCorruptBytes = int64(len(bad))
				}
			}
		}
		ctx := context.Background()
		eng, err := cdc.NewEngine(ctx, crashConfig(caseDir))
		if err != nil {
			rep.Detail = "open: " + err.Error()
			rep.Verified = false
			allOK = false
			reports = append(reports, rep)
			continue
		}
		rr, err := eng.Recover(ctx)
		if err != nil {
			rep.Detail = "recover: " + err.Error()
			rep.Verified = false
			eng.Close()
			allOK = false
			reports = append(reports, rep)
			continue
		}
		rep.Recovery = &rr
		// Independent reference for scenario events.
		ref := cdc.NewReference(crashRows, crashParts)
		for _, ev := range scenarioEvents() {
			ref.Apply(ev)
		}
		verifyErr := ref.Reconcile(eng.State())
		pos, _ := eng.Position(ctx)
		rep.Position = pos
		if pos.AppliedSeq != crashEvents || pos.PublishedSeq != crashEvents || pos.PersistedSeq != crashEvents {
			verifyErr = mergeErr(verifyErr, fmt.Errorf("positions %+v", pos))
		}
		// Old version v1 must remain readable and return the initial row count.
		if oldM, rel, err := eng.AcquireVersion(ctx, 1); err == nil {
			_, rows, qerr := cdc.QuerySnapshot(ctx, caseDir, oldM, `SELECT COUNT(*) AS cnt FROM ads_state`, nil, 5)
			if qerr == nil && len(rows) == 1 {
				rep.OldVersionV1Rows = toI64(rows[0]["cnt"])
			}
			rel()
			if qerr != nil || rep.OldVersionV1Rows != crashRows {
				verifyErr = mergeErr(verifyErr, fmt.Errorf("old v1 rows=%d err=%v", rep.OldVersionV1Rows, qerr))
			}
		} else {
			verifyErr = mergeErr(verifyErr, fmt.Errorf("old version v1: %w", err))
		}
		// Current published snapshot must agree with state live row count and reference.
		rep.CurrentLiveRows, _ = eng.State().StateRowCount(ctx, true)
		if curM, rel, err := eng.AcquireCurrent(ctx); err == nil {
			_, rows, qerr := cdc.QuerySnapshot(ctx, caseDir, curM, `SELECT COUNT(*) AS cnt FROM ads_state`, nil, 5)
			if qerr == nil && len(rows) == 1 {
				rep.SnapshotLiveRows = toI64(rows[0]["cnt"])
			}
			rel()
			if qerr != nil || rep.SnapshotLiveRows != rep.CurrentLiveRows {
				verifyErr = mergeErr(verifyErr, fmt.Errorf("snapshot rows=%d state live=%d err=%v", rep.SnapshotLiveRows, rep.CurrentLiveRows, qerr))
			}
		} else {
			verifyErr = mergeErr(verifyErr, fmt.Errorf("current snapshot: %w", err))
		}
		// Second recovery must replay nothing.
		rr2, err := eng.Recover(ctx)
		if err != nil {
			verifyErr = mergeErr(verifyErr, fmt.Errorf("second recover: %w", err))
		} else {
			rep.SecondRecoveryReplayed = rr2.ReplayedBatches
			if rr2.ReplayedBatches != 0 {
				verifyErr = mergeErr(verifyErr, fmt.Errorf("second recovery replayed %d batches", rr2.ReplayedBatches))
			}
		}
		if point == "tail_corruption" && rr.WAL.TruncatedBytes != rep.TailCorruptBytes {
			verifyErr = mergeErr(verifyErr, fmt.Errorf("truncated bytes %d want %d", rr.WAL.TruncatedBytes, rep.TailCorruptBytes))
		}
		if !rep.CrashTriggered {
			verifyErr = mergeErr(verifyErr, fmt.Errorf("child exit code %d (expected 137)", exitCode))
		}
		rep.Verified = verifyErr == nil
		if verifyErr == nil {
			rep.Detail = "ok"
		} else {
			rep.Detail = verifyErr.Error()
			allOK = false
		}
		eng.Close()
		reports = append(reports, rep)
	}
	result := map[string]any{"events": crashEvents, "rows": crashRows, "seed": crashSeed, "partitions": crashParts, "cases": reports, "allVerified": allOK}
	data, _ := json.MarshalIndent(result, "", "  ")
	if *out != "" {
		if err := os.WriteFile(*out, data, 0o644); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		fmt.Printf("recovery report written to %s (allVerified=%v)\n", *out, allOK)
	} else {
		os.Stdout.Write(data)
		os.Stdout.Write([]byte("\n"))
	}
	if !allOK {
		return 1
	}
	return 0
}

func toI64(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	}
	return 0
}
