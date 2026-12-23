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
	"sync/atomic"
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

type queued struct {
	ev    cdc.Event
	phase int
}

type phaseWindow struct {
	Name        string  `json:"name"`
	DurationMs  int64   `json:"durationMs"`
	SendEvents  int64   `json:"sendEvents"`
	AppliedEvents int64 `json:"appliedEvents"`
	PublishedEvents int64 `json:"publishedEvents"`
	SendPerSec  float64 `json:"sendPerSec"`
	ApplyPerSec float64 `json:"applyPerSec"`
	PublishPerSec float64 `json:"publishPerSec"`
	Latency     latencyStats `json:"latency"`
	QueueDepthAvg float64 `json:"queueDepthAvg"`
	QueueDepthMax float64 `json:"queueDepthMax"`
	OldestUnpublishedAvgMs float64 `json:"oldestUnpublishedAvgMs"`
	OldestUnpublishedMaxMs float64 `json:"oldestUnpublishedMaxMs"`
	BackpressuredEvents int64 `json:"backpressuredEvents"`
	DroppedEvents int64 `json:"droppedEvents"`
}

type queryStats struct {
	Count  int     `json:"count"`
	Errors int     `json:"errors"`
	Stats  latencyStats `json:"stats"`
}

type resourceReport struct {
	Hostname       string `json:"hostname,omitempty"`
	NumCPU         int    `json:"numCPU"`
	GoVersion      string `json:"goVersion"`
	CgroupCPUMax   string `json:"cgroupCpuMax,omitempty"`
	CgroupMemMax   string `json:"cgroupMemMax,omitempty"`
	CgroupMemPeak  string `json:"cgroupMemPeak,omitempty"`
	ProcessPeakRSS string `json:"processPeakRSS,omitempty"`
	ProcessCPUSec  float64 `json:"processCpuSec"`
	ReadBytes      int64  `json:"readBytes"`
	WriteBytes     int64  `json:"writeBytes"`
	PublishedBytes int64  `json:"publishedBytes"`
	TotalDirBytes  int64  `json:"totalDirBytes"`
	ParquetFiles   int    `json:"parquetFiles"`
	WALFiles       int    `json:"walFiles"`
	WALBytes       int64  `json:"walBytes"`
}

type benchReport struct {
	Config         map[string]any     `json:"config"`
	TableRows      int64              `json:"tableRows"`
	RowBytes       float64            `json:"rowBytes"`
	InitMs         int64              `json:"initMs"`
	PureWrite      phaseWindow        `json:"pureWrite"`
	ConcurrentWrite *phaseWindow      `json:"concurrentWrite,omitempty"`
	Drain          phaseWindow        `json:"drain"`
	DrainMs        int64              `json:"drainMs"`
	DrainTimedOut  bool               `json:"drainTimedOut"`
	BaselineQueries map[string]queryStats `json:"baselineQueries"`
	ConcurrentQueries map[string]queryStats `json:"concurrentQueries,omitempty"`
	QueryP95ChangePct map[string]float64 `json:"queryP95ChangePct,omitempty"`
	EventsAccepted int64              `json:"eventsAccepted"`
	EventsInWAL    int64              `json:"eventsInWAL"`
	EventsDropped  int64              `json:"eventsDropped"`
	Backpressured  int64              `json:"backpressured"`
	Positions      cdc.Position       `json:"positions"`
	VerifyOK       bool               `json:"verifyOK"`
	VerifyDetail   string             `json:"verifyDetail"`
	RecoveryReport *cdc.RecoveryReport `json:"recoveryReport,omitempty"`
	WALReport      *cdc.WALReadReport  `json:"walReport,omitempty"`
	Resources      resourceReport     `json:"resources"`
}

type writerState struct {
	mu              sync.Mutex
	batch           []queued
	batchFirstEnq   int64 // enqueue time of first event, for oldest-unpublished metric
	batchWallNano   int64 // writer receipt time of first event, for batch-age trigger
	batchBytes      int64
	pending         []pendingItem
	phaseSamples    [3][]float64
	acceptedByPhase [3]int64
	appliedTotal    int64
	publishedTotal  int64
	appliedByPhase  [3]int64
	oldestPendingNano int64
}

type pendingItem struct {
	seq  int64
	enq  int64
	phase int
}

type queueSample struct {
	phase      int
	depth      int
	oldestAge  float64
}

type benchRun struct {
	flags       benchFlags
	eng         *cdc.Engine
	cfg         cdc.Config
	ctx         context.Context
	ch          chan queued
	writer      writerState
	writerDone  chan struct{}
	fatalErr    atomic.Value
	phase       atomic.Int32
	accepted    atomic.Int64
	dropped     atomic.Int64
	eventsByPhase [3]int64
	samplesMu   sync.Mutex
	samples     []queueSample
	stopSample  chan struct{}
	sampleDone  chan struct{}
}

type benchFlags struct {
	dir              string
	rows             int64
	rate             int
	duration         time.Duration
	warmup           time.Duration
	concurrent       time.Duration
	dist             string
	seed             int64
	partitions       int
	hotspot          float64
	hotKeyFraction   float64
	regionMove       float64
	batchRows        int
	batchAge         time.Duration
	batchBytes       int64
	bufferEvents     int
	publishInterval  time.Duration
	keepVersions     int
	drainTimeout     time.Duration
	baselineSamples  int
	queryInterval    time.Duration
	out              string
	fresh            bool
}

func parseBenchFlags(args []string) benchFlags {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	f := benchFlags{}
	fs.StringVar(&f.dir, "dir", "", "benchmark data directory (required)")
	fs.Int64Var(&f.rows, "rows", 10000, "initial rows")
	fs.IntVar(&f.rate, "rate", 100, "target events per second")
	fs.DurationVar(&f.duration, "duration", 10*time.Second, "pure write steady duration")
	fs.DurationVar(&f.warmup, "warmup", 0, "write warmup duration")
	fs.DurationVar(&f.concurrent, "concurrent-duration", 0, "concurrent write+query phase duration")
	fs.StringVar(&f.dist, "dist", "mixed", "operation distribution: append|mixed|update")
	fs.Int64Var(&f.seed, "seed", 42, "deterministic seed")
	fs.IntVar(&f.partitions, "partitions", 8, "partition count")
	fs.Float64Var(&f.hotspot, "hotspot", 0.8, "hot key ratio for updates/deletes")
	fs.Float64Var(&f.hotKeyFraction, "hot-key-fraction", 0.01, "fraction of initial keys treated as hot")
	fs.Float64Var(&f.regionMove, "region-move", 0.02, "fraction of updates moving partition")
	fs.IntVar(&f.batchRows, "batch-rows", 10000, "micro-batch max rows")
	fs.DurationVar(&f.batchAge, "batch-age", 2*time.Second, "micro-batch max age")
	fs.Int64Var(&f.batchBytes, "batch-bytes", 16<<20, "micro-batch max bytes")
	fs.IntVar(&f.bufferEvents, "buffer-events", 65536, "bounded in-memory buffer capacity in events")
	fs.DurationVar(&f.publishInterval, "publish-interval", 2*time.Second, "merge/publish interval")
	fs.IntVar(&f.keepVersions, "keep-versions", 2, "retained published versions")
	fs.DurationVar(&f.drainTimeout, "drain-timeout", 3*time.Minute, "max drain time after input stops")
	fs.IntVar(&f.baselineSamples, "baseline-samples", 8, "query samples per type in baseline")
	fs.DurationVar(&f.queryInterval, "query-interval", 20*time.Millisecond, "sleep between concurrent query calls")
	fs.StringVar(&f.out, "out", "", "JSON report path (stdout if empty)")
	fs.BoolVar(&f.fresh, "fresh", true, "delete data dir before starting")
	_ = fs.Parse(args)
	return f
}

// estimateEventBytes avoids a JSON round-trip on every hot-path event while
// still bounding the micro-batch byte trigger.
func estimateEventBytes(e cdc.Event) int64 {
	n := int64(96 + len(e.Stream) + len(e.Null)*8)
	for k, v := range e.Set {
		n += int64(12 + len(k))
		switch x := v.(type) {
		case string:
			n += int64(len(x))
		default:
			n += 12
		}
	}
	return n
}

func runBench(args []string) int {
	f := parseBenchFlags(args)
	if f.dir == "" {
		fmt.Fprintln(os.Stderr, "--dir is required")
		return 2
	}
	ctx := context.Background()
	if f.fresh {
		if err := os.RemoveAll(f.dir); err != nil {
			fmt.Fprintln(os.Stderr, "fresh:", err)
			return 2
		}
	}
	if err := os.MkdirAll(f.dir, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	dist := cdc.DistMixed
	switch f.dist {
	case "append":
		dist = cdc.DistAppend
	case "update":
		dist = cdc.DistUpdateHeavy
	case "mixed":
	default:
		fmt.Fprintf(os.Stderr, "unknown --dist %q\n", f.dist)
		return 2
	}
	spec := cdc.TableSpec{Key: "id", Partition: "region", Columns: []cdc.ColumnSpec{
		{Name: "region", Type: "VARCHAR"}, {Name: "amount", Type: "BIGINT"}, {Name: "status", Type: "VARCHAR"}, {Name: "note", Type: "VARCHAR"},
	}}
	cfg := cdc.Config{
		Dir: f.dir, Spec: spec, Stream: "bench", DefinitionVersion: "v1",
		PublishInterval: f.publishInterval, KeepVersions: f.keepVersions,
	}
	initStart := time.Now()
	eng, err := cdc.NewEngine(ctx, cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "engine:", err)
		return 1
	}
	if err := eng.Initialize(ctx, f.rows, func(i int64) cdc.Row { return cdc.InitialRow(i, f.partitions) }); err != nil {
		_ = eng.Close()
		fmt.Fprintln(os.Stderr, "init:", err)
		return 1
	}
	initMs := time.Since(initStart).Milliseconds()
	m0, rel0, err := eng.AcquireCurrent(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "acquire initial:", err)
		return 1
	}
	var publishedBytes int64
	for _, p := range m0.Partitions {
		publishedBytes += p.SizeBytes
	}
	rel0()
	rowBytes := 0.0
	if f.rows > 0 {
		rowBytes = round3(float64(publishedBytes) / float64(f.rows))
	}

	bench := &benchRun{
		flags: f, eng: eng, cfg: cfg, ctx: ctx, ch: make(chan queued, f.bufferEvents),
		writerDone: make(chan struct{}), stopSample: make(chan struct{}), sampleDone: make(chan struct{}),
	}
	bench.writer.pending = nil

	// Baseline queries without writes.
	baseline := measureBaselineQueries(ctx, eng, f)
	queryTarget := filepath.Join(f.dir, "query-build.parquet")

	// Start writer and queue sampler.
	go bench.writerLoop()
	go bench.sampleLoop()

	// Generator goroutine with fixed-rate pacing (10ms ticks + fractional accumulator).
	gen := cdc.NewGenerator(cdc.GenConfig{
		Seed: f.seed, InitialRows: f.rows, Partitions: f.partitions, Distribution: dist,
		HotspotRatio: f.hotspot, HotKeyFraction: f.hotKeyFraction, RegionMoveRatio: f.regionMove,
	})
	genDone := make(chan struct{})
	var nextSeq int64
	go func() {
		defer close(genDone)
		const tick = 10 * time.Millisecond
		ticker := time.NewTicker(tick)
		defer ticker.Stop()
		start := time.Now()
		endAt := start.Add(f.warmup + f.duration + f.concurrent)
		accum := 0.0
		last := start
		for {
			now := time.Now()
			if !now.Before(endAt) {
				return
			}
			<-ticker.C
			now = time.Now()
			if !now.Before(endAt) {
				// generate due events up to endAt before returning
				now = endAt
			}
			dt := now.Sub(last).Seconds()
			last = now
			accum += float64(f.rate) * dt
			n := int(accum)
			accum -= float64(n)
			for i := 0; i < n; i++ {
				ev := gen.Next()
				ev.Stream = "bench"
				ev.EnqueueNano = time.Now().UnixNano()
				ev.Seq = nextSeq + 1
				ph := int(bench.phase.Load())
				if ph < 0 || ph > 2 {
					ph = 0
				}
				select {
				case bench.ch <- queued{ev: ev, phase: ph}:
					nextSeq++
					gen.Accept(ev)
					bench.accepted.Add(1)
					bench.writer.mu.Lock()
					bench.writer.acceptedByPhase[ph]++
					bench.writer.mu.Unlock()
				default:
					bench.dropped.Add(1)
				}
			}
		}
	}()

	// Phase 0: optional warmup.
	if f.warmup > 0 {
		bench.phase.Store(0)
		time.Sleep(f.warmup)
	}
	// Phase 1: pure write steady.
	bench.phase.Store(1)
	w1Start := bench.writer.snapshot()
	t1 := time.Now()
	time.Sleep(f.duration)
	w1End := bench.writer.snapshot()
	pureDur := time.Since(t1)
	bench.phase.Store(0)

	// Phase 2: concurrent writes + queries.
	var concurrentQueries map[string]queryStats
	var w2Start, w2End writerSnap
	var conDur time.Duration
	if f.concurrent > 0 {
		bench.phase.Store(2)
		w2Start = bench.writer.snapshot()
		t2 := time.Now()
		qres, qcancel := startConcurrentQueries(eng, f, queryTarget)
		time.Sleep(f.concurrent)
		qcancel()
		qres.wait()
		w2End = bench.writer.snapshot()
		conDur = time.Since(t2)
		bench.phase.Store(0)
		concurrentQueries = qres.stats()
	}

	// Stop generator, close channel and drain.
	<-genDone
	close(bench.ch)
	drainStart := time.Now()
	drainTimer := time.NewTimer(f.drainTimeout)
	defer drainTimer.Stop()
	var writerErr error
	drainTimedOut := false
	select {
	case <-bench.writerDone:
	case <-drainTimer.C:
		drainTimedOut = true
	}
	drainDur := time.Since(drainStart)
	close(bench.stopSample)

	// Build phase windows after drain so latencies of events published during
	// drain are attributed to the phase in which they were accepted.
	pureWin := makePhaseWindow("pure_write", pureDur, pureDur, w1Start, w1End, bench, 1, 0, 0)
	var concurrent *phaseWindow
	if f.concurrent > 0 {
		pw := makePhaseWindow("concurrent_write", conDur, conDur, w2Start, w2End, bench, 2, 0, 0)
		concurrent = &pw
	}

	var drainWin phaseWindow
	if !drainTimedOut {
		bench.writer.mu.Lock()
		endSnap := writerSnap{
			acceptedTotal: bench.writer.acceptedByPhase[0] + bench.writer.acceptedByPhase[1] + bench.writer.acceptedByPhase[2],
			appliedTotal: bench.writer.appliedTotal, publishedTotal: bench.writer.publishedTotal,
		}
		bench.writer.mu.Unlock()
		stopSnap := w1End
		if f.concurrent > 0 && w2End.appliedTotal > stopSnap.appliedTotal {
			stopSnap = w2End
		}
		drainWin = makePhaseWindow("drain", drainDur, drainDur, stopSnap, endSnap, bench, 0, 0, 0)
		drainWin.Latency = latencyStats{}
		drainWin.SendEvents = 0
		drainWin.SendPerSec = 0
	} else {
		drainWin = phaseWindow{Name: "drain", DurationMs: drainDur.Milliseconds()}
	}

	if errVal := bench.fatalErr.Load(); errVal != nil {
		writerErr = fmt.Errorf("%v", errVal)
	}

	// Verification: rebuild independent reference from every complete WAL batch.
	walDir := filepath.Join(f.dir, "wal")
	batches, walRep, err := cdc.ReadWAL(walDir)
	if err != nil {
		writerErr = mergeErr(writerErr, err)
	}
	ref := cdc.NewReference(f.rows, f.partitions)
	var eventsInWAL int64
	for _, b := range batches {
		for _, ev := range b.Events {
			ref.Apply(ev)
			eventsInWAL++
		}
	}
	verifyOK := writerErr == nil && !drainTimedOut
	verifyDetail := "ok"
	if drainTimedOut {
		verifyOK = false
		verifyDetail = "drain timeout"
	}
	if writerErr != nil {
		verifyDetail = writerErr.Error()
	}
	if verifyOK {
		if err := ref.Reconcile(eng.State()); err != nil {
			verifyOK = false
			verifyDetail = "reconcile failed: " + err.Error()
		}
	}
	if eventsInWAL != bench.accepted.Load() {
		verifyOK = false
		verifyDetail = fmt.Sprintf("accepted=%d but WAL events=%d", bench.accepted.Load(), eventsInWAL)
	}
	var recoveryReport *cdc.RecoveryReport
	if verifyOK {
		// Re-open recovery path on the same engine directory to prove replay idempotence.
		rr, err := eng.Recover(ctx)
		if err != nil {
			verifyOK = false
			verifyDetail = "recovery: " + err.Error()
		} else {
			recoveryReport = &rr
		}
	}
	pos, _ := eng.Position(ctx)
	if verifyOK {
		if pos.PersistedSeq != eventsInWAL || pos.AppliedSeq != eventsInWAL || pos.PublishedSeq != eventsInWAL {
			verifyOK = false
			verifyDetail = fmt.Sprintf("position mismatch: %+v events=%d", pos, eventsInWAL)
		}
	}
	// Reconcile file listing/resources before closing engine.
	res := collectResources(f.dir, m0)
	res.PublishedBytes = currentPublishedBytes(eng)
	rep := benchReport{
		Config: map[string]any{
			"dir": f.dir, "rows": f.rows, "rate": f.rate, "duration": f.duration.String(), "warmup": f.warmup.String(),
			"concurrentDuration": f.concurrent.String(), "dist": f.dist, "seed": f.seed, "partitions": f.partitions,
			"hotspot": f.hotspot, "hotKeyFraction": f.hotKeyFraction, "regionMove": f.regionMove,
			"batchRows": f.batchRows, "batchAge": f.batchAge.String(), "batchBytes": f.batchBytes,
			"bufferEvents": f.bufferEvents, "publishInterval": f.publishInterval.String(), "keepVersions": f.keepVersions,
			"baselineSamples": f.baselineSamples, "queryInterval": f.queryInterval.String(), "drainTimeout": f.drainTimeout.String(),
		},
		TableRows: f.rows, RowBytes: rowBytes, InitMs: initMs, PureWrite: pureWin,
		ConcurrentWrite: concurrent, Drain: drainWin, DrainMs: drainDur.Milliseconds(), DrainTimedOut: drainTimedOut,
		BaselineQueries: baseline, ConcurrentQueries: concurrentQueries,
		EventsAccepted: bench.accepted.Load(), EventsInWAL: eventsInWAL, EventsDropped: bench.dropped.Load(),
		Backpressured: bench.dropped.Load(), Positions: pos, VerifyOK: verifyOK, VerifyDetail: verifyDetail,
		Resources: res, WALReport: &walRep, RecoveryReport: recoveryReport,
	}
	if concurrentQueries != nil {
		rep.QueryP95ChangePct = map[string]float64{}
		for k, cq := range concurrentQueries {
			bq, ok := baseline[k]
			if ok && bq.Stats.P95Ms > 0 {
				rep.QueryP95ChangePct[k] = round3((cq.Stats.P95Ms - bq.Stats.P95Ms) / bq.Stats.P95Ms * 100)
			}
		}
	}
	// Writer batch thresholds warning: ensure at least use batch max bytes check in writer loop.
	_ = writerErr
	_ = eng.Close()

	data, _ := json.MarshalIndent(rep, "", "  ")
	if f.out != "" {
		if err := os.WriteFile(f.out, data, 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "write report:", err)
			return 1
		}
		fmt.Printf("report written to %s (verify=%v %s)\n", f.out, rep.VerifyOK, rep.VerifyDetail)
	} else {
		os.Stdout.Write(data)
		os.Stdout.Write([]byte("\n"))
	}
	if !rep.VerifyOK {
		return 1
	}
	return 0
}

func mergeErr(a, b error) error {
	if a == nil {
		return b
	}
	return fmt.Errorf("%v; %w", a, b)
}

func currentPublishedBytes(eng *cdc.Engine) int64 {
	m, release, err := eng.AcquireCurrent(context.Background())
	if err != nil {
		return 0
	}
	defer release()
	var total int64
	for _, p := range m.Partitions {
		total += p.SizeBytes
	}
	return total
}

type writerSnap struct {
	acceptedTotal  int64
	appliedTotal   int64
	publishedTotal int64
	acceptedByPhase [3]int64
	appliedByPhase [3]int64
}

func (w *writerState) snapshot() writerSnap {
	w.mu.Lock()
	defer w.mu.Unlock()
	s := writerSnap{
		acceptedTotal: w.acceptedByPhase[0] + w.acceptedByPhase[1] + w.acceptedByPhase[2],
		appliedTotal: w.appliedTotal, publishedTotal: w.publishedTotal,
		acceptedByPhase: w.acceptedByPhase, appliedByPhase: w.appliedByPhase,
	}
	return s
}

func makePhaseWindow(name string, dur, _ time.Duration, start, end writerSnap, b *benchRun, phase int, latencyCount int, _ int) phaseWindow {
	w := phaseWindow{Name: name, DurationMs: dur.Milliseconds()}
	windowForDuration(&w, dur, start, end)
	b.writer.mu.Lock()
	samples := append([]float64(nil), b.writer.phaseSamples[phase]...)
	b.writer.mu.Unlock()
	w.Latency = quantiles(samples)
	// Queue samples by phase label.
	b.samplesMu.Lock()
	var depths, ages []float64
	for _, s := range b.samples {
		if s.phase == phase {
			depths = append(depths, float64(s.depth))
			ages = append(ages, s.oldestAge)
		}
	}
	b.samplesMu.Unlock()
	w.QueueDepthAvg, w.QueueDepthMax = avgMax(depths)
	w.OldestUnpublishedAvgMs, w.OldestUnpublishedMaxMs = avgMax(ages)
	w.DroppedEvents = 0
	return w
}

func windowForDuration(w *phaseWindow, dur time.Duration, start, end writerSnap) {
	sec := dur.Seconds()
	if sec <= 0 {
		sec = 1
	}
	appliedDelta := end.appliedTotal - start.appliedTotal
	if appliedDelta < 0 {
		appliedDelta = 0
	}
	pubDelta := end.publishedTotal - start.publishedTotal
	if pubDelta < 0 {
		pubDelta = 0
	}
	acceptedDelta := end.acceptedTotal - start.acceptedTotal
	if acceptedDelta < 0 {
		acceptedDelta = 0
	}
	w.DurationMs = dur.Milliseconds()
	w.SendEvents = acceptedDelta
	if w.Name == "drain" {
		w.SendEvents = 0
		w.SendPerSec = 0
		w.AppliedEvents = appliedDelta
		w.PublishedEvents = pubDelta
	} else {
		// For pure/concurrent phase windows, send count is phase-specific accepted delta.
		w.SendEvents = acceptedDelta
		w.AppliedEvents = appliedDelta
		w.PublishedEvents = pubDelta
	}
	w.SendPerSec = round3(float64(w.SendEvents) / sec)
	w.ApplyPerSec = round3(float64(w.AppliedEvents) / sec)
	w.PublishPerSec = round3(float64(w.PublishedEvents) / sec)
}

func avgMax(vals []float64) (float64, float64) {
	if len(vals) == 0 {
		return 0, 0
	}
	var sum, mx float64
	for _, v := range vals {
		sum += v
		if v > mx {
			mx = v
		}
	}
	return round3(sum / float64(len(vals))), round3(mx)
}

func (b *benchRun) writerLoop() {
	defer close(b.writerDone)
	timer := time.NewTicker(50 * time.Millisecond)
	defer timer.Stop()
	processBatch := func(final bool) error {
		b.writer.mu.Lock()
		if len(b.writer.batch) == 0 {
			b.writer.mu.Unlock()
			return nil
		}
		items := b.writer.batch
		b.writer.batch = nil
		b.writer.batchFirstEnq = 0
		b.writer.batchWallNano = 0
		b.writer.batchBytes = 0
		b.writer.mu.Unlock()
		events := make([]cdc.Event, len(items))
		for i, q := range items {
			events[i] = q.ev
		}
		startSeq, endSeq := events[0].Seq, events[0].Seq
		for _, ev := range events[1:] {
			if ev.Seq < startSeq {
				startSeq = ev.Seq
			}
			if ev.Seq > endSeq {
				endSeq = ev.Seq
			}
		}
		batch := &cdc.Batch{
			Stream: "bench", BatchKey: cdc.MakeBatchKey("bench", startSeq, endSeq, "v1"),
			StartSeq: startSeq, EndSeq: endSeq, Events: events, CreatedAt: time.Now().UTC(),
		}
		_, _, err := b.eng.ProcessBatch(b.ctx, batch)
		if err != nil {
			b.fatalErr.Store(err)
			return err
		}
		// Track pending latency items and applied counts by acceptance phase.
		now := time.Now().UnixNano()
		b.writer.mu.Lock()
		b.writer.appliedTotal += int64(len(items))
		for _, q := range items {
			b.writer.appliedByPhase[q.phase]++
			b.writer.pending = append(b.writer.pending, pendingItem{seq: q.ev.Seq, enq: q.ev.EnqueueNano, phase: q.phase})
		}
		b.writer.mu.Unlock()
		_ = now
		return nil
	}
	var lastPublish time.Time
	publish := func() error {
		if time.Since(lastPublish) < b.flags.publishInterval && lastPublish != (time.Time{}) {
			return nil
		}
		m, changed, err := b.eng.Publish(b.ctx)
		if err != nil {
			b.fatalErr.Store(err)
			return err
		}
		lastPublish = time.Now()
		if !changed {
			return nil
		}
		now := time.Now().UnixNano()
		b.writer.mu.Lock()
		remain := b.writer.pending[:0]
		for _, item := range b.writer.pending {
			if item.seq <= m.AppliedSeq {
				lat := float64(now-item.enq) / 1e6
				if lat < 0 {
					lat = 0
				}
				ph := item.phase
				if ph < 0 || ph > 2 {
					ph = 0
				}
				b.writer.phaseSamples[ph] = append(b.writer.phaseSamples[ph], lat)
				b.writer.publishedTotal++
			} else {
				remain = append(remain, item)
			}
		}
		b.writer.pending = remain
		b.writer.publishedTotal += 0 // count handled per item above
		b.writer.mu.Unlock()
		return nil
	}
	for {
		select {
		case q, ok := <-b.ch:
			if !ok {
				if err := processBatch(true); err != nil {
					return
				}
				_ = publishFinal(b)
				return
			}
			b.writer.mu.Lock()
			if len(b.writer.batch) == 0 {
				b.writer.batchFirstEnq = q.ev.EnqueueNano
				b.writer.batchWallNano = time.Now().UnixNano()
			}
			b.writer.batch = append(b.writer.batch, q)
			b.writer.batchBytes += estimateEventBytes(q.ev)
			size := len(b.writer.batch)
			bytes := b.writer.batchBytes
			started := b.writer.batchWallNano
			b.writer.mu.Unlock()
			needFlush := size >= b.flags.batchRows || bytes >= b.flags.batchBytes || (started > 0 && time.Since(time.Unix(0, started)) >= b.flags.batchAge)
			if needFlush {
				if err := processBatch(false); err != nil {
					return
				}
				if err := publish(); err != nil {
					return
				}
			}
		case <-timer.C:
			b.writer.mu.Lock()
			started := b.writer.batchWallNano
			hasBatch := len(b.writer.batch) > 0
			b.writer.mu.Unlock()
			if hasBatch && started > 0 && time.Since(time.Unix(0, started)) >= b.flags.batchAge {
				if err := processBatch(false); err != nil {
					return
				}
			}
			if err := publish(); err != nil {
				return
			}
		}
	}
}

// publishFinal forces a publish for all remaining applied batches and records latency.
func publishFinal(b *benchRun) error {
	m, _, err := b.eng.Publish(b.ctx)
	if err != nil {
		b.fatalErr.Store(err)
		return err
	}
	now := time.Now().UnixNano()
	b.writer.mu.Lock()
	for _, item := range b.writer.pending {
		if item.seq <= m.AppliedSeq {
			lat := float64(now-item.enq) / 1e6
			if lat < 0 {
				lat = 0
			}
			ph := item.phase
			if ph < 0 || ph > 2 {
				ph = 0
			}
			b.writer.phaseSamples[ph] = append(b.writer.phaseSamples[ph], lat)
			b.writer.publishedTotal++
		}
	}
	b.writer.pending = nil
	b.writer.mu.Unlock()
	return nil
}

func (b *benchRun) sampleLoop() {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	defer close(b.sampleDone)
	for {
		select {
		case <-b.stopSample:
			return
		case <-ticker.C:
			ph := int(b.phase.Load())
			b.writer.mu.Lock()
			depth := len(b.writer.batch) + len(b.writer.pending)
			oldest := int64(0)
			if len(b.writer.batch) > 0 && b.writer.batchFirstEnq > 0 {
				oldest = b.writer.batchFirstEnq
			}
			if len(b.writer.pending) > 0 && b.writer.pending[0].enq > 0 {
				if oldest == 0 || b.writer.pending[0].enq < oldest {
					oldest = b.writer.pending[0].enq
				}
			}
			b.writer.mu.Unlock()
			age := 0.0
			if oldest > 0 {
				age = float64(time.Now().UnixNano()-oldest) / 1e6
			}
			if ph >= 0 && ph <= 2 {
				b.samplesMu.Lock()
				b.samples = append(b.samples, queueSample{phase: ph, depth: depth + len(b.ch), oldestAge: age})
				b.samplesMu.Unlock()
			}
		}
	}
}

func measureBaselineQueries(ctx context.Context, eng *cdc.Engine, f benchFlags) map[string]queryStats {
	out := map[string]queryStats{}
	target := filepath.Join(f.dir, "baseline-build.parquet")
	for _, kind := range []string{"sql_agg", "mcp_param", "independent_build"} {
		var samples []float64
		errs := 0
		for i := 0; i < f.baselineSamples; i++ {
			m, release, err := eng.AcquireCurrent(ctx)
			if err != nil {
				errs++
				continue
			}
			start := time.Now()
			switch kind {
			case "sql_agg":
				_, _, err = cdc.QuerySnapshot(ctx, f.dir, m, `SELECT region, SUM(amount) AS total FROM ads_state WHERE status='paid' GROUP BY region ORDER BY region`, nil, 100)
			case "mcp_param":
				_, _, err = cdc.QuerySnapshot(ctx, f.dir, m, `SELECT SUM(amount) AS gmv, COUNT(*) AS cnt FROM ads_state WHERE region = ? AND status = 'paid'`, []any{"p0"}, 10)
			case "independent_build":
				_, err = cdc.QueryBuildRewrite(ctx, f.dir, m, target)
			}
			dur := time.Since(start).Seconds() * 1000
			release()
			if err != nil {
				errs++
				continue
			}
			samples = append(samples, dur)
		}
		out[kind] = queryStats{Count: len(samples), Errors: errs, Stats: quantiles(samples)}
	}
	return out
}

type concurrentQueryRunner struct {
	mu     sync.Mutex
	byKind map[string][]float64
	errs   map[string]int
	stop   chan struct{}
	wg     sync.WaitGroup
	target string
}

func startConcurrentQueries(eng *cdc.Engine, f benchFlags, targetBase string) (*concurrentQueryRunner, func()) {
	r := &concurrentQueryRunner{byKind: map[string][]float64{}, errs: map[string]int{}, stop: make(chan struct{})}
	ctx := context.Background()
	kinds := []string{"sql_agg", "mcp_param", "independent_build"}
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
				m, release, err := eng.AcquireCurrent(ctx)
				start := time.Now()
				if err == nil {
					switch kind {
					case "sql_agg":
						_, _, err = cdc.QuerySnapshot(ctx, f.dir, m, `SELECT region, SUM(amount) AS total FROM ads_state WHERE status='paid' GROUP BY region ORDER BY region`, nil, 100)
					case "mcp_param":
						_, _, err = cdc.QuerySnapshot(ctx, f.dir, m, `SELECT SUM(amount) AS gmv, COUNT(*) AS cnt FROM ads_state WHERE region = ? AND status = 'paid'`, []any{"p0"}, 10)
					case "independent_build":
						_, err = cdc.QueryBuildRewrite(ctx, f.dir, m, target)
					}
				}
				dur := time.Since(start).Seconds() * 1000
				if release != nil {
					release()
				}
				r.mu.Lock()
				if err != nil {
					r.errs[kind]++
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

func (r *concurrentQueryRunner) wait() { r.wg.Wait() }

func (r *concurrentQueryRunner) stats() map[string]queryStats {
	out := map[string]queryStats{}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, k := range []string{"sql_agg", "mcp_param", "independent_build"} {
		out[k] = queryStats{Count: len(r.byKind[k]), Errors: r.errs[k], Stats: quantiles(r.byKind[k])}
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
		TotalDirBytes: totalBytes, ParquetFiles: parquetFiles, WALFiles: walFiles, WALBytes: walBytes,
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
	crashRows     = 1000
	crashEvents   = 200
	crashSeed     = 42
	crashParts    = 4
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
	Point            string             `json:"point"`
	ChildExitCode    int                `json:"childExitCode"`
	CrashTriggered   bool               `json:"crashTriggered"`
	Recovery         *cdc.RecoveryReport `json:"recovery"`
	Position         cdc.Position       `json:"position"`
	OldVersionV1Rows int64              `json:"oldVersionV1Rows"`
	CurrentLiveRows  int64              `json:"currentLiveRows"`
	SnapshotLiveRows int64              `json:"snapshotLiveRows"`
	SecondRecoveryReplayed int         `json:"secondRecoveryReplayed"`
	Verified         bool               `json:"verified"`
	Detail           string             `json:"detail"`
	TailCorruptBytes int64              `json:"tailCorruptBytes,omitempty"`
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


