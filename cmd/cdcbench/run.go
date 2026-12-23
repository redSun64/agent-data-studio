package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redSun64/agent-data-studio/internal/cdc"
)

const (
	phaseWarmup     = 0
	phasePure       = 1
	phaseConcurrent = 2
	phaseIdxCount   = 3
)

var phaseNames = [phaseIdxCount]string{"warmup", "pure_write", "concurrent_write"}

type queued struct {
	ev cdc.Event
}

type phaseWindow struct {
	Name                   string       `json:"name"`
	DurationMs             int64        `json:"durationMs"`
	TargetRate             int          `json:"targetRate"`
	ScheduledEvents        int64        `json:"scheduledEvents"`
	AcceptedEvents         int64        `json:"acceptedEvents"`
	SendEvents             int64        `json:"sendEvents"` // alias of acceptedEvents for existing report readers
	RejectedEvents         int64        `json:"rejectedEvents"`
	RetryAttempts          int64        `json:"retryAttempts"`
	BackpressurePausedMs   float64      `json:"backpressurePausedMs"`
	PersistedEvents        int64        `json:"persistedEvents"`
	AppliedEvents          int64        `json:"appliedEvents"`
	PublishedEvents        int64        `json:"publishedEvents"`
	SendPerSec             float64      `json:"sendPerSec"`
	PersistPerSec          float64      `json:"persistPerSec"`
	ApplyPerSec            float64      `json:"applyPerSec"`
	PublishPerSec          float64      `json:"publishPerSec"`
	TargetRateAchieved     bool         `json:"targetRateAchieved"`
	BacklogGrowthEvents    int64        `json:"backlogGrowthEvents"`
	SustainedBacklog       bool         `json:"sustainedBacklog"`
	ThroughputTargetMet    bool         `json:"throughputTargetMet"`
	Latency                latencyStats `json:"latency"`
	QueueDepthAvg          float64      `json:"queueDepthAvg"`
	QueueDepthMax          float64      `json:"queueDepthMax"`
	OldestUnpublishedAvgMs float64      `json:"oldestUnpublishedAvgMs"`
	OldestUnpublishedMaxMs float64      `json:"oldestUnpublishedMaxMs"`
	IngestQuotaPausedMs    float64      `json:"ingestQuotaPausedMs,omitempty"`
}

type phaseAccounting struct {
	Phase                string  `json:"phase"`
	ScheduledEvents      int64   `json:"scheduledEvents"`
	AcceptedEvents       int64   `json:"acceptedEvents"`
	RejectedEvents       int64   `json:"rejectedEvents"`
	RetryAttempts        int64   `json:"retryAttempts"`
	BackpressurePausedMs float64 `json:"backpressurePausedMs"`
	PersistedEvents      int64   `json:"persistedEvents"`
	AppliedEvents        int64   `json:"appliedEvents"`
	PublishedEvents      int64   `json:"publishedEvents"`
	TrueDataLossEvents   int64   `json:"trueDataLossEvents"`
	PendingApplyEvents   int64   `json:"pendingApplyEvents"`
	PendingPublishEvents int64   `json:"pendingPublishEvents"`
	ConsistencyOK        bool    `json:"consistencyOK"`
}

type queryStats struct {
	Count     int          `json:"count"`
	Errors    int          `json:"errors"`
	LastError string       `json:"lastError,omitempty"`
	Stats     latencyStats `json:"stats"`
}

type resourceReport struct {
	Hostname        string  `json:"hostname,omitempty"`
	NumCPU          int     `json:"numCPU"`
	GoVersion       string  `json:"goVersion"`
	CgroupCPUMax    string  `json:"cgroupCpuMax,omitempty"`
	CgroupMemMax    string  `json:"cgroupMemMax,omitempty"`
	CgroupMemPeak   string  `json:"cgroupMemPeak,omitempty"`
	ProcessPeakRSS  string  `json:"processPeakRSS,omitempty"`
	ProcessCPUSec   float64 `json:"processCpuSec"`
	ReadBytes       int64   `json:"readBytes"`
	WriteBytes      int64   `json:"writeBytes"`
	PublishedBytes  int64   `json:"publishedBytes"`
	TotalDirBytes   int64   `json:"totalDirBytes"`
	ParquetFiles    int     `json:"parquetFiles"`
	WALFiles        int     `json:"walFiles"`
	WALBytes        int64   `json:"walBytes"`
	WalMaxBytes     int64   `json:"walMaxBytes"`
	EngineWALBytes  int64   `json:"engineWalBytes"`
	StateDBWALBytes int64   `json:"stateDbWalBytes"`
}

type benchReport struct {
	TargetEvents      int64 `json:"targetEvents"`
	UnscheduledEvents int64 `json:"unscheduledEvents"`

	Config               map[string]any        `json:"config"`
	TableRows            int64                 `json:"tableRows"`
	RowBytes             float64               `json:"rowBytes"`
	InitMs               int64                 `json:"initMs"`
	PureWrite            phaseWindow           `json:"pureWrite"`
	ConcurrentWrite      *phaseWindow          `json:"concurrentWrite,omitempty"`
	Drain                phaseWindow           `json:"drain"`
	DrainMs              int64                 `json:"drainMs"`
	DrainTimedOut        bool                  `json:"drainTimedOut"`
	BaselineQueries      map[string]queryStats `json:"baselineQueries"`
	ConcurrentQueries    map[string]queryStats `json:"concurrentQueries,omitempty"`
	QueryP95ChangePct    map[string]float64    `json:"queryP95ChangePct,omitempty"`
	BackpressureMode     string                `json:"backpressureMode"`
	ScheduledEvents      int64                 `json:"scheduledEvents"`
	AcceptedEvents       int64                 `json:"acceptedEvents"`
	EventsAccepted       int64                 `json:"eventsAccepted"` // alias acceptedEvents
	RejectedEvents       int64                 `json:"rejectedEvents"`
	RetryAttempts        int64                 `json:"retryAttempts"`
	BackpressurePausedMs float64               `json:"backpressurePausedMs"`
	PersistedEvents      int64                 `json:"persistedEvents"`
	AppliedEvents        int64                 `json:"appliedEvents"`
	PublishedEvents      int64                 `json:"publishedEvents"`
	TrueDataLossEvents   int64                 `json:"trueDataLossEvents"`
	PendingApplyEvents   int64                 `json:"pendingApplyEvents"`
	PendingPublishEvents int64                 `json:"pendingPublishEvents"`
	EventsInWAL          int64                 `json:"eventsInWAL"` // retained WAL events after pruning
	WalPrunedBytes       int64                 `json:"walPrunedBytes"`
	IngestQuotaPausedMs  float64               `json:"ingestQuotaPausedMs"`
	IngestQuotaPauses    int64                 `json:"ingestQuotaPauses"`
	ConsistencyOK        bool                  `json:"consistencyOK"`
	ConsistencyDetail    string                `json:"consistencyDetail"`
	LoadTargetMet        bool                  `json:"loadTargetMet"`
	LoadTargetDetail     string                `json:"loadTargetDetail"`
	SnapshotAggregate    cdc.LiveAggregate     `json:"snapshotAggregate"`
	StateAggregate       cdc.LiveAggregate     `json:"stateAggregate"`
	PhaseAccounting      []phaseAccounting     `json:"phaseAccounting"`
	Positions            cdc.Position          `json:"positions"`
	RecoveryReport       *cdc.RecoveryReport   `json:"recoveryReport,omitempty"`
	WALReport            *cdc.WALReadReport    `json:"walReport,omitempty"`
	EngineTiming         cdc.TimingSnapshot    `json:"engineTiming"`
	Resources            resourceReport        `json:"resources"`
}

type writerState struct {
	mu                  sync.Mutex
	batch               []queued
	batchFirstEnq       int64
	batchWallNano       int64
	batchBytes          int64
	unpublished         []pendingItem
	phaseSamples        [phaseIdxCount][]float64
	scheduledByPhase    [phaseIdxCount]int64
	acceptedByPhase     [phaseIdxCount]int64
	rejectedByPhase     [phaseIdxCount]int64
	retryByPhase        [phaseIdxCount]int64
	pausedNsByPhase     [phaseIdxCount]int64
	persistedByPhase    [phaseIdxCount]int64
	appliedByPhase      [phaseIdxCount]int64
	publishedByPhase    [phaseIdxCount]int64
	acceptedTotal       int64
	persistedTotal      int64
	appliedTotal        int64
	publishedTotal      int64
	ingestQuotaPausedNs int64
	ingestQuotaPauses   int64
	walPrunedBytes      int64
	walMaxBytes         int64
}

type pendingItem struct {
	seq   int64
	enq   int64
	phase int
}

type queueSample struct {
	phase     int
	depth     int
	oldestAge float64
	walBytes  int64
}

type writerSnap struct {
	scheduledByPhase    [phaseIdxCount]int64
	acceptedByPhase     [phaseIdxCount]int64
	rejectedByPhase     [phaseIdxCount]int64
	retryByPhase        [phaseIdxCount]int64
	pausedNsByPhase     [phaseIdxCount]int64
	persistedByPhase    [phaseIdxCount]int64
	appliedByPhase      [phaseIdxCount]int64
	publishedByPhase    [phaseIdxCount]int64
	acceptedTotal       int64
	persistedTotal      int64
	appliedTotal        int64
	publishedTotal      int64
	ingestQuotaPausedNs int64
	ingestQuotaPauses   int64
	walPrunedBytes      int64
	unpublishedLen      int64
}

type benchRun struct {
	flags       benchFlags
	eng         *cdc.Engine
	cfg         cdc.Config
	ctx         context.Context
	ch          chan queued
	writer      writerState
	ref         *cdc.Reference
	phase       atomic.Int32
	ingestDone  chan struct{}
	applyDone   chan struct{}
	applyNotify chan struct{}
	stopSample  chan struct{}
	sampleDone  chan struct{}
	fatalErr    atomic.Value
	failOnce    sync.Once
	cancel      context.CancelFunc
	samplesMu   sync.Mutex
	samples     []queueSample
}

type benchFlags struct {
	dir               string
	rows              int64
	rate              int
	duration          time.Duration
	warmup            time.Duration
	concurrent        time.Duration
	dist              string
	seed              int64
	partitions        int
	hotspot           float64
	hotKeyFraction    float64
	regionMove        float64
	batchRows         int
	batchAge          time.Duration
	batchBytes        int64
	bufferEvents      int
	publishInterval   time.Duration
	keepVersions      int
	drainTimeout      time.Duration
	baselineSamples   int
	queryInterval     time.Duration
	out               string
	fresh             bool
	backpressureMode  string
	walQuotaMB        int64
	walSegmentMB      int64
	compactDeltaFiles int
	compactDeltaRatio float64
	compactPartitions int
	publishMode       string
	dbtCommand        string
	dbtProjectDir     string
	dbtTimeout        time.Duration
	queryThreads      int
	stateThreads      int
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
	fs.StringVar(&f.backpressureMode, "backpressure-mode", "lossless", "backpressure mode: lossy|lossless")
	fs.Int64Var(&f.walQuotaMB, "wal-quota-mb", 0, "durable WAL buffer quota in MiB (0 = unlimited)")
	fs.Int64Var(&f.walSegmentMB, "wal-segment-mb", 32, "WAL segment size in MiB")
	fs.IntVar(&f.compactDeltaFiles, "compact-delta-files", 8, "max delta files per partition before base compaction")
	fs.Float64Var(&f.compactDeltaRatio, "compact-delta-ratio", 0.1, "compact when delta bytes reach this fraction of base bytes")
	fs.IntVar(&f.compactPartitions, "compact-partitions", 1, "max partitions compacted per publish")
	fs.StringVar(&f.publishMode, "publish-mode", "delta", "publish mode: delta|full")
	fs.StringVar(&f.dbtCommand, "dbt-command", "", "optional real dbt executable for concurrent build workload")
	fs.StringVar(&f.dbtProjectDir, "dbt-project-dir", "", "dbt project directory for --dbt-command")
	fs.DurationVar(&f.dbtTimeout, "dbt-timeout", 60*time.Second, "timeout for one dbt build")
	fs.IntVar(&f.queryThreads, "query-threads", 2, "DuckDB threads per reader query")
	fs.IntVar(&f.stateThreads, "state-threads", 2, "DuckDB threads for CDC state merge/publish")
	_ = fs.Parse(args)
	return f
}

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

func (w *writerState) snapshot() writerSnap {
	w.mu.Lock()
	defer w.mu.Unlock()
	return writerSnap{
		scheduledByPhase:    w.scheduledByPhase,
		acceptedByPhase:     w.acceptedByPhase,
		rejectedByPhase:     w.rejectedByPhase,
		retryByPhase:        w.retryByPhase,
		pausedNsByPhase:     w.pausedNsByPhase,
		persistedByPhase:    w.persistedByPhase,
		appliedByPhase:      w.appliedByPhase,
		publishedByPhase:    w.publishedByPhase,
		acceptedTotal:       w.acceptedTotal,
		persistedTotal:      w.persistedTotal,
		appliedTotal:        w.appliedTotal,
		publishedTotal:      w.publishedTotal,
		ingestQuotaPausedNs: w.ingestQuotaPausedNs,
		ingestQuotaPauses:   w.ingestQuotaPauses,
		walPrunedBytes:      w.walPrunedBytes,
		unpublishedLen:      int64(len(w.unpublished)),
	}
}

func clampPhase(ph int) int {
	if ph < 0 || ph >= phaseIdxCount {
		return phaseWarmup
	}
	return ph
}

func (b *benchRun) recordScheduled(ph int) {
	b.writer.mu.Lock()
	b.writer.scheduledByPhase[ph]++
	b.writer.mu.Unlock()
}

func (b *benchRun) recordRejected(ph int) {
	b.writer.mu.Lock()
	b.writer.rejectedByPhase[ph]++
	b.writer.mu.Unlock()
}

func (b *benchRun) recordRetry(ph int, paused time.Duration) {
	b.writer.mu.Lock()
	b.writer.retryByPhase[ph]++
	b.writer.pausedNsByPhase[ph] += paused.Nanoseconds()
	b.writer.mu.Unlock()
}

func (b *benchRun) recordAccepted(ev cdc.Event) {
	ph := clampPhase(ev.Phase)
	b.writer.mu.Lock()
	b.writer.acceptedByPhase[ph]++
	b.writer.acceptedTotal++
	b.writer.unpublished = append(b.writer.unpublished, pendingItem{seq: ev.Seq, enq: ev.EnqueueNano, phase: ph})
	b.writer.mu.Unlock()
}

func (b *benchRun) fail(err error) {
	if err == nil {
		return
	}
	b.failOnce.Do(func() { b.fatalErr.Store(err); b.cancel() })
}

func runBench(args []string) int {
	f := parseBenchFlags(args)
	if f.dir == "" {
		fmt.Fprintln(os.Stderr, "--dir is required")
		return 2
	}
	if f.duration <= 0 || f.duration.Seconds()*float64(f.rate) < 1 || f.rate <= 0 || f.bufferEvents <= 0 || f.publishInterval <= 0 || f.drainTimeout <= 0 || f.warmup < 0 || f.concurrent < 0 {
		fmt.Fprintln(os.Stderr, "invalid duration, rate or buffer limits")
		return 2
	}
	if f.backpressureMode != "lossy" && f.backpressureMode != "lossless" {
		fmt.Fprintf(os.Stderr, "unknown --backpressure-mode %q\n", f.backpressureMode)
		return 2
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if f.fresh {
		// Never recursively erase an unrelated directory on a typo.
		if files, err := os.ReadDir(f.dir); err == nil && len(files) > 0 {
			if _, err := os.Stat(filepath.Join(f.dir, ".cdcbench")); err != nil {
				fmt.Fprintln(os.Stderr, "choose a new empty benchmark directory")
				return 2
			}
		}
		if err := os.RemoveAll(f.dir); err != nil {
			fmt.Fprintln(os.Stderr, "fresh:", err)
			return 2
		}
	}
	if err := os.MkdirAll(f.dir, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	if f.fresh {
		if err := os.WriteFile(filepath.Join(f.dir, ".cdcbench"), []byte("benchmark data"), 0600); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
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
	segBytes := f.walSegmentMB << 20
	if segBytes <= 0 {
		segBytes = 32 << 20
	}
	if f.walQuotaMB > 0 {
		quota := f.walQuotaMB << 20
		maxSeg := quota / 4
		if maxSeg < 256<<10 {
			maxSeg = 256 << 10
		}
		if segBytes > maxSeg {
			segBytes = maxSeg
		}
	}
	cfg := cdc.Config{
		Dir: f.dir, Spec: spec, Stream: "bench", DefinitionVersion: "v1",
		PublishInterval: f.publishInterval, KeepVersions: f.keepVersions,
		CompactDeltaFiles: f.compactDeltaFiles, CompactDeltaBytesRatio: f.compactDeltaRatio,
		CompactPartitionsPerPublish: f.compactPartitions,
		WALSegmentMaxBytes:          segBytes, Threads: f.stateThreads, FullPublish: f.publishMode == "full",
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
		flags: f, eng: eng, cfg: cfg, ctx: ctx, cancel: cancel, ch: make(chan queued, f.bufferEvents),
		ingestDone: make(chan struct{}), applyDone: make(chan struct{}), applyNotify: make(chan struct{}, 1),
		stopSample: make(chan struct{}), sampleDone: make(chan struct{}),
		ref: cdc.NewReference(f.rows, f.partitions),
	}

	// Baseline queries without writes.
	baseline := measureBaselineQueries(ctx, eng, f)
	queryTarget := filepath.Join(f.dir, "query-build.parquet")

	// Start the decoupled WAL ingest, apply/publish, and queue sampler.
	go bench.ingestLoop()
	go bench.applyLoop()
	go bench.sampleLoop()

	gen := cdc.NewGenerator(cdc.GenConfig{
		Seed: f.seed, InitialRows: f.rows, Partitions: f.partitions, Distribution: dist,
		HotspotRatio: f.hotspot, HotKeyFraction: f.hotKeyFraction, RegionMoveRatio: f.regionMove,
	})
	lossless := f.backpressureMode == "lossless"
	initialPhase := phasePure
	if f.warmup > 0 {
		initialPhase = phaseWarmup
	}
	bench.phase.Store(int32(initialPhase))
	w1Start := bench.writer.snapshot()

	genDone := make(chan struct{})
	var nextSeq int64
	go func() {
		defer close(genDone)
		const tick = 10 * time.Millisecond
		ticker := time.NewTicker(tick)
		defer ticker.Stop()
		start := time.Now()
		endAt := start.Add(f.warmup + f.duration + f.concurrent)
		var generated int64
		sendLossy := func(ev cdc.Event, ph int) {
			ev.Seq = nextSeq + 1
			ev.EnqueueNano = time.Now().UnixNano()
			select {
			case bench.ch <- queued{ev: ev}:
				nextSeq++
				gen.Accept(ev)
				bench.ref.Apply(ev)
				bench.recordAccepted(ev)
			default:
				bench.recordRejected(ph)
			}
		}
		sendLossless := func(ev cdc.Event, ph int) {
			ev.Seq = nextSeq + 1
			ev.EnqueueNano = time.Now().UnixNano()
			q := queued{ev: ev}
			select {
			case bench.ch <- q:
			default:
				pauseStart := time.Now()
				timer := time.NewTimer(f.drainTimeout)
				defer timer.Stop()
				select {
				case bench.ch <- q:
				case <-ctx.Done():
					return
				case <-timer.C:
					bench.fail(fmt.Errorf("lossless admission stalled for %s", f.drainTimeout))
					return
				}
				bench.recordRetry(ph, time.Since(pauseStart))
			}
			nextSeq++
			gen.Accept(ev)
			bench.ref.Apply(ev)
			bench.recordAccepted(ev)
		}
		for {
			if generated >= int64(endAt.Sub(start).Seconds()*float64(f.rate)) || (lossless && time.Now().After(endAt)) {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			now := time.Now()
			if now.After(endAt) {
				now = endAt
			}
			due := int64(now.Sub(start).Seconds() * float64(f.rate))

			for ; generated < due; generated++ {
				if ctx.Err() != nil {
					return
				}
				ph := clampPhase(int(bench.phase.Load()))
				ev := gen.Next()
				ev.Stream = "bench"
				ev.Phase = ph
				bench.recordScheduled(ph)
				if lossless {
					sendLossless(ev, ph)
				} else {
					sendLossy(ev, ph)
				}
			}
		}
	}()

	if f.warmup > 0 {
		select {
		case <-ctx.Done():
		case <-time.After(f.warmup):
		}
		bench.phase.Store(phasePure)
		w1Start = bench.writer.snapshot()
	}
	t1 := time.Now()
	select {
	case <-ctx.Done():
	case <-time.After(f.duration):
	}
	w1End := bench.writer.snapshot()
	pureDur := time.Since(t1)
	// Keep the last active phase until generation has stopped.

	var concurrentQueries map[string]queryStats
	finishQueries := func() {}
	var w2Start, w2End writerSnap
	var conDur time.Duration
	if f.concurrent > 0 {
		bench.phase.Store(phaseConcurrent)
		w2Start = bench.writer.snapshot()
		t2 := time.Now()
		qres, qcancel := startConcurrentQueries(eng, f, queryTarget)
		select {
		case <-ctx.Done():
		case <-time.After(f.concurrent):
		}
		w2End = bench.writer.snapshot()
		conDur = time.Since(t2)
		qcancel()

		finishQueries = func() { qres.wait(); concurrentQueries = qres.stats() }
	}

	// Stop generator, close in-memory channel, drain durable WAL through apply/publish.
	<-genDone
	drainStartSnap := w1End
	if f.concurrent > 0 {
		drainStartSnap = w2End
	}
	bench.phase.Store(-1)
	close(bench.ch)
	drainStart := t1.Add(pureDur)
	if f.concurrent > 0 {
		drainStart = drainStart.Add(conDur)
	}
	drainTimer := time.NewTimer(f.drainTimeout)
	defer drainTimer.Stop()
	drainTimedOut := false
	select {
	case <-bench.applyDone:
	case <-drainTimer.C:
		drainTimedOut = true
		cancel()
	}
	drainDur := time.Since(drainStart)
	<-bench.ingestDone
	<-bench.applyDone
	close(bench.stopSample)
	<-bench.sampleDone
	endSnap := bench.writer.snapshot()
	finishQueries()

	// Build phase windows after drain so latency samples include drain publications.
	pureWin := makePhaseWindow("pure_write", pureDur, f, w1Start, w1End, bench, phasePure, !drainTimedOut, drainDur)
	var concurrent *phaseWindow
	if f.concurrent > 0 {
		pw := makePhaseWindow("concurrent_write", conDur, f, w2Start, w2End, bench, phaseConcurrent, !drainTimedOut, drainDur)
		concurrent = &pw
	}
	drainWin := makePhaseWindow("drain", drainDur, f, drainStartSnap, endSnap, bench, phaseWarmup, !drainTimedOut, drainDur)
	drainWin.Name = "drain"
	drainWin.TargetRate = 0
	drainWin.TargetRateAchieved = false
	drainWin.ThroughputTargetMet = false
	drainWin.SustainedBacklog = false
	drainWin.Latency = latencyStats{}
	drainWin.ScheduledEvents = 0
	drainWin.AcceptedEvents = 0
	drainWin.SendEvents = 0
	drainWin.RejectedEvents = 0
	drainWin.RetryAttempts = 0
	drainWin.BackpressurePausedMs = 0
	drainWin.SendPerSec = 0

	var writerErr error
	if errVal := bench.fatalErr.Load(); errVal != nil {
		writerErr = fmt.Errorf("%v", errVal)
	}

	// Verification and accounting.
	acceptedTotal := endSnap.acceptedTotal
	checkCtx, stopCheck := context.WithTimeout(context.Background(), 10*time.Second)
	defer stopCheck()
	pos, posErr := eng.Position(checkCtx)
	if posErr != nil && writerErr == nil {
		writerErr = posErr
	}
	persistedEvents := pos.PersistedSeq
	appliedEvents := pos.AppliedSeq
	publishedEvents := pos.PublishedSeq
	trueLoss := int64(0)
	if acceptedTotal > persistedEvents {
		trueLoss = acceptedTotal - persistedEvents
	}
	pendingApply := int64(0)
	if persistedEvents > appliedEvents {
		pendingApply = persistedEvents - appliedEvents
	}
	pendingPublish := int64(0)
	if appliedEvents > publishedEvents {
		pendingPublish = appliedEvents - publishedEvents
	}

	consistencyOK := writerErr == nil && !drainTimedOut
	consistencyDetail := "ok"
	if writerErr != nil {
		consistencyOK = false
		consistencyDetail = writerErr.Error()
	} else if drainTimedOut {
		consistencyOK = false
		consistencyDetail = "drain timeout"
	}
	if consistencyOK {
		if err := bench.ref.Reconcile(eng.State()); err != nil {
			consistencyOK = false
			consistencyDetail = "reconcile failed: " + err.Error()
		}
	}
	stateAgg, aggErr := eng.State().LiveAggregate(ctx)
	stateAggregateOK := aggErr == nil
	snapshotAgg := cdc.LiveAggregate{}
	var snapshotAggErr error
	if consistencyOK && stateAggregateOK {
		if curM, rel, err := eng.AcquireCurrent(ctx); err != nil {
			snapshotAggErr = err
		} else {
			_, rows, qerr := cdc.QuerySnapshot(ctx, f.dir, curM, `SELECT COUNT(*) AS cnt, COALESCE(SUM(CAST(amount AS HUGEINT)),0) AS amt, COALESCE(SUM(CAST(id AS HUGEINT)),0) AS ids FROM ads_state`, nil, 5, f.queryThreads)
			rel()
			if qerr != nil {
				snapshotAggErr = qerr
			} else if len(rows) == 0 {
				snapshotAggErr = fmt.Errorf("empty aggregate result")
			} else {
				snapshotAgg = cdc.LiveAggregate{Count: toI64Faithful(rows[0]["cnt"]), SumAmount: toI64Faithful(rows[0]["amt"]), SumKey: toI64Faithful(rows[0]["ids"])}
			}
		}
		if snapshotAggErr != nil {
			consistencyOK = false
			consistencyDetail = "snapshot aggregate failed: " + snapshotAggErr.Error()
		} else if stateAggregateOK && (snapshotAgg != stateAgg) {
			consistencyOK = false
			consistencyDetail = fmt.Sprintf("snapshot aggregate mismatch: snapshot=%+v state=%+v", snapshotAgg, stateAgg)
		}
	} else if !stateAggregateOK {
		consistencyOK = false
		consistencyDetail = "state aggregate failed: " + aggErr.Error()
	}
	if consistencyOK {
		if trueLoss != 0 || pendingApply != 0 || pendingPublish != 0 {
			consistencyOK = false
			consistencyDetail = fmt.Sprintf("accounting mismatch: trueLoss=%d pendingApply=%d pendingPublish=%d", trueLoss, pendingApply, pendingPublish)
		}
	}
	if consistencyOK {
		if pos.PersistedSeq != acceptedTotal || pos.AppliedSeq != acceptedTotal || pos.PublishedSeq != acceptedTotal {
			consistencyOK = false
			consistencyDetail = fmt.Sprintf("position mismatch: %+v accepted=%d", pos, acceptedTotal)
		}
	}
	walDir := filepath.Join(f.dir, "wal")
	_, walRep, walErr := cdc.ReadWAL(walDir)
	if walErr != nil && consistencyOK {
		consistencyOK = false
		consistencyDetail = "WAL verify failed: " + walErr.Error()
	}
	var recoveryReport *cdc.RecoveryReport
	if consistencyOK {
		rr, err := eng.Recover(ctx)
		if err != nil {
			consistencyOK = false
			consistencyDetail = "recovery: " + err.Error()
		} else {
			recoveryReport = &rr
			if rr.ReplayedBatches != 0 {
				consistencyOK = false
				consistencyDetail = fmt.Sprintf("idempotent recover replayed %d batches", rr.ReplayedBatches)
			}
		}
	}
	// Phase accounting uses final cumulative per-phase counters.
	phaseAccounting := buildPhaseAccounting(f, endSnap, consistencyOK, drainTimedOut, writerErr)
	// Load target verdict for primary steady phase.
	for _, a := range phaseAccounting {
		if consistencyOK && !a.ConsistencyOK {
			consistencyOK = false
			consistencyDetail = "phase accounting mismatch: " + a.Phase
		}
	}
	var primary *phaseWindow
	if concurrent != nil {
		primary = concurrent
	} else {
		primary = &pureWin
	}
	loadTargetMet := consistencyOK && primary.ThroughputTargetMet && pureWin.ThroughputTargetMet
	for _, q := range baseline {
		if q.Errors > 0 || q.Count == 0 {
			loadTargetMet = false
		}
	}
	for _, q := range concurrentQueries {
		if q.Errors > 0 || q.Count == 0 {
			loadTargetMet = false
		}
	}
	loadDetail := fmt.Sprintf("target=%d/s achieved=%.2f/s backlogGrowth=%d rejected=%d retries=%d drainMs=%d drainTimedOut=%v",
		primary.TargetRate, primary.SendPerSec, primary.BacklogGrowthEvents, primary.RejectedEvents, primary.RetryAttempts, drainDur.Milliseconds(), drainTimedOut)

	tes := eng.State().Timing()
	res := collectResources(f.dir, m0)
	res.PublishedBytes = currentPublishedBytes(eng)

	// Compute sampled max WAL bytes.
	bench.samplesMu.Lock()
	walMax := int64(0)
	for _, s := range bench.samples {
		if s.walBytes > walMax {
			walMax = s.walBytes
		}
	}
	bench.samplesMu.Unlock()
	res.WalMaxBytes = walMax
	res.EngineWALBytes = eng.WALBytes()
	if res.WALBytes >= res.EngineWALBytes {
		res.StateDBWALBytes = res.WALBytes - res.EngineWALBytes
	}
	walRetained := int64(0)
	if walErr == nil {
		walRetained = int64(walRep.Events)
	}
	rep := benchReport{
		Config: map[string]any{
			"dir": f.dir, "rows": f.rows, "rate": f.rate, "duration": f.duration.String(), "warmup": f.warmup.String(),
			"concurrentDuration": f.concurrent.String(), "dist": f.dist, "seed": f.seed, "partitions": f.partitions,
			"hotspot": f.hotspot, "hotKeyFraction": f.hotKeyFraction, "regionMove": f.regionMove,
			"batchRows": f.batchRows, "batchAge": f.batchAge.String(), "batchBytes": f.batchBytes,
			"bufferEvents": f.bufferEvents, "publishInterval": f.publishInterval.String(), "keepVersions": f.keepVersions,
			"baselineSamples": f.baselineSamples, "queryInterval": f.queryInterval.String(), "drainTimeout": f.drainTimeout.String(),
			"backpressureMode": f.backpressureMode, "walQuotaMB": f.walQuotaMB, "walSegmentMB": f.walSegmentMB,
			"walSegmentEffectiveMB": float64(segBytes) / float64(1<<20),
			"compactDeltaFiles":     f.compactDeltaFiles, "compactDeltaRatio": f.compactDeltaRatio, "compactPartitions": f.compactPartitions, "publishMode": f.publishMode,
			"dbtCommand": f.dbtCommand, "dbtProjectDir": f.dbtProjectDir, "dbtTimeout": f.dbtTimeout.String(),
			"queryThreads": f.queryThreads, "stateThreads": f.stateThreads,
		},
		TableRows: f.rows, RowBytes: rowBytes, InitMs: initMs, PureWrite: pureWin,
		ConcurrentWrite: concurrent, Drain: drainWin, DrainMs: drainDur.Milliseconds(), DrainTimedOut: drainTimedOut,
		BaselineQueries: baseline, ConcurrentQueries: concurrentQueries,
		BackpressureMode: f.backpressureMode,
		ScheduledEvents:  endSnap.scheduledByPhase[0] + endSnap.scheduledByPhase[1] + endSnap.scheduledByPhase[2],
		AcceptedEvents:   acceptedTotal, EventsAccepted: acceptedTotal,
		RejectedEvents:       endSnap.rejectedByPhase[0] + endSnap.rejectedByPhase[1] + endSnap.rejectedByPhase[2],
		RetryAttempts:        endSnap.retryByPhase[0] + endSnap.retryByPhase[1] + endSnap.retryByPhase[2],
		BackpressurePausedMs: round3(float64(endSnap.pausedNsByPhase[0]+endSnap.pausedNsByPhase[1]+endSnap.pausedNsByPhase[2]) / 1e6),
		PersistedEvents:      persistedEvents, AppliedEvents: appliedEvents, PublishedEvents: publishedEvents,
		TrueDataLossEvents: trueLoss, PendingApplyEvents: pendingApply, PendingPublishEvents: pendingPublish,
		EventsInWAL: walRetained, WalPrunedBytes: endSnap.walPrunedBytes,
		IngestQuotaPausedMs: round3(float64(endSnap.ingestQuotaPausedNs) / 1e6), IngestQuotaPauses: endSnap.ingestQuotaPauses,
		ConsistencyOK: consistencyOK, ConsistencyDetail: consistencyDetail,
		LoadTargetMet: loadTargetMet, LoadTargetDetail: loadDetail,
		SnapshotAggregate: snapshotAgg, StateAggregate: stateAgg,
		PhaseAccounting: phaseAccounting, Positions: pos,
		WALReport: &walRep, RecoveryReport: recoveryReport, EngineTiming: tes, Resources: res,
	}
	rep.TargetEvents = int64((f.warmup + f.duration + f.concurrent).Seconds() * float64(f.rate))
	rep.UnscheduledEvents = max(int64(0), rep.TargetEvents-rep.ScheduledEvents)
	if concurrentQueries != nil {
		rep.QueryP95ChangePct = map[string]float64{}
		for k, cq := range concurrentQueries {
			bq, ok := baseline[k]
			if ok && bq.Stats.P95Ms > 0 {
				rep.QueryP95ChangePct[k] = round3((cq.Stats.P95Ms - bq.Stats.P95Ms) / bq.Stats.P95Ms * 100)
			}
		}
	}
	data, _ := json.MarshalIndent(rep, "", "  ")
	if f.out != "" {
		if err := os.WriteFile(f.out, data, 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "write report:", err)
			return 1
		}
		fmt.Printf("report written to %s (consistency=%v loadTarget=%v detail=%s)\n", f.out, rep.ConsistencyOK, rep.LoadTargetMet, rep.ConsistencyDetail)
	} else {
		os.Stdout.Write(data)
		os.Stdout.Write([]byte("\n"))
	}
	_ = eng.Close()
	if !rep.ConsistencyOK {
		return 1
	}
	return 0
}

func toI64Faithful(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	case json.Number:
		n, _ := x.Int64()
		return n
	case string:
		var n int64
		fmt.Sscan(x, &n)
		return n
	}
	return 0
}

func makePhaseWindow(name string, dur time.Duration, f benchFlags, start, end writerSnap, b *benchRun, phase int, drainOK bool, drainDur time.Duration) phaseWindow {
	sec := dur.Seconds()
	if sec <= 0 {
		sec = 1
	}
	// Count all admissions by the phase of origin, including retries completed in drain.
	final := b.writer.snapshot()
	scheduled := final.scheduledByPhase[phase]
	accepted := final.acceptedByPhase[phase]
	rejected := final.rejectedByPhase[phase]
	retries := final.retryByPhase[phase]
	pausedMs := float64(final.pausedNsByPhase[phase]) / 1e6
	persistedDelta := end.persistedTotal - start.persistedTotal
	appliedDelta := end.appliedTotal - start.appliedTotal
	publishedDelta := end.publishedTotal - start.publishedTotal
	if persistedDelta < 0 {
		persistedDelta = 0
	}
	if appliedDelta < 0 {
		appliedDelta = 0
	}
	if publishedDelta < 0 {
		publishedDelta = 0
	}
	w := phaseWindow{
		Name: name, DurationMs: dur.Milliseconds(), TargetRate: f.rate,
		ScheduledEvents: scheduled, AcceptedEvents: accepted, SendEvents: accepted,
		RejectedEvents: rejected, RetryAttempts: retries, BackpressurePausedMs: round3(pausedMs),
		PersistedEvents: persistedDelta, AppliedEvents: appliedDelta, PublishedEvents: publishedDelta,
		SendPerSec: round3(float64(end.acceptedTotal-start.acceptedTotal) / sec), PersistPerSec: round3(float64(persistedDelta) / sec),
		ApplyPerSec: round3(float64(appliedDelta) / sec), PublishPerSec: round3(float64(publishedDelta) / sec),
		IngestQuotaPausedMs: round3(float64(end.ingestQuotaPausedNs-start.ingestQuotaPausedNs) / 1e6),
	}
	w.TargetRateAchieved = f.rate > 0 && w.SendPerSec >= float64(f.rate)*0.95
	lagStart := start.acceptedTotal - start.publishedTotal
	lagEnd := end.acceptedTotal - end.publishedTotal
	w.BacklogGrowthEvents = lagEnd - lagStart
	threshold := int64(f.batchRows * 2)
	rateWindow := int64(float64(f.rate) * f.publishInterval.Seconds() * 2)
	if rateWindow > threshold {
		threshold = rateWindow
	}
	maxDrain := 2 * f.publishInterval
	if maxDrain < 5*time.Second {
		maxDrain = 5 * time.Second
	}
	drainSlow := drainDur > maxDrain
	w.SustainedBacklog = w.BacklogGrowthEvents > threshold || drainSlow
	w.ThroughputTargetMet = f.rate > 0 && w.TargetRateAchieved && !w.SustainedBacklog && rejected == 0 && drainOK
	b.writer.mu.Lock()
	samples := append([]float64(nil), b.writer.phaseSamples[phase]...)
	b.writer.mu.Unlock()
	w.Latency = quantiles(samples)
	b.samplesMu.Lock()
	var depths, ages []float64
	for _, s := range b.samples {
		if (name == "drain" && s.phase < 0) || (name != "drain" && s.phase == phase) {
			depths = append(depths, float64(s.depth))
			ages = append(ages, s.oldestAge)
		}
	}
	b.samplesMu.Unlock()
	w.QueueDepthAvg, w.QueueDepthMax = avgMax(depths)
	w.OldestUnpublishedAvgMs, w.OldestUnpublishedMaxMs = avgMax(ages)
	return w
}

func buildPhaseAccounting(f benchFlags, end writerSnap, globalOK, drainTimedOut bool, writerErr error) []phaseAccounting {
	out := make([]phaseAccounting, 0, 3)
	for ph := 0; ph < phaseIdxCount; ph++ {
		if ph == phaseWarmup && f.warmup == 0 && end.scheduledByPhase[0] == 0 && end.acceptedByPhase[0] == 0 {
			continue
		}
		if ph == phaseConcurrent && f.concurrent == 0 {
			continue
		}
		accepted := end.acceptedByPhase[ph]
		persisted := end.persistedByPhase[ph]
		applied := end.appliedByPhase[ph]
		published := end.publishedByPhase[ph]
		trueLoss := accepted - persisted
		if trueLoss < 0 {
			trueLoss = 0
		}
		pendingApply := persisted - applied
		if pendingApply < 0 {
			pendingApply = 0
		}
		pendingPublish := applied - published
		if pendingPublish < 0 {
			pendingPublish = 0
		}
		ok := end.scheduledByPhase[ph] == accepted+end.rejectedByPhase[ph] && globalOK && !drainTimedOut && writerErr == nil && trueLoss == 0 && pendingApply == 0 && pendingPublish == 0 && accepted == persisted
		out = append(out, phaseAccounting{
			Phase: phaseNames[ph], ScheduledEvents: end.scheduledByPhase[ph], AcceptedEvents: accepted,
			RejectedEvents: end.rejectedByPhase[ph], RetryAttempts: end.retryByPhase[ph],
			BackpressurePausedMs: round3(float64(end.pausedNsByPhase[ph]) / 1e6),
			PersistedEvents:      persisted, AppliedEvents: applied, PublishedEvents: published,
			TrueDataLossEvents: trueLoss, PendingApplyEvents: pendingApply, PendingPublishEvents: pendingPublish,
			ConsistencyOK: ok,
		})
	}
	return out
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

// ingestLoop batches accepted events into the durable WAL. When a disk/WAL
// quota is configured it pauses consumption (leaving events in the bounded
// channel) until publication prunes old WAL segments.
func (b *benchRun) ingestLoop() {
	defer close(b.ingestDone)
	timer := time.NewTicker(20 * time.Millisecond)
	defer timer.Stop()
	quotaBytes := b.flags.walQuotaMB << 20
	flush := func() error {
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
		if quotaBytes > 0 {
			start := time.Now()
			paused := false
			for b.eng.WALBytes() >= quotaBytes {
				if !paused {
					if err := b.eng.SealWAL(); err != nil {
						b.fail(err)
						return err
					}
				}
				if b.ctx.Err() != nil || time.Since(start) > b.flags.drainTimeout {
					b.fail(fmt.Errorf("WAL quota blocked ingestion"))
					return fmt.Errorf("ingest aborted")
				}
				if !paused {
					paused = true
					b.writer.mu.Lock()
					b.writer.ingestQuotaPauses++
					b.writer.mu.Unlock()
				}
				time.Sleep(10 * time.Millisecond)
			}
			if paused {
				b.writer.mu.Lock()
				b.writer.ingestQuotaPausedNs += time.Since(start).Nanoseconds()
				b.writer.mu.Unlock()
			}
		}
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
		if err := b.eng.PersistBatch(b.ctx, batch); err != nil {
			b.fail(err)
			return err
		}
		b.writer.mu.Lock()
		b.writer.persistedTotal += int64(len(events))
		for _, ev := range events {
			b.writer.persistedByPhase[clampPhase(ev.Phase)]++
		}
		b.writer.mu.Unlock()
		select {
		case b.applyNotify <- struct{}{}:
		default:
		}
		return nil
	}
	for {
		select {
		case <-b.ctx.Done():
			return
		case q, ok := <-b.ch:
			if !ok {
				_ = flush()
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
				if err := flush(); err != nil {
					return
				}
			}
		case <-timer.C:
			b.writer.mu.Lock()
			started := b.writer.batchWallNano
			hasBatch := len(b.writer.batch) > 0
			b.writer.mu.Unlock()
			if hasBatch && started > 0 && time.Since(time.Unix(0, started)) >= b.flags.batchAge {
				if err := flush(); err != nil {
					return
				}
			}
		}
	}
}

// applyLoop tails the durable WAL, applies batches to DuckDB, publishes
// immutable snapshots on the configured interval, and prunes published WAL.
func (b *benchRun) applyLoop() {
	defer close(b.applyDone)
	tailer := b.eng.NewTailer()
	defer tailer.Close()
	var lastPublish time.Time
	ingestClosed := false
	publish := func(force bool) error {
		if !force && !lastPublish.IsZero() && time.Since(lastPublish) < b.flags.publishInterval {
			return nil
		}
		m, changed, err := b.eng.Publish(b.ctx)
		if err != nil {
			b.fail(err)
			return err
		}
		lastPublish = time.Now()
		if !changed {
			if b.flags.walQuotaMB > 0 && b.eng.WALBytes() >= b.flags.walQuotaMB<<20 {
				pos, err := b.eng.Position(b.ctx)
				if err == nil {
					var n int64
					n, err = b.eng.PruneWAL(pos.PublishedSeq)
					b.writer.mu.Lock()
					b.writer.walPrunedBytes += n
					b.writer.mu.Unlock()
				}
				if err != nil {
					b.fail(err)
					return err
				}
			}
			return nil
		}
		pruned, pruneErr := b.eng.PruneWAL(m.AppliedSeq)
		if pruneErr != nil {
			b.fail(pruneErr)
			return pruneErr
		}
		now := time.Now().UnixNano()
		b.writer.mu.Lock()
		b.writer.walPrunedBytes += pruned
		idx := 0
		for idx < len(b.writer.unpublished) && b.writer.unpublished[idx].seq <= m.AppliedSeq {
			item := b.writer.unpublished[idx]
			lat := float64(now-item.enq) / 1e6
			if lat < 0 {
				lat = 0
			}
			ph := clampPhase(item.phase)
			b.writer.phaseSamples[ph] = append(b.writer.phaseSamples[ph], lat)
			b.writer.publishedByPhase[ph]++
			b.writer.publishedTotal++
			idx++
		}
		if idx > 0 {
			b.writer.unpublished = b.writer.unpublished[idx:]
		}
		b.writer.mu.Unlock()
		return nil
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		processed := 0
		for {
			if b.ctx.Err() != nil {
				return
			}
			batch, ok, err := tailer.Next()
			if err != nil {
				b.fail(err)
				return
			}
			if !ok {
				break
			}
			processed++
			_, applied, err := b.eng.ApplyPersistedBatch(b.ctx, batch)
			if err != nil {
				b.fail(err)
				return
			}
			if applied {
				b.writer.mu.Lock()
				b.writer.appliedTotal += int64(len(batch.Events))
				for _, ev := range batch.Events {
					b.writer.appliedByPhase[clampPhase(ev.Phase)]++
				}
				b.writer.mu.Unlock()
			}
			// Do not starve publication while the durable queue stays nonempty.
			if time.Since(lastPublish) >= b.flags.publishInterval {
				break
			}
		}
		if !ingestClosed {
			select {
			case <-b.ingestDone:
				ingestClosed = true
			default:
			}
		}
		if err := publish(false); err != nil {
			return
		}
		if ingestClosed {
			b.writer.mu.Lock()
			persisted := b.writer.persistedTotal
			applied := b.writer.appliedTotal
			unpublished := len(b.writer.unpublished)
			b.writer.mu.Unlock()
			if processed == 0 && applied >= persisted {
				if err := publish(true); err != nil {
					return
				}
				b.writer.mu.Lock()
				applied = b.writer.appliedTotal
				published := b.writer.publishedTotal
				unpublished = len(b.writer.unpublished)
				b.writer.mu.Unlock()
				if applied >= persisted && published >= applied && unpublished == 0 {
					return
				}
			}
		}
		select {
		case <-b.applyNotify:
		case <-ticker.C:
		}
	}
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
			depth := len(b.writer.unpublished) // Includes queued and batched events.
			oldest := int64(0)
			if len(b.writer.unpublished) > 0 && b.writer.unpublished[0].enq > 0 {
				oldest = b.writer.unpublished[0].enq
			}
			if len(b.writer.batch) > 0 && b.writer.batchFirstEnq > 0 && (oldest == 0 || b.writer.batchFirstEnq < oldest) {
				oldest = b.writer.batchFirstEnq
			}
			b.writer.mu.Unlock()
			age := 0.0
			if oldest > 0 {
				age = float64(time.Now().UnixNano()-oldest) / 1e6
			}
			walBytes := b.eng.WALBytes()
			b.writer.mu.Lock()
			if walBytes > b.writer.walMaxBytes {
				b.writer.walMaxBytes = walBytes
			}
			b.writer.mu.Unlock()
			b.samplesMu.Lock()
			b.samples = append(b.samples, queueSample{phase: ph, depth: depth, oldestAge: age, walBytes: walBytes})
			b.samplesMu.Unlock()
		}
	}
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

var _ = strings.TrimSpace
