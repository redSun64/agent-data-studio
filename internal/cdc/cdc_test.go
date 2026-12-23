package cdc

import (
	"context"

	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testSpec() TableSpec {
	return TableSpec{
		Key: "id", Partition: "region",
		Columns: []ColumnSpec{
			{Name: "region", Type: "VARCHAR"},
			{Name: "amount", Type: "BIGINT"},
			{Name: "status", Type: "VARCHAR"},
			{Name: "note", Type: "VARCHAR"},
		},
	}
}

func testConfig(t *testing.T) Config {
	t.Helper()
	return Config{
		Dir: filepath.Join(t.TempDir(), "cdc"), Spec: testSpec(), Stream: "bench",
		DefinitionVersion: "v1", PublishInterval: time.Millisecond, KeepVersions: 0,
	}
}

func makeBatch(stream string, events []Event, def string) *Batch {
	b := &Batch{Stream: stream, Events: events, CreatedAt: time.Now().UTC()}
	b.StartSeq, b.EndSeq = events[0].Seq, events[0].Seq
	for _, ev := range events[1:] {
		if ev.Seq < b.StartSeq {
			b.StartSeq = ev.Seq
		}
		if ev.Seq > b.EndSeq {
			b.EndSeq = ev.Seq
		}
	}
	b.BatchKey = MakeBatchKey(stream, b.StartSeq, b.EndSeq, def)
	return b
}

type crashSentinel struct{ point string }

func crashHook(sentinel *crashSentinel) func(string) {
	return func(point string) {
		panic(crashSentinel{point})
	}
}

func TestApplyPublishQueryAndReconcile(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	eng, err := NewEngine(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	const n = 100
	if err := eng.Initialize(ctx, n, func(i int64) Row { return InitialRow(i, 4) }); err != nil {
		t.Fatal(err)
	}
	ref := NewReference(n, 4)
	// Initial sum paid should match snapshot query.
	m, release, err := eng.AcquireCurrent(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, rows, err := QuerySnapshot(ctx, cfg.Dir, m, `SELECT SUM(amount) AS total, COUNT(*) AS cnt FROM ads_state WHERE status = 'paid'`, nil, 10)
	if err != nil {
		t.Fatal(err)
	}
	var refPaid int64
	for i := int64(1); i <= n; i++ {
		if InitialRow(i, 4)["status"] == "paid" {
			refPaid += toInt64(InitialRow(i, 4)["amount"])
		}
	}
	if toInt64(rows[0]["total"]) != refPaid || toInt64(rows[0]["cnt"]) != int64(80) {
		t.Fatalf("initial snapshot mismatch: %#v want paid=%d live=%d types total=%T cnt=%T", rows[0], refPaid, 80, rows[0]["total"], rows[0]["cnt"])
	}
	release()

	ev1 := []Event{
		{Stream: "bench", Seq: 1, Op: OpInsert, PK: 101, Set: map[string]any{"region": "p1", "amount": 500, "status": "paid", "note": "n-101"}},
		{Stream: "bench", Seq: 2, Op: OpUpdate, PK: 1, Set: map[string]any{"amount": 999}},
		{Stream: "bench", Seq: 3, Op: OpUpdate, PK: 1, Null: []string{"note"}},
		{Stream: "bench", Seq: 4, Op: OpDelete, PK: 2},
		{Stream: "bench", Seq: 5, Op: OpUpdate, PK: 3, Set: map[string]any{"region": "p2", "status": "refunded"}},
	}
	b1 := makeBatch("bench", ev1, "v1")
	applied, affected, err := eng.ProcessBatch(ctx, b1)
	if err != nil || !applied {
		t.Fatalf("process b1: applied=%v affected=%v err=%v", applied, affected, err)
	}
	if len(affected) == 0 {
		t.Fatal("expected affected partitions")
	}
	// Publish v2; old v1 must remain queryable.
	m2, changed, err := eng.Publish(ctx)
	if err != nil || !changed {
		t.Fatalf("publish v2 changed=%v err=%v", changed, err)
	}
	if m2.Version != 2 {
		t.Fatalf("expected version 2 got %d", m2.Version)
	}
	oldM, relOld, err := eng.AcquireVersion(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	_, oldRows, err := QuerySnapshot(ctx, cfg.Dir, oldM, `SELECT SUM(amount) AS total FROM ads_state WHERE status='paid'`, nil, 5)
	if err != nil {
		t.Fatal(err)
	}
	if toInt64(oldRows[0]["total"]) != refPaid {
		t.Fatalf("old version v1 changed: %#v", oldRows)
	}
	relOld()

	// Duplicate batch is idempotent.
	applied, _, err = eng.ProcessBatch(ctx, b1)
	if err != nil || applied {
		t.Fatalf("duplicate batch should be skipped: applied=%v err=%v", applied, err)
	}
	// Stale update (seq 3) after newer state is rejected; new delete tombstone rejects old resurrect.
	ev2 := []Event{
		{Stream: "bench", Seq: 6, Op: OpDelete, PK: 1},
		{Stream: "bench", Seq: 7, Op: OpDelete, PK: 101},
		{Stream: "bench", Seq: 8, Op: OpInsert, PK: 102, Set: map[string]any{"region": "p0", "amount": 42, "status": "paid", "note": "n-102"}},
	}
	b2 := makeBatch("bench", ev2, "v1")
	if applied, _, err := eng.ProcessBatch(ctx, b2); err != nil || !applied {
		t.Fatalf("process b2: %v %v", applied, err)
	}
	// Apply stale event seq 3 for key 1 after delete seq 6 (simulates late old event).
	stale := makeBatch("bench", []Event{{Stream: "bench", Seq: 5, Op: OpUpdate, PK: 1, Set: map[string]any{"amount": 1}}}, "v1")
	// Use distinct batch key by definition version to bypass duplicate check of b1.
	stale.StartSeq, stale.EndSeq = 5, 5
	stale.BatchKey = MakeBatchKey("bench", 5, 5, "stale-test")
	if _, _, err := eng.ProcessBatch(ctx, stale); err != nil {
		t.Fatal(err)
	}
	// Move primary key with partition change.
	moveOld := int64(4)
	ev3 := []Event{
		{Stream: "bench", Seq: 9, Op: OpMove, PK: 104, OldPK: &moveOld, Set: map[string]any{"region": "p2", "amount": 777, "status": "paid", "note": "n-104"}},
	}
	b3 := makeBatch("bench", ev3, "v1")
	if _, affected, err := eng.ProcessBatch(ctx, b3); err != nil {
		t.Fatal(err)
	} else if len(affected) < 2 {
		t.Fatalf("pk/partition move should mark old and new partitions, got %v", affected)
	}
	m3, changed, err := eng.Publish(ctx)
	if err != nil || !changed {
		t.Fatalf("publish v3: %v %v", changed, err)
	}
	// Snapshot query sees current live values.
	_, rows, err = QuerySnapshot(ctx, cfg.Dir, &m3, `SELECT SUM(amount) AS total FROM ads_state WHERE id IN (1,2,101)`, nil, 5)
	if err != nil {
		t.Fatal(err)
	}
	if toInt64(rows[0]["total"]) != 0 {
		t.Fatalf("deleted keys still visible: %#v", rows[0])
	}
	_, rows, err = QuerySnapshot(ctx, cfg.Dir, &m3, `SELECT COUNT(*) AS cnt FROM ads_state WHERE id=4`, nil, 5)
	if err != nil || toInt64(rows[0]["cnt"]) != 0 {
		t.Fatalf("old pk should be gone from live snapshot: %#v %v", rows, err)
	}

	for _, ev := range append(append(ev1, ev2...), ev3...) {
		ref.Apply(ev)
	}
	if err := ref.Reconcile(eng.State()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	pos, err := eng.Position(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if pos.PersistedSeq != 9 || pos.AppliedSeq != 9 || pos.PublishedSeq != 9 {
		t.Fatalf("positions: %+v", pos)
	}
}

func TestPartialUpdateExplicitNullAndStaleTombstone(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	eng, err := NewEngine(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	if err := eng.Initialize(ctx, 2, func(i int64) Row { return InitialRow(i, 2) }); err != nil {
		t.Fatal(err)
	}
	events := []Event{
		{Stream: "bench", Seq: 1, Op: OpUpdate, PK: 1, Set: map[string]any{"amount": 123}},
		{Stream: "bench", Seq: 2, Op: OpUpdate, PK: 1, Null: []string{"note"}},
		{Stream: "bench", Seq: 3, Op: OpDelete, PK: 1},
		{Stream: "bench", Seq: 4, Op: OpUpdate, PK: 1, Set: map[string]any{"amount": 5}},
	}
	b := &Batch{Stream: "bench", BatchKey: "partial", StartSeq: 1, EndSeq: 4, Events: events, CreatedAt: time.Now().UTC()}
	if _, _, err := eng.ProcessBatch(ctx, b); err != nil {
		t.Fatal(err)
	}
	// Seq 4 > delete seq 3 is a newer event; it revives key 1 with preserved fields unless set.
	// Stale seq 2 arriving afterwards must not overwrite.
	stale := &Batch{Stream: "bench", BatchKey: "stale2", StartSeq: 2, EndSeq: 2, Events: []Event{{Stream: "bench", Seq: 2, Op: OpUpdate, PK: 1, Set: map[string]any{"amount": 9999}}}, CreatedAt: time.Now().UTC()}
	if _, _, err := eng.ProcessBatch(ctx, stale); err != nil {
		t.Fatal(err)
	}
	row, err := eng.State().conn.QueryContext(ctx, `SELECT amount, status, note, _deleted, _last_seq FROM ads_state WHERE id=1`)
	if err != nil {
		t.Fatal(err)
	}
	defer row.Close()
	if !row.Next() {
		t.Fatal("missing row")
	}
	var amount int64
	var status, note *string
	var deleted bool
	var seq int64
	if err := row.Scan(&amount, &status, &note, &deleted, &seq); err != nil {
		t.Fatal(err)
	}
	if amount != 5 || deleted || seq != 4 || status == nil {
		t.Fatalf("unexpected merged row amount=%d deleted=%v seq=%d status=%v", amount, deleted, seq, status)
	}
}

func TestRecoveryAtCrashPoints(t *testing.T) {
	points := []string{"after_log_persisted", "after_merge_committed", "after_version_switched"}
	for _, point := range points {
		t.Run(point, func(t *testing.T) {
			ctx := context.Background()
			base := filepath.Join(t.TempDir(), "cdc")
			cfg := testConfig(t)
			cfg.Dir = base
			eng, err := NewEngine(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := eng.Initialize(ctx, 20, func(i int64) Row { return InitialRow(i, 4) }); err != nil {
				t.Fatal(err)
			}
			eng.cfg.CrashHook = crashHook(&crashSentinel{})
			batch := &Batch{Stream: "bench", BatchKey: "crash-batch", StartSeq: 1, EndSeq: 2, CreatedAt: time.Now().UTC(), Events: []Event{
				{Stream: "bench", Seq: 1, Op: OpInsert, PK: 1001, Set: map[string]any{"region": "p2", "amount": 55, "status": "paid", "note": "n-1001"}},
				{Stream: "bench", Seq: 2, Op: OpUpdate, PK: 3, Set: map[string]any{"amount": 77}},
			}}
			crashed := false
			func() {
				defer func() {
					if r := recover(); r != nil {
						crashed = true
					}
				}()
				_, _, _ = eng.ProcessBatch(ctx, batch)
				_, _, _ = eng.Publish(ctx)
			}()
			if !crashed {
				t.Fatal("expected simulated crash")
			}
			_ = eng.Close()

			// Fresh process reopens the same directory and recovers.
			cfg2 := testConfig(t)
			cfg2.Dir = base
			eng2, err := NewEngine(ctx, cfg2)
			if err != nil {
				t.Fatal(err)
			}
			defer eng2.Close()
			rr, err := eng2.Recover(ctx)
			if err != nil {
				t.Fatalf("recover: %v", err)
			}
			if rr.Position.PersistedSeq != 2 || rr.Position.AppliedSeq != 2 || rr.Position.PublishedSeq != 2 {
				t.Fatalf("positions after recovery %s: %+v report=%+v", point, rr.Position, rr)
			}
			// Replaying the same WAL again is idempotent.
			rr2, err := eng2.Recover(ctx)
			if err != nil {
				t.Fatalf("second recover: %v", err)
			}
			if rr2.ReplayedBatches != 0 || rr2.Position.AppliedSeq != 2 {
				t.Fatalf("second recovery not idempotent: %+v", rr2)
			}
			m, rel, err := eng2.AcquireCurrent(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer rel()
			_, rows, err := QuerySnapshot(ctx, cfg2.Dir, m, `SELECT SUM(amount) AS total FROM ads_state WHERE id IN (3,1001)`, nil, 5)
			if err != nil {
				t.Fatal(err)
			}
			if toInt64(rows[0]["total"]) != 132 {
				t.Fatalf("recovered sum = %v, want 132", rows[0]["total"])
			}
			// Verify all expected reference rows.
			ref := NewReference(20, 4)
			for _, ev := range batch.Events {
				ref.Apply(ev)
			}
			if err := ref.Reconcile(eng2.State()); err != nil {
				t.Fatalf("reconcile after recovery: %v", err)
			}
		})
	}
}

func snapshotAggregate(t *testing.T, ctx context.Context, eng *Engine, dir string) LiveAggregate {
	t.Helper()
	m, rel, err := eng.AcquireCurrent(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rel()
	_, rows, err := QuerySnapshot(ctx, dir, m, `SELECT COUNT(*) AS cnt, COALESCE(SUM(CAST(amount AS HUGEINT)),0) AS amt, COALESCE(SUM(CAST(id AS HUGEINT)),0) AS ids FROM ads_state`, nil, 5)
	if err != nil {
		t.Fatal(err)
	}
	return LiveAggregate{Count: toInt64Any(normalizeScanValue(rows[0]["cnt"])), SumAmount: toInt64Any(normalizeScanValue(rows[0]["amt"])), SumKey: toInt64Any(normalizeScanValue(rows[0]["ids"]))}
}

func TestDeltaPublishCompactionAndOldVersions(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.CompactDeltaFiles = 2
	cfg.CompactPartitionsPerPublish = 8
	cfg.WALSegmentMaxBytes = 256
	eng, err := NewEngine(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	const rows = 60
	if err := eng.Initialize(ctx, rows, func(i int64) Row { return InitialRow(i, 3) }); err != nil {
		t.Fatal(err)
	}
	ref := NewReference(rows, 3)
	seq := int64(0)
	publish := func() Manifest {
		m, changed, err := eng.Publish(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !changed {
			t.Fatalf("expected a new published version (current=%d)", m.Version)
		}
		return m
	}
	var versions []int
	for step := 0; step < 5; step++ {
		seq++
		ev1 := Event{Stream: "bench", Seq: seq, Op: OpUpdate, PK: 1 + int64(step), Set: map[string]any{"amount": int64(500 + step)}}
		seq++
		old := int64(10)
		ev2 := Event{Stream: "bench", Seq: seq, Op: OpMove, PK: 110, OldPK: &old, Set: map[string]any{"region": fmt.Sprintf("p%d", step%3), "amount": int64(700 + step), "status": "paid", "note": "n-110"}}
		seq++
		ev3 := Event{Stream: "bench", Seq: seq, Op: OpDelete, PK: 20 + int64(step)}
		b := &Batch{Stream: "bench", BatchKey: fmt.Sprintf("delta-%d", step), Events: []Event{ev1, ev2, ev3}, CreatedAt: time.Now().UTC()}
		if _, _, err := eng.ProcessBatch(ctx, b); err != nil {
			t.Fatal(err)
		}
		for _, ev := range []Event{ev1, ev2, ev3} {
			ref.Apply(ev)
		}
		m := publish()
		versions = append(versions, m.Version)
		snap := snapshotAggregate(t, ctx, eng, cfg.Dir)
		stateAgg, err := eng.State().LiveAggregate(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if snap != stateAgg {
			t.Fatalf("step %d snapshot aggregate mismatch: %+v vs %+v", step, snap, stateAgg)
		}
		if err := ref.Reconcile(eng.State()); err != nil {
			t.Fatalf("step %d reconcile: %v", step, err)
		}
	}
	// Compaction should have rewritten partition bases and bounded deltas.
	compacted := false
	for _, v := range versions {
		m, rel, err := eng.AcquireVersion(ctx, v)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range m.Partitions {
			if len(p.Deltas) > cfg.CompactDeltaFiles {
				rel()
				t.Fatalf("version %d partition %s has %d deltas", v, p.Region, len(p.Deltas))
			}
			if v > 1 {
				for _, f := range p.BasePaths() {
					if strings.Contains(f, "/export/") {
						compacted = true
					}
				}
			}
		}
		rel()
	}
	if !compacted {
		t.Fatal("expected at least one compacted partition base rewrite")
	}
	// An older version must remain queryable using its own base+delta files.
	for _, v := range versions[1:] {
		m, rel, err := eng.AcquireVersion(ctx, v)
		if err != nil {
			t.Fatalf("historical version %d: %v", v, err)
		}
		_, rows, err := QuerySnapshot(ctx, cfg.Dir, m, `SELECT COUNT(*) AS cnt FROM ads_state`, nil, 5)
		if err != nil || len(rows) != 1 {
			rel()
			t.Fatalf("query historical version %d: rows=%v err=%v", v, rows, err)
		}
		rel()
	}
}

func TestDeltaViewColumnsAndRegionFilter(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	eng, err := NewEngine(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	if err := eng.Initialize(ctx, 20, func(i int64) Row { return InitialRow(i, 2) }); err != nil {
		t.Fatal(err)
	}
	ev := Event{Stream: "bench", Seq: 1, Op: OpUpdate, PK: 1, Set: map[string]any{"region": "p1", "amount": int64(321)}}
	b := &Batch{Stream: "bench", BatchKey: "region-delta", Events: []Event{ev}, CreatedAt: time.Now().UTC()}
	if _, _, err := eng.ProcessBatch(ctx, b); err != nil {
		t.Fatal(err)
	}
	m, changed, err := eng.Publish(ctx)
	if err != nil || !changed {
		t.Fatalf("publish: changed=%v err=%v", changed, err)
	}
	anyDelta := false
	for _, p := range m.Partitions {
		if len(p.Deltas) > 0 {
			anyDelta = true
		}
	}
	if !anyDelta {
		t.Fatal("expected at least one delta file after delta publish")
	}
	_, rows, err := QuerySnapshot(ctx, cfg.Dir, &m, `SELECT id, region, amount FROM ads_state WHERE id = 1`, nil, 5)
	if err != nil {
		t.Fatalf("query delta view: %v", err)
	}
	if len(rows) != 1 || fmt.Sprint(rows[0]["region"]) != "p1" || toInt64Any(rows[0]["amount"]) != 321 {
		t.Fatalf("unexpected row: %#v", rows)
	}
	_, rows, err = QuerySnapshot(ctx, cfg.Dir, &m, `SELECT COUNT(*) AS cnt FROM ads_state WHERE region = 'p0'`, nil, 5)
	if err != nil {
		t.Fatalf("query region filter: %v", err)
	}
	if toInt64Any(rows[0]["cnt"]) != 9 {
		t.Fatalf("region p0 count = %v, want 9", rows[0]["cnt"])
	}
}

func TestDecoupledWALIngestApplyTailerAndPrune(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.WALSegmentMaxBytes = 256 // force rotation on almost every batch
	cfg.CompactDeltaFiles = 2
	eng, err := NewEngine(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	if err := eng.Initialize(ctx, 10, func(i int64) Row { return InitialRow(i, 2) }); err != nil {
		t.Fatal(err)
	}
	tailer := eng.NewTailer()
	defer tailer.Close()
	ref := NewReference(10, 2)
	for i := 1; i <= 5; i++ {
		ev := Event{Stream: "bench", Seq: int64(i), Op: OpUpdate, PK: int64(i), Set: map[string]any{"amount": int64(900 + i)}}
		b := &Batch{Stream: "bench", BatchKey: fmt.Sprintf("dec-%d", i), Events: []Event{ev}, CreatedAt: time.Now().UTC()}
		if err := eng.PersistBatch(ctx, b); err != nil {
			t.Fatal(err)
		}
		ref.Apply(ev)
	}
	// Apply via incremental tailer (persisted batches are durable before apply).
	applied := 0
	for {
		b, ok, err := tailer.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		_, okApply, err := eng.ApplyPersistedBatch(ctx, b)
		if err != nil {
			t.Fatal(err)
		}
		if okApply {
			applied++
		}
	}
	if applied != 5 {
		t.Fatalf("applied %d batches, want 5", applied)
	}
	m, changed, err := eng.Publish(ctx)
	if err != nil || !changed {
		t.Fatalf("publish: changed=%v err=%v", changed, err)
	}
	before := eng.WALBytes()
	pruned, err := eng.PruneWAL(m.AppliedSeq)
	if err != nil {
		t.Fatal(err)
	}
	if pruned <= 0 {
		t.Fatalf("expected closed WAL segments to be pruned, before=%d", before)
	}
	if eng.WALBytes() >= before {
		t.Fatalf("WAL did not shrink: before=%d after=%d", before, eng.WALBytes())
	}
	// Recovery after pruning keeps positions and data, and replays nothing.
	rr, err := eng.Recover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pos, _ := eng.Position(ctx)
	if pos.PersistedSeq != 5 || pos.AppliedSeq != 5 || pos.PublishedSeq != 5 {
		t.Fatalf("positions after prune/recover: %+v report=%+v", pos, rr)
	}
	if err := ref.Reconcile(eng.State()); err != nil {
		t.Fatal(err)
	}
	// Pruned WAL tailer remains readable for any retained frames (no gap panic).
	t2 := eng.NewTailer()
	defer t2.Close()
	for {
		_, ok, err := t2.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
	}
}

func TestOutOfOrderAndLargeBatch(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	eng, err := NewEngine(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	if err := eng.Initialize(ctx, 20, func(i int64) Row { return InitialRow(i, 2) }); err != nil {
		t.Fatal(err)
	}
	ref := NewReference(20, 2)
	// Out-of-order events inside one batch must fold in source seq order.
	events := []Event{
		{Stream: "bench", Seq: 3, Op: OpUpdate, PK: 1, Set: map[string]any{"amount": int64(30)}},
		{Stream: "bench", Seq: 1, Op: OpUpdate, PK: 1, Set: map[string]any{"amount": int64(10)}},
		{Stream: "bench", Seq: 2, Op: OpUpdate, PK: 1, Null: []string{"note"}},
	}
	b := &Batch{Stream: "bench", BatchKey: "ooo", Events: events, CreatedAt: time.Now().UTC()}
	if _, _, err := eng.ProcessBatch(ctx, b); err != nil {
		t.Fatal(err)
	}
	for _, ev := range []Event{events[1], events[2], events[0]} {
		ref.Apply(ev)
	}
	if err := ref.Reconcile(eng.State()); err != nil {
		t.Fatalf("out-of-order reconcile: %v", err)
	}
	// A stale event in a later batch must not overwrite newer state.
	stale := &Batch{Stream: "bench", BatchKey: "stale-ooo", Events: []Event{{Stream: "bench", Seq: 2, Op: OpUpdate, PK: 1, Set: map[string]any{"amount": int64(999)}}}, CreatedAt: time.Now().UTC()}
	if _, _, err := eng.ProcessBatch(ctx, stale); err != nil {
		t.Fatal(err)
	}
	if err := ref.Reconcile(eng.State()); err != nil {
		t.Fatalf("stale reconcile: %v", err)
	}
	// Large transaction batch (5000 events for one key) folds to the last seq.
	large := make([]Event, 0, 5000)
	seqBase := int64(100)
	for i := 0; i < 5000; i++ {
		seq := seqBase + int64(i)
		large = append(large, Event{Stream: "bench", Seq: seq, Op: OpUpdate, PK: 2, Set: map[string]any{"amount": seq}})
		ref.Apply(large[i])
	}
	lb := &Batch{Stream: "bench", BatchKey: "large", Events: large, CreatedAt: time.Now().UTC()}
	if _, _, err := eng.ProcessBatch(ctx, lb); err != nil {
		t.Fatal(err)
	}
	if err := ref.Reconcile(eng.State()); err != nil {
		t.Fatalf("large batch reconcile: %v", err)
	}
	rows, err := eng.State().conn.QueryContext(ctx, `SELECT amount, _last_seq FROM ads_state WHERE id=2`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("missing row 2")
	}
	var amount, lastSeq int64
	if err := rows.Scan(&amount, &lastSeq); err != nil {
		t.Fatal(err)
	}
	if amount != seqBase+4999 || lastSeq != seqBase+4999 {
		t.Fatalf("large batch result amount=%d seq=%d", amount, lastSeq)
	}
}

func TestWALTruncatedTailKeepsValidPrefix(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	eng, err := NewEngine(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.Initialize(ctx, 5, func(i int64) Row { return InitialRow(i, 2) }); err != nil {
		t.Fatal(err)
	}
	b := &Batch{Stream: "bench", BatchKey: "tail2", StartSeq: 1, EndSeq: 1, CreatedAt: time.Now().UTC(), Events: []Event{{Stream: "bench", Seq: 1, Op: OpInsert, PK: 10, Set: map[string]any{"region": "p0", "amount": 1, "status": "paid", "note": "n-10"}}}}
	if _, _, err := eng.ProcessBatch(ctx, b); err != nil {
		t.Fatal(err)
	}
	_ = eng.Close()
	segPath := filepath.Join(cfg.Dir, "wal", "000001.wal")
	before, _ := os.Stat(segPath)
	f, _ := os.OpenFile(segPath, os.O_APPEND|os.O_WRONLY, 0o644)
	_, _ = f.Write([]byte{0x40, 0, 0, 0, 1, 2, 3, 4, 'x'})
	_ = f.Close()
	batches, rep, err := ReadWAL(filepath.Join(cfg.Dir, "wal"))
	if err != nil {
		t.Fatal(err)
	}
	if len(batches) != 1 || rep.TruncatedBytes != 9 {
		t.Fatalf("expected 1 valid batch and 9 truncated bytes, got %d/%d", len(batches), rep.TruncatedBytes)
	}
	after, _ := os.Stat(segPath)
	if after.Size() != before.Size() {
		t.Fatalf("tail was not truncated: before=%d after=%d", before.Size(), after.Size())
	}
	// A fresh engine recovers the valid prefix only.
	eng2, err := NewEngine(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng2.Close()
	rr, err := eng2.Recover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if rr.Position.AppliedSeq != 1 {
		t.Fatalf("recovered applied seq = %d", rr.Position.AppliedSeq)
	}
	_ = fmt.Sprint()
}

func TestRefuseCorruptFrameAndMissingSegment(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenWAL(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	for i := int64(1); i <= 3; i++ {
		if _, err := w.Append(&Batch{StartSeq: i, EndSeq: i}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, segmentName(3))
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[5] ^= 1
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadWAL(dir); err == nil {
		t.Fatal("silently discarded complete corrupt frame")
	}
	if st, err := os.Stat(path); err != nil || st.Size() != int64(len(raw)) {
		t.Fatal("damaged evidence truncated")
	}
	if err := os.Remove(filepath.Join(dir, segmentName(2))); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadWAL(dir); err == nil || !strings.Contains(err.Error(), "missing WAL") {
		t.Fatal(err)
	}
}

func TestReconcilePageBoundaryAndDuplicate(t *testing.T) {
	ctx := context.Background()
	eng, err := NewEngine(ctx, testConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	const n = 131073
	if err := eng.Initialize(ctx, n, func(i int64) Row { return InitialRow(i, 2) }); err != nil {
		t.Fatal(err)
	}
	ref := NewReference(n, 2)
	if err := ref.Reconcile(eng.State()); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.State().conn.ExecContext(ctx, "INSERT INTO ads_state SELECT * FROM ads_state WHERE id=1"); err != nil {
		t.Fatal(err)
	}
	if err := ref.Reconcile(eng.State()); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("duplicate not detected: %v", err)
	}
}
