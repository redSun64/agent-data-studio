package cdc

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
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
	raw, _ := os.ReadFile(segPath)
	var valid Batch
	if err := json.Unmarshal(raw[8:], &valid); err != nil && len(raw) > 8 {
		_ = err
	}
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
