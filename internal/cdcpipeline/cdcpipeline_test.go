package cdcpipeline

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/redSun64/agent-data-studio/internal/model"
)

func testColumns() []model.Column {
	return []model.Column{
		{Name: "id", Type: "BIGINT", PrimaryKey: true},
		{Name: "name", Type: "VARCHAR"},
		{Name: "amount", Type: "BIGINT"},
	}
}

func TestFoldEventsFinalState(t *testing.T) {
	cols := testColumns()
	events := []Event{
		{Op: OpInsert, PK: map[string]any{"id": int64(1)}, Row: map[string]any{"id": int64(1), "name": "a", "amount": int64(10)}},
		{Op: OpUpdate, PK: map[string]any{"id": int64(1)}, Row: map[string]any{"id": int64(1), "name": "b", "amount": int64(20)}},
		{Op: OpInsert, PK: map[string]any{"id": int64(2)}, Row: map[string]any{"id": int64(2), "name": "c", "amount": int64(30)}},
		{Op: OpDelete, PK: map[string]any{"id": int64(2)}},
		{Op: OpInsert, PK: map[string]any{"id": int64(3)}, Row: map[string]any{"id": int64(3), "name": "d", "amount": int64(40)}},
		{Op: OpDelete, PK: map[string]any{"id": int64(3)}},
		{Op: OpInsert, PK: map[string]any{"id": int64(3)}, Row: map[string]any{"id": int64(3), "name": "e", "amount": int64(50)}},
	}
	rows, live, del, err := FoldEvents(events, cols, []string{"id"})
	if err != nil {
		t.Fatal(err)
	}
	if live != 2 || del != 1 {
		t.Fatalf("want live=2 del=1, got %d/%d", live, del)
	}
	if len(rows) != 3 {
		t.Fatalf("want 3 rows, got %d", len(rows))
	}
	if rows[0]["name"] != "b" || rows[0][CDCDeletedColumn] != false {
		t.Fatalf("unexpected row0: %#v", rows[0])
	}
	if rows[1]["id"] != int64(2) || rows[1][CDCDeletedColumn] != true {
		t.Fatalf("unexpected tombstone: %#v", rows[1])
	}
	if rows[2]["name"] != "e" || rows[2][CDCDeletedColumn] != false {
		t.Fatalf("reinsert should win: %#v", rows[2])
	}
}

func TestFoldEventsCompositePKAndNull(t *testing.T) {
	cols := []model.Column{{Name: "a", Type: "BIGINT"}, {Name: "b", Type: "VARCHAR"}, {Name: "v", Type: "VARCHAR"}}
	events := []Event{
		{Op: OpInsert, PK: map[string]any{"a": int64(1), "b": "x"}, Row: map[string]any{"a": int64(1), "b": "x", "v": "1"}},
		{Op: OpUpdate, PK: map[string]any{"a": int64(1), "b": "x"}, Row: map[string]any{"a": int64(1), "b": "x", "v": "2"}},
	}
	rows, live, del, err := FoldEvents(events, cols, []string{"a", "b"})
	if err != nil || live != 1 || del != 0 || len(rows) != 1 || rows[0]["v"] != "2" {
		t.Fatalf("unexpected fold: rows=%v live=%d del=%d err=%v", rows, live, del, err)
	}
	if _, _, _, err := FoldEvents([]Event{{Op: OpInsert, PK: map[string]any{"a": int64(1), "b": nil}}}, cols, []string{"a", "b"}); err == nil {
		t.Fatal("expected null pk error")
	}
}

func TestWALAppendReadPruneAndTruncateTail(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	var seqs []int64
	for i := 0; i < 3; i++ {
		b := &WALBatch{BatchKey: MakeBatchKey("job", "incremental", "s", "e", []byte{byte(i)}), Mode: "incremental"}
		seq, err := w.Append(b)
		if err != nil {
			t.Fatal(err)
		}
		seqs = append(seqs, seq)
	}
	w2, err := OpenWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	recs, err := w2.ReadAll()
	if err != nil || len(recs) != 3 {
		t.Fatalf("want 3 records, got %d err=%v", len(recs), err)
	}
	if recs[2].Seq != 3 || recs[0].Batch.BatchKey != recs[0].Batch.BatchKey {
		t.Fatalf("unexpected records: %#v", recs)
	}
	if err := w2.PruneUpTo(2); err != nil {
		t.Fatal(err)
	}
	recs, _ = w2.ReadAll()
	if len(recs) != 1 || recs[0].Seq != 3 {
		t.Fatalf("prune failed: %#v", recs)
	}
	// Simulate a crash that left a partial trailing frame.
	path := filepath.Join(dir, "000000000004.wal")
	if err := os.WriteFile(path, []byte{0, 0, 0, 10, 1, 2, 3}, 0o644); err != nil {
		t.Fatal(err)
	}
	recs, err = w.ReadAll()
	if err != nil || len(recs) != 1 {
		t.Fatalf("partial tail should be discarded, recs=%d err=%v", len(recs), err)
	}
}

func TestPKKeyStable(t *testing.T) {
	k1 := PKKey(map[string]any{"a": int64(1), "b": "x"}, []string{"a", "b"})
	k2 := PKKey(map[string]any{"b": "x", "a": int64(1)}, []string{"a", "b"})
	if k1 != k2 {
		t.Fatalf("pk key not stable: %q != %q", k1, k2)
	}
}

func TestMySQLTypeMapping(t *testing.T) {
	cases := map[string]string{
		"int": "BIGINT", "bigint": "BIGINT", "decimal": "DOUBLE", "datetime": "TIMESTAMP",
		"date": "DATE", "varchar": "VARCHAR", "json": "VARCHAR", "tinyint": "BIGINT",
	}
	for in, want := range cases {
		if got := mysqlTypeToDuck(in); got != want {
			t.Errorf("mysqlTypeToDuck(%s)=%s want %s", in, got, want)
		}
	}
}

func TestPostgresTypeMappingAndText(t *testing.T) {
	cases := map[string]string{
		"integer": "BIGINT", "bigint": "BIGINT", "numeric": "DOUBLE", "boolean": "BOOLEAN",
		"timestamp with time zone": "TIMESTAMP", "text": "VARCHAR",
	}
	for in, want := range cases {
		if got := pgTypeToDuck(in); got != want {
			t.Errorf("pgTypeToDuck(%s)=%s want %s", in, got, want)
		}
	}
	if v := convertPGText("42", "BIGINT"); v != int64(42) {
		t.Errorf("bigint conversion: %#v", v)
	}
	if v := convertPGText("t", "BOOLEAN"); v != true {
		t.Errorf("bool conversion: %#v", v)
	}
}

func TestMappingPlanRenameTransformAndDrop(t *testing.T) {
	cols := []model.Column{
		{Name: "id", Type: "BIGINT"},
		{Name: "name", Type: "VARCHAR"},
		{Name: "phone", Type: "VARCHAR"},
		{Name: "amount", Type: "BIGINT"},
	}
	mappings := []model.SyncColumnMapping{
		{SourceColumn: "id", TargetColumn: "order_id", TargetType: "BIGINT", Enabled: true, Transform: "passthrough"},
		{SourceColumn: "name", TargetColumn: "customer_name", TargetType: "VARCHAR", Enabled: true, Transform: "passthrough"},
		{SourceColumn: "phone", TargetColumn: "phone_mask", TargetType: "VARCHAR", Enabled: true, Transform: "mask_phone"},
		{SourceColumn: "amount", TargetColumn: "amount", TargetType: "BIGINT", Enabled: false, Transform: "drop"},
	}
	plan, err := BuildMappingPlan(cols, []string{"id"}, mappings)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.TargetPKs) != 1 || plan.TargetPKs[0] != "order_id" {
		t.Fatalf("unexpected target pk: %#v", plan.TargetPKs)
	}
	if len(plan.Columns) != 3 {
		t.Fatalf("want 3 target cols, got %#v", plan.Columns)
	}
	row := plan.MapRow(map[string]any{"id": int64(7), "name": "alice", "phone": "13812345678", "amount": int64(99)})
	if row["order_id"] != int64(7) || row["customer_name"] != "alice" || row["phone_mask"] != "138****5678" {
		t.Fatalf("unexpected mapped row: %#v", row)
	}
	if _, ok := row["amount"]; ok {
		t.Fatalf("dropped column should not be emitted: %#v", row)
	}
	if _, ok := row["phone"]; ok {
		t.Fatalf("source name should not be emitted after rename: %#v", row)
	}
}

func TestMappingPlanRejectsDroppedPrimaryKey(t *testing.T) {
	cols := []model.Column{{Name: "id", Type: "BIGINT"}, {Name: "name", Type: "VARCHAR"}}
	mappings := []model.SyncColumnMapping{
		{SourceColumn: "id", TargetColumn: "id", TargetType: "BIGINT", Enabled: false, Transform: "passthrough"},
		{SourceColumn: "name", TargetColumn: "name", TargetType: "VARCHAR", Enabled: true, Transform: "passthrough"},
	}
	if _, err := BuildMappingPlan(cols, []string{"id"}, mappings); err == nil {
		t.Fatal("expected dropped primary key error")
	}
}

func TestMappingPlanEventsFoldOnTargetContract(t *testing.T) {
	cols := []model.Column{
		{Name: "id", Type: "BIGINT"},
		{Name: "email", Type: "VARCHAR"},
		{Name: "note", Type: "VARCHAR"},
	}
	mappings := []model.SyncColumnMapping{
		{SourceColumn: "id", TargetColumn: "user_id", TargetType: "BIGINT", Enabled: true, Transform: "passthrough"},
		{SourceColumn: "email", TargetColumn: "email_masked", TargetType: "VARCHAR", Enabled: true, Transform: "mask_email"},
		{SourceColumn: "note", TargetColumn: "note_hash", TargetType: "VARCHAR", Enabled: true, Transform: "sha256"},
	}
	plan, err := BuildMappingPlan(cols, []string{"id"}, mappings)
	if err != nil {
		t.Fatal(err)
	}
	events := []Event{
		{Op: OpInsert, PK: map[string]any{"id": int64(1)}, Row: map[string]any{"id": int64(1), "email": "alice@example.com", "note": "hello"}},
		{Op: OpUpdate, PK: map[string]any{"id": int64(1)}, Row: map[string]any{"id": int64(1), "email": "bob@example.com", "note": "world"}},
		{Op: OpDelete, PK: map[string]any{"id": int64(2)}},
	}
	mapped := make([]Event, 0, len(events))
	for _, ev := range events {
		mev, err := plan.MapEvent(ev)
		if err != nil {
			t.Fatal(err)
		}
		mapped = append(mapped, mev)
	}
	rows, live, del, err := FoldEvents(mapped, plan.Columns, plan.TargetPKs)
	if err != nil {
		t.Fatal(err)
	}
	if live != 1 || del != 1 || len(rows) != 2 {
		t.Fatalf("want live=1 del=1 rows=2, got %d/%d/%d", live, del, len(rows))
	}
	if rows[0]["user_id"] != int64(1) || rows[0]["email_masked"] != "b***@example.com" {
		t.Fatalf("unexpected folded row: %#v", rows[0])
	}
	if rows[0]["note_hash"] != "486ea46224d1bb4f" {
		t.Fatalf("unexpected sha256[:16]: %#v", rows[0]["note_hash"])
	}
	if rows[1]["user_id"] != int64(2) || rows[1][CDCDeletedColumn] != true {
		t.Fatalf("unexpected tombstone: %#v", rows[1])
	}
}
