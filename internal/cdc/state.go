package cdc

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"io/fs"
	"math/big"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	duckdb "github.com/marcboeker/go-duckdb/v2"
)

var identRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func qident(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
func qstr(s string) string   { return `'` + strings.ReplaceAll(s, `'`, `''`) + `'` }

func ValidateSpec(spec TableSpec) error {
	if !identRE.MatchString(spec.Key) || !identRE.MatchString(spec.Partition) {
		return fmt.Errorf("invalid key/partition identifier")
	}
	if len(spec.Columns) == 0 {
		return fmt.Errorf("table spec requires columns")
	}
	seen := map[string]bool{spec.Key: true}
	hasPartition := false
	for _, c := range spec.Columns {
		if !identRE.MatchString(c.Name) || strings.HasPrefix(c.Name, "_") {
			return fmt.Errorf("invalid column identifier %q", c.Name)
		}
		if seen[strings.ToLower(c.Name)] {
			return fmt.Errorf("duplicate column %q", c.Name)
		}
		seen[strings.ToLower(c.Name)] = true
		if c.Name == spec.Partition {
			hasPartition = true
		}
		switch normalizeColType(c.Type) {
		case "BIGINT", "VARCHAR", "DOUBLE", "BOOLEAN", "TIMESTAMP":
		default:
			return fmt.Errorf("unsupported column type %q", c.Type)
		}
	}
	if !hasPartition {
		return fmt.Errorf("partition column %q must be included in columns", spec.Partition)
	}
	return nil
}

func normalizeColType(t string) string {
	switch strings.ToUpper(strings.TrimSpace(t)) {
	case "BIGINT", "INTEGER", "INT":
		return "BIGINT"
	case "DOUBLE", "FLOAT", "REAL":
		return "DOUBLE"
	case "BOOLEAN", "BOOL":
		return "BOOLEAN"
	case "TIMESTAMP", "DATETIME":
		return "TIMESTAMP"
	default:
		return "VARCHAR"
	}
}

func sqlType(t string) string { return normalizeColType(t) }

func coerceValue(colType string, v any) any {
	if v == nil {
		return nil
	}
	switch normalizeColType(colType) {
	case "BIGINT":
		switch x := v.(type) {
		case int:
			return int64(x)
		case int32:
			return int64(x)
		case int64:
			return x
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
	case "DOUBLE":
		switch x := v.(type) {
		case float64:
			return x
		case float32:
			return float64(x)
		case int:
			return float64(x)
		case int64:
			return float64(x)
		case json.Number:
			n, _ := x.Float64()
			return n
		case string:
			var n float64
			fmt.Sscan(x, &n)
			return n
		}
	case "BOOLEAN":
		switch x := v.(type) {
		case bool:
			return x
		case int64:
			return x != 0
		case float64:
			return x != 0
		case int:
			return x != 0
		}
	case "TIMESTAMP":
		switch x := v.(type) {
		case time.Time:
			return x
		case string:
			for _, layout := range []string{time.RFC3339Nano, "2006-01-02 15:04:05.999999999", "2006-01-02 15:04:05", "2006-01-02"} {
				if t, err := time.Parse(layout, x); err == nil {
					return t
				}
			}
		}
	default:
		switch x := v.(type) {
		case string:
			return x
		case []byte:
			return string(x)
		default:
			b, _ := json.Marshal(x)
			return strings.Trim(string(b), `"`)
		}
	}
	return v
}

type StateDB struct {
	db   *sql.DB
	conn *sql.Conn
	spec TableSpec

	// Low-overhead cumulative timings used by the benchmark report.
	stageNs       atomic.Int64
	affectedNs    atomic.Int64
	mergeNs       atomic.Int64
	commitNs      atomic.Int64
	applyBatches  atomic.Int64
	exportCopyNs  atomic.Int64
	exportWalkNs  atomic.Int64
	exportCountNs atomic.Int64
	exportCalls   atomic.Int64
}

type TimingSnapshot struct {
	ApplyBatches     int64   `json:"applyBatches"`
	StageAvgMs       float64 `json:"stageAvgMs"`
	AffectedAvgMs    float64 `json:"affectedAvgMs"`
	MergeAvgMs       float64 `json:"mergeAvgMs"`
	CommitAvgMs      float64 `json:"commitAvgMs"`
	ExportCalls      int64   `json:"exportCalls"`
	ExportCopyAvgMs  float64 `json:"exportCopyAvgMs"`
	ExportWalkAvgMs  float64 `json:"exportWalkAvgMs"`
	ExportCountAvgMs float64 `json:"exportCountAvgMs"`
}

func msAvg(total, count int64) float64 {
	if count == 0 {
		return 0
	}
	return roundMs(float64(total) / float64(count) / 1e6)
}

func roundMs(v float64) float64 { return float64(int64(v*1000+0.5)) / 1000 }

func (s *StateDB) Timing() TimingSnapshot {
	n := s.applyBatches.Load()
	en := s.exportCalls.Load()
	return TimingSnapshot{
		ApplyBatches: n, StageAvgMs: msAvg(s.stageNs.Load(), n), AffectedAvgMs: msAvg(s.affectedNs.Load(), n),
		MergeAvgMs: msAvg(s.mergeNs.Load(), n), CommitAvgMs: msAvg(s.commitNs.Load(), n),
		ExportCalls: en, ExportCopyAvgMs: msAvg(s.exportCopyNs.Load(), en),
		ExportWalkAvgMs: msAvg(s.exportWalkNs.Load(), en), ExportCountAvgMs: msAvg(s.exportCountNs.Load(), en),
	}
}

func OpenStateDB(ctx context.Context, path string, spec TableSpec, threads int) (*StateDB, error) {
	if err := ValidateSpec(spec); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	db, err := sql.Open("duckdb", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(2)
	conn, err := db.Conn(ctx)
	if err != nil {
		db.Close()
		return nil, err
	}
	s := &StateDB{db: db, conn: conn, spec: spec}
	if threads > 0 {
		if _, err := s.conn.ExecContext(ctx, fmt.Sprintf(`SET threads = %d`, threads)); err != nil {
			s.Close()
			return nil, fmt.Errorf("set state threads: %w", err)
		}
	}
	if err := s.ensureSchema(ctx); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

func (s *StateDB) Close() error {
	if s.conn != nil {
		_ = s.conn.Close()
	}
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

func (s *StateDB) columnNames() []string {
	out := make([]string, len(s.spec.Columns))
	for i, c := range s.spec.Columns {
		out[i] = c.Name
	}
	return out
}

func (s *StateDB) ensureSchema(ctx context.Context) error {
	key, part := qident(s.spec.Key), qident(s.spec.Partition)
	var stateCols, stageCols []string
	stateCols = append(stateCols, key+" BIGINT", part+" "+sqlTypeType(s.spec.Partition, s.spec.Columns))
	stageCols = append(stageCols, "_pk BIGINT", "_seq BIGINT", "_deleted BOOLEAN")
	for _, c := range s.spec.Columns {
		if c.Name == s.spec.Partition {
			stageCols = append(stageCols, qident(c.Name)+" "+sqlType(c.Type), qident("_set_"+c.Name)+" BOOLEAN")
			continue
		}
		stateCols = append(stateCols, qident(c.Name)+" "+sqlType(c.Type))
		stageCols = append(stageCols, qident(c.Name)+" "+sqlType(c.Type), qident("_set_"+c.Name)+" BOOLEAN")
	}
	stateCols = append(stateCols, "_deleted BOOLEAN NOT NULL DEFAULT FALSE", "_last_seq BIGINT NOT NULL DEFAULT 0", "_updated_at BIGINT NOT NULL DEFAULT 0")
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS ads_state (` + strings.Join(stateCols, ", ") + `)`,
		`CREATE TABLE IF NOT EXISTS ads_stage (` + strings.Join(stageCols, ", ") + `)`,
		`CREATE TABLE IF NOT EXISTS ads_cdc_batches (
			batch_key VARCHAR PRIMARY KEY,
			stream VARCHAR,
			start_seq BIGINT,
			end_seq BIGINT,
			affected_partitions VARCHAR,
			applied_at BIGINT
		)`,
		`CREATE TABLE IF NOT EXISTS ads_cdc_positions (
			stream VARCHAR PRIMARY KEY,
			applied_seq BIGINT,
			published_seq BIGINT
		)`,
		`CREATE TABLE IF NOT EXISTS ads_dirty (
			pk BIGINT PRIMARY KEY,
			seq BIGINT
		)`,
	}
	for _, stmt := range stmts {
		if _, err := s.conn.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("init state schema: %w", err)
		}
	}
	// Keep frequent small CDC commits from triggering full-database checkpoints;
	// WAL frames remain durable and are replayed on crash recovery.
	if _, err := s.conn.ExecContext(ctx, `SET checkpoint_threshold = '1GB'`); err != nil {
		return fmt.Errorf("set checkpoint_threshold: %w", err)
	}
	return nil
}

func sqlTypeType(partition string, cols []ColumnSpec) string {
	for _, c := range cols {
		if c.Name == partition {
			return sqlType(c.Type)
		}
	}
	return "VARCHAR"
}

func (s *StateDB) columnSpec(name string) (ColumnSpec, bool) {
	for _, c := range s.spec.Columns {
		if c.Name == name {
			return c, true
		}
	}
	return ColumnSpec{}, false
}

type stageRow struct {
	PK      int64
	Seq     int64
	Deleted bool
	Set     map[string]bool
	Values  map[string]any
}

// foldEvents converts a batch of source-ordered events into effective key
// changes, handling partial updates, explicit NULL, deletes/tombstones and
// primary-key moves (old key delete + new key write).
func foldEvents(spec TableSpec, events []Event) []stageRow {
	byPK := map[int64]*stageRow{}
	order := []int64{}
	get := func(pk int64) *stageRow {
		r, ok := byPK[pk]
		if !ok {
			r = &stageRow{PK: pk, Set: map[string]bool{}, Values: map[string]any{}}
			byPK[pk] = r
			order = append(order, pk)
		}
		return r
	}
	applyDelete := func(pk int64, seq int64) {
		r := get(pk)
		if seq >= r.Seq || r.Seq == 0 {
			r.Seq = seq
		}
		r.Deleted = true
	}
	applyUpsert := func(pk int64, seq int64, ev Event, full bool) {
		r := get(pk)
		if seq > r.Seq {
			r.Seq = seq
		}
		r.Deleted = false
		if full {
			for _, c := range spec.Columns {
				r.Set[c.Name] = true
				r.Values[c.Name] = nil
			}
		}
		for _, c := range spec.Columns {
			if v, ok := ev.Set[c.Name]; ok {
				r.Set[c.Name] = true
				r.Values[c.Name] = coerceValue(c.Type, v)
			}
		}
		for _, name := range ev.Null {
			if c, ok := findCol(spec, name); ok {
				r.Set[c.Name] = true
				r.Values[c.Name] = nil
			}
		}
	}
	sorted := append([]Event(nil), events...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].Seq < sorted[j].Seq })
	for _, ev := range sorted {
		switch ev.Op {
		case OpInsert:
			applyUpsert(ev.PK, ev.Seq, ev, true)
		case OpUpdate:
			applyUpsert(ev.PK, ev.Seq, ev, false)
		case OpDelete:
			applyDelete(ev.PK, ev.Seq)
		case OpMove:
			if ev.OldPK != nil && *ev.OldPK != ev.PK {
				applyDelete(*ev.OldPK, ev.Seq)
			}
			applyUpsert(ev.PK, ev.Seq, ev, false)
		default:
			applyUpsert(ev.PK, ev.Seq, ev, false)
		}
	}
	out := make([]stageRow, 0, len(order))
	for _, pk := range order {
		r := byPK[pk]
		out = append(out, *r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PK < out[j].PK })
	return out
}

func findCol(spec TableSpec, name string) (ColumnSpec, bool) {
	for _, c := range spec.Columns {
		if c.Name == name {
			return c, true
		}
	}
	return ColumnSpec{}, false
}

func (s *StateDB) appendStage(ctx context.Context, rows []stageRow) error {
	if _, err := s.conn.ExecContext(ctx, `DELETE FROM ads_stage`); err != nil {
		return err
	}
	if len(rows) == 0 {
		return nil
	}
	return s.conn.Raw(func(dc any) error {
		app, err := duckdb.NewAppenderFromConn(dc.(driver.Conn), "main", "ads_stage")
		if err != nil {
			return err
		}
		defer app.Close()
		args := make([]driver.Value, 0, 3+len(s.spec.Columns)*2)
		for i, r := range rows {
			args = args[:0]
			args = append(args, r.PK, r.Seq, r.Deleted)
			for _, c := range s.spec.Columns {
				args = append(args, r.Values[c.Name], r.Set[c.Name])
			}
			if err := app.AppendRow(args...); err != nil {
				return fmt.Errorf("append stage row %d: %w", i, err)
			}
		}
		if err := app.Flush(); err != nil {
			return err
		}
		return nil
	})
}

func (s *StateDB) BatchApplied(ctx context.Context, batchKey string) (bool, error) {
	var n int
	err := s.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM ads_cdc_batches WHERE batch_key = `+qstr(batchKey)).Scan(&n)
	return n > 0, err
}

func (s *StateDB) AppliedSeq(ctx context.Context, stream string) (int64, error) {
	var seq int64
	err := s.conn.QueryRowContext(ctx, `SELECT COALESCE(MAX(applied_seq), 0) FROM ads_cdc_positions WHERE stream = `+qstr(stream)).Scan(&seq)
	return seq, err
}

// ApplyBatch stages events with Appender and commits the MERGE, batch key,
// affected partitions and applied position in one DuckDB transaction.
func (s *StateDB) ApplyBatch(ctx context.Context, b *Batch) (affected []string, already bool, err error) {
	already, err = s.BatchApplied(ctx, b.BatchKey)
	if err != nil {
		return nil, false, err
	}
	if already {
		return nil, true, nil
	}
	stage := foldEvents(s.spec, b.Events)
	tStage := time.Now()
	if err := s.appendStage(ctx, stage); err != nil {
		return nil, false, err
	}
	s.stageNs.Add(time.Since(tStage).Nanoseconds())
	tAffected := time.Now()
	part := s.spec.Partition
	// Collect old partition values for touched keys plus new values from stage.
	oldRows, err := s.conn.QueryContext(ctx, `SELECT DISTINCT t.`+qident(part)+` AS region FROM ads_state t JOIN ads_stage s ON t.`+qident(s.spec.Key)+` = s._pk WHERE t.`+qident(part)+` IS NOT NULL`)
	if err != nil {
		return nil, false, err
	}
	affectedSet := map[string]bool{}
	for oldRows.Next() {
		var r string
		if err := oldRows.Scan(&r); err != nil {
			oldRows.Close()
			return nil, false, err
		}
		affectedSet[r] = true
	}
	oldRows.Close()
	newRows, err := s.conn.QueryContext(ctx, `SELECT DISTINCT `+qident(part)+` AS region FROM ads_stage WHERE NOT _deleted AND `+qident("_set_"+part)+` AND `+qident(part)+` IS NOT NULL`)
	if err != nil {
		return nil, false, err
	}
	for newRows.Next() {
		var r string
		if err := newRows.Scan(&r); err != nil {
			newRows.Close()
			return nil, false, err
		}
		affectedSet[r] = true
	}
	newRows.Close()
	affected = make([]string, 0, len(affectedSet))
	for r := range affectedSet {
		affected = append(affected, r)
	}
	sort.Strings(affected)
	s.affectedNs.Add(time.Since(tAffected).Nanoseconds())

	// MERGE INTO set-based upsert. Stale events (seq <= target._last_seq) do
	// not match and therefore cannot resurrect tombstones or overwrite newer state.
	var setClauses []string
	for _, c := range s.spec.Columns {
		setClauses = append(setClauses, fmt.Sprintf("%s = CASE WHEN s.%s THEN s.%s ELSE t.%s END", qident(c.Name), qident("_set_"+c.Name), qident(c.Name), qident(c.Name)))
	}
	setClauses = append(setClauses, "_deleted = s._deleted", "_last_seq = s._seq", "_updated_at = s._seq")
	var insertCols, insertVals []string
	insertCols = append(insertCols, qident(s.spec.Key))
	insertVals = append(insertVals, "s._pk")
	for _, c := range s.spec.Columns {
		insertCols = append(insertCols, qident(c.Name))
		insertVals = append(insertVals, fmt.Sprintf("CASE WHEN s.%s THEN s.%s ELSE NULL END", qident("_set_"+c.Name), qident(c.Name)))
	}
	insertCols = append(insertCols, "_deleted", "_last_seq", "_updated_at")
	insertVals = append(insertVals, "s._deleted", "s._seq", "s._seq")
	mergeSQL := `MERGE INTO ads_state AS t USING ads_stage AS s ON t.` + qident(s.spec.Key) + ` = s._pk
		WHEN MATCHED AND s._seq > t._last_seq THEN UPDATE SET ` + strings.Join(setClauses, ", ") + `
		WHEN NOT MATCHED THEN INSERT (` + strings.Join(insertCols, ", ") + `) VALUES (` + strings.Join(insertVals, ", ") + `)`

	affectedJSON, _ := json.Marshal(affected)
	now := time.Now().UnixNano()
	if _, err := s.conn.ExecContext(ctx, `BEGIN TRANSACTION`); err != nil {
		return nil, false, err
	}
	rollback := func(e error) ([]string, bool, error) {
		_, _ = s.conn.ExecContext(context.Background(), `ROLLBACK`)
		return nil, false, e
	}
	tMerge := time.Now()
	if _, err := s.conn.ExecContext(ctx, mergeSQL); err != nil {
		return rollback(fmt.Errorf("merge: %w", err))
	}
	s.mergeNs.Add(time.Since(tMerge).Nanoseconds())
	tCommit := time.Now()
	// Track last changed sequence per key so delta publication can export only
	// rows changed since the last published applied position (crash-safe: this
	// shares the same DuckDB transaction as the state merge and batch key).
	dirtySQL := `MERGE INTO ads_dirty AS d USING (SELECT _pk, MAX(_seq) AS seq FROM ads_stage GROUP BY _pk) AS s ON d.pk = s._pk
		WHEN MATCHED AND s.seq > d.seq THEN UPDATE SET seq = s.seq
		WHEN NOT MATCHED THEN INSERT (pk, seq) VALUES (s._pk, s.seq)`
	if _, err := s.conn.ExecContext(ctx, dirtySQL); err != nil {
		return rollback(fmt.Errorf("update dirty keys: %w", err))
	}
	if _, err := s.conn.ExecContext(ctx, `INSERT INTO ads_cdc_batches(batch_key, stream, start_seq, end_seq, affected_partitions, applied_at) VALUES (?, ?, ?, ?, ?, ?)`,
		b.BatchKey, b.Stream, b.StartSeq, b.EndSeq, string(affectedJSON), now); err != nil {
		return rollback(fmt.Errorf("insert batch: %w", err))
	}
	res, err := s.conn.ExecContext(ctx, `UPDATE ads_cdc_positions SET applied_seq = GREATEST(applied_seq, ?) WHERE stream = ?`, b.EndSeq, s.specStream(b))
	if err != nil {
		return rollback(fmt.Errorf("update position: %w", err))
	}
	if n, _ := res.RowsAffected(); n == 0 {
		if _, err := s.conn.ExecContext(ctx, `INSERT INTO ads_cdc_positions(stream, applied_seq, published_seq) VALUES (?, ?, 0)`, streamOf(b), b.EndSeq); err != nil {
			return rollback(fmt.Errorf("insert position: %w", err))
		}
	}
	if _, err := s.conn.ExecContext(ctx, `COMMIT`); err != nil {
		return rollback(fmt.Errorf("commit: %w", err))
	}
	s.commitNs.Add(time.Since(tCommit).Nanoseconds())
	s.applyBatches.Add(1)
	return affected, false, nil
}

func streamOf(b *Batch) string                { return b.Stream }
func (s *StateDB) specStream(b *Batch) string { return b.Stream }

func (s *StateDB) PendingAffected(ctx context.Context, publishedAppliedSeq int64) ([]string, error) {
	rows, err := s.conn.QueryContext(ctx, `SELECT affected_partitions FROM ads_cdc_batches WHERE end_seq > ? ORDER BY start_seq ASC`, publishedAppliedSeq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	set := map[string]bool{}
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var parts []string
		_ = json.Unmarshal([]byte(raw), &parts)
		for _, p := range parts {
			set[p] = true
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(set))
	for p := range set {
		out = append(out, p)
	}
	sort.Strings(out)
	return out, nil
}

func (s *StateDB) DistinctPartitions(ctx context.Context, includeDeleted bool) ([]string, error) {
	where := "WHERE NOT _deleted"
	if includeDeleted {
		where = ""
	}
	rows, err := s.conn.QueryContext(ctx, `SELECT DISTINCT `+qident(s.spec.Partition)+` FROM ads_state `+where+` AND `+qident(s.spec.Partition)+` IS NOT NULL`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var r string
		if err := rows.Scan(&r); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *StateDB) SetPublishedSeq(ctx context.Context, stream string, seq int64) error {
	_, err := s.conn.ExecContext(ctx, `UPDATE ads_cdc_positions SET published_seq = GREATEST(published_seq, ?) WHERE stream = ?`, seq, stream)
	return err
}

func (s *StateDB) Reset(ctx context.Context) error {
	stmts := []string{
		`DELETE FROM ads_state`,
		`DELETE FROM ads_stage`,
		`DELETE FROM ads_cdc_batches`,
		`DELETE FROM ads_cdc_positions`,
		`DELETE FROM ads_dirty`,
	}
	for _, q := range stmts {
		if _, err := s.conn.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

// BulkLoad appends rows directly to ads_state using Appender. Used for the
// initial consistent snapshot before incremental CDC starts.
func (s *StateDB) BulkLoad(ctx context.Context, n int64, rowFn func(i int64) Row) error {
	return s.conn.Raw(func(dc any) error {
		app, err := duckdb.NewAppenderFromConn(dc.(driver.Conn), "main", "ads_state")
		if err != nil {
			return err
		}
		defer app.Close()
		args := make([]driver.Value, 0, 1+len(s.spec.Columns)+3)
		for i := int64(1); i <= n; i++ {
			row := rowFn(i)
			args = args[:0]
			args = append(args, i)
			for _, c := range s.spec.Columns {
				args = append(args, coerceValue(c.Type, row[c.Name]))
			}
			args = append(args, false, int64(0), int64(0))
			if err := app.AppendRow(args...); err != nil {
				return fmt.Errorf("append initial row %d: %w", i, err)
			}
			if i%100000 == 0 {
				if err := app.Flush(); err != nil {
					return err
				}
			}
		}
		if err := app.Flush(); err != nil {
			return err
		}
		return nil
	})
}

// ExportPartition writes live rows for one partition from the current state
// table into a Parquet file and returns row count and size.
func (s *StateDB) ExportPartition(ctx context.Context, pubTable, region, targetPath string) (int64, int64, error) {
	tmp := targetPath + ".tmp"
	_ = os.Remove(tmp)
	cols := make([]string, 0, 1+len(s.spec.Columns))
	cols = append(cols, qident(s.spec.Key))
	for _, c := range s.spec.Columns {
		cols = append(cols, qident(c.Name))
	}
	where := ""
	if pubTable == "" {
		where = " WHERE NOT _deleted"
		if region != "" {
			where += " AND " + qident(s.spec.Partition) + " = " + qstr(region)
		}
	} else {
		if region != "" {
			where = " WHERE " + qident(s.spec.Partition) + " = " + qstr(region)
		}
	}
	from := "ads_state"
	if pubTable != "" {
		from = "temp.ads_pub"
	}
	copySQL := `COPY (SELECT ` + strings.Join(cols, ", ") + ` FROM ` + from + where + `) TO ` + qstr(tmp) + ` (FORMAT PARQUET, COMPRESSION ZSTD)`
	if _, err := s.conn.ExecContext(ctx, copySQL); err != nil {
		_ = os.Remove(tmp)
		return 0, 0, err
	}
	var rows int64
	if err := s.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+from+where).Scan(&rows); err != nil {
		_ = os.Remove(tmp)
		return 0, 0, err
	}
	if err := os.Rename(tmp, targetPath); err != nil {
		_ = os.Remove(tmp)
		return 0, 0, err
	}
	st, err := os.Stat(targetPath)
	if err != nil {
		return rows, 0, err
	}
	return rows, st.Size(), nil
}

type ExportedPartition struct {
	Region    string
	Files     []string // relative to export target dir
	Rows      int64
	SizeBytes int64
}

// ExportPartitioned writes every affected live partition with a single
// partitioned COPY (streaming, parallel) instead of rescanning the full state
// table once per partition.
func (s *StateDB) ExportPartitioned(ctx context.Context, targetDir string, affected []string, allRegions bool) (map[string]ExportedPartition, error) {
	_ = os.RemoveAll(targetDir)
	cols := make([]string, 0, 3+len(s.spec.Columns))
	cols = append(cols, qident(s.spec.Key))
	for _, c := range s.spec.Columns {
		cols = append(cols, qident(c.Name))
	}
	cols = append(cols, qident("_deleted"), qident("_last_seq")+" AS "+qident("_seq"))
	where := " WHERE NOT _deleted"
	if !allRegions {
		if len(affected) == 0 {
			return map[string]ExportedPartition{}, nil
		}
		var in strings.Builder
		for i, r := range affected {
			if i > 0 {
				in.WriteString(",")
			}
			in.WriteString(qstr(r))
		}
		where += " AND " + qident(s.spec.Partition) + " IN (" + in.String() + ")"
	}
	copySQL := `COPY (SELECT ` + strings.Join(cols, ", ") + ` FROM ads_state` + where + `) TO ` + qstr(targetDir) + ` (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (` + qident(s.spec.Partition) + `))`
	tCopy := time.Now()
	if _, err := s.conn.ExecContext(ctx, copySQL); err != nil {
		return nil, fmt.Errorf("partitioned copy: %w", err)
	}
	s.exportCopyNs.Add(time.Since(tCopy).Nanoseconds())
	tWalk := time.Now()
	defer func() {
		s.exportWalkNs.Add(time.Since(tWalk).Nanoseconds())
		s.exportCalls.Add(1)
	}()
	out := map[string]ExportedPartition{}
	prefix := s.spec.Partition + "="
	err := filepath.WalkDir(targetDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if !strings.HasSuffix(path, ".parquet") {
			return nil
		}
		rel, _ := filepath.Rel(targetDir, path)
		rel = filepath.ToSlash(rel)
		folder := filepath.Base(filepath.Dir(rel))
		region := strings.TrimPrefix(folder, prefix)
		if decoded, err := url.PathUnescape(region); err == nil {
			region = decoded
		}
		st, err := d.Info()
		if err != nil {
			return err
		}
		ep := out[region]
		ep.Region = region
		ep.Files = append(ep.Files, rel)
		ep.SizeBytes += st.Size()
		out[region] = ep
		return nil
	})
	if err != nil {
		return nil, err
	}
	// Row counts from exported Parquet metadata instead of rescanning the 10M-row state table.
	tCount := time.Now()
	for _, region := range affected {
		ep := out[region]
		ep.Region = region
		if len(ep.Files) == 0 {
			hiveDir := "region=__HIVE_DEFAULT_PARTITION__"
			if region != "" {
				hiveDir = "region=" + region
			}
			if err := os.MkdirAll(filepath.Join(targetDir, hiveDir), 0o755); err != nil {
				return nil, err
			}
			rel := hiveDir + "/empty-" + partitionFileName(region)
			abs := filepath.Join(targetDir, filepath.FromSlash(rel))
			emptySQL := `COPY (SELECT ` + strings.Join(cols, ", ") + ` FROM ads_state WHERE FALSE) TO ` + qstr(abs) + ` (FORMAT PARQUET, COMPRESSION ZSTD)`
			if _, err := s.conn.ExecContext(ctx, emptySQL); err != nil {
				return nil, err
			}
			st, err := os.Stat(abs)
			if err != nil {
				return nil, err
			}
			ep.Files = []string{rel}
			ep.SizeBytes = st.Size()
		}
		absPaths := make([]string, len(ep.Files))
		for i, rel := range ep.Files {
			absPaths[i] = filepath.Join(targetDir, rel)
		}
		var cnt int64
		if err := s.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM read_parquet(`+fileListLiteral(absPaths)+`)`).Scan(&cnt); err != nil {
			return nil, fmt.Errorf("count exported parquet: %w", err)
		}
		ep.Rows = cnt
		out[region] = ep
	}
	s.exportCountNs.Add(time.Since(tCount).Nanoseconds())
	return out, nil
}

// ExportDeltaPartitioned writes only keys changed after the last published
// applied position. Rows include tombstones and _seq, and are partitioned by
// the current region; readers combine base + deltas by latest _seq per key.
func (s *StateDB) ExportDeltaPartitioned(ctx context.Context, targetDir string, dirtyAfterSeq int64) (map[string]ExportedPartition, error) {
	_ = os.RemoveAll(targetDir)
	cols := make([]string, 0, 3+len(s.spec.Columns))
	for _, c := range s.spec.Columns {
		cols = append(cols, "s."+qident(c.Name))
	}
	selectCols := make([]string, 0, 2+len(cols))
	selectCols = append(selectCols, "s."+qident(s.spec.Key))
	selectCols = append(selectCols, cols...)
	selectCols = append(selectCols, "s."+qident("_deleted"), "s."+qident("_last_seq")+" AS "+qident("_seq"))
	copySQL := `COPY (SELECT ` + strings.Join(selectCols, ", ") + ` FROM ads_state s JOIN ads_dirty d ON s.` + qident(s.spec.Key) + ` = d.pk WHERE d.seq > ` + fmt.Sprint(dirtyAfterSeq) + `) TO ` + qstr(targetDir) + ` (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (` + qident(s.spec.Partition) + `))`
	tCopy := time.Now()
	if _, err := s.conn.ExecContext(ctx, copySQL); err != nil {
		return nil, fmt.Errorf("delta partitioned copy: %w", err)
	}
	s.exportCopyNs.Add(time.Since(tCopy).Nanoseconds())
	tWalk := time.Now()
	defer func() {
		s.exportWalkNs.Add(time.Since(tWalk).Nanoseconds())
		s.exportCalls.Add(1)
	}()
	out := map[string]ExportedPartition{}
	if _, err := os.Stat(targetDir); err != nil {
		if os.IsNotExist(err) {
			return out, nil
		}
		return nil, err
	}
	prefix := s.spec.Partition + "="
	err := filepath.WalkDir(targetDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if !strings.HasSuffix(path, ".parquet") {
			return nil
		}
		rel, _ := filepath.Rel(targetDir, path)
		rel = filepath.ToSlash(rel)
		folder := filepath.Base(filepath.Dir(rel))
		region := strings.TrimPrefix(folder, prefix)
		if decoded, err := url.PathUnescape(region); err == nil {
			region = decoded
		}
		if region == "__HIVE_DEFAULT_PARTITION__" {
			region = ""
		}
		st, err := d.Info()
		if err != nil {
			return err
		}
		ep := out[region]
		ep.Region = region
		ep.Files = append(ep.Files, rel)
		ep.SizeBytes += st.Size()
		out[region] = ep
		return nil
	})
	if err != nil {
		return nil, err
	}
	tCount := time.Now()
	for region, ep := range out {
		absPaths := make([]string, len(ep.Files))
		for i, rel := range ep.Files {
			absPaths[i] = filepath.Join(targetDir, rel)
		}
		var cnt int64
		if err := s.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM read_parquet(`+fileListLiteral(absPaths)+`)`).Scan(&cnt); err != nil {
			return nil, fmt.Errorf("count delta parquet: %w", err)
		}
		ep.Rows = cnt
		out[region] = ep
	}
	s.exportCountNs.Add(time.Since(tCount).Nanoseconds())
	return out, nil
}

func fileListLiteral(paths []string) string {
	// read_parquet accepts a SQL list literal; quoting each path avoids any
	// ambiguity with file names containing commas or brackets.
	quoted := make([]string, len(paths))
	for i, p := range paths {
		quoted[i] = qstr(filepath.ToSlash(p))
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}

// CreatePublishTable materializes only affected partitions once, then each
// partition is copied from that small table instead of rescanning ads_state
// once per partition.
func (s *StateDB) CreatePublishTable(ctx context.Context, affected []string) error {
	if _, err := s.conn.ExecContext(ctx, `DROP TABLE IF EXISTS temp.ads_pub`); err != nil {
		return err
	}
	if len(affected) == 0 {
		return nil
	}
	var in strings.Builder
	for i, r := range affected {
		if i > 0 {
			in.WriteString(",")
		}
		in.WriteString(qstr(r))
	}
	cols := make([]string, 0, 1+len(s.spec.Columns))
	cols = append(cols, qident(s.spec.Key))
	for _, c := range s.spec.Columns {
		cols = append(cols, qident(c.Name))
	}
	// Cluster the publish staging table by partition so per-partition COPY and
	// COUNT queries prune row groups instead of rescanning all rows P times.
	q := `CREATE TEMP TABLE ads_pub AS SELECT ` + strings.Join(cols, ", ") + ` FROM ads_state WHERE NOT _deleted AND ` + qident(s.spec.Partition) + ` IN (` + in.String() + `) ORDER BY ` + qident(s.spec.Partition)
	_, err := s.conn.ExecContext(ctx, q)
	return err
}

func (s *StateDB) DropPublishTable(ctx context.Context) {
	_, _ = s.conn.ExecContext(ctx, `DROP TABLE IF EXISTS temp.ads_pub`)
}

// VerifyState streams the state table and calls fn for every row (including
// tombstones). Used by reconciliation against the independent reference.
func (s *StateDB) ScanState(ctx context.Context, fn func(id int64, deleted bool, lastSeq int64, values map[string]any) error) error {
	cols := []string{qident(s.spec.Key)}
	for _, c := range s.spec.Columns {
		cols = append(cols, qident(c.Name))
	}
	cols = append(cols, "_deleted", "_last_seq")
	// Reconciliation runs after writers drain. Keep row IDs stable for the scan,
	// and bound the result materialized by the native DuckDB client.
	tx, err := s.conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var last int64
	if err = tx.QueryRowContext(ctx, "SELECT coalesce(max(rowid),-1) FROM ads_state").Scan(&last); err != nil {
		return err
	}
	const page int64 = 131072
	query := "SELECT " + strings.Join(cols, ", ") + " FROM ads_state WHERE rowid >= ? AND rowid < ?"
	for start := int64(0); start <= last; start += page {
		if err := s.scanPage(ctx, tx, query, start, start+page, fn); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *StateDB) scanPage(ctx context.Context, tx *sql.Tx, query string, lo, hi int64, fn func(int64, bool, int64, map[string]any) error) error {
	rows, err := tx.QueryContext(ctx, query, lo, hi)
	if err != nil {
		return err
	}
	defer rows.Close()
	var id, seq int64
	var deleted bool
	vals := make([]any, len(s.spec.Columns))
	dest := make([]any, 0, len(s.spec.Columns)+3)
	dest = append(dest, &id)
	for i := range vals {
		dest = append(dest, &vals[i])
	}
	dest = append(dest, &deleted, &seq)
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return err
		}
		values := map[string]any{}
		for i, c := range s.spec.Columns {
			values[c.Name] = normalizeScanValue(vals[i])
		}
		if err := fn(id, deleted, seq, values); err != nil {
			return err
		}
	}
	return rows.Err()
}

func normalizeScanValue(v any) any {
	switch x := v.(type) {
	case *big.Int:
		if x == nil {
			return nil
		}
		if x.IsInt64() {
			return x.Int64()
		}
		return x.String()
	case big.Int:
		if x.IsInt64() {
			return x.Int64()
		}
		return x.String()
	case []byte:
		return string(x)
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	case int8:
		return int64(x)
	case int16:
		return int64(x)
	case int32:
		return int64(x)
	case uint8:
		return int64(x)
	case uint16:
		return int64(x)
	case uint32:
		return int64(x)
	}
	return v
}

type LiveAggregate struct {
	Count     int64 `json:"count"`
	SumAmount int64 `json:"sumAmount"`
	SumKey    int64 `json:"sumKey"`
}

func toInt64Any(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	case string:
		var n int64
		fmt.Sscan(x, &n)
		return n
	}
	return 0
}

// LiveAggregate returns count plus integer sums used to verify that published
// snapshots match the DuckDB state table.
func (s *StateDB) LiveAggregate(ctx context.Context) (LiveAggregate, error) {
	hasAmount := false
	for _, c := range s.spec.Columns {
		if c.Name == "amount" {
			hasAmount = true
		}
	}
	amtExpr := "0"
	if hasAmount {
		amtExpr = "COALESCE(SUM(CAST(" + qident("amount") + " AS HUGEINT)), 0)"
	}
	q := `SELECT COUNT(*), ` + amtExpr + `, COALESCE(SUM(CAST(` + qident(s.spec.Key) + ` AS HUGEINT)), 0) FROM ads_state WHERE NOT _deleted`
	var cnt int64
	var sumAmt, sumKey any
	if err := s.conn.QueryRowContext(ctx, q).Scan(&cnt, &sumAmt, &sumKey); err != nil {
		return LiveAggregate{}, err
	}
	return LiveAggregate{Count: cnt, SumAmount: toInt64Any(normalizeScanValue(sumAmt)), SumKey: toInt64Any(normalizeScanValue(sumKey))}, nil
}

func (s *StateDB) StateRowCount(ctx context.Context, liveOnly bool) (int64, error) {
	where := ""
	if liveOnly {
		where = " WHERE NOT _deleted"
	}
	var n int64
	err := s.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM ads_state`+where).Scan(&n)
	return n, err
}
