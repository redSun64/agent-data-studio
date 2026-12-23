package cdc

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"time"

	_ "github.com/marcboeker/go-duckdb/v2"
)

func snapshotViewSQL(dir string, m *Manifest) []string {
	base := m.BasePaths(dir)
	deltas := m.DeltaPaths(dir)
	key := m.Key
	if key == "" {
		key = "id"
	}
	qk := qident(key)
	if len(deltas) == 0 {
		return []string{
			`CREATE VIEW ads_state AS SELECT * EXCLUDE (_seq, _deleted) FROM read_parquet(` + fileListLiteral(base) + `)`,
		}
	}
	return []string{
		`CREATE VIEW ads_delta_latest AS SELECT * EXCLUDE (_rn) FROM (
			SELECT *, ROW_NUMBER() OVER (PARTITION BY ` + qk + ` ORDER BY _seq DESC, _deleted DESC) AS _rn
			FROM read_parquet(` + fileListLiteral(deltas) + `, union_by_name = true)
		) WHERE _rn = 1`,
		`CREATE VIEW ads_state AS
			SELECT b.* EXCLUDE (_seq, _deleted) FROM read_parquet(` + fileListLiteral(base) + `) b
			LEFT JOIN (SELECT ` + qk + ` AS _ads_delta_key FROM ads_delta_latest) d
				ON b.` + qk + ` = d._ads_delta_key
			WHERE d._ads_delta_key IS NULL
			UNION ALL BY NAME
			SELECT * EXCLUDE (_seq, _deleted) FROM ads_delta_latest WHERE NOT _deleted`,
	}
}

func createSnapshotViews(ctx context.Context, db *sql.DB, dir string, m *Manifest) error {
	if m == nil || len(m.Partitions) == 0 {
		return fmt.Errorf("empty snapshot")
	}
	if len(m.BasePaths(dir)) == 0 {
		return fmt.Errorf("snapshot has no base files")
	}
	for _, stmt := range snapshotViewSQL(dir, m) {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

// QuerySnapshot executes SQL against an immutable published snapshot. Each call
// opens an isolated DuckDB instance so concurrent readers and the single writer
// never compete for the same database file. Base files plus incremental delta
// files are combined into the logical ads_state view (latest _seq per key).
func QuerySnapshot(ctx context.Context, dir string, m *Manifest, query string, args []any, maxRows int, threads ...int) ([]string, []map[string]any, error) {
	if m == nil || len(m.Partitions) == 0 {
		return nil, nil, fmt.Errorf("empty snapshot")
	}
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		return nil, nil, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if len(threads) > 0 && threads[0] > 0 {
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`SET threads = %d`, threads[0])); err != nil {
			return nil, nil, err
		}
	}
	if err := createSnapshotViews(ctx, db, dir, m); err != nil {
		return nil, nil, err
	}
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, nil, err
	}
	out := []map[string]any{}
	for rows.Next() {
		if maxRows > 0 && len(out) >= maxRows {
			break
		}
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, nil, err
		}
		row := make(map[string]any, len(cols))
		for i, name := range cols {
			row[name] = normalizeScanValue(vals[i])
		}
		out = append(out, row)
	}
	return cols, out, rows.Err()
}

// QueryBaselineAgg runs the representative SQL aggregation against a snapshot.
func QueryBaselineAgg(ctx context.Context, dir string, m *Manifest) (time.Duration, error) {
	start := time.Now()
	_, _, err := QuerySnapshot(ctx, dir, m, `SELECT region, SUM(amount) AS total FROM ads_state WHERE status = 'paid' GROUP BY region ORDER BY region`, nil, 100)
	return time.Since(start), err
}

// QueryMCPParam runs a parameterized lookup against a snapshot.
func QueryMCPParam(ctx context.Context, dir string, m *Manifest, region string) (time.Duration, error) {
	start := time.Now()
	_, rows, err := QuerySnapshot(ctx, dir, m, `SELECT SUM(amount) AS gmv, COUNT(*) AS cnt FROM ads_state WHERE region = ? AND status = 'paid'`, []any{region}, 10)
	if err == nil && len(rows) == 0 {
		err = fmt.Errorf("empty result")
	}
	return time.Since(start), err
}

// QueryBuildRewrite simulates an independent downstream rebuild reading the
// published snapshot and writing an output Parquet file.
func QueryBuildRewrite(ctx context.Context, dir string, m *Manifest, target string, threads ...int) (time.Duration, error) {
	start := time.Now()
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		return 0, err
	}
	defer db.Close()
	if len(threads) > 0 && threads[0] > 0 {
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`SET threads = %d`, threads[0])); err != nil {
			return 0, err
		}
	}
	if err := createSnapshotViews(ctx, db, dir, m); err != nil {
		return time.Since(start), err
	}
	q := `COPY (SELECT region, COUNT(*) AS orders_cnt, SUM(amount) AS gmv FROM ads_state WHERE status = 'paid' GROUP BY region) TO ` + qstr(target) + ` (FORMAT PARQUET, COMPRESSION ZSTD)`
	if _, err := db.ExecContext(ctx, q); err != nil {
		return time.Since(start), err
	}
	return time.Since(start), nil
}

// CreateSnapshotDatabase materializes a standalone DuckDB database containing
// views over an immutable published snapshot (used by the real dbt
// concurrency harness).
func CreateSnapshotDatabase(ctx context.Context, dataDir, dbPath string, m *Manifest) error {
	absDir, err := filepath.Abs(dataDir)
	if err != nil {
		return err
	}
	_ = os.Remove(dbPath)
	db, err := sql.Open("duckdb", dbPath)
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	return createSnapshotViews(ctx, db, absDir, m)
}
