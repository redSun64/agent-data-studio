package cdc

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
	_ "github.com/marcboeker/go-duckdb/v2"
)

// QuerySnapshot executes SQL against an immutable published snapshot. Each call
// opens an isolated DuckDB instance so concurrent readers and the single writer
// never compete for the same database file.
func QuerySnapshot(ctx context.Context, dir string, m *Manifest, query string, args []any, maxRows int) ([]string, []map[string]any, error) {
	if m == nil || len(m.Partitions) == 0 {
		return nil, nil, fmt.Errorf("empty snapshot")
	}
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		return nil, nil, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	paths := m.Paths(dir)
	quoted := make([]string, len(paths))
	for i, p := range paths {
		quoted[i] = qstr(p)
	}
	view := `CREATE VIEW ads_state AS SELECT * FROM read_parquet([` + strings.Join(quoted, ", ") + `])`
	if _, err := db.ExecContext(ctx, view); err != nil {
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
func QueryBuildRewrite(ctx context.Context, dir string, m *Manifest, target string) (time.Duration, error) {
	start := time.Now()
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		return 0, err
	}
	defer db.Close()
	paths := m.Paths(dir)
	quoted := make([]string, len(paths))
	for i, p := range paths {
		quoted[i] = qstr(p)
	}
	view := `CREATE VIEW ads_state AS SELECT * FROM read_parquet([` + strings.Join(quoted, ", ") + `])`
	if _, err := db.ExecContext(ctx, view); err != nil {
		return time.Since(start), err
	}
	q := `COPY (SELECT region, COUNT(*) AS orders_cnt, SUM(amount) AS gmv FROM ads_state WHERE status = 'paid' GROUP BY region) TO ` + qstr(target) + ` (FORMAT PARQUET, COMPRESSION ZSTD)`
	if _, err := db.ExecContext(ctx, q); err != nil {
		return time.Since(start), err
	}
	return time.Since(start), nil
}
