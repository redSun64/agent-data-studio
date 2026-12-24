package engine

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/model"
)

func parquetReadExpr(files []string) string {
	if len(files) == 1 {
		return "read_parquet(" + quoteString(files[0]) + ")"
	}
	quoted := make([]string, len(files))
	for i, f := range files {
		quoted[i] = quoteString(f)
	}
	return "read_parquet([" + strings.Join(quoted, ",") + "], union_by_name=true)"
}

// ConsolidateParquet writes a single immutable local Parquet snapshot from one
// or more staging files.
func (e *Engine) ConsolidateParquet(ctx context.Context, files []string, targetPath string) (int64, error) {
	if len(files) == 0 {
		return 0, fmt.Errorf("没有可合并的 Parquet 文件")
	}
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil {
		return 0, err
	}
	tmp := targetPath + ".tmp"
	_ = os.Remove(tmp)
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		return 0, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	sqlText := `COPY (SELECT * FROM ` + parquetReadExpr(files) + `) TO ` + quoteString(tmp) + ` (FORMAT PARQUET, COMPRESSION ZSTD)`
	if _, err := db.ExecContext(ctx, sqlText); err != nil {
		_ = os.Remove(tmp)
		return 0, err
	}
	if err := os.Rename(tmp, targetPath); err != nil {
		_ = os.Remove(tmp)
		return 0, err
	}
	st, err := os.Stat(targetPath)
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

// MergeSnapshot overlays a new batch on the previous immutable snapshot by
// primary key: previous rows whose primary key appears in the new batch are
// replaced, all new rows are appended verbatim (preserving source duplicates
// so downstream unique tests can detect them). Full loads replace the snapshot.
func (e *Engine) MergeSnapshot(ctx context.Context, prevFiles, newFiles []string, primaryKey, targetPath string) (int64, error) {
	if len(prevFiles) == 0 {
		return e.ConsolidateParquet(ctx, newFiles, targetPath)
	}
	if len(newFiles) == 0 {
		return e.ConsolidateParquet(ctx, prevFiles, targetPath)
	}
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil {
		return 0, err
	}
	pk := quoteIdent(primaryKey)
	tmp := targetPath + ".tmp"
	_ = os.Remove(tmp)
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		return 0, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	newExpr := parquetReadExpr(newFiles)
	prevExpr := parquetReadExpr(prevFiles)
	sqlText := `COPY (WITH p AS (SELECT * FROM ` + prevExpr + `), n AS (SELECT * FROM ` + newExpr + `) ` +
		`SELECT * FROM p WHERE NOT EXISTS (SELECT 1 FROM n WHERE n.` + pk + ` = p.` + pk + `) ` +
		`UNION ALL BY NAME SELECT * FROM n) TO ` + quoteString(tmp) + ` (FORMAT PARQUET, COMPRESSION ZSTD)`
	if _, err := db.ExecContext(ctx, sqlText); err != nil {
		_ = os.Remove(tmp)
		return 0, err
	}
	if err := os.Rename(tmp, targetPath); err != nil {
		_ = os.Remove(tmp)
		return 0, err
	}
	st, err := os.Stat(targetPath)
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

// InspectParquetFiles reads schema, sample rows and total row count from
// immutable Parquet files.
func (e *Engine) InspectParquetFiles(ctx context.Context, files []string, limit int) ([]model.Column, []model.Row, int64, error) {
	if len(files) == 0 {
		return nil, nil, 0, fmt.Errorf("没有可读取的 Parquet 文件")
	}
	if limit <= 0 {
		limit = 100
	}
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		return nil, nil, 0, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	var count int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+parquetReadExpr(files)).Scan(&count); err != nil {
		return nil, nil, 0, err
	}
	rows, err := db.QueryContext(ctx, `SELECT * FROM `+parquetReadExpr(files)+` LIMIT `+strconv.Itoa(limit))
	if err != nil {
		return nil, nil, 0, err
	}
	defer rows.Close()
	cols, data, err := scanRows(rows)
	if err != nil {
		return nil, nil, 0, err
	}
	return cols, data, count, nil
}

// CheckPrimaryKey validates that a staged batch has no NULL primary keys and
// no duplicate primary keys. It is used before DuckLake raw publication.
func (e *Engine) CheckPrimaryKey(ctx context.Context, files []string, primaryKey string) (int64, int64, error) {
	if len(files) == 0 {
		return 0, 0, fmt.Errorf("没有可校验的 Parquet 文件")
	}
	if primaryKey == "" {
		return 0, 0, fmt.Errorf("主键字段不能为空")
	}
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		return 0, 0, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	pk := quoteIdent(primaryKey)
	sqlText := "SELECT COUNT(*) FILTER (WHERE " + pk + " IS NULL), " +
		"COUNT(*) FILTER (WHERE " + pk + " IS NOT NULL) - COUNT(DISTINCT " + pk + ") " +
		"FROM " + parquetReadExpr(files)
	var nulls, dups int64
	if err := db.QueryRowContext(ctx, sqlText).Scan(&nulls, &dups); err != nil {
		return 0, 0, err
	}
	return nulls, dups, nil
}

// ScalarString computes a single text value from Parquet files, used for
// watermark extraction.
func (e *Engine) ScalarString(ctx context.Context, files []string, expr string) (string, error) {
	if len(files) == 0 {
		return "", nil
	}
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		return "", err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	var val sql.NullString
	if err := db.QueryRowContext(ctx, `SELECT CAST(`+expr+` AS VARCHAR) FROM `+parquetReadExpr(files)).Scan(&val); err != nil {
		return "", err
	}
	if !val.Valid {
		return "", nil
	}
	return val.String, nil
}
