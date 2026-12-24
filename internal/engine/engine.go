package engine

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	duckdb "github.com/marcboeker/go-duckdb/v2"

	"github.com/redSun64/agent-data-studio/internal/model"
)

type PinResolver interface {
	ResolvePins(ctx context.Context, pins []model.AssetPin) ([]model.AssetPin, error)
}

type Engine struct {
	DataDir     string
	PinResolver PinResolver
}

// ResolvePins materializes storage references (e.g. DuckLake snapshots) into
// readable immutable Parquet paths while keeping legacy pins unchanged.
func (e *Engine) ResolvePins(ctx context.Context, pins []model.AssetPin) ([]model.AssetPin, error) {
	if e.PinResolver == nil {
		return pins, nil
	}
	return e.PinResolver.ResolvePins(ctx, pins)
}

type QueryOptions struct {
	MaxRows  int
	Truncate bool
	Timeout  time.Duration
}

type QueryResult struct {
	Columns    []model.Column `json:"columns"`
	Rows       []model.Row    `json:"rows"`
	Inputs     []string       `json:"inputs"`
	RowCount   int            `json:"rowCount"`
	Truncated  bool           `json:"truncated"`
	DurationMs int64          `json:"durationMs"`
}

func New(dataDir string) *Engine {
	return &Engine{DataDir: dataDir}
}

func quoteIdent(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

func quoteString(s string) string {
	return `'` + strings.ReplaceAll(s, `'`, `''`) + `'`
}

func normalizeType(t string) string {
	u := strings.ToUpper(strings.TrimSpace(t))
	if strings.HasPrefix(u, "DECIMAL(") || strings.HasPrefix(u, "NUMERIC(") {
		return u
	}
	if strings.HasPrefix(u, "VARCHAR(") {
		return "VARCHAR"
	}
	switch u {
	case "INTEGER", "INT", "BIGINT", "SMALLINT", "TINYINT", "HUGEINT", "UBIGINT":
		return "BIGINT"
	case "FLOAT", "DOUBLE", "REAL", "NUMERIC", "DECIMAL", "NUMBER":
		return "DOUBLE"
	case "BOOL", "BOOLEAN":
		return "BOOLEAN"
	case "DATE":
		return "DATE"
	case "TIMESTAMP", "DATETIME":
		return "TIMESTAMP"
	default:
		return "VARCHAR"
	}
}

func NormalizeColumnType(t string) string { return normalizeType(t) }

func driverValue(v any, colType string) any {
	if v == nil {
		return nil
	}
	if strings.HasPrefix(colType, "DECIMAL(") || strings.HasPrefix(colType, "NUMERIC(") {
		switch x := v.(type) {
		case float64:
			return x
		case float32:
			return float64(x)
		case int:
			return float64(x)
		case int64:
			return float64(x)
		case string:
			if f, err := strconv.ParseFloat(strings.TrimSpace(x), 64); err == nil {
				return f
			}
		}
		return v
	}
	switch colType {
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
		case string:
			return strings.EqualFold(x, "true") || x == "1"
		case int:
			return x != 0
		case int64:
			return x != 0
		}
	case "DATE", "TIMESTAMP":
		switch x := v.(type) {
		case time.Time:
			return x
		case string:
			for _, layout := range []string{time.RFC3339Nano, "2006-01-02 15:04:05.999999", "2006-01-02 15:04:05", "2006-01-02T15:04:05", "2006-01-02"} {
				if t, err := time.Parse(layout, x); err == nil {
					return t
				}
			}
		}
	case "VARCHAR":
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

// WriteParquet writes rows into an immutable Parquet snapshot. The write goes
// to a temporary sibling and is renamed into place only after DuckDB closes
// the file successfully.
func (e *Engine) WriteParquet(ctx context.Context, targetPath, tableName string, columns []model.Column, rows []model.Row) (int64, error) {
	if len(columns) == 0 {
		return 0, fmt.Errorf("没有可写入的列")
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
	colDefs := make([]string, len(columns))
	placeholders := make([]string, len(columns))
	for i, c := range columns {
		colDefs[i] = quoteIdent(c.Name) + " " + normalizeType(c.Type)
		placeholders[i] = "?"
	}
	table := "ads_import"
	if _, err := db.ExecContext(ctx, `CREATE TABLE `+table+` (`+strings.Join(colDefs, ",")+`)`); err != nil {
		return 0, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	stmt, err := tx.PrepareContext(ctx, `INSERT INTO `+table+` VALUES (`+strings.Join(placeholders, ",")+`)`)
	if err != nil {
		tx.Rollback()
		return 0, err
	}
	for _, row := range rows {
		args := make([]any, len(columns))
		for i, c := range columns {
			args[i] = driverValue(row[c.Name], normalizeType(c.Type))
		}
		if _, err := stmt.ExecContext(ctx, args...); err != nil {
			stmt.Close()
			tx.Rollback()
			return 0, fmt.Errorf("写入列值失败: %w", err)
		}
	}
	stmt.Close()
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	if _, err := db.ExecContext(ctx, `COPY (SELECT * FROM `+table+`) TO `+quoteString(tmp)+` (FORMAT PARQUET, COMPRESSION ZSTD)`); err != nil {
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

// CombineParquet merges two immutable Parquet snapshots with identical column
// layout into a new snapshot, used by append imports.
func (e *Engine) CombineParquet(ctx context.Context, partA, partB, targetPath string) (int64, error) {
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
	sqlText := `COPY (SELECT * FROM read_parquet(` + quoteString(partA) + `) UNION ALL SELECT * FROM read_parquet(` + quoteString(partB) + `)) TO ` + quoteString(tmp) + ` (FORMAT PARQUET, COMPRESSION ZSTD)`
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

func (e *Engine) ReadSample(ctx context.Context, path string, limit int) ([]model.Column, []model.Row, error) {
	if limit <= 0 {
		limit = 100
	}
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		return nil, nil, err
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, `SELECT * FROM read_parquet(`+quoteString(path)+`) LIMIT `+fmt.Sprint(limit))
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	return scanRows(rows)
}

// CurrentPins loads immutable metadata for every current asset version.
func CurrentPins(assets []model.Asset, versions map[string]model.AssetVersion) []model.AssetPin {
	out := make([]model.AssetPin, 0, len(assets))
	for _, a := range assets {
		v, ok := versions[a.ID]
		if !ok {
			continue
		}
		out = append(out, model.AssetPin{AssetID: a.ID, Name: a.Name, Schema: a.Schema, Version: v.Version, VersionID: v.ID, Path: v.StoragePath, Files: v.Files, Columns: v.Columns, DuckLake: v.DuckLake})
	}
	return out
}

// ExecuteSQL validates and executes a user-supplied read-only query with
// :name bindings. Pins define the exact versioned data visible to the query.
func (e *Engine) ExecuteSQL(ctx context.Context, pins []model.AssetPin, rawSQL string, bindings map[string]any, opts QueryOptions) (QueryResult, error) {
	if err := ValidateSQL(rawSQL); err != nil {
		return QueryResult{}, err
	}
	compiled, args, err := CompileParams(rawSQL, bindings)
	if err != nil {
		return QueryResult{}, err
	}
	return e.ExecutePrepared(ctx, pins, compiled, args, rawSQL, opts)
}

// ExecutePrepared executes a read-only statement whose values were already
// converted to positional parameters by the template engine.
func (e *Engine) ExecutePrepared(ctx context.Context, pins []model.AssetPin, execSQL string, args []any, detectSQL string, opts QueryOptions) (QueryResult, error) {
	start := time.Now()
	if err := ValidateSQL(execSQL); err != nil {
		return QueryResult{}, err
	}
	resolvedPins, rerr := e.ResolvePins(ctx, pins)
	if rerr != nil {
		return QueryResult{}, rerr
	}
	pins = resolvedPins
	if detectSQL == "" {
		detectSQL = execSQL
	}
	if opts.MaxRows <= 0 {
		opts.MaxRows = 1000
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 8 * time.Second
	}
	queryCtx, cancel := context.WithTimeout(ctx, opts.Timeout)
	defer cancel()

	assetMetas := make([]model.Asset, len(pins))
	pinByID := map[string]model.AssetPin{}
	for i, p := range pins {
		assetMetas[i] = model.Asset{ID: p.AssetID, Name: p.Name, Schema: p.Schema, Columns: p.Columns}
		pinByID[p.AssetID] = p
	}
	inputs := DetectInputs(detectSQL, assetMetas)

	dsn := ":memory:"
	db, err := sql.Open("duckdb", dsn)
	if err != nil {
		return QueryResult{}, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	// Only tables actually referenced are materialized into the sandbox, then
	// external file access and configuration changes are locked off.
	schemas := map[string]bool{"main": true}
	for _, id := range inputs {
		p := pinByID[id]
		if p.Path == "" && len(p.Files) == 0 {
			if p.DuckLake != nil {
				return QueryResult{}, fmt.Errorf("资产 %s 的 DuckLake 快照未能解析为读取文件", p.Name)
			}
			continue
		}
		if p.Schema == "" {
			p.Schema = "main"
		}
		if !schemas[strings.ToLower(p.Schema)] {
			if _, err := db.ExecContext(queryCtx, `CREATE SCHEMA IF NOT EXISTS `+quoteIdent(p.Schema)); err != nil {
				return QueryResult{}, err
			}
			schemas[strings.ToLower(p.Schema)] = true
		}
		readExpr := `read_parquet(` + quoteString(p.Path) + `)`
		if len(p.Files) > 0 {
			quoted := make([]string, len(p.Files))
			for n, f := range p.Files {
				quoted[n] = quoteString(f)
			}
			readExpr = `read_parquet([` + strings.Join(quoted, ",") + `], union_by_name=true)`
		}
		// Materialize only the referenced immutable Parquet inputs before locking
		// external file access off, so user SQL cannot escape the sandbox.
		createSQL := `CREATE TABLE ` + quoteIdent(p.Schema) + `.` + quoteIdent(p.Name) + ` AS SELECT * FROM ` + readExpr
		if _, err := db.ExecContext(queryCtx, createSQL); err != nil {
			return QueryResult{}, fmt.Errorf("加载已发布数据版本失败: %w", err)
		}
	}
	memLimit := strings.TrimSpace(os.Getenv("ADS_DUCKDB_MEMORY_LIMIT"))
	if memLimit == "" {
		memLimit = "512MB"
	}
	threads := strings.TrimSpace(os.Getenv("ADS_DUCKDB_THREADS"))
	if threads == "" {
		threads = "2"
	}
	for _, stmt := range []string{
		`SET memory_limit = ` + quoteString(memLimit),
		`SET threads = ` + threads,
		`SET enable_external_access = false`,
		`SET lock_configuration = true`,
	} {
		if _, err := db.ExecContext(queryCtx, stmt); err != nil {
			return QueryResult{}, fmt.Errorf("初始化只读沙箱失败: %w", err)
		}
	}

	trimmed := strings.TrimSpace(execSQL)
	trimmed = strings.TrimRight(strings.TrimSpace(trimmed), ";")
	wrapped := "SELECT * FROM (\n" + trimmed + "\n) AS ads_result LIMIT " + fmt.Sprint(opts.MaxRows+1)
	rows, err := db.QueryContext(queryCtx, wrapped, args...)
	if err != nil {
		if queryCtx.Err() != nil {
			return QueryResult{}, fmt.Errorf("查询超时或已取消，请简化查询")
		}
		return QueryResult{}, err
	}
	defer rows.Close()
	cols, data, err := scanRows(rows)
	if err != nil {
		return QueryResult{}, err
	}
	if len(data) > opts.MaxRows {
		if opts.Truncate {
			data = data[:opts.MaxRows]
			res := QueryResult{Columns: cols, Rows: data, Inputs: inputs, RowCount: len(data), Truncated: true, DurationMs: time.Since(start).Milliseconds()}
			return res, nil
		}
		return QueryResult{}, fmt.Errorf("查询最多返回 %d 行，请聚合或添加 LIMIT", opts.MaxRows)
	}
	return QueryResult{Columns: cols, Rows: data, Inputs: inputs, RowCount: len(data), DurationMs: time.Since(start).Milliseconds()}, nil
}

func scanRows(rows *sql.Rows) ([]model.Column, []model.Row, error) {
	names, err := rows.Columns()
	if err != nil {
		return nil, nil, err
	}
	types, _ := rows.ColumnTypes()
	cols := make([]model.Column, len(names))
	dbTypes := make([]string, len(names))
	for i, name := range names {
		typeName := "VARCHAR"
		if i < len(types) && types[i] != nil {
			if t := types[i].DatabaseTypeName(); t != "" {
				typeName = strings.ToUpper(t)
			}
		}
		dbTypes[i] = typeName
		cols[i] = model.Column{Name: name, Type: typeName, Nullable: true}
	}
	out := []model.Row{}
	for rows.Next() {
		vals := make([]any, len(names))
		ptrs := make([]any, len(names))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, nil, err
		}
		row := make(model.Row, len(names))
		for i, v := range vals {
			row[names[i]] = convertValue(v, dbTypes[i])
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return cols, out, nil
}

func convertValue(v any, dbType string) any {
	if v == nil {
		return nil
	}
	switch x := v.(type) {
	case duckdb.Decimal:
		if x.Value == nil {
			return nil
		}
		return x.String()
	case []byte:
		return string(x)
	case time.Time:
		if strings.HasPrefix(strings.ToUpper(dbType), "DATE") && !strings.HasPrefix(strings.ToUpper(dbType), "TIMESTAMP") {
			return x.Format("2006-01-02")
		}
		return x.Format("2006-01-02 15:04:05.999999")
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
	case uint64:
		return x
	case float32:
		return float64(x)
	}
	// Handle DuckDB date/decimal/hugeint wrappers through JSON round-tripping
	// when they implement json.Marshaler; otherwise fall back to text.
	if b, err := json.Marshal(v); err == nil {
		var parsed any
		if json.Unmarshal(b, &parsed) == nil {
			return parsed
		}
	}
	return fmt.Sprint(v)
}

var tagRe = regexp.MustCompile(`\{\{[\s\S]*?\}\}`)

// ValidateTemplateSQL checks literal pieces of a tool template for forbidden
// statements before it is published. Rendered SQL is validated again at runtime.
func ValidateTemplateSQL(text string) error {
	if hasExecutableComment(text) {
		return fmt.Errorf("只读查询禁止使用版本注释或可执行注释")
	}
	stripped := tagRe.ReplaceAllString(text, " ")
	// Template conditionals may guard whole leading clauses; drop stray else/end
	// artifacts by checking only for forbidden tokens plus SELECT/WITH presence.
	toks := tokenizeSQL(stripped)
	firstWord := ""
	for _, t := range toks {
		if t.kind == "word" {
			firstWord = strings.ToLower(t.text)
			break
		}
	}
	if firstWord != "select" && firstWord != "with" {
		return fmt.Errorf("仅支持 SELECT 或 WITH 查询")
	}
	for _, t := range toks {
		if t.kind == "punct" && t.text == ";" {
			// Allow a single trailing semicolon in template text.
			continue
		}
		if t.kind == "word" {
			w := strings.ToLower(t.text)
			if _, bad := forbiddenWords[w]; bad {
				return fmt.Errorf("只读查询禁止使用 %s", strings.ToUpper(t.text))
			}
			if strings.HasPrefix(w, "pragma_") || strings.HasPrefix(w, "read_") || strings.HasSuffix(w, "_scan") || strings.HasSuffix(w, "_attach") || strings.HasSuffix(w, "_file") {
				return fmt.Errorf("只读查询禁止访问外部文件或系统函数 %s", t.text)
			}
		}
	}
	return nil
}
