package direct

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "github.com/microsoft/go-mssqldb"

	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/tools"
)

// ResolveSecret resolves env:/secret:// references. Secrets never leave this
// process except to child workers via their environment.
func ResolveSecret(ref, dataDir, transient string) (string, error) {
	if strings.TrimSpace(transient) != "" {
		return transient, nil
	}
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return "", nil
	}
	if strings.HasPrefix(ref, "env:") {
		name := strings.TrimPrefix(ref, "env:")
		v, ok := os.LookupEnv(name)
		if !ok || v == "" {
			return "", fmt.Errorf("环境变量 %s 未设置（凭据引用 %s）", name, ref)
		}
		return v, nil
	}
	if strings.HasPrefix(ref, "secret://") {
		name := strings.TrimPrefix(ref, "secret://")
		if name == "" || strings.ContainsAny(name, `/\\`) || name == "." || name == ".." {
			return "", fmt.Errorf("密钥引用路径非法")
		}
		envName := "ADS_SECRET_" + regexp.MustCompile(`[^A-Za-z0-9]+`).ReplaceAllString(strings.ToUpper(name), "_")
		if v := os.Getenv(envName); v != "" {
			return v, nil
		}
		if dataDir != "" {
			secretsDir := filepath.Clean(filepath.Join(dataDir, "secrets"))
			clean := filepath.Clean(filepath.Join(secretsDir, name))
			rel, err := filepath.Rel(secretsDir, clean)
			if err == nil && rel != "." && !strings.HasPrefix(rel, "..") && !filepath.IsAbs(rel) {
				info, statErr := os.Lstat(clean)
				if statErr == nil && info.Mode().IsRegular() {
					if b, err := os.ReadFile(clean); err == nil {
						return strings.TrimRight(string(b), "\r\n"), nil
					}
				}
			}
		}
		return "", fmt.Errorf("密钥引用 %s 无法解析（请通过 %s 或数据目录 secrets/ 提供）", ref, envName)
	}
	return "", fmt.Errorf("不支持的凭据引用 %s（仅支持 env: 或 secret://）", ref)
}

func validateConnectionTarget(c model.Connection) error {
	if strings.TrimSpace(c.Host) == "" || c.Port <= 0 || strings.TrimSpace(c.Username) == "" {
		return fmt.Errorf("连接配置不完整：需要主机、端口与用户名")
	}
	family := connFamily(c)
	if !model.IsSupportedFamily(family) {
		return fmt.Errorf("不支持的外部数据源家族 %s", family)
	}
	if strings.TrimSpace(c.Database) == "" && family != model.FamilyMySQL {
		return fmt.Errorf("连接配置不完整：需要数据库名")
	}
	return nil
}

func openDB(ctx context.Context, c model.Connection, password string) (*sql.DB, string, error) {
	if err := validateConnectionTarget(c); err != nil {
		return nil, "", err
	}
	family := connFamily(c)
	if err := model.ValidateTLSMode(family, c.SSLMode); err != nil {
		return nil, "", err
	}
	var driver, dsn string
	var err error
	switch family {
	case model.FamilyPostgreSQL:
		driver, dsn = "pgx", pgURL(c, password)
	case model.FamilyMySQL:
		driver = "mysql"
		dsn, err = mysqlDSN(c, password)
		if err != nil {
			return nil, "", err
		}
	case model.FamilySQLServer:
		driver = "sqlserver"
		dsn, err = mssqlURL(c, password)
		if err != nil {
			return nil, "", err
		}
	default:
		return nil, "", fmt.Errorf("不支持的外部数据源家族 %s", family)
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, "", fmt.Errorf("打开 %s 连接失败: %w", family, err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	pingCtx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		db.Close()
		return nil, "", fmt.Errorf("连接 %s 失败: %w", familyLabel(family), err)
	}
	if family == model.FamilySQLServer {
		if err := verifySQLServerReadOnly(pingCtx, db); err != nil {
			db.Close()
			return nil, "", err
		}
	}
	return db, family, nil
}

func familyLabel(family string) string {
	switch family {
	case model.FamilyPostgreSQL:
		return "PostgreSQL"
	case model.FamilyMySQL:
		return "MySQL"
	case model.FamilySQLServer:
		return "SQL Server"
	default:
		return family
	}
}

// SQL Server has no session-level read-only transaction mode. Enforce a
// read-only account permission check before allowing metadata/read queries.
func verifySQLServerReadOnly(ctx context.Context, db *sql.DB) error {
	const q = `SELECT CAST(CASE WHEN
		IS_MEMBER('db_owner') = 1 OR IS_SRVROLEMEMBER('sysadmin') = 1
		OR HAS_PERMS_BY_NAME(DB_NAME(), 'DATABASE', 'INSERT') = 1
		OR HAS_PERMS_BY_NAME(DB_NAME(), 'DATABASE', 'UPDATE') = 1
		OR HAS_PERMS_BY_NAME(DB_NAME(), 'DATABASE', 'DELETE') = 1
		OR HAS_PERMS_BY_NAME(DB_NAME(), 'DATABASE', 'ALTER') = 1
		OR HAS_PERMS_BY_NAME(DB_NAME(), 'DATABASE', 'CONTROL') = 1
		THEN 1 ELSE 0 END AS INT)`
	var writable sql.NullInt64
	if err := db.QueryRowContext(ctx, q).Scan(&writable); err != nil {
		return fmt.Errorf("无法验证 SQL Server 只读账号权限: %w", err)
	}
	if writable.Valid && writable.Int64 == 1 {
		return fmt.Errorf("SQL Server 外部连接要求使用只读账号（检测到数据库写/管理权限）")
	}
	return nil
}

// TestConnection tests a supported external connection without writing state.
func TestConnection(ctx context.Context, c model.Connection, transientPassword, dataDir string, introspect bool) ([]model.TableMeta, error) {
	password, err := ResolveSecret(c.SecretRef, dataDir, transientPassword)
	if err != nil {
		return nil, err
	}
	db, _, err := openDB(ctx, c, password)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	var one int
	if err := db.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil {
		return nil, fmt.Errorf("连接测试失败: %w", err)
	}
	if !introspect {
		return []model.TableMeta{}, nil
	}
	return IntrospectDB(ctx, db, c)
}

type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func queryRows(ctx context.Context, q queryer, sqlText string, args []any, maxRows int) (engine.QueryResult, error) {
	rows, err := q.QueryContext(ctx, sqlText, args...)
	if err != nil {
		return engine.QueryResult{}, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return engine.QueryResult{}, err
	}
	colTypes, _ := rows.ColumnTypes()
	resultCols := make([]model.Column, len(cols))
	for i, name := range cols {
		typeName := "VARCHAR"
		if colTypes != nil && i < len(colTypes) && colTypes[i] != nil {
			if dt := colTypes[i].DatabaseTypeName(); dt != "" {
				typeName = dt
			}
		}
		resultCols[i] = model.Column{Name: name, Type: typeName, Nullable: true}
	}
	out := []model.Row{}
	truncated := false
	for rows.Next() {
		if maxRows > 0 && len(out) >= maxRows {
			truncated = true
			break
		}
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return engine.QueryResult{}, err
		}
		row := model.Row{}
		for i, name := range cols {
			row[name] = normalizeValue(vals[i])
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return engine.QueryResult{}, err
	}
	return engine.QueryResult{Columns: resultCols, Rows: out, RowCount: len(out), Truncated: truncated}, nil
}

func openReadOnlyTx(ctx context.Context, db *sql.DB, family string) (*sql.Tx, error) {
	if family == model.FamilySQLServer {
		// SQL Server has no read-only transaction mode; the account check in
		// openDB plus the SQL guard protect this path.
		return db.BeginTx(ctx, &sql.TxOptions{})
	}
	return db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
}

func executeReadOnly(ctx context.Context, c model.Connection, password, sqlText string, args []any, maxRows int, timeout time.Duration) (engine.QueryResult, error) {
	if maxRows <= 0 {
		maxRows = 1000
	}
	start := time.Now()
	db, family, err := openDB(ctx, c, password)
	if err != nil {
		return engine.QueryResult{}, err
	}
	defer db.Close()
	qctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	tx, err := openReadOnlyTx(qctx, db, family)
	if err != nil {
		return engine.QueryResult{}, fmt.Errorf("开启只读事务失败: %w", err)
	}
	defer tx.Rollback()
	if family == model.FamilyPostgreSQL {
		ms := timeout.Milliseconds()
		if ms < 1000 {
			ms = 1000
		}
		_, _ = tx.ExecContext(qctx, "SET LOCAL statement_timeout = '"+strconv.FormatInt(ms, 10)+"ms'")
	}
	res, err := queryRows(qctx, tx, sqlText, args, maxRows+1)
	if err != nil {
		if qctx.Err() != nil {
			return engine.QueryResult{}, fmt.Errorf("查询超时或已取消，请简化查询")
		}
		return engine.QueryResult{}, err
	}
	if len(res.Rows) > maxRows {
		res.Rows = res.Rows[:maxRows]
		res.RowCount = len(res.Rows)
		res.Truncated = true
	}
	res.DurationMs = time.Since(start).Milliseconds()
	return res, nil
}

func lookupBinding(m map[string]any, name string) (any, bool) {
	if v, ok := m[name]; ok {
		return v, true
	}
	low := strings.ToLower(name)
	for k, v := range m {
		if strings.ToLower(k) == low {
			return v, true
		}
	}
	return nil, false
}

// QueryPreview executes a bounded read-only query on a direct connection.
func QueryPreview(ctx context.Context, c model.Connection, password, sqlText string, bindings map[string]any, maxRows int) (engine.QueryResult, error) {
	if err := engine.ValidateSQL(sqlText); err != nil {
		return engine.QueryResult{}, err
	}
	family := connFamily(c)
	compiled, _, args, err := compileNamed(sqlText, bindings, family)
	if err != nil {
		return engine.QueryResult{}, err
	}
	compiled = strings.TrimRight(strings.TrimSpace(compiled), ";")
	if maxRows <= 0 || maxRows > 1000 {
		maxRows = 1000
	}
	return executeReadOnly(ctx, c, password, compiled, args, maxRows, queryTimeout(c, 8*time.Second))
}

// DirectToolResult is the normalized output of a direct tool invocation.
type DirectToolResult struct {
	engine.QueryResult
	RenderedSQL string         `json:"renderedSql"`
	SQL         string         `json:"sql"`
	Bindings    map[string]any `json:"bindings"`
	Hits        int            `json:"hits"`
	Total       int            `json:"total"`
	LatencyMs   int64          `json:"latencyMs"`
}

// ExecuteToolbox executes a parameterized direct tool. The function name is
// kept for API compatibility; execution uses Go native drivers inside a
// read-only transaction (MySQL ? placeholders, PostgreSQL $n, SQL Server @pN),
// matching the dialects supported by Toolbox while never spawning a subprocess
// or writing secrets to temporary files.
func ExecuteToolbox(ctx context.Context, c model.Connection, password, toolName, content string, params []model.ToolParam, input map[string]any, dataDir string) (DirectToolResult, error) {
	start := time.Now()
	rendered, err := tools.RenderSQL(content, params, input)
	if err != nil {
		return DirectToolResult{}, err
	}
	parsed, err := tools.ParseSQL(content, params)
	if err != nil {
		return DirectToolResult{}, err
	}
	defs := map[string]model.ToolParam{}
	for _, p := range parsed.Defined {
		defs[p.Name] = p
	}
	bindings := map[string]any{}
	for k, v := range rendered.Bindings {
		val := v
		if p, ok := defs[k]; ok {
			switch p.Type {
			case "boolean":
				if f, ok := v.(float64); ok {
					val = f != 0
				} else if i, ok := v.(int); ok {
					val = i != 0
				} else if n, ok := v.(json.Number); ok {
					ii, _ := n.Int64()
					val = ii != 0
				} else if s, ok := v.(string); ok {
					val = strings.EqualFold(s, "true") || s == "1"
				}
			case "number":
				if f, ok := v.(float64); ok {
					if f == math.Trunc(f) {
						val = int64(f)
					} else {
						val = f
					}
				}
			}
		}
		bindings[k] = val
	}
	family := connFamily(c)
	sqlText, _, args, err := compileNamed(rendered.SQL, bindings, family)
	if err != nil {
		return DirectToolResult{}, err
	}
	sqlText = strings.TrimRight(strings.TrimSpace(sqlText), ";")
	if err := engine.ValidateSQL(sqlText); err != nil {
		return DirectToolResult{}, err
	}
	res, err := executeReadOnly(ctx, c, password, sqlText, args, 1000, queryTimeout(c, 15*time.Second))
	if err != nil {
		return DirectToolResult{}, err
	}
	return DirectToolResult{
		QueryResult: res, RenderedSQL: rendered.RenderedSQL, SQL: rendered.SQL, Bindings: bindings,
		Hits: rendered.Hits, Total: rendered.Total, LatencyMs: time.Since(start).Milliseconds(),
	}, nil
}

func normalizeValue(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case time.Time:
		return x.UTC().Format("2006-01-02 15:04:05")
	case []byte:
		return string(x)
	case bool, int64, int32, int16, int8, int, uint64, uint32, uint16, uint8, float64, float32, string:
		return x
	default:
		return fmt.Sprint(x)
	}
}

func normalizePGType(t string) string {
	u := strings.ToLower(t)
	switch {
	case strings.Contains(u, "int"), strings.Contains(u, "serial"):
		return "BIGINT"
	case strings.Contains(u, "numeric"), strings.Contains(u, "decimal"), strings.Contains(u, "float"), strings.Contains(u, "double"), strings.Contains(u, "real"):
		return "DOUBLE"
	case u == "bool":
		return "BOOLEAN"
	case u == "date":
		return "DATE"
	case strings.Contains(u, "timestamp"):
		return "TIMESTAMP"
	default:
		return "VARCHAR"
	}
}

func normalizeMySQLType(t string) string {
	u := strings.ToLower(strings.TrimSpace(t))
	switch {
	case strings.Contains(u, "int"), u == "year":
		return "BIGINT"
	case strings.Contains(u, "decimal"), strings.Contains(u, "numeric"), strings.Contains(u, "float"), strings.Contains(u, "double"), strings.Contains(u, "real"):
		return "DOUBLE"
	case u == "date":
		return "DATE"
	case strings.Contains(u, "timestamp"), strings.Contains(u, "datetime"):
		return "TIMESTAMP"
	case u == "bool" || u == "boolean":
		return "BOOLEAN"
	default:
		return "VARCHAR"
	}
}

func normalizeMSSQLType(t string) string {
	u := strings.ToLower(strings.TrimSpace(t))
	switch {
	case strings.Contains(u, "int"):
		return "BIGINT"
	case strings.Contains(u, "decimal"), strings.Contains(u, "numeric"), strings.Contains(u, "money"), strings.Contains(u, "float"), strings.Contains(u, "real"):
		return "DOUBLE"
	case u == "bit":
		return "BOOLEAN"
	case u == "date":
		return "DATE"
	case strings.Contains(u, "datetime"), u == "smalldatetime", u == "time":
		return "TIMESTAMP"
	default:
		return "VARCHAR"
	}
}

// IntrospectDB reads schema/table/column/PK metadata using the read-only path.
func IntrospectDB(ctx context.Context, db *sql.DB, c model.Connection) ([]model.TableMeta, error) {
	family := connFamily(c)
	qctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var q queryer = db
	if family != model.FamilySQLServer {
		tx, err := openReadOnlyTx(qctx, db, family)
		if err != nil {
			return nil, fmt.Errorf("开启只读事务失败: %w", err)
		}
		defer tx.Rollback()
		q = tx
	}
	switch family {
	case model.FamilyPostgreSQL:
		return introspectPostgres(qctx, q, c)
	case model.FamilyMySQL:
		return introspectMySQL(qctx, q, c)
	case model.FamilySQLServer:
		return introspectMSSQL(qctx, q, c)
	default:
		return nil, fmt.Errorf("不支持的外部数据源家族 %s", family)
	}
}

func schemaFilter(c model.Connection) string {
	if strings.TrimSpace(c.Schema) != "" {
		return strings.TrimSpace(c.Schema)
	}
	if connFamily(c) == model.FamilyMySQL {
		return strings.TrimSpace(c.Database)
	}
	if connFamily(c) == model.FamilySQLServer {
		return "dbo"
	}
	return "public"
}

func tableKey(schema, table string) string { return schema + "\x00" + table }

func appendTableSample(ctx context.Context, q queryer, family string, tm *model.TableMeta) {
	sampleCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	ref := quoteIdentFor(family, tm.Schema) + "." + quoteIdentFor(family, tm.Name)
	sqlText := "SELECT * FROM " + ref + " LIMIT 20"
	if family == model.FamilySQLServer {
		sqlText = "SELECT TOP 20 * FROM " + ref
	}
	res, err := queryRows(sampleCtx, q, sqlText, nil, 20)
	if err == nil {
		tm.SampleRows = res.Rows
	}
	if tm.Columns == nil {
		tm.Columns = []model.Column{}
	}
	if tm.SampleRows == nil {
		tm.SampleRows = []model.Row{}
	}
}

func introspectPostgres(ctx context.Context, q queryer, c model.Connection) ([]model.TableMeta, error) {
	schema := schemaFilter(c)
	rows, err := q.QueryContext(ctx, `
		SELECT c.table_schema, c.table_name, c.column_name,
		       COALESCE(c.udt_name, c.data_type, 'text'),
		       (c.is_nullable = 'YES'),
		       EXISTS (
		         SELECT 1 FROM information_schema.table_constraints tc
		         JOIN information_schema.key_column_usage kcu
		           ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema
		         WHERE tc.constraint_type = 'PRIMARY KEY'
		           AND tc.table_schema = c.table_schema AND tc.table_name = c.table_name
		           AND kcu.column_name = c.column_name
		       )
		FROM information_schema.columns c
		JOIN information_schema.tables t
		  ON t.table_schema = c.table_schema AND t.table_name = c.table_name
		WHERE t.table_type IN ('BASE TABLE','VIEW') AND c.table_schema NOT IN ('pg_catalog','information_schema')
		  AND ($1 = '' OR c.table_schema = $1)
		ORDER BY c.table_schema, c.table_name, c.ordinal_position`, schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	byTable := map[string]*model.TableMeta{}
	order := []string{}
	for rows.Next() {
		var sch, tbl, col, typ string
		var nullable, pk bool
		if err := rows.Scan(&sch, &tbl, &col, &typ, &nullable, &pk); err != nil {
			return nil, err
		}
		key := tableKey(sch, tbl)
		tm := byTable[key]
		if tm == nil {
			tm = &model.TableMeta{Name: tbl, Schema: sch, Columns: []model.Column{}, SampleRows: []model.Row{}}
			byTable[key] = tm
			order = append(order, key)
		}
		tm.Columns = append(tm.Columns, model.Column{Name: col, Type: normalizePGType(typ), Nullable: nullable, PrimaryKey: pk})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]model.TableMeta, 0, len(order))
	for _, key := range order {
		tm := byTable[key]
		appendTableSample(ctx, q, model.FamilyPostgreSQL, tm)
		out = append(out, *tm)
	}
	return out, nil
}

func introspectMySQL(ctx context.Context, q queryer, c model.Connection) ([]model.TableMeta, error) {
	schema := schemaFilter(c)
	rows, err := q.QueryContext(ctx, `
		SELECT c.TABLE_SCHEMA, c.TABLE_NAME, c.COLUMN_NAME, c.DATA_TYPE,
		       (c.IS_NULLABLE = 'YES'), (c.COLUMN_KEY = 'PRI'),
		       COALESCE(t.TABLE_ROWS, 0), COALESCE(t.DATA_LENGTH + t.INDEX_LENGTH, 0),
		       COALESCE(t.TABLE_COMMENT, '')
		FROM information_schema.COLUMNS c
		JOIN information_schema.TABLES t
		  ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME
		WHERE t.TABLE_TYPE IN ('BASE TABLE','VIEW')
		  AND c.TABLE_SCHEMA NOT IN ('mysql','information_schema','performance_schema','sys','oceanbase')
		  AND (? = '' OR c.TABLE_SCHEMA = ?)
		ORDER BY c.TABLE_SCHEMA, c.TABLE_NAME, c.ORDINAL_POSITION`, schema, schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	byTable := map[string]*model.TableMeta{}
	order := []string{}
	for rows.Next() {
		var sch, tbl, col, typ, comment string
		var nullable, pk bool
		var rowCount, sizeBytes int64
		if err := rows.Scan(&sch, &tbl, &col, &typ, &nullable, &pk, &rowCount, &sizeBytes, &comment); err != nil {
			return nil, err
		}
		key := tableKey(sch, tbl)
		tm := byTable[key]
		if tm == nil {
			tm = &model.TableMeta{
				Name: tbl, Schema: sch, Columns: []model.Column{}, SampleRows: []model.Row{},
				RowCountEstimate: rowCount, SizeMb: float64(sizeBytes) / (1024 * 1024), Comment: comment,
			}
			byTable[key] = tm
			order = append(order, key)
		}
		tm.Columns = append(tm.Columns, model.Column{Name: col, Type: normalizeMySQLType(typ), Nullable: nullable, PrimaryKey: pk})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]model.TableMeta, 0, len(order))
	for _, key := range order {
		tm := byTable[key]
		appendTableSample(ctx, q, model.FamilyMySQL, tm)
		out = append(out, *tm)
	}
	return out, nil
}

func introspectMSSQL(ctx context.Context, q queryer, c model.Connection) ([]model.TableMeta, error) {
	schema := schemaFilter(c)
	rows, err := q.QueryContext(ctx, `
		SELECT c.TABLE_SCHEMA, c.TABLE_NAME, c.COLUMN_NAME, c.DATA_TYPE,
		       CASE WHEN c.IS_NULLABLE = 'YES' THEN 1 ELSE 0 END,
		       CASE WHEN EXISTS (
		         SELECT 1 FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc
		         JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu
		           ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME AND tc.TABLE_SCHEMA = kcu.TABLE_SCHEMA
		         WHERE tc.CONSTRAINT_TYPE = 'PRIMARY KEY'
		           AND tc.TABLE_SCHEMA = c.TABLE_SCHEMA AND tc.TABLE_NAME = c.TABLE_NAME
		           AND kcu.COLUMN_NAME = c.COLUMN_NAME
		       ) THEN 1 ELSE 0 END
		FROM INFORMATION_SCHEMA.COLUMNS c
		JOIN INFORMATION_SCHEMA.TABLES t
		  ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME
		WHERE t.TABLE_TYPE IN ('BASE TABLE','VIEW')
		  AND c.TABLE_SCHEMA NOT IN ('sys','INFORMATION_SCHEMA')
		  AND (@p1 = '' OR c.TABLE_SCHEMA = @p1)
		ORDER BY c.TABLE_SCHEMA, c.TABLE_NAME, c.ORDINAL_POSITION`, schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	byTable := map[string]*model.TableMeta{}
	order := []string{}
	for rows.Next() {
		var sch, tbl, col, typ string
		var nullable, pk int
		if err := rows.Scan(&sch, &tbl, &col, &typ, &nullable, &pk); err != nil {
			return nil, err
		}
		key := tableKey(sch, tbl)
		tm := byTable[key]
		if tm == nil {
			tm = &model.TableMeta{Name: tbl, Schema: sch, Columns: []model.Column{}, SampleRows: []model.Row{}}
			byTable[key] = tm
			order = append(order, key)
		}
		tm.Columns = append(tm.Columns, model.Column{Name: col, Type: normalizeMSSQLType(typ), Nullable: nullable != 0, PrimaryKey: pk != 0})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]model.TableMeta, 0, len(order))
	for _, key := range order {
		tm := byTable[key]
		appendTableSample(ctx, q, model.FamilySQLServer, tm)
		out = append(out, *tm)
	}
	return out, nil
}

// QuerySaved runs a read-only ad-hoc query using the stored connection ref.
func QuerySaved(ctx context.Context, c model.Connection, dataDir, sqlText string, bindings map[string]any, maxRows int) (engine.QueryResult, error) {
	password, err := ResolveSecret(c.SecretRef, dataDir, "")
	if err != nil {
		return engine.QueryResult{}, err
	}
	return QueryPreview(ctx, c, password, sqlText, bindings, maxRows)
}
