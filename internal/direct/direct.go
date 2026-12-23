package direct

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/runner"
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
		envName := "ADS_SECRET_" + regexp.MustCompile(`[^A-Za-z0-9]+`).ReplaceAllString(strings.ToUpper(name), "_")
		if v := os.Getenv(envName); v != "" {
			return v, nil
		}
		if dataDir != "" {
			clean := filepath.Clean(filepath.Join(dataDir, "secrets", name))
			if strings.HasPrefix(clean, filepath.Clean(filepath.Join(dataDir, "secrets"))) {
				if b, err := os.ReadFile(clean); err == nil {
					return strings.TrimRight(string(b), "\r\n"), nil
				}
			}
		}
		return "", fmt.Errorf("密钥引用 %s 无法解析（请通过 %s 或数据目录 secrets/ 提供）", ref, envName)
	}
	return "", fmt.Errorf("不支持的凭据引用 %s（仅支持 env: 或 secret://）", ref)
}

func pgURL(c model.Connection, password string) string {
	u := url.URL{Scheme: "postgres", Host: fmt.Sprintf("%s:%d", c.Host, c.Port), Path: "/" + c.Database}
	u.User = url.UserPassword(c.Username, password)
	q := u.Query()
	ssl := c.SSLMode
	if ssl == "" {
		ssl = "prefer"
	}
	if ssl == "verify-full" {
		ssl = "verify-full"
	}
	q.Set("sslmode", ssl)
	q.Set("connect_timeout", "5")
	u.RawQuery = q.Encode()
	return u.String()
}

func connectPG(ctx context.Context, c model.Connection, password string) (*pgx.Conn, error) {
	if c.Host == "" || c.Port <= 0 || c.Database == "" || c.Username == "" {
		return nil, fmt.Errorf("连接配置不完整：需要主机、端口、用户名与数据库")
	}
	cfg, err := pgx.ParseConfig(pgURL(c, password))
	if err != nil {
		return nil, fmt.Errorf("连接参数无效: %w", err)
	}
	cfg.ConnectTimeout = 5 * time.Second
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("连接 PostgreSQL 失败: %w", err)
	}
	return conn, nil
}

func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// ValidateConnection test a PostgreSQL connection without writing any state.
func TestConnection(ctx context.Context, c model.Connection, transientPassword, dataDir string, introspect bool) ([]model.TableMeta, error) {
	password, err := ResolveSecret(c.SecretRef, dataDir, transientPassword)
	if err != nil {
		return nil, err
	}
	conn, err := connectPG(ctx, c, password)
	if err != nil {
		return nil, err
	}
	defer conn.Close(ctx)
	var one int
	if err := conn.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil {
		return nil, fmt.Errorf("连接测试失败: %w", err)
	}
	if !introspect {
		return []model.TableMeta{}, nil
	}
	return Introspect(ctx, conn, c.Schema)
}

func introspectConn(ctx context.Context, c model.Connection) (*pgx.Conn, error) {
	password, err := ResolveSecret(c.SecretRef, "", "")
	if err != nil {
		return nil, err
	}
	conn, err := connectPG(ctx, c, password)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

func Introspect(ctx context.Context, conn *pgx.Conn, schema string) ([]model.TableMeta, error) {
	if strings.TrimSpace(schema) == "" {
		schema = "public"
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	_, _ = conn.Exec(ctx, "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
	rows, err := conn.Query(ctx, `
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
		key := sch + "." + tbl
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
		// Read-only sample for browser preview; failure is non-fatal.
		sampleCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		srows, err := conn.Query(sampleCtx, `SELECT * FROM `+quoteIdent(tm.Schema)+`.`+quoteIdent(tm.Name)+` LIMIT 20`)
		if err == nil {
			cols := srows.FieldDescriptions()
			for srows.Next() {
				vals, err := srows.Values()
				if err != nil {
					break
				}
				row := model.Row{}
				for i, fd := range cols {
					if i < len(vals) {
						row[fd.Name] = normalizeValue(vals[i])
					}
				}
				tm.SampleRows = append(tm.SampleRows, row)
			}
			srows.Close()
		}
		cancel()
		out = append(out, *tm)
	}
	return out, nil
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

func normalizeValue(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case time.Time:
		return x.UTC().Format("2006-01-02 15:04:05")
	case []byte:
		return string(x)
	case bool, int64, int32, int16, int8, int, float64, float32, string:
		return x
	default:
		return fmt.Sprint(x)
	}
}

// CompilePostgresNamed converts :name bindings to $n positional placeholders.
// User values are never inserted into SQL text.
func CompilePostgresNamed(sqlText string, bindings map[string]any) (string, []string, []any, error) {
	var out strings.Builder
	var names []string
	var args []any
	index := map[string]int{}
	lowerIndex := map[string]int{}
	i := 0
	last := 0
	for i < len(sqlText) {
		c := sqlText[i]
		switch {
		case c == '-' && i+1 < len(sqlText) && sqlText[i+1] == '-':
			i += 2
			for i < len(sqlText) && sqlText[i] != '\n' {
				i++
			}
		case c == '/' && i+1 < len(sqlText) && sqlText[i+1] == '*':
			i += 2
			for i+1 < len(sqlText) && !(sqlText[i] == '*' && sqlText[i+1] == '/') {
				i++
			}
			if i+1 < len(sqlText) {
				i += 2
			} else {
				i = len(sqlText)
			}
		case c == '\'':
			i++
			for i < len(sqlText) {
				if sqlText[i] == '\'' {
					if i+1 < len(sqlText) && sqlText[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
		case c == '"' || c == '`':
			q := c
			i++
			for i < len(sqlText) {
				if sqlText[i] == q {
					if i+1 < len(sqlText) && sqlText[i+1] == q {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
		case c == ':' && i+1 < len(sqlText) && sqlText[i+1] == ':':
			i += 2
		case c == ':' && i+1 < len(sqlText) && (sqlText[i+1] == '_' || (sqlText[i+1] >= 'a' && sqlText[i+1] <= 'z') || (sqlText[i+1] >= 'A' && sqlText[i+1] <= 'Z')):
			j := i + 1
			for j < len(sqlText) {
				ch := sqlText[j]
				if ch == '_' || (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') {
					j++
					continue
				}
				break
			}
			name := sqlText[i+1 : j]
			n, ok := index[name]
			if !ok {
				if v, found := lookupBinding(bindings, name); found {
					n = len(names) + 1
					index[name] = n
					lowerIndex[strings.ToLower(name)] = n
					names = append(names, name)
					args = append(args, v)
				} else if nv, found := lowerIndex[strings.ToLower(name)]; found {
					n = nv
				} else {
					return "", nil, nil, fmt.Errorf("缺少绑定参数 %s", name)
				}
			}
			out.WriteString(sqlText[last:i])
			out.WriteString("$" + strconv.Itoa(n))
			last = j
			i = j
			continue
		default:
			i++
		}
	}
	out.WriteString(sqlText[last:])
	return out.String(), names, args, nil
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
	start := time.Now()
	if err := engine.ValidateSQL(sqlText); err != nil {
		return engine.QueryResult{}, err
	}
	compiled, _, args, err := CompilePostgresNamed(sqlText, bindings)
	if err != nil {
		return engine.QueryResult{}, err
	}
	if maxRows <= 0 || maxRows > 1000 {
		maxRows = 1000
	}
	conn, err := connectPG(ctx, c, password)
	if err != nil {
		return engine.QueryResult{}, err
	}
	defer conn.Close(ctx)
	qctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	tx, err := conn.BeginTx(qctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return engine.QueryResult{}, err
	}
	defer tx.Rollback(qctx)
	_, _ = tx.Exec(qctx, "SET LOCAL statement_timeout = '8000ms'")
	wrapped := `SELECT * FROM (` + strings.TrimRight(strings.TrimSpace(compiled), ";") + `) AS ads_result LIMIT ` + strconv.Itoa(maxRows+1)
	rows, err := tx.Query(qctx, wrapped, args...)
	if err != nil {
		if qctx.Err() != nil {
			return engine.QueryResult{}, fmt.Errorf("查询超时或已取消，请简化查询")
		}
		return engine.QueryResult{}, err
	}
	defer rows.Close()
	fds := rows.FieldDescriptions()
	cols := make([]model.Column, len(fds))
	for i, fd := range fds {
		typeName := strconv.FormatUint(uint64(fd.DataTypeOID), 10)
		if typ, ok := tx.Conn().TypeMap().TypeForOID(fd.DataTypeOID); ok {
			typeName = typ.Name
		}
		cols[i] = model.Column{Name: fd.Name, Type: typeName, Nullable: true}
	}
	out := []model.Row{}
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return engine.QueryResult{}, err
		}
		row := model.Row{}
		for i, fd := range fds {
			if i < len(vals) {
				row[fd.Name] = normalizeValue(vals[i])
			}
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return engine.QueryResult{}, err
	}
	truncated := false
	if len(out) > maxRows {
		out = out[:maxRows]
		truncated = true
	}
	return engine.QueryResult{Columns: cols, Rows: out, RowCount: len(out), Truncated: truncated, DurationMs: time.Since(start).Milliseconds()}, nil
}

// DirectToolResult is the normalized output of a Toolbox tool invocation.
type DirectToolResult struct {
	engine.QueryResult
	RenderedSQL string         `json:"renderedSql"`
	SQL         string         `json:"sql"`
	Bindings    map[string]any `json:"bindings"`
	Hits        int            `json:"hits"`
	Total       int            `json:"total"`
	LatencyMs   int64          `json:"latencyMs"`
}

// ExecuteToolbox runs a parameterized direct tool through MCP Toolbox. The
// generated config is ephemeral and only contains a credential reference in env.
func ExecuteToolbox(ctx context.Context, c model.Connection, password, toolName, content string, params []model.ToolParam, input map[string]any, dataDir string) (DirectToolResult, error) {
	start := time.Now()
	rendered, err := tools.RenderSQL(content, params, input)
	if err != nil {
		return DirectToolResult{}, err
	}
	// Adjust resolved bindings to original parameter types.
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
					val = f
				}
			}
		}
		bindings[k] = val
	}
	sqlText, ordered, args, err := CompilePostgresNamed(rendered.SQL, bindings)
	if err != nil {
		return DirectToolResult{}, err
	}
	sqlText = strings.TrimRight(strings.TrimSpace(sqlText), ";")
	if err := engine.ValidateSQL(sqlText); err != nil {
		return DirectToolResult{}, err
	}
	_ = args
	// Build Toolbox parameters in SQL placeholder order. Every active bind is
	// referenced by at least one $n; optional unused params are omitted.
	paramDefs := make([]model.ToolParam, 0, len(ordered))
	invokeArgs := map[string]any{}
	paramNames := make([]string, 0, len(ordered))
	for _, name := range ordered {
		p := defs[name]
		if p.Name == "" {
			p = model.ToolParam{Name: name, Type: "string"}
		}
		if p.Type == "number" {
			if f, ok := bindings[name].(float64); ok && f == math.Trunc(f) {
				p.Type = "integer"
				bindings[name] = int64(f)
			} else {
				p.Type = "float"
			}
		}
		paramDefs = append(paramDefs, p)
		paramNames = append(paramNames, name)
		invokeArgs[name] = bindings[name]
	}
	_ = paramNames
	configYAML := buildToolboxConfig(c, toolName, content, sqlText, paramDefs, ordered)
	dir, err := os.MkdirTemp("", "ads-toolbox-*")
	if err != nil {
		return DirectToolResult{}, err
	}
	defer os.RemoveAll(dir)
	cfgPath := filepath.Join(dir, "tools.yaml")
	if err := os.WriteFile(cfgPath, []byte(configYAML), 0o600); err != nil {
		return DirectToolResult{}, err
	}
	bin := os.Getenv("ADS_TOOLBOX_BIN")
	if bin == "" {
		bin = "toolbox"
	}
	argsJSON, _ := json.Marshal(invokeArgs)
	env := runner.SafeEnv(map[string]string{"ADS_TB_PASSWORD": password})
	res := runner.Run(ctx, 15*time.Second, dir, env, bin, "--config", cfgPath, "invoke", toolName, string(argsJSON))
	if res.ExitCode != 0 {
		msg := strings.TrimSpace(res.Stderr + "\n" + res.Stdout)
		msg = runner.Redact(msg, []string{password})
		if res.Err != nil && res.ExitCode < 0 {
			return DirectToolResult{}, fmt.Errorf("Toolbox 执行失败: %v %s", res.Err, msg)
		}
		return DirectToolResult{}, fmt.Errorf("Toolbox 返回退出码 %d: %s", res.ExitCode, msg)
	}
	rows, columns, err := parseToolboxRows(res.Stdout)
	if err != nil {
		return DirectToolResult{}, fmt.Errorf("解析 Toolbox 输出失败: %w", err)
	}
	return DirectToolResult{
		QueryResult: engine.QueryResult{Columns: columns, Rows: rows, RowCount: len(rows), DurationMs: time.Since(start).Milliseconds()},
		RenderedSQL: rendered.RenderedSQL, SQL: rendered.SQL, Bindings: bindings,
		Hits: rendered.Hits, Total: rendered.Total, LatencyMs: time.Since(start).Milliseconds(),
	}, nil
}

func yamlStr(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

func buildToolboxConfig(c model.Connection, toolName, originalSQL, sqlText string, defs []model.ToolParam, ordered []string) string {
	var b strings.Builder
	b.WriteString("kind: source\nname: ads_direct\n")
	if c.Kind == "postgres" {
		b.WriteString("type: postgres\n")
	} else {
		b.WriteString("type: postgres\n")
	}
	b.WriteString("host: " + yamlStr(c.Host) + "\n")
	b.WriteString("port: " + strconv.Itoa(c.Port) + "\n")
	b.WriteString("database: " + yamlStr(c.Database) + "\n")
	b.WriteString("user: " + yamlStr(c.Username) + "\n")
	b.WriteString("password: ${ADS_TB_PASSWORD}\n")
	b.WriteString("---\n")
	b.WriteString("kind: tool\nname: " + yamlStr(toolName) + "\n")
	b.WriteString("type: postgres-sql\nsource: ads_direct\n")
	b.WriteString("description: " + yamlStr("Agent Data Studio read-only tool") + "\n")
	b.WriteString("parameters:\n")
	for _, d := range defs {
		pt := "string"
		if d.Type == "integer" {
			pt = "integer"
		} else if d.Type == "number" || d.Type == "float" {
			pt = "float"
		} else if d.Type == "boolean" {
			pt = "boolean"
		}
		b.WriteString("  - name: " + yamlStr(d.Name) + "\n")
		b.WriteString("    type: " + pt + "\n")
		b.WriteString("    description: " + yamlStr(d.Description) + "\n")
	}
	// Toolbox declares parameters positionally for PostgreSQL ($1..$n). Our
	// compiled SQL uses $n in first-occurrence order and ordered matches it.
	b.WriteString("statement: " + yamlStr(sqlText) + "\n")
	b.WriteString("---\n")
	b.WriteString("kind: toolset\nname: ads\n")
	b.WriteString("tools:\n  - " + yamlStr(toolName) + "\n")
	_ = originalSQL
	return b.String()
}

// parseToolboxRows parses the JSON array printed by `toolbox invoke`, keeping
// deterministic column order from the first row object.
func parseToolboxRows(stdout string) ([]model.Row, []model.Column, error) {
	trimmed := strings.TrimSpace(stdout)
	var raw json.RawMessage
	found := false
	for i := 0; i < len(trimmed); i++ {
		if trimmed[i] != '[' && trimmed[i] != '{' {
			continue
		}
		dec := json.NewDecoder(strings.NewReader(trimmed[i:]))
		dec.UseNumber()
		if err := dec.Decode(&raw); err == nil {
			found = true
			break
		}
	}
	if !found {
		return nil, nil, fmt.Errorf("输出中没有可解析的 JSON 数据")
	}
	text := strings.TrimSpace(string(raw))
	var rows []map[string]any
	if strings.HasPrefix(text, "{") {
		var obj map[string]any
		d := json.NewDecoder(strings.NewReader(text))
		d.UseNumber()
		if err := d.Decode(&obj); err != nil {
			return nil, nil, err
		}
		if list, ok := obj["rows"].([]any); ok {
			for _, item := range list {
				if m, ok := item.(map[string]any); ok {
					rows = append(rows, normalizeJSONMap(m))
				}
			}
		} else if list, ok := obj["data"].([]any); ok {
			for _, item := range list {
				if m, ok := item.(map[string]any); ok {
					rows = append(rows, normalizeJSONMap(m))
				}
			}
		} else {
			rows = []map[string]any{normalizeJSONMap(obj)}
		}
	} else {
		d := json.NewDecoder(strings.NewReader(text))
		d.UseNumber()
		if err := d.Decode(&rows); err != nil {
			return nil, nil, err
		}
		for i := range rows {
			rows[i] = normalizeJSONMap(rows[i])
		}
	}
	// Determine column order from the first row keys; for deterministic output
	// across map iteration, prefer sorted columns if no order info exists.
	colSet := map[string]string{}
	for _, r := range rows {
		for k, v := range r {
			if _, ok := colSet[k]; !ok {
				colSet[k] = jsonTypeName(v)
			}
		}
	}
	keys := make([]string, 0, len(colSet))
	if len(rows) > 0 {
		// Try to preserve original JSON key order of first row.
		keys = orderedKeys(raw)
	}
	if len(keys) == 0 {
		for k := range colSet {
			keys = append(keys, k)
		}
		sort.Strings(keys)
	}
	cols := make([]model.Column, 0, len(keys))
	for _, k := range keys {
		cols = append(cols, model.Column{Name: k, Type: colSet[k], Nullable: true})
	}
	out := make([]model.Row, len(rows))
	for i, r := range rows {
		out[i] = model.Row(r)
	}
	return out, cols, nil
}

func normalizeJSONMap(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		switch n := v.(type) {
		case json.Number:
			if i, err := n.Int64(); err == nil {
				out[k] = i
			} else if f, err := n.Float64(); err == nil {
				out[k] = f
			} else {
				out[k] = n.String()
			}
		case map[string]any:
			out[k] = normalizeJSONMap(n)
		default:
			out[k] = v
		}
	}
	return out
}

func jsonTypeName(v any) string {
	switch v.(type) {
	case int64, int:
		return "BIGINT"
	case float64:
		return "DOUBLE"
	case bool:
		return "BOOLEAN"
	case nil:
		return "NULL"
	default:
		return "VARCHAR"
	}
}

func orderedKeys(raw json.RawMessage) []string {
	text := strings.TrimSpace(string(raw))
	if strings.HasPrefix(text, "[") {
		var arr []json.RawMessage
		if json.Unmarshal([]byte(text), &arr) == nil && len(arr) > 0 {
			return objectKeys(arr[0])
		}
	}
	if strings.HasPrefix(text, "{") {
		return objectKeys(raw)
	}
	return nil
}

func objectKeys(raw json.RawMessage) []string {
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		return nil
	}
	keys := []string{}
	for dec.More() {
		kt, err := dec.Token()
		if err != nil {
			break
		}
		if key, ok := kt.(string); ok {
			keys = append(keys, key)
		}
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			break
		}
	}
	return keys
}

// QuerySaved runs a read-only ad-hoc query using the stored connection ref.
func QuerySaved(ctx context.Context, c model.Connection, dataDir, sqlText string, bindings map[string]any, maxRows int) (engine.QueryResult, error) {
	password, err := ResolveSecret(c.SecretRef, dataDir, "")
	if err != nil {
		return engine.QueryResult{}, err
	}
	return QueryPreview(ctx, c, password, sqlText, bindings, maxRows)
}
