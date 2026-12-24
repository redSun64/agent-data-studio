package engine

import (
	"fmt"
	"strings"
	"unicode"

	"github.com/redSun64/agent-data-studio/internal/model"
)

type sqlToken struct {
	kind string // word, ident, string, punct
	text string
	raw  string
}

// tokenizeSQL strips comments and classifies identifiers/strings so keyword and
// function checks cannot be bypassed with comments, quoted identifiers or
// string-literal tricks.
func tokenizeSQL(sql string) []sqlToken {
	var out []sqlToken
	i := 0
	for i < len(sql) {
		c := sql[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f':
			i++
		case c == '-' && i+1 < len(sql) && sql[i+1] == '-':
			i += 2
			for i < len(sql) && sql[i] != '\n' {
				i++
			}
		case c == '/' && i+1 < len(sql) && sql[i+1] == '*':
			i += 2
			for i+1 < len(sql) && !(sql[i] == '*' && sql[i+1] == '/') {
				i++
			}
			if i+1 < len(sql) {
				i += 2
			} else {
				i = len(sql)
			}
		case c == '\'':
			start := i
			i++
			for i < len(sql) {
				if sql[i] == '\'' {
					if i+1 < len(sql) && sql[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			out = append(out, sqlToken{kind: "string", text: sql[start:i], raw: sql[start:i]})
		case c == '"' || c == '`':
			quote := c
			start := i
			i++
			var sb strings.Builder
			for i < len(sql) {
				if sql[i] == quote {
					if i+1 < len(sql) && sql[i+1] == quote {
						sb.WriteByte(quote)
						i += 2
						continue
					}
					i++
					break
				}
				sb.WriteByte(sql[i])
				i++
			}
			out = append(out, sqlToken{kind: "ident", text: sb.String(), raw: sql[start:i]})
		case c == ':' && i+1 < len(sql) && sql[i+1] == ':':
			out = append(out, sqlToken{kind: "punct", text: "::", raw: "::"})
			i += 2
		case c == ';':
			out = append(out, sqlToken{kind: "punct", text: ";", raw: ";"})
			i++
		case c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c >= 0x80:
			start := i
			for i < len(sql) {
				r := rune(sql[i])
				if sql[i] < 0x80 {
					if sql[i] == '_' || (sql[i] >= 'a' && sql[i] <= 'z') || (sql[i] >= 'A' && sql[i] <= 'Z') || (sql[i] >= '0' && sql[i] <= '9') {
						i++
						continue
					}
					break
				}
				if unicode.IsLetter(r) || unicode.IsDigit(r) {
					i++
					continue
				}
				break
			}
			out = append(out, sqlToken{kind: "word", text: sql[start:i], raw: sql[start:i]})
		default:
			out = append(out, sqlToken{kind: "punct", text: string(c), raw: string(c)})
			i++
		}
	}
	return out
}

var forbiddenWords = map[string]struct{}{
	"attach": {}, "detach": {}, "copy": {}, "install": {}, "load": {}, "pragma": {}, "set": {}, "reset": {},
	"call": {}, "export": {}, "import": {}, "create": {}, "insert": {}, "update": {}, "delete": {}, "drop": {},
	"alter": {}, "truncate": {}, "merge": {}, "grant": {}, "revoke": {}, "checkpoint": {}, "vacuum": {},
	"use": {}, "execute": {}, "prepare": {}, "deallocate": {}, "describe": {}, "summarize": {}, "into": {},
	"read_csv": {}, "read_csv_auto": {}, "read_parquet": {}, "parquet_scan": {}, "parquet_metadata": {},
	"parquet_schema": {}, "read_json": {}, "read_json_auto": {}, "read_ndjson": {}, "read_ndjson_auto": {},
	"glob": {}, "read_blob": {}, "read_text": {}, "sqlite_scan": {}, "sqlite_attach": {}, "postgres_scan": {},
	"postgres_attach": {}, "mysql_scan": {}, "iceberg_scan": {}, "delta_scan": {}, "st_read": {}, "http_get": {},
	"httpfs": {}, "getenv": {}, "query": {}, "query_table": {}, "current_setting": {}, "system": {},
	"shell": {}, "write_file": {}, "read_file": {}, "sniff_csv": {}, "parquet_file_metadata": {},
	// Cross-dialect filesystem / OS / dangerous procedural escapes.
	"outfile": {}, "dumpfile": {}, "load_file": {}, "sleep": {}, "benchmark": {},
	"get_lock": {}, "release_lock": {}, "openrowset": {}, "openquery": {}, "opendatasource": {},
	"openxml": {}, "waitfor": {}, "xp_cmdshell": {}, "sp_executesql": {}, "exec": {},
	"bulk": {}, "pg_read_file": {}, "pg_read_binary_file": {}, "pg_ls_dir": {}, "pg_stat_file": {},
	"lo_import": {}, "lo_export": {}, "lo_get": {}, "lo_put": {}, "lo_unlink": {}, "dblink": {},
	"begin": {}, "start": {}, "commit": {}, "rollback": {}, "savepoint": {}, "lock": {}, "unlock": {},
	"rename": {}, "show": {}, "handler": {}, "load_file_local": {},
}

// ValidateSQL is the read-only guard applied before every user SQL statement.
func ValidateSQL(sql string) error {
	trimmed := strings.TrimSpace(sql)
	if trimmed == "" {
		return fmt.Errorf("SQL 不能为空")
	}
	if strings.HasSuffix(trimmed, ";") {
		trimmed = strings.TrimSpace(trimmed[:len(trimmed)-1])
	}
	// MySQL executable comments can hide statements/functions from simple
	// tokenizers while still running on the server; reject them outright.
	if hasExecutableComment(trimmed) {
		return fmt.Errorf("只读查询禁止使用版本注释或可执行注释")
	}
	toks := tokenizeSQL(trimmed)
	if len(toks) == 0 {
		return fmt.Errorf("SQL 不能为空")
	}
	if toks[0].kind != "word" {
		return fmt.Errorf("仅支持 SELECT 或 WITH 查询")
	}
	first := strings.ToLower(toks[0].text)
	if first != "select" && first != "with" {
		return fmt.Errorf("仅支持 SELECT 或 WITH 查询")
	}
	for _, t := range toks {
		if t.kind == "punct" && t.text == ";" {
			return fmt.Errorf("仅支持单条只读查询")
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

// CompileParams rewrites :name binds into positional ? placeholders, keeping
// string literals/comments intact, and returns bound arguments in order.
func CompileParams(sql string, bindings map[string]any) (string, []any, error) {
	var out strings.Builder
	var args []any
	i := 0
	last := 0
	for i < len(sql) {
		c := sql[i]
		switch {
		case c == '-' && i+1 < len(sql) && sql[i+1] == '-':
			i += 2
			for i < len(sql) && sql[i] != '\n' {
				i++
			}
		case c == '/' && i+1 < len(sql) && sql[i+1] == '*':
			i += 2
			for i+1 < len(sql) && !(sql[i] == '*' && sql[i+1] == '/') {
				i++
			}
			if i+1 < len(sql) {
				i += 2
			} else {
				i = len(sql)
			}
		case c == '\'':
			i++
			for i < len(sql) {
				if sql[i] == '\'' {
					if i+1 < len(sql) && sql[i+1] == '\'' {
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
			for i < len(sql) {
				if sql[i] == q {
					if i+1 < len(sql) && sql[i+1] == q {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
		case c == ':' && i+1 < len(sql) && sql[i+1] == ':':
			i += 2
		case c == ':' && i+1 < len(sql):
			j := i + 1
			if j < len(sql) && (sql[j] == '_' || (sql[j] >= 'a' && sql[j] <= 'z') || (sql[j] >= 'A' && sql[j] <= 'Z')) {
				for j < len(sql) {
					if sql[j] == '_' || (sql[j] >= 'a' && sql[j] <= 'z') || (sql[j] >= 'A' && sql[j] <= 'Z') || (sql[j] >= '0' && sql[j] <= '9') {
						j++
						continue
					}
					break
				}
				name := sql[i+1 : j]
				v, ok := lookupCaseInsensitive(bindings, name)
				if !ok {
					return "", nil, fmt.Errorf("缺少绑定参数 %s", name)
				}
				out.WriteString(sql[last:i])
				out.WriteByte('?')
				args = append(args, v)
				last = j
				i = j
				continue
			}
			i++
		default:
			i++
		}
	}
	out.WriteString(sql[last:])
	return out.String(), args, nil
}

func lookupCaseInsensitive(m map[string]any, name string) (any, bool) {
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

// DetectInputs returns workspace asset IDs referenced by table-like tokens in
// SQL (both bare and schema-qualified identifiers).
func DetectInputs(sql string, assets []model.Asset) []string {
	toks := tokenizeSQL(sql)
	seen := map[string]bool{}
	ids := map[string]bool{}
	for i := 0; i < len(toks); i++ {
		if toks[i].kind != "word" && toks[i].kind != "ident" {
			continue
		}
		name := strings.ToLower(toks[i].text)
		if i+2 < len(toks) && toks[i+1].kind == "punct" && toks[i+1].text == "." && (toks[i+2].kind == "word" || toks[i+2].kind == "ident") {
			schema := name
			tbl := strings.ToLower(toks[i+2].text)
			for _, a := range assets {
				if strings.ToLower(a.Schema) == schema && strings.ToLower(a.Name) == tbl && !seen[a.ID] {
					seen[a.ID] = true
					ids[a.ID] = true
				}
			}
			i += 2
			continue
		}
		for _, a := range assets {
			if strings.ToLower(a.Name) == name && !seen[a.ID] {
				seen[a.ID] = true
				ids[a.ID] = true
			}
		}
	}
	out := make([]string, 0, len(ids))
	for _, a := range assets {
		if ids[a.ID] {
			out = append(out, a.ID)
		}
	}
	return out
}

// MySQL and MariaDB both support executable block comments.
func hasExecutableComment(s string) bool {
	return strings.Contains(s, "/*!") || strings.Contains(strings.ToUpper(s), "/*M!")
}
