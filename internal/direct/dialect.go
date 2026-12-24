package direct

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/redSun64/agent-data-studio/internal/model"
)

func connFamily(c model.Connection) string {
	f := c.Family
	if f == "" {
		f = model.FamilyOfConnection(c)
	}
	return f
}

func quoteIdentFor(family, s string) string {
	switch family {
	case model.FamilyMySQL:
		return "`" + strings.ReplaceAll(s, "`", "``") + "`"
	case model.FamilySQLServer:
		return "[" + strings.ReplaceAll(s, "]", "]]") + "]"
	default:
		return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
	}
}

func queryTimeout(c model.Connection, fallback time.Duration) time.Duration {
	sec := c.QueryTimeoutSec
	if sec <= 0 {
		return fallback
	}
	if sec > 120 {
		sec = 120
	}
	return time.Duration(sec) * time.Second
}

func pgURL(c model.Connection, password string) string {
	u := url.URL{Scheme: "postgres", Host: net.JoinHostPort(c.Host, strconv.Itoa(c.Port)), Path: "/" + c.Database}
	u.User = url.UserPassword(c.Username, password)
	q := u.Query()
	ssl := strings.ToLower(strings.TrimSpace(c.SSLMode))
	if ssl == "" {
		ssl = "prefer"
	}
	q.Set("sslmode", ssl)
	q.Set("connect_timeout", "5")
	u.RawQuery = q.Encode()
	return u.String()
}

func mysqlDSN(c model.Connection, password string) (string, error) {
	cfg := mysql.NewConfig()
	cfg.User = c.Username
	cfg.Passwd = password
	cfg.Net = "tcp"
	cfg.Addr = net.JoinHostPort(c.Host, strconv.Itoa(c.Port))
	cfg.DBName = c.Database
	cfg.ParseTime = true
	cfg.Loc = time.UTC
	cfg.Timeout = 5 * time.Second
	rt := queryTimeout(c, 15*time.Second)
	cfg.ReadTimeout = rt
	cfg.WriteTimeout = rt
	cfg.MultiStatements = false
	cfg.InterpolateParams = false
	cfg.AllowNativePasswords = true
	cfg.Params = map[string]string{"charset": "utf8mb4"}
	ssl := strings.ToLower(strings.TrimSpace(c.SSLMode))
	if ssl == "" {
		ssl = "prefer"
	}
	switch ssl {
	case "disable":
		cfg.TLSConfig = "false"
	case "prefer":
		cfg.TLSConfig = "preferred"
	case "require":
		cfg.TLSConfig = "skip-verify"
	case "verify-full":
		cfg.TLSConfig = "true"
	default:
		return "", fmt.Errorf("不支持的 MySQL TLS 模式 %q", c.SSLMode)
	}
	return cfg.FormatDSN(), nil
}

func mssqlURL(c model.Connection, password string) (string, error) {
	u := url.URL{Scheme: "sqlserver", Host: net.JoinHostPort(c.Host, strconv.Itoa(c.Port))}
	u.User = url.UserPassword(c.Username, password)
	q := u.Query()
	q.Set("database", c.Database)
	q.Set("app name", "agent-data-studio")
	q.Set("connection timeout", "5")
	q.Set("dial timeout", "5")
	ssl := strings.ToLower(strings.TrimSpace(c.SSLMode))
	if ssl == "" {
		ssl = "require"
	}
	switch ssl {
	case "disable":
		q.Set("encrypt", "disable")
	case "require":
		// Encrypt the session, but do not require certificate validation.
		q.Set("encrypt", "true")
		q.Set("TrustServerCertificate", "true")
	case "verify-full":
		// Encrypt and validate the server certificate + hostname.
		q.Set("encrypt", "true")
		q.Set("TrustServerCertificate", "false")
	default:
		return "", fmt.Errorf("SQL Server 不支持 TLS 模式 %q", c.SSLMode)
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// compileNamed replaces :name bindings with the target dialect's positional
// placeholders. Bound values are returned separately and are never spliced
// into SQL text.
func compileNamed(sqlText string, bindings map[string]any, family string) (string, []string, []any, error) {
	var out strings.Builder
	var ordered []string
	var args []any
	index := map[string]int{}
	lowerIndex := map[string]int{}
	i, last := 0, 0
	for i < len(sqlText) {
		c := sqlText[i]
		switch {
		case c == '-' && i+1 < len(sqlText) && sqlText[i+1] == '-':
			i += 2
			for i < len(sqlText) && sqlText[i] != '\n' {
				i++
			}
		case c == '#' && family == model.FamilyMySQL:
			i++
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
				if sqlText[i] == '\\' && family == model.FamilyMySQL && i+1 < len(sqlText) {
					i += 2
					continue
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
		case c == '[' && family == model.FamilySQLServer:
			i++
			for i < len(sqlText) {
				if sqlText[i] == ']' {
					if i+1 < len(sqlText) && sqlText[i+1] == ']' {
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
			v, found := lookupBinding(bindings, name)
			switch family {
			case model.FamilyMySQL:
				if !found {
					return "", nil, nil, fmt.Errorf("缺少绑定参数 %s", name)
				}
				if _, seen := lowerIndex[strings.ToLower(name)]; !seen {
					lowerIndex[strings.ToLower(name)] = len(ordered) + 1
					ordered = append(ordered, name)
				}
				out.WriteString(sqlText[last:i])
				out.WriteByte('?')
				args = append(args, v)
			default:
				prefix := "$"
				if family == model.FamilySQLServer {
					prefix = "@p"
				}
				n, ok := index[name]
				if !ok && found {
					if nv, seen := lowerIndex[strings.ToLower(name)]; seen {
						n, ok = nv, true
					}
				}
				if !ok {
					if !found {
						return "", nil, nil, fmt.Errorf("缺少绑定参数 %s", name)
					}
					n = len(ordered) + 1
					index[name] = n
					lowerIndex[strings.ToLower(name)] = n
					ordered = append(ordered, name)
					args = append(args, v)
				} else if !found {
					// Case-insensitive reuse of an already-bound parameter.
				}
				out.WriteString(sqlText[last:i])
				out.WriteString(prefix + strconv.Itoa(n))
			}
			last = j
			i = j
			continue
		default:
			i++
		}
	}
	out.WriteString(sqlText[last:])
	return out.String(), ordered, args, nil
}
