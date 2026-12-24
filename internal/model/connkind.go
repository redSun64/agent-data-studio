package model

import (
	"fmt"
	"strings"
)

// Dialect families supported by the production external-connection path.
// Compatibility engines (Kingbase/KES PostgreSQL mode, OceanBase MySQL mode)
// reuse the corresponding family driver and dialect, while Kind keeps the
// original connector identity visible to the UI and audit log.
const (
	FamilyPostgreSQL = "postgresql"
	FamilyMySQL      = "mysql"
	FamilySQLServer  = "sqlserver"
)

type KindSpec struct {
	Kind            string
	Family          string
	Dialect         string
	DefaultPort     int
	DefaultSchema   string
	Supported       bool
	Compatibility   bool
	CompatibilityOf string
	Boundary        string
}

var kindSpecs = map[string]KindSpec{
	"postgres":  {Kind: "postgres", Family: FamilyPostgreSQL, Dialect: "postgres", DefaultPort: 5432, DefaultSchema: "public", Supported: true},
	"kingbase":  {Kind: "kingbase", Family: FamilyPostgreSQL, Dialect: "postgres", DefaultPort: 54321, DefaultSchema: "public", Supported: true, Compatibility: true, CompatibilityOf: "PostgreSQL", Boundary: "仅支持 Kingbase/KES PostgreSQL 兼容模式；Oracle 兼容语法未接入"},
	"mysql":     {Kind: "mysql", Family: FamilyMySQL, Dialect: "mysql", DefaultPort: 3306, DefaultSchema: "", Supported: true, Boundary: "同时覆盖 MySQL 与 MariaDB 通用协议；驱动特有函数/DDL 未做专门适配"},
	"oceanbase": {Kind: "oceanbase", Family: FamilyMySQL, Dialect: "mysql", DefaultPort: 2881, DefaultSchema: "", Supported: true, Compatibility: true, CompatibilityOf: "MySQL", Boundary: "仅支持 OceanBase MySQL 模式；Oracle 模式未接入"},
	"sqlserver": {Kind: "sqlserver", Family: FamilySQLServer, Dialect: "sqlserver", DefaultPort: 1433, DefaultSchema: "dbo", Supported: true, Boundary: "仅支持 SQL Server 原生驱动；无会话级只读事务，依赖只读账号权限 + SQL 校验"},
}

// NormalizeKind maps aliases used by operators onto the canonical connector kind.
func NormalizeKind(kind string) string {
	k := strings.ToLower(strings.TrimSpace(kind))
	switch k {
	case "mariadb":
		return "mysql"
	case "mssql", "sql server", "sql-server":
		return "sqlserver"
	case "postgresql", "pg":
		return "postgres"
	case "kes", "kingbasees":
		return "kingbase"
	case "ob", "oceanbase_mysql":
		return "oceanbase"
	case "dameng", "dm8":
		return "dm"
	}
	return k
}

func LookupKind(kind string) (KindSpec, bool) {
	spec, ok := kindSpecs[NormalizeKind(kind)]
	return spec, ok
}

// FamilyOfKind returns the canonical dialect family for stored/known kinds.
func FamilyOfKind(kind string) string {
	k := NormalizeKind(kind)
	if spec, ok := kindSpecs[k]; ok {
		return spec.Family
	}
	switch k {
	case "oracle", "dm":
		return "oracle"
	case "redis", "valkey":
		return "redis"
	case "http":
		return "http"
	case "duckdb":
		return "duckdb"
	case "clickhouse":
		return "clickhouse"
	default:
		return ""
	}
}

func FamilyOfConnection(c Connection) string {
	if f := FamilyOfKind(c.Kind); f != "" {
		return f
	}
	if c.Dialect == "postgres" {
		return FamilyPostgreSQL
	}
	if c.Dialect == "mysql" {
		return FamilyMySQL
	}
	if c.Dialect == "sqlserver" {
		return FamilySQLServer
	}
	return ""
}

func IsSupportedKind(kind string) bool {
	spec, ok := LookupKind(kind)
	return ok && spec.Supported
}

func IsSupportedFamily(family string) bool {
	return family == FamilyPostgreSQL || family == FamilyMySQL || family == FamilySQLServer
}

// NormalizeConnection derives canonical Kind/Dialect/Family and safe defaults.
func NormalizeConnection(c *Connection) error {
	kind := NormalizeKind(c.Kind)
	if kind == "" {
		kind = "postgres"
	}
	c.Kind = kind
	c.Family = FamilyOfKind(kind)
	spec, ok := LookupKind(kind)
	if !ok || !spec.Supported {
		return fmt.Errorf("当前版本生产模式仅支持 PostgreSQL/Kingbase、MySQL/MariaDB/OceanBase 和 SQL Server 外部连接，不支持 %s（原型目录未接入真实执行）", c.Kind)
	}
	c.Dialect = spec.Dialect
	if c.Port == 0 {
		c.Port = spec.DefaultPort
	}
	if strings.TrimSpace(c.Schema) == "" {
		switch spec.Family {
		case FamilyPostgreSQL:
			c.Schema = "public"
		case FamilyMySQL:
			c.Schema = strings.TrimSpace(c.Database)
		case FamilySQLServer:
			c.Schema = "dbo"
		}
	}
	if strings.TrimSpace(c.SSLMode) == "" {
		if spec.Family == FamilySQLServer {
			c.SSLMode = "require"
		} else {
			c.SSLMode = "prefer"
		}
	}
	c.SSLMode = strings.ToLower(strings.TrimSpace(c.SSLMode))
	if err := ValidateTLSMode(c.Family, c.SSLMode); err != nil {
		return err
	}
	return nil
}

func ValidateTLSMode(family, mode string) error {
	m := strings.ToLower(strings.TrimSpace(mode))
	if m == "" {
		return nil
	}
	switch family {
	case FamilyPostgreSQL, FamilyMySQL:
		switch m {
		case "disable", "prefer", "require", "verify-full":
			return nil
		}
		return fmt.Errorf("TLS 模式 %q 不受支持；可选 disable / prefer / require / verify-full", mode)
	case FamilySQLServer:
		switch m {
		case "disable", "require", "verify-full":
			return nil
		}
		return fmt.Errorf("SQL Server TLS 模式仅支持 disable / require / verify-full（不支持 %q）", mode)
	default:
		return fmt.Errorf("数据源家族 %s 不支持外部连接", family)
	}
}

// DefaultSchemaFor returns the family-specific default schema/database used by
// metadata browsing and sync jobs.
func DefaultSchemaFor(c Connection) string {
	switch FamilyOfConnection(c) {
	case FamilyPostgreSQL:
		return "public"
	case FamilySQLServer:
		return "dbo"
	case FamilyMySQL:
		if strings.TrimSpace(c.Schema) != "" {
			return c.Schema
		}
		return strings.TrimSpace(c.Database)
	default:
		if strings.TrimSpace(c.Schema) != "" {
			return c.Schema
		}
		return "public"
	}
}
