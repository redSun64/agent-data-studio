package direct

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
)

func TestCompileNamedByDialect(t *testing.T) {
	bindings := map[string]any{"id": 7, "name": "O'Reilly; DROP TABLE x"}
	cases := []struct {
		family string
		want   string
		args   int
	}{
		{"postgresql", "SELECT $1, $2, $1", 2},
		{"mysql", "SELECT ?, ?, ?", 3},
		{"sqlserver", "SELECT @p1, @p2, @p1", 2},
	}
	for _, tc := range cases {
		got, ordered, args, err := compileNamed("SELECT :id, :name, :id", bindings, tc.family)
		if err != nil {
			t.Fatalf("%s compile: %v", tc.family, err)
		}
		if got != tc.want {
			t.Fatalf("%s got %q want %q", tc.family, got, tc.want)
		}
		if len(args) != tc.args || len(ordered) != 2 {
			t.Fatalf("%s args/ordered mismatch: %v %v", tc.family, args, ordered)
		}
		if strings.Contains(got, "DROP TABLE") || strings.Contains(got, "O'Reilly") {
			t.Fatalf("%s bound value leaked into SQL: %q", tc.family, got)
		}
	}
}

func TestCompileNamedIgnoresLiteralsAndComments(t *testing.T) {
	got, _, args, err := compileNamed("SELECT ':skip', :id::int -- :missing\n/* :missing */", map[string]any{"id": 1}, "postgresql")
	if err != nil {
		t.Fatal(err)
	}
	if got != "SELECT ':skip', $1::int -- :missing\n/* :missing */" {
		t.Fatalf("unexpected compile: %q", got)
	}
	if len(args) != 1 {
		t.Fatalf("expected 1 arg, got %v", args)
	}
	if _, _, _, err := compileNamed("SELECT :missing", map[string]any{}, "mysql"); err == nil {
		t.Fatal("expected missing binding error")
	}
}

func TestDSNTLSModes(t *testing.T) {
	c := model.Connection{Kind: "mysql", Family: model.FamilyMySQL, Host: "db.example", Port: 3306, Database: "app", Username: "u"}
	cases := map[string]string{"disable": "tls=false", "prefer": "tls=preferred", "require": "tls=skip-verify", "verify-full": "tls=true"}
	for mode, want := range cases {
		c.SSLMode = mode
		dsn, err := mysqlDSN(c, "secret")
		if err != nil {
			t.Fatalf("mysql %s: %v", mode, err)
		}
		if !strings.Contains(dsn, want) {
			t.Fatalf("mysql %s: dsn %q missing %q", mode, dsn, want)
		}
	}
	m := model.Connection{Kind: "sqlserver", Family: model.FamilySQLServer, Host: "db.example", Port: 1433, Database: "app", Username: "u"}
	for mode, want := range map[string]string{"disable": "encrypt=disable", "require": "TrustServerCertificate=true", "verify-full": "TrustServerCertificate=false"} {
		m.SSLMode = mode
		dsn, err := mssqlURL(m, "secret")
		if err != nil {
			t.Fatalf("mssql %s: %v", mode, err)
		}
		if !strings.Contains(dsn, want) {
			t.Fatalf("mssql %s: url %q missing %q", mode, dsn, want)
		}
	}
}

func TestResolveSecretRejectsTraversalAndReadsRegularFile(t *testing.T) {
	dir := t.TempDir()
	secrets := filepath.Join(dir, "secrets")
	if err := os.MkdirAll(secrets, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(secrets, "db_pw"), []byte("pw\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := ResolveSecret("secret://db_pw", dir, ""); err != nil || got != "pw" {
		t.Fatalf("expected file secret, got %q %v", got, err)
	}
	for _, ref := range []string{"secret://../escape", "secret://a/../../escape", "secret://sub/pw"} {
		if _, err := ResolveSecret(ref, dir, ""); err == nil {
			t.Fatalf("expected traversal/missing rejection for %s", ref)
		}
	}
	if _, err := ResolveSecret("plaintext-password", dir, ""); err == nil {
		t.Fatal("expected plaintext secret ref rejection")
	}
}

func TestSQLGuardSingleStatementAndFiles(t *testing.T) {
	bad := []string{
		"SELECT 1; SELECT 2",
		"SELECT * FROM users INTO OUTFILE '/tmp/x'",
		"SELECT LOAD_FILE('/etc/passwd')",
		"SELECT 1 /*! ; DROP TABLE x */",
		"SELECT pg_read_file('/etc/passwd')",
		"SELECT * FROM OPENROWSET('SQLNCLI','x','y')",
		"WITH x AS (SELECT 1) DELETE FROM t",
	}
	for _, sql := range bad {
		if err := engine.ValidateSQL(sql); err == nil {
			t.Fatalf("expected SQL guard rejection: %s", sql)
		}
	}
	if err := engine.ValidateSQL("SELECT * FROM `orders` WHERE id = ?;"); err != nil {
		t.Fatalf("valid query rejected: %v", err)
	}
}

func TestNormalizeConnectionFamilies(t *testing.T) {
	cfg := model.Connection{Name: "ob", Kind: "oceanbase", Host: "h", Username: "u", Database: "app", Purpose: "direct", SecretRef: "env:ADS_OB_PW"}
	if err := model.NormalizeConnection(&cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.Family != model.FamilyMySQL || cfg.Dialect != "mysql" || cfg.Port != 2881 || cfg.Schema != "app" {
		t.Fatalf("unexpected oceanbase normalization: %+v", cfg)
	}
	kb := model.Connection{Kind: "kingbase", Host: "h", Username: "u", Database: "app", Purpose: "direct"}
	if err := model.NormalizeConnection(&kb); err != nil {
		t.Fatal(err)
	}
	if kb.Family != model.FamilyPostgreSQL || kb.Dialect != "postgres" || kb.Port != 54321 || kb.Schema != "public" {
		t.Fatalf("unexpected kingbase normalization: %+v", kb)
	}
	ms := model.Connection{Kind: "sqlserver", Host: "h", Username: "u", Database: "app", Purpose: "direct"}
	if err := model.NormalizeConnection(&ms); err != nil {
		t.Fatal(err)
	}
	if ms.Family != model.FamilySQLServer || ms.Dialect != "sqlserver" || ms.Port != 1433 || ms.Schema != "dbo" || ms.SSLMode != "require" {
		t.Fatalf("unexpected sqlserver normalization: %+v", ms)
	}
	if err := model.ValidateTLSMode(model.FamilySQLServer, "prefer"); err == nil {
		t.Fatal("expected SQL Server prefer TLS rejection")
	}
	proto := model.Connection{Kind: "oracle", Host: "h", Username: "u", Database: "orcl", Purpose: "direct"}
	if err := model.NormalizeConnection(&proto); err == nil {
		t.Fatal("expected prototype connector rejection in production")
	}
}
