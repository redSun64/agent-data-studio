package api

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

type licenseEntry struct {
	Name    string `json:"name"`
	Module  string `json:"module"`
	License string `json:"license"`
	Role    string `json:"role"`
}

func dependencyLicenses() []licenseEntry {
	return []licenseEntry{
		{Name: "Go", Module: "go", License: "BSD-3-Clause", Role: "runtime"},
		{Name: "chi", Module: "github.com/go-chi/chi/v5", License: "MIT", Role: "HTTP router"},
		{Name: "goose", Module: "github.com/pressly/goose/v3", License: "MIT", Role: "SQLite migrations"},
		{Name: "modernc sqlite", Module: "modernc.org/sqlite", License: "BSD-3-Clause", Role: "control plane driver"},
		{Name: "go-duckdb", Module: "github.com/marcboeker/go-duckdb/v2", License: "MIT", Role: "DuckDB Go driver"},
		{Name: "DuckDB", Module: "duckdb", License: "MIT", Role: "analytics engine"},
		{Name: "MCP Go SDK", Module: "github.com/modelcontextprotocol/go-sdk", License: "MIT", Role: "MCP server/client"},
		{Name: "Dagster OSS", Module: "dagster==1.13.35", License: "Apache-2.0", Role: "production DAG orchestration and asset scheduling"},
		{Name: "robfig/cron", Module: "github.com/robfig/cron/v3", License: "MIT", Role: "cron schedule calculation"},
		{Name: "yaml.v3", Module: "gopkg.in/yaml.v3", License: "MIT/Apache-2.0", Role: "ads.io/v1 YAML parsing"},
		{Name: "aws-sdk-go-v2", Module: "github.com/aws/aws-sdk-go-v2", License: "Apache-2.0", Role: "S3 compatible storage"},
		{Name: "pgx", Module: "github.com/jackc/pgx/v5", License: "MIT", Role: "PostgreSQL client"},
		{Name: "go-sql-driver/mysql", Module: "github.com/go-sql-driver/mysql", License: "MPL-2.0", Role: "MySQL/MariaDB client"},
		{Name: "go-mssqldb", Module: "github.com/microsoft/go-mssqldb", License: "MIT", Role: "SQL Server client"},
		{Name: "excelize", Module: "github.com/xuri/excelize/v2", License: "BSD-3-Clause", Role: "XLSX parsing"},
		{Name: "React", Module: "react", License: "MIT", Role: "web UI"},
		{Name: "Vite", Module: "vite", License: "MIT", Role: "web build"},
		{Name: "Tailwind CSS", Module: "tailwindcss", License: "MIT", Role: "web styling"},
		{Name: "Radix UI", Module: "@radix-ui/*", License: "MIT", Role: "UI primitives"},
		{Name: "Lucide", Module: "lucide-react", License: "ISC", Role: "icons"},
		{Name: "Monaco Editor", Module: "monaco-editor", License: "MIT", Role: "code editor"},
		{Name: "React Flow", Module: "@xyflow/react", License: "MIT", Role: "DAG canvas"},
		{Name: "dbt Core / dbt-duckdb", Module: "dbt-core, dbt-duckdb", License: "Apache-2.0", Role: "model build runtime"},
		{Name: "dlt", Module: "dlt", License: "Apache-2.0", Role: "EL ingestion runtime"},
		{Name: "PyMySQL", Module: "PyMySQL", License: "MIT", Role: "MySQL sync driver"},
		{Name: "pymssql", Module: "pymssql", License: "LGPL-2.1", Role: "SQL Server sync driver"},
		{Name: "DuckLake extension", Module: "duckdb ducklake/sqlite", License: "MIT", Role: "table catalog and snapshots"},
	}
}

func (s *Server) handleSystemInfo(w http.ResponseWriter, r *http.Request) {
	var schemaVersion int
	_ = s.store.DB().QueryRowContext(r.Context(), `SELECT COALESCE(MAX(version_id), 0) FROM goose_db_version`).Scan(&schemaVersion)
	writeJSON(w, http.StatusOK, map[string]any{
		"version":       s.cfg.Version,
		"commit":        s.cfg.BuildCommit,
		"goVersion":     runtime.Version(),
		"os":            runtime.GOOS + "/" + runtime.GOARCH,
		"controlPlane":  "sqlite",
		"schemaVersion": schemaVersion,
		"limits": map[string]any{
			"maxUploadMB":       s.cfg.MaxUploadMB,
			"maxConcurrentRuns": s.cfg.MaxConcurrentRuns,
			"runHistoryLimit":   s.cfg.RunLogRetention,
			"maxWorkflows":      200,
			"maxWorkflowSteps":  100,
		},
		"licenses": dependencyLicenses(),
	})
}

// handleBackup streams a consistent SQLite snapshot using VACUUM INTO. The
// immutable Parquet asset files remain under ADS_DATA_DIR/workspaces and are
// backed up with the data directory (see docs/PHASE3_REPORT.md).
func (s *Server) handleBackup(w http.ResponseWriter, r *http.Request) {
	p := principalFrom(r)
	if !(p.Local || p.Admin) {
		writeError(w, http.StatusForbidden, "forbidden", "仅本机或管理员可创建备份")
		return
	}
	tmpDir, err := os.MkdirTemp("", "ads-backup-*")
	if err != nil {
		writeError(w, http.StatusInternalServerError, "backup_error", err.Error())
		return
	}
	defer os.RemoveAll(tmpDir)
	tmpPath := filepath.Join(tmpDir, "ads.db")
	stmt := `VACUUM INTO '` + strings.ReplaceAll(tmpPath, `'`, `''`) + `'`
	if _, err := s.store.DB().ExecContext(r.Context(), stmt); err != nil {
		writeError(w, http.StatusInternalServerError, "backup_error", err.Error())
		return
	}
	f, err := os.Open(tmpPath)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "backup_error", err.Error())
		return
	}
	defer f.Close()
	name := fmt.Sprintf("ads-backup-%s.db", time.Now().UTC().Format("20060102-150405"))
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", `attachment; filename="`+name+`"`)
	w.Header().Set("X-ADS-Backup-Note", "SQLite control plane snapshot; also copy ADS_DATA_DIR/workspaces for Parquet files")
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, f)
}
