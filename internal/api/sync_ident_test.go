package api

import (
	"testing"

	"github.com/redSun64/agent-data-studio/internal/model"
)

func TestValidateSyncJobSourceIdentifiers(t *testing.T) {
	mysqlConn := model.Connection{
		Kind:     "mysql",
		Family:   model.FamilyMySQL,
		Database: "geek-special-job",
	}

	valid := model.SyncJob{
		Name:         "work_ticket_sync",
		SourceSchema: "geek-special-job",
		SourceTable:  "work_ticket",
		TargetTable:  "raw_work_ticket",
		PrimaryKey:   "id",
		CursorField:  "update_time",
		Mode:         "incremental",
		StorageMode:  "local",
	}
	if err := validateSyncJob(valid, mysqlConn); err != nil {
		t.Fatalf("expected hyphenated MySQL database name to be valid, got: %v", err)
	}

	// Table names with hyphens or leading digits are also accepted for sources.
	validTable := valid
	validTable.SourceSchema = "2026-biz_db"
	validTable.SourceTable = "work-ticket$v2"
	if err := validateSyncJob(validTable, mysqlConn); err != nil {
		t.Fatalf("expected valid source identifiers, got: %v", err)
	}

	// Unsafe source identifiers must still be rejected.
	for _, bad := range []string{
		"",
		"-leading-dash",
		"has space",
		"db`inject",
		`db"inject`,
		"db;drop",
		"db.table",
		"db/*comment*/",
		"../etc",
	} {
		j := valid
		j.SourceSchema = bad
		if err := validateSyncJob(j, mysqlConn); err == nil {
			t.Fatalf("expected unsafe source schema %q to be rejected", bad)
		}
	}

	// Target table stays strict for DuckDB/dbt safety.
	badTarget := valid
	badTarget.TargetTable = "raw-work-ticket"
	if err := validateSyncJob(badTarget, mysqlConn); err == nil {
		t.Fatalf("expected hyphenated target table to be rejected")
	}
}
