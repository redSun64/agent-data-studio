package syncfilter

import (
	"strings"
	"testing"
	"time"

	"github.com/redSun64/agent-data-studio/internal/model"
)

func TestParseAndCompileExpr(t *testing.T) {
	cols := []model.Column{
		{Name: "status", Type: "varchar"},
		{Name: "amount", Type: "decimal(18,2)"},
		{Name: "created_at", Type: "timestamptz"},
		{Name: "biz_date", Type: "date"},
		{Name: "deleted_at", Type: "timestamp"},
	}
	planned := time.Date(2026, 12, 25, 1, 30, 0, 0, time.UTC)
	rc, err := BuildRunContext(planned, "Asia/Shanghai", "2026-12-24", 0)
	if err != nil {
		t.Fatalf("BuildRunContext: %v", err)
	}
	if rc.BizDate != "2026-12-24" || rc.BizDateCompact != "20261224" {
		t.Fatalf("unexpected bizDate: %+v", rc)
	}
	if rc.BizStart != "2026-12-24T00:00:00+08:00" || rc.BizEnd != "2026-12-25T00:00:00+08:00" {
		t.Fatalf("unexpected bounds: %s .. %s", rc.BizStart, rc.BizEnd)
	}

	expr := `(status = 'PAID' OR status IN ('SHIPPED', 'DONE')) AND created_at >= '${biz_start}' AND created_at < ${biz_end} AND deleted_at IS NULL`
	rule, err := ParseExpr(expr)
	if err != nil {
		t.Fatalf("ParseExpr: %v", err)
	}
	if !rule.HasBizDatePlaceholder {
		t.Fatal("expected HasBizDatePlaceholder=true")
	}
	comp, err := Compile(rule, cols, model.FamilyPostgreSQL, rc)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if !strings.Contains(comp.SQL, `"created_at" >= :ads_f_3`) || !strings.Contains(comp.SQL, `"deleted_at" IS NULL`) {
		t.Fatalf("unexpected compiled SQL: %s", comp.SQL)
	}
	if comp.NamedArgs["ads_f_3"] != "2026-12-24T00:00:00+08:00" {
		t.Fatalf("unexpected biz_start arg: %#v", comp.NamedArgs["ads_f_3"])
	}
	// Verify MySQL dialect quotes.
	compMy, err := Compile(rule, cols, model.FamilyMySQL, rc)
	if err != nil {
		t.Fatalf("Compile mysql: %v", err)
	}
	if !strings.Contains(compMy.SQL, "`status` = :ads_f_0") {
		t.Fatalf("expected backtick quoting: %s", compMy.SQL)
	}
	// Verify SQL Server positional placeholders.
	compMS, err := CompileNative(rule, cols, model.FamilySQLServer, rc)
	if err != nil {
		t.Fatalf("CompileNative sqlserver: %v", err)
	}
	if !strings.Contains(compMS.SQL, "[status] = @p1") || !strings.Contains(compMS.MaskedSQL, "?") {
		t.Fatalf("unexpected sqlserver native: %s / %s", compMS.SQL, compMS.MaskedSQL)
	}
}

func TestP1LogicalPeriodWindowCompiles(t *testing.T) {
	cols := []model.Column{{Name: "updated_at", Type: "timestamptz"}}
	planned := time.Date(2026, 12, 25, 8, 15, 0, 0, time.UTC)
	rc, err := BuildRunContextWithPeriod(planned, "UTC", "2026-12-25", 0, "2026-12-25-08:00")
	if err != nil {
		t.Fatalf("BuildRunContextWithPeriod: %v", err)
	}
	if rc.PeriodStart != "2026-12-25T08:00:00Z" || rc.PeriodEnd != "2026-12-25T09:00:00Z" || rc.LogicalPeriod != "2026-12-25-08:00" {
		t.Fatalf("unexpected hourly window: %+v", rc)
	}
	rule, err := ParseExpr(`updated_at >= ${period_start} AND updated_at < ${period_end}`)
	if err != nil {
		t.Fatalf("ParseExpr: %v", err)
	}
	comp, err := Compile(rule, cols, model.FamilyPostgreSQL, rc)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if comp.NamedArgs["ads_f_0"] != rc.PeriodStart || comp.NamedArgs["ads_f_1"] != rc.PeriodEnd {
		t.Fatalf("period vars did not reach compiled SQL args: %#v", comp.NamedArgs)
	}
}

func TestRejectUnsafeExpressions(t *testing.T) {
	bad := []string{
		"WHERE status = 'PAID'",
		"status = 'PAID'; DROP TABLE users",
		"status = 'PAID' -- comment",
		"status = 'PAID' /* comment */",
		"id IN (SELECT id FROM other)",
		"LOWER(status) = 'paid'",
		"created_at >= ${unknown_var}",
		"created_at >= 'prefix_${bizdate}'",
		"status = 'unclosed",
		"status = 'PAID' AND",
	}
	for _, expr := range bad {
		if _, err := ParseExpr(expr); err == nil {
			t.Errorf("expected error for %q, got nil", expr)
		}
	}
}

func TestRejectBadTypesAndMissingColumn(t *testing.T) {
	cols := []model.Column{
		{Name: "amount", Type: "int"},
		{Name: "status", Type: "varchar"},
	}
	rc, _ := BuildRunContext(time.Now(), "Asia/Shanghai", "2026-12-24", 0)
	r1, _ := ParseExpr("nonexistent = 'a'")
	if _, err := Compile(r1, cols, model.FamilyPostgreSQL, rc); err == nil {
		t.Fatal("expected missing column error")
	}
	r2, _ := ParseExpr("amount = 'abc'")
	if _, err := Compile(r2, cols, model.FamilyPostgreSQL, rc); err == nil {
		t.Fatal("expected type mismatch error")
	}
	r3, _ := ParseExpr("amount >= ${biz_start}")
	if _, err := Compile(r3, cols, model.FamilyPostgreSQL, rc); err == nil {
		t.Fatal("expected numeric vs timestamp placeholder error")
	}
}
