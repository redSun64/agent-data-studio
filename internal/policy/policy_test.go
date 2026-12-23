package policy

import (
	"strings"
	"testing"

	"github.com/redSun64/agent-data-studio/internal/model"
)

func TestBreakingColumns(t *testing.T) {
	old := []model.Column{{Name: "order_id", Type: "BIGINT", PrimaryKey: true}, {Name: "store", Type: "VARCHAR"}}
	compatible := []model.Column{{Name: "order_id", Type: "BIGINT", PrimaryKey: true}, {Name: "store", Type: "VARCHAR"}, {Name: "amount", Type: "BIGINT"}}
	if issues := BreakingColumns(old, compatible); len(issues) != 0 {
		t.Fatalf("expected compatible schema, got %v", issues)
	}
	removed := []model.Column{{Name: "order_id", Type: "BIGINT", PrimaryKey: true}}
	if issues := BreakingColumns(old, removed); len(issues) == 0 || !strings.Contains(issues[0], "store") {
		t.Fatalf("expected removed column issue, got %v", issues)
	}
	changed := []model.Column{{Name: "order_id", Type: "BIGINT", PrimaryKey: true}, {Name: "store", Type: "BIGINT"}}
	if issues := BreakingColumns(old, changed); len(issues) == 0 || !strings.Contains(issues[0], "类型") {
		t.Fatalf("expected type change issue, got %v", issues)
	}
	tools := []model.Tool{{ID: "t1", Name: "q_store", Content: `SELECT * FROM main.raw_orders WHERE store = :store`}}
	affected := AffectedTools(tools, "raw_orders")
	if len(affected) != 1 || !strings.Contains(affected[0], "q_store") {
		t.Fatalf("affected tools: %v", affected)
	}
}
