package wfspec

import (
	"strings"
	"testing"

	"github.com/redSun64/agent-data-studio/internal/model"
)

func TestCronAndWorkflowNormalization(t *testing.T) {
	if _, err := ParseCron("0 3 * * *"); err != nil {
		t.Fatalf("valid cron rejected: %v", err)
	}
	if _, err := ParseCron("bad cron"); err == nil {
		t.Fatal("invalid cron accepted")
	}
	c, err := CronFromTime("03:05")
	if err != nil || c != "5 3 * * *" {
		t.Fatalf("cron from time: %q %v", c, err)
	}
	if TimeFromCron("5 3 * * *") != "03:05" {
		t.Fatal("time from cron mismatch")
	}
	w := model.Workflow{
		Name: " daily_orders ", Time: "03:00",
		Steps: []model.WorkflowStep{
			{ID: "a", Kind: "query", Ref: "q", SQL: "SELECT 1"},
			{ID: "b", Kind: "query", Ref: "q2", SQL: "SELECT 2", Parents: []string{"a"}},
		},
	}
	if err := NormalizeWorkflow(&w); err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if w.Cron != "0 3 * * *" || w.Timezone == "" || w.Status != "draft" {
		t.Fatalf("unexpected normalized workflow: %+v", w)
	}
	order, err := TopoSort(w)
	if err != nil || len(order) != 2 || order[0].ID != "a" || order[1].ID != "b" {
		t.Fatalf("topo order: %+v %v", order, err)
	}
	cycle := w
	cycle.Steps = []model.WorkflowStep{
		{ID: "a", Kind: "query", SQL: "SELECT 1", Parents: []string{"b"}},
		{ID: "b", Kind: "query", SQL: "SELECT 2", Parents: []string{"a"}},
	}
	if _, err := TopoSort(cycle); err == nil || !strings.Contains(err.Error(), "循环") {
		t.Fatalf("cycle not rejected: %v", err)
	}
	bad := w
	bad.Timezone = "Not/AZone"
	if err := NormalizeWorkflow(&bad); err == nil {
		t.Fatal("invalid timezone accepted")
	}
	badStep := model.Workflow{Name: "x", Steps: []model.WorkflowStep{{ID: "a", Kind: "unknown", Ref: "r"}}}
	if err := NormalizeWorkflow(&badStep); err == nil {
		t.Fatal("invalid step kind accepted")
	}
}

func TestParseAdsYAML(t *testing.T) {
	doc, err := ParseYAML(`apiVersion: ads.io/v1
kind: WorkspaceBundle
metadata:
  workspace: default
workflows:
  - id: wf-1
    name: daily
    time: "03:00"
    revision: 1
    steps:
      - id: q1
        kind: query
        ref: query
        label: probe
        parents: []
        sql: SELECT 1 AS ok
models:
  - name: stg_orders
    revision: 1
    materialization: incremental
    sql: "select * from {{ source('raw','orders') }}"
    tests:
      - type: unique
        column: order_id
`)
	if err != nil {
		t.Fatalf("parse yaml: %v", err)
	}
	if doc.APIVersion != "ads.io/v1" || len(doc.Workflows) != 1 || len(doc.Models) != 1 {
		t.Fatalf("unexpected doc: %+v", doc)
	}
	if err := NormalizeWorkflow(&doc.Workflows[0]); err != nil {
		t.Fatalf("workflow normalize: %v", err)
	}
	if err := NormalizeModel(&doc.Models[0]); err != nil {
		t.Fatalf("model normalize: %v", err)
	}
	if _, err := ParseYAML("apiVersion: v1\nkind: WorkspaceBundle\n"); err == nil {
		t.Fatal("wrong apiVersion accepted")
	}
	if _, err := ParseYAML("apiVersion: ads.io/v1\nkind: Unknown\n"); err == nil {
		t.Fatal("unknown kind accepted")
	}
	if _, err := ParseYAML(":: not yaml ::"); err == nil {
		t.Fatal("invalid yaml accepted")
	}
}
