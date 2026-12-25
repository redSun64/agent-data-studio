// Place in internal/scheduler next to engine_test.go.
// Run go test ./internal/scheduler -run '^TestReviewP1$' -count=1 -v
// Uses the real planner, dispatcher and temporary SQLite store. The executor
// records dispatch arguments instead of running dlt/dbt. The manual and empty
// cases assume a required same-cycle input and no explicit bypass.
package scheduler

import (
	"context"
	"encoding/json"
	"github.com/redSun64/agent-data-studio/internal/model"
	"testing"
	"time"
)

func TestReviewP1(t *testing.T) {
	for _, scenario := range []string{"paused", "revision", "manual", "cutover", "pins", "empty"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			st, e, ws := setupSchedulerTest(t)
			check := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			now := time.Date(2026, 12, 25, 3, 0, 0, 0, time.UTC)
			m, err := st.CreateModel(ctx, model.SqlModel{WorkspaceID: ws, Name: "report", Dialect: "duckdb", SQL: "SELECT 1", Materialization: "table"})
			check(err)
			if scenario == "cutover" {
				wf, err := st.CreateWorkflow(ctx, model.Workflow{WorkspaceID: ws, Name: "legacy", Enabled: true, Revision: 1, Cron: "0 3 * * *", Timezone: "UTC", Steps: []model.WorkflowStep{{ID: "s1", Kind: "model", Ref: m.ID, Label: "report"}}})
				check(err)
				_, err = e.CutoverWorkflow(ctx, ws, wf.ID, "node")
				live, x := st.GetPublishedWorkflow(ctx, ws, wf.ID)
				check(x)
				if err == nil && !live.Enabled {
					t.Error("legacy disabled without any node tasks")
				}
				return
			}
			c, err := st.CreateConnection(ctx, model.Connection{WorkspaceID: ws, Name: "pg", Kind: "postgres", Dialect: "postgres", Purpose: "sync", AllowSync: true})
			check(err)
			j, err := st.CreateSyncJob(ctx, model.SyncJob{WorkspaceID: ws, ConnectionID: c.ID, Name: "orders", SourceSchema: "public", SourceTable: "orders", TargetTable: "raw_orders", PrimaryKey: "id", Mode: "full", StorageMode: "local"})
			check(err)
			a, err := st.CreateAssetWithVersion(ctx, model.Asset{WorkspaceID: ws, Name: "raw_orders", Schema: "main", ConnectionID: model.LocalConnectionID, StorageEngine: "duckdb", Dialect: "duckdb", Origin: "file", RowCount: 5}, model.AssetVersion{WorkspaceID: ws, Version: 1, RowCount: 5, IsCurrent: true})
			check(err)
			mk := func(kind, ref, name string, deps []model.TaskDependency) model.ScheduledTask {
				x, err := st.CreateScheduledTask(ctx, model.ScheduledTask{WorkspaceID: ws, Kind: kind, RefID: ref, Name: name, OutputName: "default." + name, Cron: "0 * * * *", Timezone: "UTC", ScheduleMode: "cron", FirstPlannedAt: now.Format(time.RFC3339), Dependencies: deps})
				check(err)
				x, err = e.PublishTask(ctx, ws, x.ID)
				check(err)
				return x
			}
			up := mk("sync", j.ID, "orders", nil)
			down := mk("model", m.ID, "report", []model.TaskDependency{{UpstreamTaskID: up.ID, UpstreamOutputName: up.OutputName, DepType: "same_cycle", Source: "manual"}})
			if scenario == "manual" {
				_, _, err = e.TriggerManual(ctx, ws, down.ID, "2026-12-25", "review")
				check(err)
			} else {
				if scenario == "paused" {
					up.Enabled = false
					_, err = st.UpdateScheduledTask(ctx, up)
					check(err)
				}
				_, err = e.PlanWorkspace(ctx, ws, now)
				check(err)
			}
			if scenario == "revision" {
				m.SQL = "SELECT 2"
				_, err = st.UpdateModel(ctx, m)
				check(err)
				_, err = e.PublishTask(ctx, ws, down.ID)
				check(err)
			}
			seen := false
			e.Exec = func(ctx context.Context, inst model.TaskInstance, task model.ScheduledTask, inputs map[string]string) (ExecResult, error) {
				if task.Kind == "sync" {
					if scenario == "paused" {
						t.Error("paused producer dispatched")
					}
					if scenario == "empty" {
						return ExecResult{NoNewVersion: true}, nil
					}
					return ExecResult{OutputVersionID: a.CurrentVersionID}, nil
				}
				seen = true
				switch scenario {
				case "manual":
					t.Errorf("manual ran without upstream: deps=%d", len(inst.Dependencies))
				case "revision":
					var def model.SqlModel
					check(json.Unmarshal(task.PublishedDef, &def))
					if def.SQL != "SELECT 1" {
						t.Errorf("instance rev %d executed rev %d SQL %s", inst.TaskRevision, task.PublishedRevision, def.SQL)
					}
				case "pins":
					baseline, baseErr := st.PinnedInputs(ctx, ws, map[string]string{a.ID: a.CurrentVersionID})
					if baseErr != nil || len(baseline) != 1 {
						t.Fatalf("asset fixture invalid: %v", baseErr)
					}
					pins, err := st.PinnedInputs(ctx, ws, inputs)
					if err != nil {
						t.Fatalf("model lookup failed: %v; expected asset ID %s, received %v", err, a.ID, inputs)
					}
					if inputs[a.ID] != a.CurrentVersionID || len(pins) == 0 {
						t.Errorf("asset ID=%s inputs=%v pins=%d", a.ID, inputs, len(pins))
					}
				case "empty":
					t.Errorf("consumer dispatched after no version, inputs=%v", inputs)
				}
				return ExecResult{}, nil
			}
			for i := 0; i < 3; i++ {
				_, err = e.DispatchOnce(ctx, now.Add(48*time.Hour), false)
				check(err)
			}
			if !seen && (scenario == "revision" || scenario == "pins") {
				t.Fatal("consumer not dispatched")
			}
		})
	}
}
