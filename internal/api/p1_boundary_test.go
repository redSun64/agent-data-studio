package api_test

// Place in internal/api alongside api_test.go. Run go test ./internal/api -run '^TestP1Boundary' -count=1 -v.
// Uses temporary SQLite, the real task API and scheduler, and a recording executor for shadow dispatch.
import (
	"context"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/scheduler"
	"testing"
	"time"
)

func TestP1Boundary(t *testing.T) {
	for _, scenario := range []string{"draft", "offset", "shadow", "cutover", "lookahead", "frequency", "manual"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			env := newTestEnv(t)
			defer env.srv.Close()
			s := env.st
			w := "default"
			e := scheduler.New(s, nil, nil, t.TempDir(), 2)
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			at := time.Date(2030, 1, 2, 3, 0, 0, 0, time.UTC)
			clock := func(at time.Time) string { return at.Format(time.RFC3339) }
			must(s.SetSchedulerCursor(ctx, w, clock(at.Add(-time.Minute))))
			mk := func(name, cron string, deps []model.TaskDependency) model.ScheduledTask {
				m, err := s.CreateModel(ctx, model.SqlModel{WorkspaceID: w, Name: name, Dialect: "duckdb", SQL: "SELECT 1", Materialization: "table"})
				must(err)
				x, err := s.CreateScheduledTask(ctx, model.ScheduledTask{WorkspaceID: w, Kind: "model", RefID: m.ID, Name: name, OutputName: "default." + name, Cron: cron, Timezone: "UTC", ScheduleMode: "cron", FirstPlannedAt: clock(at), Dependencies: deps})
				must(err)
				return x
			}
			upCron := "0 * * * *"
			if scenario == "frequency" {
				upCron = "* * * * *"
			}
			u := mk("upstream", upCron, nil)
			u, err := e.PublishTask(ctx, w, u.ID)
			must(err)
			if !u.Enabled {
				t.Fatal("setup: upstream disabled")
			}
			switch scenario {
			case "draft":
				body := map[string]any{"kind": "model", "refId": u.RefID, "name": u.Name, "outputName": u.OutputName, "scheduleMode": "cron", "cron": "30 * * * *", "timezone": "UTC", "dependencies": []any{}}
				code, b := env.do("PATCH", "/api/workspaces/default/tasks/"+u.ID, body, "")
				if code != 200 {
					t.Fatalf("patch %d %s", code, b)
				}
				after, err := s.GetScheduledTask(ctx, w, u.ID)
				must(err)
				if !after.Enabled || after.Cron != u.Cron {
					t.Errorf("save draft changed planner row: enabled=%v cron=%q publishedRev=%d", after.Enabled, after.Cron, after.PublishedRevision)
				}
			case "offset":
				d15 := mk("downstream15", "15 * * * *", []model.TaskDependency{{UpstreamTaskID: u.ID, UpstreamOutputName: u.OutputName, DepType: "same_cycle", Source: "manual"}})
				d15, err = e.PublishTask(ctx, w, d15.ID)
				must(err)
				d30 := mk("downstream30", "30 * * * *", []model.TaskDependency{{UpstreamTaskID: u.ID, UpstreamOutputName: u.OutputName, DepType: "same_cycle", Source: "manual"}})
				d30, err = e.PublishTask(ctx, w, d30.ID)
				must(err)
				_, err = e.PlanWorkspace(ctx, w, at)
				must(err)
				_, err = e.PlanWorkspace(ctx, w, at.Add(30*time.Minute))
				must(err)
				list, err := s.ListTaskInstances(ctx, w, u.ID, "", "all", "all", 100)
				must(err)
				upByPlanned := map[string]model.TaskInstance{}
				for _, v := range list {
					pt, perr := time.Parse(time.RFC3339, v.PlannedAtUTC)
					if perr != nil || pt.Minute() != 0 {
						t.Errorf("offset consumer generated off-schedule producer %s", v.PlannedAtUTC)
					}
					upByPlanned[v.PlannedAtUTC] = v
				}
				up03, ok := upByPlanned[clock(at)]
				if !ok {
					t.Fatalf("expected upstream instance at %s", clock(at))
				}
				if _, ok := upByPlanned[clock(at.Add(time.Hour))]; !ok {
					t.Errorf("expected future lookahead upstream instance at %s", clock(at.Add(time.Hour)))
				}
				for _, tc := range []struct{ taskID, planned string }{
					{d15.ID, clock(at.Add(15 * time.Minute))},
					{d30.ID, clock(at.Add(30 * time.Minute))},
				} {
					inst, gerr := s.GetScheduledTaskInstance(ctx, w, tc.taskID, tc.planned)
					must(gerr)
					if len(inst.Dependencies) != 1 || inst.Dependencies[0].UpstreamInstanceID != up03.ID || inst.Dependencies[0].ExpectedPlannedAtUTC != clock(at) {
						t.Errorf("offset consumer %s at %s must share upstream@03:00 (%s), got %+v", tc.taskID, tc.planned, up03.ID, inst.Dependencies)
					}
				}
			case "frequency", "manual":
				cron := "30 * * * *"
				if scenario == "frequency" {
					cron = "*/2 * * * *"
				}
				if scenario == "manual" {
					cron = upCron
				}
				d := mk("downstream", cron, []model.TaskDependency{{UpstreamTaskID: u.ID, UpstreamOutputName: u.OutputName, DepType: "same_cycle", Source: "manual"}})
				d, err = e.PublishTask(ctx, w, d.ID)
				if scenario == "frequency" {
					if err == nil {
						t.Error("accepted one-minute and two-minute as same cadence")
					}
					return
				}
				must(err)
				if scenario == "manual" {
					manual, _, err := e.TriggerManual(ctx, w, u.ID, "2026-12-12", "u")
					must(err)
					down, _, err := e.TriggerManual(ctx, w, d.ID, "2026-12-12", "d")
					must(err)
					got, err := s.GetTaskInstance(ctx, w, down.ID)
					must(err)
					for _, dep := range got.Dependencies {
						if dep.UpstreamInstanceID == manual.ID {
							t.Error("default manual linked unrelated manual upstream instead of scheduled instance")
						}
					}
					return
				}
			case "lookahead":
				_, err = e.PlanWorkspace(ctx, w, at)
				must(err)
				_, err = s.GetScheduledTaskInstance(ctx, w, u.ID, clock(at))
				must(err)
				if _, err = s.GetScheduledTaskInstance(ctx, w, u.ID, clock(at.Add(time.Hour))); err != nil {
					t.Errorf("next hourly instance missing; default lookahead=%s", e.Lookahead)
				}
			case "shadow", "cutover":
				cron := upCron
				if scenario == "cutover" {
					cron = "0 3 * * *"
				}
				wf, err := s.CreateWorkflow(ctx, model.Workflow{WorkspaceID: w, Name: "legacy", Cron: cron, Timezone: "UTC", Enabled: true, Revision: 1, Steps: []model.WorkflowStep{{ID: "s1", Kind: "model", Ref: u.RefID, Label: u.Name}}})
				must(err)
				if scenario == "cutover" {
					_, err = e.CutoverWorkflow(ctx, w, wf.ID, "node")
					if err == nil {
						t.Error("daily to hourly cutover accepted without resolving plan difference")
					}
					return
				}
				_, err = e.CutoverWorkflow(ctx, w, wf.ID, "shadow")
				must(err)
				runs := 0
				e.Exec = func(context.Context, model.TaskInstance, model.ScheduledTask, map[string]string) (scheduler.ExecResult, error) {
					runs++
					return scheduler.ExecResult{}, nil
				}
				_, err = e.PlanWorkspace(ctx, w, at)
				must(err)
				_, err = e.DispatchOnce(ctx, at, false)
				must(err)
				t.Logf("shadow dispatch count: %d", runs)
				if runs > 0 {
					t.Errorf("shadow dispatched %d node executions", runs)
				}
			}
		})
	}
}
