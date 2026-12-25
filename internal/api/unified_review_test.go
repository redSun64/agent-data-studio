package api_test

// Copy into internal/api. Uses temporary SQLite, real task API and planner.
// The executor records dispatch decisions without running production writes.
import (
	"context"
	"github.com/redSun64/agent-data-studio/internal/api"
	"github.com/redSun64/agent-data-studio/internal/config"
	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/scheduler"
	"github.com/redSun64/agent-data-studio/internal/store"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func TestUnifiedReview(t *testing.T) {
	for _, name := range []string{"removeLastEdge", "historicalManual", "shadowReplay", "changeCron", "weekday", "cutoverTime", "legacyOverlap"} {
		t.Run(name, func(t *testing.T) {
			var env *testEnv
			dir := t.TempDir()
			cfg := config.Config{Addr: ":0", DataDir: dir, DBPath: filepath.Join(dir, "probe.db"), DuckDBPath: filepath.Join(dir, "warehouse.duckdb"), MaxUploadMB: 20, Version: "test", BuildCommit: "test"}
			s, openErr := store.Open(cfg.DBPath)
			if openErr != nil {
				t.Fatal(openErr)
			}
			defer s.Close()
			if name == "removeLastEdge" || name == "changeCron" {
				server := api.NewServer(cfg, s, engine.New(dir), nil)
				defer server.Close()
				h := httptest.NewServer(server.Handler())
				defer h.Close()
				env = &testEnv{t: t, dir: dir, cfg: cfg, st: s, srv: h, client: h.Client()}
			}
			ctx, ws := t.Context(), "default"
			e := scheduler.New(s, nil, nil, t.TempDir(), 2)
			e.Lookahead = 2 * time.Hour
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			at := time.Date(2030, 1, 2, 3, 0, 0, 0, time.UTC)
			if name == "historicalManual" {
				at = time.Now().UTC().Truncate(time.Hour)
			}
			if name == "shadowReplay" {
				at = time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
			}
			must(s.SetSchedulerCursor(ctx, ws, at.Add(-time.Minute).Format(time.RFC3339)))
			mk := func(n, cron string, dep string) model.ScheduledTask {
				m, err := s.CreateModel(ctx, model.SqlModel{WorkspaceID: ws, Name: n, SQL: "SELECT 1", Dialect: "duckdb", Materialization: "table"})
				must(err)
				x := model.ScheduledTask{WorkspaceID: ws, Name: n, Kind: "model", RefID: m.ID, OutputName: "default." + n, Cron: cron, ScheduleMode: "cron", Timezone: "UTC", FirstPlannedAt: at.Format(time.RFC3339)}
				if dep != "" {
					x.Dependencies = []model.TaskDependency{{UpstreamTaskID: dep, DepType: "same_cycle", Source: "manual"}}
				}
				x, err = s.CreateScheduledTask(ctx, x)
				must(err)
				return x
			}
			cron := "0 * * * *"
			if name == "weekday" {
				cron = "0 3 * * 1-5"
			}
			u := mk("producer", cron, "")
			u, err := e.PublishTask(ctx, ws, u.ID)
			must(err)
			save := func(x model.ScheduledTask, c string) model.ScheduledTask {
				body := map[string]any{"kind": "model", "refId": x.RefID, "name": x.Name, "outputName": x.OutputName, "cron": c, "scheduleMode": "cron", "timezone": "UTC", "expectedScheduleRevision": x.ScheduleRevision, "dependencies": []any{}}
				url := "/api/workspaces/default/tasks/" + x.ID
				code, b := env.do("PATCH", url, body, "")
				if code != 200 {
					t.Fatalf("save: %d %s", code, b)
				}
				var saved model.ScheduledTask
				decodeInto(t, b, &saved)
				code, b = env.do("POST", url+"/publish", map[string]any{"expectedScheduleRevision": saved.ScheduleRevision}, "")
				if code != 200 {
					t.Fatalf("publish: %d %s", code, b)
				}
				v, err := s.GetScheduledTask(ctx, ws, x.ID)
				must(err)
				return v
			}
			plan := func(v time.Time) { _, err := e.PlanWorkspace(ctx, ws, v); must(err) }
			runs := []string{}
			e.Exec = func(_ context.Context, i model.TaskInstance, _ model.ScheduledTask, _ map[string]string) (scheduler.ExecResult, error) {
				runs = append(runs, i.PlannedAtUTC)
				return scheduler.ExecResult{}, nil
			}
			dispatch := func(v time.Time) { _, err := e.DispatchOnce(ctx, v, false); must(err) }
			switch name {
			case "removeLastEdge", "historicalManual", "weekday":
				dc := cron
				if name == "weekday" {
					dc = "0 3 * * *"
				}
				d := mk("consumer", dc, u.ID)
				d, err = e.PublishTask(ctx, ws, d.ID)
				if name == "weekday" {
					if err == nil {
						t.Error("weekday producer accepted for daily same-cycle consumer")
					}
					return
				}
				must(err)
				if name == "removeLastEdge" {
					if len(d.Dependencies) != 1 {
						t.Fatal("missing fixture edge")
					}
					v := save(d, dc)
					if len(v.Dependencies) != 0 {
						t.Errorf("published dependencies after removing last edge: %d", len(v.Dependencies))
					}
					return
				}
				plan(at)
				day := at.AddDate(0, 0, -4).Format("2006-01-02")
				v, _, err := e.TriggerManual(ctx, ws, d.ID, day, "review-hist")
				must(err)
				v, err = s.GetTaskInstance(ctx, ws, v.ID)
				must(err)
				if len(v.Dependencies) != 1 {
					t.Fatal("dependency missing")
				}
				if id := v.Dependencies[0].UpstreamInstanceID; id != "" {
					up, err := s.GetTaskInstance(ctx, ws, id)
					must(err)
					if up.BizDate != day {
						t.Errorf("manual day %s bound upstream day %s", day, up.BizDate)
					}
				}
			case "changeCron":
				plan(at)
				dispatch(at)
				runs = nil
				save(u, "30 * * * *")
				plan(at.Add(time.Minute))
				dispatch(at.Add(90 * time.Minute))
				t.Log("after change:", runs)
				if len(runs) > 2 {
					t.Error("both old and new schedules dispatched for the same period without explicit transition")
				}
			default:
				wc := cron
				if name == "cutoverTime" {
					wc = "30 * * * *"
				}
				wf, err := s.CreateWorkflow(ctx, model.Workflow{WorkspaceID: ws, Name: "legacy", Cron: wc, Timezone: "UTC", Enabled: true, Revision: 1, Steps: []model.WorkflowStep{{ID: "s", Kind: "model", Ref: u.RefID, Label: "producer"}}})
				must(err)
				if name == "cutoverTime" {
					_, err = e.CutoverWorkflow(ctx, ws, wf.ID, "node")
					if err == nil {
						t.Error("minute 30 to minute 00 cutover accepted without confirmation")
					}
					return
				}
				if name == "legacyOverlap" {
					plan(at)
					dispatch(at)
					if len(runs) > 0 {
						t.Errorf("legacy workflow enabled and matching node dispatched %v", runs)
					}
					return
				}
				_, err = e.CutoverWorkflow(ctx, ws, wf.ID, "shadow")
				must(err)
				plan(at)
				dispatch(at)
				if len(runs) > 0 {
					t.Fatal("shadow ran before cutover")
				}
				_, err = e.CutoverWorkflow(ctx, ws, wf.ID, "node")
				must(err)
				dispatch(at.Add(time.Minute))
				if len(runs) > 0 {
					t.Errorf("shadow comparison instance executed after cutover %v", runs)
				}
			}
		})
	}
}
