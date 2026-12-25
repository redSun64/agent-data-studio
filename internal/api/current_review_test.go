package api_test

import (
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/scheduler"
	"testing"
	"time"
)

// Copy to internal/api/ in Agent Data Studio. Uses the repository testEnv and temporary databases.
func TestCurrentReview(t *testing.T) {
	for _, sc := range []string{"single", "future", "reverse", "bothTargets", "downstream", "stale", "rollback"} {
		t.Run(sc, func(t *testing.T) {
			env := newTestEnv(t)
			defer env.srv.Close()
			ctx := t.Context()
			base := "/api/workspaces/default/tasks"
			must := func(err error) {
				if err != nil {
					t.Fatal(err)
				}
			}
			read := func(id string) model.ScheduledTask {
				x, err := env.st.GetScheduledTask(ctx, "default", id)
				must(err)
				return x
			}
			pub := func(x model.ScheduledTask) int {
				c, _ := env.do("POST", base+"/"+x.ID+"/publish", map[string]any{"expectedScheduleRevision": x.ScheduleRevision}, "")
				return c
			}
			mk := func(n string, p bool) model.ScheduledTask {
				m, err := env.st.CreateModel(ctx, model.SqlModel{WorkspaceID: "default", Name: n, Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
				must(err)
				c, b := env.do("POST", base, map[string]any{"kind": "model", "refId": m.ID, "name": n, "outputName": "default." + n, "cron": "0 * * * *", "timezone": "UTC", "scheduleMode": "cron", "firstPlannedAt": "2030-01-02T03:00:00Z"}, "")
				if c != 201 {
					t.Fatal(c, string(b))
				}
				var x model.ScheduledTask
				decodeInto(t, b, &x)
				if p && pub(x) != 200 {
					t.Fatal("init")
				}
				return read(x.ID)
			}
			a := mk("review_a", sc != "single")
			b := mk("review_b", true)
			edit := func(x model.ScheduledTask, u *model.ScheduledTask, cron string) model.ScheduledTask {
				ds := []model.TaskDependency{}
				if u != nil {
					ds = append(ds, model.TaskDependency{UpstreamTaskID: u.ID, UpstreamOutputName: u.OutputName, DepType: "same_cycle", Source: "manual"})
				}
				c, data := env.do("PATCH", base+"/"+x.ID, map[string]any{"kind": "model", "refId": x.RefID, "name": x.Name, "outputName": x.OutputName, "cron": cron, "scheduleMode": "cron", "timezone": "UTC", "firstPlannedAt": x.FirstPlannedAt, "expectedScheduleRevision": x.ScheduleRevision, "dependencies": ds}, "")
				if c != 200 {
					t.Fatal(c, string(data))
				}
				return read(x.ID)
			}
			batch := func(xs ...model.ScheduledTask) (int, string) {
				ids := []string{}
				revs := map[string]int{}
				for _, x := range xs {
					ids = append(ids, x.ID)
					revs[x.ID] = x.ScheduleRevision
				}
				c, d := env.do("POST", base+"/batch-publish", map[string]any{"taskIds": ids, "expectedScheduleRevisions": revs}, "")
				return c, string(d)
			}
			b = edit(b, &a, b.Cron)
			if sc == "single" {
				c, _ := batch(b)
				if c != 409 {
					t.Fatal(c)
				}
				if k := pub(b); k == 200 {
					t.Errorf("unpublished upstream: batch=%d single=%d", c, k)
				}
				return
			}
			if sc == "stale" {
				b = edit(b, nil, b.Cron)
				c, _ := env.do("POST", base+"/"+b.ID+"/publish", map[string]any{}, "")
				if c == 200 {
					t.Error("no revision published latest draft")
				}
				return
			}
			if pub(b) != 200 {
				t.Fatal("publish B")
			}
			b = read(b.ID)
			switch sc {
			case "rollback":
				x := mk("review_x", true)
				at := time.Date(2030, 1, 2, 3, 0, 0, 0, time.UTC)
				must(env.st.SetSchedulerCursor(ctx, "default", at.Add(-time.Minute).Format(time.RFC3339)))
				e := scheduler.New(env.st, nil, nil, t.TempDir(), 2)
				e.Lookahead = 2 * time.Hour
				_, err := e.PlanWorkspace(ctx, "default", at)
				must(err)
				x = edit(x, nil, "30 * * * *")
				a = edit(a, &b, a.Cron)
				b = edit(b, nil, b.Cron)
				c, d := batch(x, a, b)
				if c == 200 {
					return
				}
				rows, err := env.st.ListTaskInstances(ctx, "default", x.ID, "", "all", "", 50)
				must(err)
				for _, r := range rows {
					if r.PlannedAtUTC == "2030-01-02T04:00:00Z" {
						if r.Status == "canceled" {
							t.Errorf("batch failed %d, X cron=%s but preplanned 04:00 canceled", c, read(x.ID).Cron)
						}
						return
					}
				}
				t.Fatalf("missing 04:00 after %d %.180s", c, d)
			case "reverse":
				a = edit(a, &b, a.Cron)
				b = edit(b, nil, b.Cron)
				if c, d := batch(a, b); c != 200 {
					t.Errorf("A->B to B->A failed %d %.220s", c, d)
				}
			case "bothTargets":
				c, d := env.do("POST", base+"/batch-run", map[string]any{"taskIds": []string{a.ID, b.ID}, "bizDate": "2026-12-25", "mode": "with_upstream", "idempotencyKey": "both"}, "")
				if c != 201 {
					t.Fatal(c, string(d))
				}
				rows, err := env.st.ListTaskInstances(ctx, "default", a.ID, "", "all", "manual", 50)
				must(err)
				if len(rows) != 1 {
					t.Errorf("target A also parent of B, manual A instances=%d", len(rows))
				}
			case "downstream":
				a = edit(a, nil, "0 3 * * *")
				if c, _ := batch(a); c == 200 {
					t.Errorf("daily producer accepted with live hourly downstream")
				}
			case "future":
				at := time.Date(2030, 1, 2, 3, 0, 0, 0, time.UTC)
				must(env.st.SetSchedulerCursor(ctx, "default", at.Add(-time.Minute).Format(time.RFC3339)))
				e := scheduler.New(env.st, nil, nil, t.TempDir(), 2)
				e.Lookahead = 2 * time.Hour
				plan := func(at time.Time) { _, err := e.PlanWorkspace(ctx, "default", at); must(err) }
				plan(at)
				b = edit(b, nil, b.Cron)
				if pub(b) != 200 {
					t.Fatal("publish removal")
				}
				b = read(b.ID)
				plan(at.Add(time.Minute))
				rows, err := env.st.ListTaskInstances(ctx, "default", b.ID, "", "all", "", 50)
				must(err)
				for _, r := range rows {
					if r.PlannedAtUTC == "2030-01-02T04:00:00Z" && r.Status != "canceled" {
						if len(r.Dependencies) > 0 {
							t.Errorf("04:00 live revision=%d edges=%d; planned revision=%d edges=%d status=%s", b.PublishedRevision, len(b.Dependencies), r.TaskRevision, len(r.Dependencies), r.Status)
						}
						return
					}
				}
				t.Fatal("04:00 missing")
			}
		})
	}
}
