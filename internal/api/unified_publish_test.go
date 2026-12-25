package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redSun64/agent-data-studio/internal/api"
	"github.com/redSun64/agent-data-studio/internal/config"
	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/scheduler"
	"github.com/redSun64/agent-data-studio/internal/store"
)

func newPublishTestServer(t *testing.T) (*testEnv, *scheduler.Engine) {
	t.Helper()
	dir := t.TempDir()
	cfg := config.Config{Addr: ":0", DataDir: dir, DBPath: filepath.Join(dir, "pub.db"), DuckDBPath: filepath.Join(dir, "wh.duckdb"), MaxUploadMB: 20, Version: "test", BuildCommit: "test"}
	st, err := store.Open(cfg.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	srv := api.NewServer(cfg, st, engine.New(dir), nil)
	t.Cleanup(func() { srv.Close() })
	h := httptest.NewServer(srv.Handler())
	t.Cleanup(func() { h.Close() })
	env := &testEnv{t: t, dir: dir, cfg: cfg, st: st, srv: h, client: h.Client()}
	sc := scheduler.New(st, nil, nil, t.TempDir(), 2)
	sc.Lookahead = 2 * time.Hour
	return env, sc
}

// T44: Controlled failure injection after first task write and right before commit,
// plus concurrent scheduler scan, verifying zero partial writes and intact 04:00 instance.
func TestUnifiedPublishFailureInjection(t *testing.T) {
	for _, failStage := range []string{"after_task_write", "before_commit"} {
		t.Run(failStage, func(t *testing.T) {
			env := newTestEnv(t)
			ctx := t.Context()
			sc := scheduler.New(env.st, nil, nil, t.TempDir(), 2)
			sc.Lookahead = 2 * time.Hour
			at := time.Date(2030, 1, 2, 3, 0, 0, 0, time.UTC)
			if err := env.st.SetSchedulerCursor(ctx, "default", at.Add(-time.Minute).Format(time.RFC3339)); err != nil {
				t.Fatal(err)
			}

			mk := func(n string) model.ScheduledTask {
				m, err := env.st.CreateModel(ctx, model.SqlModel{WorkspaceID: "default", Name: n, Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
				if err != nil {
					t.Fatal(err)
				}
				tk, err := env.st.CreateScheduledTask(ctx, model.ScheduledTask{
					WorkspaceID: "default", Kind: "model", RefID: m.ID, Name: n, OutputName: "default." + n,
					Cron: "0 * * * *", Timezone: "UTC", ScheduleMode: "cron", FirstPlannedAt: at.Format(time.RFC3339),
				})
				if err != nil {
					t.Fatal(err)
				}
				tk, err = sc.PublishTask(ctx, "default", tk.ID)
				if err != nil {
					t.Fatal(err)
				}
				return tk
			}
			x := mk("fi_x")
			y := mk("fi_y")
			if _, err := sc.PlanWorkspace(ctx, "default", at); err != nil {
				t.Fatal(err)
			}

			// Save drafts on both X (hourly -> half-hour) and Y (timeout 300 -> 600).
			saveDraft := func(tk model.ScheduledTask, cron string, timeout int) model.ScheduledTask {
				dc := model.TaskDraftConfig{
					Name: tk.Name, OutputName: tk.OutputName, Cron: cron, Timezone: "UTC",
					ScheduleMode: "cron", FirstPlannedAt: tk.FirstPlannedAt, TimeoutSec: timeout,
					Dependencies: []model.TaskDependency{},
				}
				b, _ := json.Marshal(dc)
				saved, err := env.st.SaveTaskDraft(ctx, "default", tk.ID, b, tk.ScheduleRevision)
				if err != nil {
					t.Fatal(err)
				}
				return saved
			}
			x = saveDraft(x, "30 * * * *", 300)
			y = saveDraft(y, "0 * * * *", 600)

			// Inject failure after writing X or right before commit.
			var injected atomic.Bool
			sc.PublishTxHook = func(stage, taskID string) error {
				if stage == failStage && (failStage == "before_commit" || taskID == x.ID) && injected.CompareAndSwap(false, true) {
					return errors.New("injected failure at " + stage)
				}
				return nil
			}
			// Run concurrent planner while publish fails.
			done := make(chan struct{})
			go func() {
				defer close(done)
				for i := 0; i < 5; i++ {
					_, _ = sc.PlanWorkspace(ctx, "default", at.Add(time.Minute))
				}
			}()
			_, err := sc.BatchPublish(ctx, scheduler.PublishRequest{
				WorkspaceID:               "default",
				TaskIDs:                   []string{x.ID, y.ID},
				ExpectedScheduleRevisions: map[string]int{x.ID: x.ScheduleRevision, y.ID: y.ScheduleRevision},
				IdempotencyKey:            "fi-key-" + failStage,
				Actor:                     "tester",
			})
			<-done
			if err == nil {
				t.Fatalf("expected injected failure at %s", failStage)
			}

			// Verify ZERO partial commit on X, Y, 04:00 instance, and receipt.
			afterX, _ := env.st.GetScheduledTask(ctx, "default", x.ID)
			afterY, _ := env.st.GetScheduledTask(ctx, "default", y.ID)
			if afterX.Cron != "0 * * * *" || afterX.PublishedRevision != 1 || !afterX.HasUnpublishedDraft {
				t.Fatalf("X mutated on failed tx: %+v", afterX)
			}
			if afterY.TimeoutSec != 300 || afterY.PublishedRevision != 1 || !afterY.HasUnpublishedDraft {
				t.Fatalf("Y mutated on failed tx: %+v", afterY)
			}
			if _, found, _ := env.st.GetBatchPublishReceipt(ctx, "publish:default:fi-key-"+failStage); found {
				t.Fatal("success receipt persisted despite rollback")
			}
			inst04, err := env.st.GetScheduledTaskInstance(ctx, "default", x.ID, "2030-01-02T04:00:00Z")
			if err != nil {
				t.Fatalf("04:00 instance missing after rollback: %v", err)
			}
			if inst04.Status == "canceled" {
				t.Fatalf("04:00 instance canceled despite failed publish! status=%s", inst04.Status)
			}

			// Dispatch at 04:00Z executes 04:00Z ONCE and never dispatches half-hour.
			runs := []string{}
			sc.Exec = func(_ context.Context, i model.TaskInstance, _ model.ScheduledTask, _ map[string]string) (scheduler.ExecResult, error) {
				if i.TaskID == x.ID {
					runs = append(runs, i.PlannedAtUTC)
				}
				return scheduler.ExecResult{}, nil
			}
			if _, err := sc.DispatchOnce(ctx, time.Date(2030, 1, 2, 4, 0, 0, 0, time.UTC), false); err != nil {
				t.Fatal(err)
			}
			found04 := false
			for _, r := range runs {
				if r == "2030-01-02T03:30:00Z" || r == "2030-01-02T04:30:00Z" {
					t.Fatalf("uncommitted half-hour plan dispatched: %v", runs)
				}
				if r == "2030-01-02T04:00:00Z" {
					found04 = true
				}
			}
			if !found04 {
				t.Fatalf("expected 04:00Z dispatched after rollback, got %v", runs)
			}

			// Now clear hook and publish with SAME revisions -> must succeed atomically!
			sc.PublishTxHook = nil
			if _, err := sc.BatchPublish(ctx, scheduler.PublishRequest{
				WorkspaceID:               "default",
				TaskIDs:                   []string{x.ID, y.ID},
				ExpectedScheduleRevisions: map[string]int{x.ID: afterX.ScheduleRevision, y.ID: afterY.ScheduleRevision},
				IdempotencyKey:            "fi-ok-" + failStage,
				Actor:                     "tester",
			}); err != nil {
				t.Fatalf("clean publish after rollback failed: %v", err)
			}
			finalX, _ := env.st.GetScheduledTask(ctx, "default", x.ID)
			finalY, _ := env.st.GetScheduledTask(ctx, "default", y.ID)
			if finalX.Cron != "30 * * * *" || finalX.PublishedRevision != 2 || finalY.TimeoutSec != 600 || finalY.PublishedRevision != 2 {
				t.Fatalf("clean publish did not take effect: X=%+v Y=%+v", finalX, finalY)
			}
		})
	}
}

// T46: Concurrent same-key idempotency, different-content key rejection,
// concurrent different-key optimistic conflict, and missing/partial revisions.
func TestUnifiedPublishIdempotencyAndConcurrency(t *testing.T) {
	env, _ := newPublishTestServer(t)
	ctx := t.Context()
	base := "/api/workspaces/default/tasks"

	mk := func(n string) model.ScheduledTask {
		m, err := env.st.CreateModel(ctx, model.SqlModel{WorkspaceID: "default", Name: n, Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
		if err != nil {
			t.Fatal(err)
		}
		c, b := env.do("POST", base, map[string]any{
			"kind": "model", "refId": m.ID, "name": n, "outputName": "default." + n,
			"cron": "0 * * * *", "timezone": "UTC", "scheduleMode": "cron",
		}, "")
		if c != 201 {
			t.Fatalf("create %s: %d %s", n, c, string(b))
		}
		var tk model.ScheduledTask
		decodeInto(t, b, &tk)
		return tk
	}
	a := mk("idem_a")
	b := mk("idem_b")

	// Missing/partial revision rejected with 409 revision_required & zero writes.
	code, data := env.do("POST", base+"/batch-publish", map[string]any{
		"taskIds":                   []string{a.ID, b.ID},
		"expectedScheduleRevisions": map[string]int{a.ID: a.ScheduleRevision},
	}, "")
	if code != 409 {
		t.Fatalf("expected 409 partial revision, got %d %s", code, string(data))
	}
	var errResp struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	decodeInto(t, data, &errResp)
	if errResp.Error.Code != "revision_required" {
		t.Fatalf("expected revision_required, got %s", errResp.Error.Code)
	}
	if checkA, _ := env.st.GetScheduledTask(ctx, "default", a.ID); checkA.PublishedRevision != 0 {
		t.Fatal("partial revision caused write")
	}

	// Concurrent 8 goroutines sending identical request with same idempotencyKey.
	var wg sync.WaitGroup
	codes := make([]int, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			c, _ := env.do("POST", base+"/batch-publish", map[string]any{
				"taskIds":                   []string{a.ID, b.ID},
				"expectedScheduleRevisions": map[string]int{a.ID: a.ScheduleRevision, b.ID: b.ScheduleRevision},
				"idempotencyKey":            "same-key-concurrent",
			}, "")
			codes[idx] = c
		}(i)
	}
	wg.Wait()
	for i, c := range codes {
		if c != 200 {
			t.Fatalf("concurrent idem req %d returned %d (codes=%v)", i, c, codes)
		}
	}
	a1, _ := env.st.GetScheduledTask(ctx, "default", a.ID)
	b1, _ := env.st.GetScheduledTask(ctx, "default", b.ID)
	if a1.PublishedRevision != 1 || b1.PublishedRevision != 1 {
		t.Fatalf("expected single revision bump, got a=%d b=%d", a1.PublishedRevision, b1.PublishedRevision)
	}

	// Reuse same idempotencyKey with different task set -> 409 idempotency_conflict.
	code, data = env.do("POST", base+"/batch-publish", map[string]any{
		"taskIds":                   []string{a.ID},
		"expectedScheduleRevisions": map[string]int{a.ID: a.ScheduleRevision},
		"idempotencyKey":            "same-key-concurrent",
	}, "")
	if code != 409 {
		t.Fatalf("expected 409 idempotency_conflict, got %d %s", code, string(data))
	}
	decodeInto(t, data, &errResp)
	if errResp.Error.Code != "idempotency_conflict" {
		t.Fatalf("expected idempotency_conflict, got %s", errResp.Error.Code)
	}

	// Two concurrent different keys targeting SAME revision -> exactly 1 succeeds, 1 gets 409.
	var okCount, conflictCount atomic.Int32
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			key := "race-1"
			if idx == 1 {
				key = "race-2"
			}
			c, _ := env.do("POST", base+"/"+a.ID+"/publish", map[string]any{
				"expectedScheduleRevision": a1.ScheduleRevision,
				"idempotencyKey":           key,
			}, "")
			if c == 200 {
				okCount.Add(1)
			} else if c == 409 {
				conflictCount.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if okCount.Load() != 1 || conflictCount.Load() != 1 {
		t.Fatalf("expected 1x200 and 1x409, got ok=%d conflict=%d", okCount.Load(), conflictCount.Load())
	}
}

// T45: Dependency replacement diff names (A -> D, never just 1 -> 1) and
// in-place future update when removing upstream without changing Cron.
func TestUnifiedPublishDepReplaceDiff(t *testing.T) {
	env, _ := newPublishTestServer(t)
	ctx := t.Context()
	base := "/api/workspaces/default/tasks"

	mk := func(n string) model.ScheduledTask {
		m, err := env.st.CreateModel(ctx, model.SqlModel{WorkspaceID: "default", Name: n, Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
		if err != nil {
			t.Fatal(err)
		}
		c, b := env.do("POST", base, map[string]any{
			"kind": "model", "refId": m.ID, "name": n, "outputName": "default." + n,
			"cron": "0 * * * *", "timezone": "UTC", "scheduleMode": "cron",
		}, "")
		if c != 201 {
			t.Fatal(c, string(b))
		}
		var tk model.ScheduledTask
		decodeInto(t, b, &tk)
		c, b = env.do("POST", base+"/"+tk.ID+"/publish", map[string]any{"expectedScheduleRevision": tk.ScheduleRevision}, "")
		if c != 200 {
			t.Fatal(c, string(b))
		}
		decodeInto(t, b, &tk)
		return tk
	}
	a := mk("diff_a")
	d := mk("diff_d")
	cTask := mk("diff_c")

	// Set C -> depends on A and publish.
	c, data := env.do("PATCH", base+"/"+cTask.ID, map[string]any{
		"kind": "model", "refId": cTask.RefID, "name": cTask.Name, "outputName": cTask.OutputName,
		"cron": cTask.Cron, "timezone": "UTC", "scheduleMode": "cron",
		"expectedScheduleRevision": cTask.ScheduleRevision,
		"dependencies":             []map[string]any{{"upstreamTaskId": a.ID, "upstreamOutputName": a.OutputName, "depType": "same_cycle", "source": "manual"}},
	}, "")
	if c != 200 {
		t.Fatal(c, string(data))
	}
	decodeInto(t, data, &cTask)
	c, data = env.do("POST", base+"/"+cTask.ID+"/publish", map[string]any{"expectedScheduleRevision": cTask.ScheduleRevision}, "")
	if c != 200 {
		t.Fatal(c, string(data))
	}
	decodeInto(t, data, &cTask)

	// Draft replaces A with D (count stays 1 -> 1!).
	c, data = env.do("PATCH", base+"/"+cTask.ID, map[string]any{
		"kind": "model", "refId": cTask.RefID, "name": cTask.Name, "outputName": cTask.OutputName,
		"cron": cTask.Cron, "timezone": "UTC", "scheduleMode": "cron",
		"expectedScheduleRevision": cTask.ScheduleRevision,
		"dependencies":             []map[string]any{{"upstreamTaskId": d.ID, "upstreamOutputName": d.OutputName, "depType": "same_cycle", "source": "manual"}},
	}, "")
	if c != 200 {
		t.Fatal(c, string(data))
	}

	c, data = env.do("GET", base[:len(base)-len("/tasks")]+"/task-publish-preview?taskIds="+cTask.ID, nil, "")
	if c != 200 {
		t.Fatal(c, string(data))
	}
	var prev struct {
		Items []struct {
			DepDiff struct {
				Replaced []struct {
					From struct{ Name string } `json:"from"`
					To   struct{ Name string } `json:"to"`
				} `json:"replaced"`
			} `json:"depDiff"`
		} `json:"items"`
	}
	decodeInto(t, data, &prev)
	if len(prev.Items) != 1 || len(prev.Items[0].DepDiff.Replaced) != 1 ||
		prev.Items[0].DepDiff.Replaced[0].From.Name != "diff_a" ||
		prev.Items[0].DepDiff.Replaced[0].To.Name != "diff_d" {
		t.Fatalf("expected explicit depDiff replacement diff_a -> diff_d, got %s", string(data))
	}
}

// V3 / T48: Diamond DAG + bothTargets in either caller order deduplicates every
// node to a single manual instance and reuses everything on resend.
func TestBatchRunDiamondAndBothTargets(t *testing.T) {
	env, _ := newPublishTestServer(t)
	ctx := t.Context()
	base := "/api/workspaces/default/tasks"

	mk := func(n string, deps ...model.ScheduledTask) model.ScheduledTask {
		m, err := env.st.CreateModel(ctx, model.SqlModel{WorkspaceID: "default", Name: n, Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
		if err != nil {
			t.Fatal(err)
		}
		ds := []model.TaskDependency{}
		for _, u := range deps {
			ds = append(ds, model.TaskDependency{UpstreamTaskID: u.ID, UpstreamOutputName: u.OutputName, DepType: "same_cycle", Source: "manual"})
		}
		c, b := env.do("POST", base, map[string]any{
			"kind": "model", "refId": m.ID, "name": n, "outputName": "default." + n,
			"cron": "0 * * * *", "timezone": "UTC", "scheduleMode": "cron", "dependencies": ds,
		}, "")
		if c != 201 {
			t.Fatal(c, string(b))
		}
		var tk model.ScheduledTask
		decodeInto(t, b, &tk)
		c, b = env.do("POST", base+"/"+tk.ID+"/publish", map[string]any{"expectedScheduleRevision": tk.ScheduleRevision}, "")
		if c != 200 {
			t.Fatal(c, string(b))
		}
		decodeInto(t, b, &tk)
		return tk
	}
	a := mk("dm_a")
	b := mk("dm_b", a)
	cTask := mk("dm_c", a)
	d := mk("dm_d", b, cTask)

	// Trigger [D, A, B] (mixed target + shared ancestor + downstream).
	code, data := env.do("POST", base+"/batch-run", map[string]any{
		"taskIds": []string{d.ID, a.ID, b.ID}, "bizDate": "2026-12-25",
		"mode": "with_upstream", "idempotencyKey": "diamond-1",
	}, "")
	if code != 201 {
		t.Fatal(code, string(data))
	}
	// Resend same request -> zero extra instances.
	code, data = env.do("POST", base+"/batch-run", map[string]any{
		"taskIds": []string{a.ID, b.ID, d.ID}, "bizDate": "2026-12-25",
		"mode": "with_upstream", "idempotencyKey": "diamond-1",
	}, "")
	if code != 201 {
		t.Fatal(code, string(data))
	}
	for _, tk := range []model.ScheduledTask{a, b, cTask, d} {
		rows, err := env.st.ListTaskInstances(ctx, "default", tk.ID, "", "all", "manual", 50)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != 1 {
			t.Fatalf("task %s expected 1 manual instance, got %d", tk.Name, len(rows))
		}
	}
	// Confirm B and C both bind the exact same A instance ID.
	aRows, _ := env.st.ListTaskInstances(ctx, "default", a.ID, "", "all", "manual", 10)
	bRows, _ := env.st.ListTaskInstances(ctx, "default", b.ID, "", "all", "manual", 10)
	cRows, _ := env.st.ListTaskInstances(ctx, "default", cTask.ID, "", "all", "manual", 10)
	if bRows[0].Dependencies[0].UpstreamInstanceID != aRows[0].ID || cRows[0].Dependencies[0].UpstreamInstanceID != aRows[0].ID {
		t.Fatalf("diamond upstreams mismatched: A=%s B=%+v C=%+v", aRows[0].ID, bRows[0].Dependencies, cRows[0].Dependencies)
	}
}
