package dagster

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/scheduler"
	"github.com/redSun64/agent-data-studio/internal/store"
)

// TestP0ManualRequestPartialLaunchRecovery proves that a persisted launch plan
// can recover a partially-launched multi-group request without re-launching a
// group whose link already exists. A second replay is also a no-op.
func TestP0ManualRequestPartialLaunchRecovery(t *testing.T) {
	orch, st, wsID := setupTestOrchestrator(t)
	ctx := context.Background()
	m1, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "p0_utc", SQL: "select 1"})
	m2, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "p0_sh", SQL: "select 2"})
	a, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{WorkspaceID: wsID, Kind: "model", RefID: m1.ID, Name: "p0_utc_task", OutputName: "default.p0_utc", Cron: "0 * * * *", Timezone: "UTC", ScheduleMode: "cron"})
	b, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{WorkspaceID: wsID, Kind: "model", RefID: m2.ID, Name: "p0_sh_task", OutputName: "default.p0_sh", Cron: "0 * * * *", Timezone: "Asia/Shanghai", ScheduleMode: "cron"})
	if _, err := orch.PublishRelease(ctx, PublishOptions{PublishRequest: scheduler.PublishRequest{
		WorkspaceID: wsID, TaskIDs: []string{a.ID, b.ID},
		ExpectedScheduleRevisions: map[string]int{a.ID: a.ScheduleRevision, b.ID: b.ScheduleRevision},
	}}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	ws, _ := st.GetWorkspace(ctx, wsID)
	stState, _ := st.GetDagsterState(ctx, wsID)
	byID := map[string]model.ScheduledTask{}
	all, _ := st.ListScheduledTasks(ctx, wsID)
	for _, tk := range all {
		byID[tk.ID] = tk
	}
	plan, err := orch.buildManualRequestPlan(ctx, ws, stState, byID,
		map[string]bool{a.ID: true, b.ID: true}, "2026-12-25", "2026-12-25-08:00",
		"default", "p0-req", "manual:"+wsID+":p0-req", "")
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	if len(plan.Groups) != 2 {
		t.Fatalf("expected two partition groups, got %d", len(plan.Groups))
	}
	req, won, err := st.ReserveDagsterManualRequest(ctx, wsID, "p0-req", "hash-p0")
	if err != nil || !won {
		t.Fatalf("reserve: won=%v err=%v", won, err)
	}
	planBytes, _ := json.Marshal(plan)
	if err := st.SetDagsterManualRequestPlan(ctx, wsID, "p0-req", stState.ActiveReleaseID, string(planBytes)); err != nil {
		t.Fatalf("set plan: %v", err)
	}
	req, err = st.GetDagsterManualRequest(ctx, wsID, "p0-req")
	if err != nil {
		t.Fatalf("reload request: %v", err)
	}
	// Simulate the crash after group 0's link was saved but before group 1 was
	// launched: group 0 must never be sent to Dagster again.
	if err := st.SaveDagsterRunLink(ctx, storeRunLink(wsID, plan, plan.Groups[0], "run-existing")); err != nil {
		t.Fatalf("seed link: %v", err)
	}
	var launches int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var reqBody struct {
			Query string `json:"query"`
		}
		_ = json.NewDecoder(r.Body).Decode(&reqBody)
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(reqBody.Query, "runsOrError") {
			_, _ = w.Write([]byte(`{"data":{"runsOrError":{"results":[]}}}`))
			return
		}
		if strings.Contains(reqBody.Query, "launchRun") {
			atomic.AddInt32(&launches, 1)
			_, _ = w.Write([]byte(`{"data":{"launchRun":{"__typename":"LaunchRunSuccess","run":{"runId":"run-new","status":"STARTING"}}}}`))
			return
		}
		http.Error(w, "unexpected query", http.StatusBadRequest)
	}))
	defer srv.Close()
	orch.Client = NewClient(srv.URL, "ads_orchestrator")

	resp, err := orch.recoverLaunchingManualRequestLocked(ctx, req)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	runIDs, _ := resp["runIds"].([]string)
	if len(runIDs) != 2 || runIDs[0] != "run-existing" || runIDs[1] != "run-new" {
		t.Fatalf("unexpected recovered runs: %#v", resp["runIds"])
	}
	if got := atomic.LoadInt32(&launches); got != 1 {
		t.Fatalf("expected exactly one launch for the missing group, got %d", got)
	}
	req, err = st.GetDagsterManualRequest(ctx, wsID, "p0-req")
	if err != nil {
		t.Fatalf("reload completed request: %v", err)
	}
	again, err := orch.recoverLaunchingManualRequestLocked(ctx, req)
	if err != nil {
		t.Fatalf("recover again: %v", err)
	}
	if again["reused"] != true || atomic.LoadInt32(&launches) != 1 {
		t.Fatalf("second replay must reuse without launching: resp=%#v launches=%d", again, launches)
	}
}

func storeRunLink(wsID string, plan manualRequestPlan, g manualGroupPlan, runID string) store.DagsterRunLink {
	return store.DagsterRunLink{
		DagsterRunID: runID, WorkspaceID: wsID, ReleaseID: plan.ReleaseID,
		TaskID: g.TaskIDs[0], TaskIDs: g.TaskIDs, ExecKey: plan.ExecKey,
		LogicalPeriod: g.LogicalPeriod, BizDate: g.BizDate, TriggerKind: "manual",
		ManualMode: plan.Mode, RequestID: plan.RequestID, LaunchKey: g.LaunchKey,
		JobName: g.JobName, Status: "queued",
	}
}

func TestManualRequestLockReclaimsOnlyIdleKeys(t *testing.T) {
	var o Orchestrator
	var active atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Go(func() {
			unlock := o.lockManualRequest("ws", "same")
			defer unlock()
			if active.Add(1) != 1 {
				t.Error("overlapping manual requests")
			}
			active.Add(-1)
		})
	}
	wg.Wait()
	if len(o.manualReqMu) != 0 {
		t.Fatal("idle request locks retained")
	}
}
