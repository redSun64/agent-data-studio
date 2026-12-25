package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/store"
)

func setupSchedulerTest(t *testing.T) (*store.Store, *Engine, string) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "ads.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	wss, err := st.ListWorkspaces(t.Context())
	if err != nil || len(wss) == 0 {
		t.Fatalf("ws: %v", err)
	}
	eng := New(st, nil, nil, t.TempDir(), 4)
	return st, eng, wss[0].ID
}

// T17, T18, T19: Shared hourly upstream, prev-cycle self-dep, failure recovery,
// restart catch-up/dedup, and resource slot gating.
func TestT17T18T19NodeSchedulerLifecycle(t *testing.T) {
	ctx := t.Context()
	st, eng, wsID := setupSchedulerTest(t)

	conn, _ := st.CreateConnection(ctx, model.Connection{
		WorkspaceID: wsID, Name: "pg", Role: "source", Kind: "postgres", Dialect: "postgres",
		Purpose: "sync", AllowSync: true, AllowDirectQuery: false,
	})
	syncJob, _ := st.CreateSyncJob(ctx, model.SyncJob{
		WorkspaceID: wsID, ConnectionID: conn.ID, Name: "orders_sync",
		SourceSchema: "public", SourceTable: "orders", TargetTable: "raw_orders",
		PrimaryKey: "id", CursorField: "updated_at", Mode: "incremental", StorageMode: "local",
	})
	mdlA, _ := st.CreateModel(ctx, model.SqlModel{
		WorkspaceID: wsID, Name: "rpt_daily_a", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1",
	})
	mdlB, _ := st.CreateModel(ctx, model.SqlModel{
		WorkspaceID: wsID, Name: "rpt_daily_b", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 2",
	})
	rawOrdersAsset, _ := st.CreateAssetWithVersion(ctx, model.Asset{
		WorkspaceID: wsID, Name: "raw_orders", Schema: "main", ConnectionID: model.LocalConnectionID,
		StorageEngine: "duckdb", Dialect: "duckdb", Origin: "pipeline", RowCount: 10,
	}, model.AssetVersion{WorkspaceID: wsID, Version: 1, RowCount: 10, IsCurrent: true})
	modelAAsset, _ := st.CreateAssetWithVersion(ctx, model.Asset{
		WorkspaceID: wsID, Name: "rpt_daily_a", Schema: "main", ConnectionID: model.LocalConnectionID,
		StorageEngine: "duckdb", Dialect: "duckdb", Origin: "sql_model", ModelID: mdlA.ID, RowCount: 1,
	}, model.AssetVersion{WorkspaceID: wsID, Version: 1, RowCount: 1, IsCurrent: true})
	dimAsset, _ := st.CreateAssetWithVersion(ctx, model.Asset{
		WorkspaceID: wsID, Name: "dim_customer", Schema: "main", ConnectionID: model.LocalConnectionID,
		StorageEngine: "duckdb", Dialect: "duckdb", Origin: "file", RowCount: 5,
	}, model.AssetVersion{WorkspaceID: wsID, Version: 1, RowCount: 5, IsCurrent: true})

	firstHour := time.Date(2026, 12, 25, 1, 0, 0, 0, time.UTC)
	secondHour := time.Date(2026, 12, 25, 2, 0, 0, 0, time.UTC)

	// Publish hourly shared sync task (no workflow needed!).
	tSync, err := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "sync", RefID: syncJob.ID, Name: "orders_hourly",
		OutputName: "default.orders_hourly", Cron: "0 * * * *", Timezone: "UTC",
		ScheduleMode: "cron", BizDateOffsetDays: 0, FirstPlannedAt: firstHour.Format(time.RFC3339),
	})
	if err != nil {
		t.Fatalf("create sync task: %v", err)
	}
	tSync, err = eng.PublishTask(ctx, wsID, tSync.ID)
	if err != nil {
		t.Fatalf("publish sync task: %v", err)
	}

	// Model A depends on orders_hourly (same_cycle) + dim_customer (read_existing) + prev_cycle!
	tA, err := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: mdlA.ID, Name: "model_a",
		OutputName: "default.model_a", Cron: "0 * * * *", Timezone: "UTC",
		ScheduleMode: "cron", BizDateOffsetDays: 0, DependsOnPrev: true,
		FirstPlannedAt: firstHour.Format(time.RFC3339),
		Dependencies: []model.TaskDependency{
			{UpstreamOutputName: tSync.OutputName, UpstreamTaskID: tSync.ID, DepType: "same_cycle", Source: "manual"},
			{UpstreamOutputName: "default.dim_customer", UpstreamAssetID: dimAsset.ID, DepType: "read_existing", Source: "manual"},
		},
	})
	if err != nil {
		t.Fatalf("create model_a: %v", err)
	}
	tA, err = eng.PublishTask(ctx, wsID, tA.ID)
	if err != nil {
		t.Fatalf("publish model_a: %v", err)
	}

	// Model B depends on the SAME orders_hourly (same_cycle), NO dependsOnPrev!
	tB, err := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: mdlB.ID, Name: "model_b",
		OutputName: "default.model_b", Cron: "0 * * * *", Timezone: "UTC",
		ScheduleMode: "cron", BizDateOffsetDays: 0,
		FirstPlannedAt: firstHour.Format(time.RFC3339),
		Dependencies: []model.TaskDependency{
			{UpstreamOutputName: tSync.OutputName, UpstreamTaskID: tSync.ID, DepType: "same_cycle", Source: "manual"},
		},
	})
	if err != nil {
		t.Fatalf("create model_b: %v", err)
	}
	tB, err = eng.PublishTask(ctx, wsID, tB.ID)
	if err != nil {
		t.Fatalf("publish model_b: %v", err)
	}

	// Reject frequency mismatch on publish!
	badFreq, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: mdlB.ID, Name: "bad_freq",
		OutputName: "default.bad_freq", Cron: "0 3 * * *", Timezone: "UTC",
		ScheduleMode: "cron",
		Dependencies: []model.TaskDependency{
			{UpstreamOutputName: tSync.OutputName, UpstreamTaskID: tSync.ID, DepType: "same_cycle", Source: "manual"},
		},
	})
	if _, err := eng.PublishTask(ctx, wsID, badFreq.ID); err == nil {
		t.Fatal("expected frequency mismatch publish error")
	}

	// Deterministic executor: track counts, fail model_a@01:00 on first try.
	var mu sync.Mutex
	execCount := map[string]int{}
	boundVersions := map[string]string{}
	failAOnce := true
	eng.Exec = func(ctx context.Context, inst model.TaskInstance, task model.ScheduledTask, inputs map[string]string) (ExecResult, error) {
		mu.Lock()
		key := inst.TaskName + "@" + inst.PlannedAtUTC
		execCount[key]++
		if v, ok := inputs[rawOrdersAsset.ID]; ok {
			boundVersions[key] = v
		}
		shouldFail := task.ID == tA.ID && inst.PlannedAtUTC == firstHour.Format(time.RFC3339) && failAOnce
		if shouldFail {
			failAOnce = false
		}
		mu.Unlock()
		if shouldFail {
			return ExecResult{}, fmt.Errorf("simulated model_a failure at hour 1")
		}
		outAssetID := ""
		if task.ID == tSync.ID {
			outAssetID = rawOrdersAsset.ID
		} else if task.ID == tA.ID {
			outAssetID = modelAAsset.ID
		}
		return ExecResult{OutputAssetID: outAssetID, OutputVersionID: "ver-" + inst.TaskName + "-" + inst.PlannedAtUTC}, nil
	}

	// T19: Plan across BOTH missed hours twice (simulating restart + duplicate scan).
	if _, err := eng.PlanAll(ctx, secondHour); err != nil {
		t.Fatalf("plan1: %v", err)
	}
	nDup, err := eng.PlanAll(ctx, secondHour)
	if err != nil || nDup != 0 {
		t.Fatalf("T19 duplicate scan must create 0 new instances, got %d err=%v", nDup, err)
	}

	// Dispatch passes: sync@01 & sync@02 run ONCE each; model_a@01 fails; model_b@01 & model_b@02 succeed;
	// model_a@02 MUST stay waiting_upstream blocked by model_a@01!
	for i := 0; i < 4; i++ {
		_, _ = eng.DispatchOnce(ctx, secondHour, false)
	}

	if execCount["orders_hourly@"+firstHour.Format(time.RFC3339)] != 1 || execCount["orders_hourly@"+secondHour.Format(time.RFC3339)] != 1 {
		t.Fatalf("T17 shared upstream must execute EXACTLY once per hour: %+v", execCount)
	}
	instA1, _ := st.GetScheduledTaskInstance(ctx, wsID, tA.ID, firstHour.Format(time.RFC3339))
	instA2, _ := st.GetScheduledTaskInstance(ctx, wsID, tA.ID, secondHour.Format(time.RFC3339))
	instB2, _ := st.GetScheduledTaskInstance(ctx, wsID, tB.ID, secondHour.Format(time.RFC3339))
	if instA1.Status != "failed" {
		t.Fatalf("T18 expected model_a@01 failed, got %s", instA1.Status)
	}
	if instA2.Status != "waiting_upstream" || instA2.BlockingInstanceID != instA1.ID {
		t.Fatalf("T18 expected model_a@02 waiting_upstream blocked by %s, got status=%s blocker=%s", instA1.ID, instA2.Status, instA2.BlockingInstanceID)
	}
	if instB2.Status != "success" {
		t.Fatalf("T18 model_b@02 must NOT wait for model_a@01, got %s", instB2.Status)
	}

	// Retry model_a@01 -> succeeds -> wakes model_a@02 automatically!
	if _, err := eng.RetryInstance(ctx, wsID, instA1.ID); err != nil {
		t.Fatalf("retry a1: %v", err)
	}
	for i := 0; i < 3; i++ {
		_, _ = eng.DispatchOnce(ctx, secondHour, false)
	}
	instA2After, _ := st.GetScheduledTaskInstance(ctx, wsID, tA.ID, secondHour.Format(time.RFC3339))
	if instA2After.Status != "success" {
		t.Fatalf("T18 expected model_a@02 woken and succeeded, got %s (%s)", instA2After.Status, instA2After.WaitReason)
	}

	// T17: BOTH models at hour 2 bound the EXACT same upstream sync output version!
	wantSyncVer2 := "ver-orders_hourly-" + secondHour.Format(time.RFC3339)
	if boundVersions["model_a@"+secondHour.Format(time.RFC3339)] != wantSyncVer2 || boundVersions["model_b@"+secondHour.Format(time.RFC3339)] != wantSyncVer2 {
		t.Fatalf("T17 consumers must bind identical upstream version %s, got %+v", wantSyncVer2, boundVersions)
	}
}

// T20: Shadow diff, cutover to node mode, and rollback safety.
func TestT20ShadowDiffCutoverAndRollback(t *testing.T) {
	ctx := t.Context()
	st, eng, wsID := setupSchedulerTest(t)

	mdl, _ := st.CreateModel(ctx, model.SqlModel{
		WorkspaceID: wsID, Name: "m_t20", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1",
	})
	wf, err := st.CreateWorkflow(ctx, model.Workflow{
		WorkspaceID: wsID, Name: "wf_t20", Cron: "0 3 * * *", Time: "03:00", Timezone: "Asia/Shanghai",
		Enabled: true, Status: "published", Revision: 1,
		Steps: []model.WorkflowStep{{ID: "s1", Kind: "model", Ref: mdl.ID, Label: "m_t20", Parents: []string{}}},
	})
	if err != nil {
		t.Fatalf("wf: %v", err)
	}
	tk, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: mdl.ID, Name: "m_t20_node",
		OutputName: "default.m_t20_node", Cron: "0 3 * * *", Timezone: "Asia/Shanghai",
		ScheduleMode: "cron",
	})
	_, _ = eng.PublishTask(ctx, wsID, tk.ID)

	diff, err := eng.ShadowDiff(ctx, wsID, wf.ID, time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("shadow diff: %v", err)
	}
	if len(diff["matchedTasks"].([]map[string]any)) != 1 {
		t.Fatalf("expected 1 matched task, got %+v", diff)
	}
	// Cutover to node -> legacy workflow disabled.
	if _, err := eng.CutoverWorkflow(ctx, wsID, wf.ID, "node"); err != nil {
		t.Fatalf("cutover node: %v", err)
	}
	afterCut, _ := st.GetWorkflow(ctx, wsID, wf.ID)
	if afterCut.Enabled {
		t.Fatal("T20 legacy workflow MUST be disabled after cutover to node")
	}
	// Rollback to legacy -> node task paused, legacy workflow re-enabled.
	if _, err := eng.CutoverWorkflow(ctx, wsID, wf.ID, "legacy"); err != nil {
		t.Fatalf("rollback legacy: %v", err)
	}
	tkAfter, _ := st.GetScheduledTask(ctx, wsID, tk.ID)
	wfAfter, _ := st.GetWorkflow(ctx, wsID, wf.ID)
	if tkAfter.Enabled || !wfAfter.Enabled {
		t.Fatalf("T20 rollback mismatch: task.Enabled=%v wf.Enabled=%v", tkAfter.Enabled, wfAfter.Enabled)
	}
}

// T24: Monthly cron lookback, batched 24h catch-up across 72h gap, and future lookahead instances.
func TestT24MonthlyCronBatchedCatchupAndLookahead(t *testing.T) {
	ctx := t.Context()
	st, eng, wsID := setupSchedulerTest(t)

	mdl, _ := st.CreateModel(ctx, model.SqlModel{
		WorkspaceID: wsID, Name: "m_monthly", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1",
	})
	firstMonth := time.Date(2026, 1, 1, 3, 0, 0, 0, time.UTC)
	secondMonth := time.Date(2026, 2, 1, 3, 0, 0, 0, time.UTC)

	tkM, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: mdl.ID, Name: "monthly_rpt",
		OutputName: "default.monthly_rpt", Cron: "0 3 1 * *", Timezone: "UTC",
		ScheduleMode: "cron", DependsOnPrev: true, FirstPlannedAt: firstMonth.Format(time.RFC3339),
	})
	tkM, err := eng.PublishTask(ctx, wsID, tkM.ID)
	if err != nil {
		t.Fatalf("publish monthly: %v", err)
	}
	// Plan Jan 1, then jump 31 days to Feb 1 (monthly gap > 30d requires 45d lookback).
	if err := st.SetSchedulerCursor(ctx, wsID, firstMonth.Add(-time.Hour).Format(time.RFC3339)); err != nil {
		t.Fatalf("set cursor: %v", err)
	}
	if _, _, err := eng.ensureScheduledInstance(ctx, tkM, firstMonth, map[string]model.ScheduledTask{tkM.ID: tkM}); err != nil {
		t.Fatalf("plan jan: %v", err)
	}
	instFeb, _, err := eng.ensureScheduledInstance(ctx, tkM, secondMonth, map[string]model.ScheduledTask{tkM.ID: tkM})
	if err != nil {
		t.Fatalf("plan feb: %v", err)
	}
	instJan, _ := st.GetScheduledTaskInstance(ctx, wsID, tkM.ID, firstMonth.Format(time.RFC3339))
	if len(instFeb.Dependencies) != 1 || instFeb.Dependencies[0].DepType != "prev_cycle" || instFeb.Dependencies[0].UpstreamInstanceID != instJan.ID {
		t.Fatalf("expected monthly prev_cycle dep on Jan (%s), got %+v", instJan.ID, instFeb.Dependencies)
	}

	// Hourly task batched catch-up (72h gap -> 24h per PlanWorkspace call) + Lookahead future instances.
	tkH, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: mdl.ID, Name: "hourly_catch",
		OutputName: "default.hourly_catch", Cron: "0 * * * *", Timezone: "UTC",
		ScheduleMode: "cron", FirstPlannedAt: time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC).Format(time.RFC3339),
	})
	_, _ = eng.PublishTask(ctx, wsID, tkH.ID)
	eng.Lookahead = 2 * time.Hour
	startCursor := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	now := startCursor.Add(72 * time.Hour)
	_ = st.SetSchedulerCursor(ctx, wsID, startCursor.Format(time.RFC3339))
	if _, err := eng.PlanWorkspace(ctx, wsID, now); err != nil {
		t.Fatalf("catchup pass 1: %v", err)
	}
	c1, _ := st.GetSchedulerCursor(ctx, wsID)
	if c1 != startCursor.Add(24*time.Hour).Format(time.RFC3339) {
		t.Fatalf("expected cursor to advance by 24h slice, got %s", c1)
	}
	for i := 0; i < 3; i++ {
		_, _ = eng.PlanWorkspace(ctx, wsID, now)
	}
	futureInst, err := st.GetScheduledTaskInstance(ctx, wsID, tkH.ID, now.Add(2*time.Hour).Format(time.RFC3339))
	if err != nil {
		t.Fatalf("expected lookahead future instance at +2h: %v", err)
	}
	_, _ = eng.DispatchOnce(ctx, now, false)
	futureAfter, _ := st.GetTaskInstance(ctx, wsID, futureInst.ID)
	if futureAfter.Status != "waiting_time" {
		t.Fatalf("expected future instance to remain waiting_time, got %s", futureAfter.Status)
	}
}

// T25: Automatic retry respects next_retry_at backoff and succeeds without manual intervention.
func TestT25AutoRetryBackoff(t *testing.T) {
	ctx := t.Context()
	st, eng, wsID := setupSchedulerTest(t)

	mdl, _ := st.CreateModel(ctx, model.SqlModel{
		WorkspaceID: wsID, Name: "m_retry", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1",
	})
	base := time.Date(2026, 12, 25, 4, 0, 0, 0, time.UTC)
	tk, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: mdl.ID, Name: "retry_task",
		OutputName: "default.retry_task", Cron: "0 * * * *", Timezone: "UTC",
		ScheduleMode: "cron", MaxRetries: 2, RetryIntervalSec: 60,
		FirstPlannedAt: base.Format(time.RFC3339),
	})
	tk, err := eng.PublishTask(ctx, wsID, tk.ID)
	if err != nil {
		t.Fatalf("publish retry: %v", err)
	}
	attempts := 0
	eng.Exec = func(ctx context.Context, inst model.TaskInstance, task model.ScheduledTask, inputs map[string]string) (ExecResult, error) {
		attempts++
		if attempts == 1 {
			return ExecResult{}, fmt.Errorf("transient error")
		}
		return ExecResult{OutputVersionID: "v-ok"}, nil
	}
	_, _, err = eng.ensureScheduledInstance(ctx, tk, base, map[string]model.ScheduledTask{tk.ID: tk})
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	_, _ = eng.DispatchOnce(ctx, base, false)
	inst1, _ := st.GetScheduledTaskInstance(ctx, wsID, tk.ID, base.Format(time.RFC3339))
	if inst1.Status != "waiting_time" || inst1.NextRetryAt == "" || attempts != 1 {
		t.Fatalf("expected waiting_time with nextRetryAt after transient error, got status=%s next=%s attempts=%d", inst1.Status, inst1.NextRetryAt, attempts)
	}
	// Before nextRetryAt: must NOT run.
	_, _ = eng.DispatchOnce(ctx, base.Add(30*time.Second), false)
	if attempts != 1 {
		t.Fatalf("expected retry NOT to fire before backoff elapsed, attempts=%d", attempts)
	}
	// At/after nextRetryAt: runs and succeeds!
	nr, _ := time.Parse(time.RFC3339, inst1.NextRetryAt)
	_, _ = eng.DispatchOnce(ctx, nr.Add(time.Second), false)
	inst2, _ := st.GetTaskInstance(ctx, wsID, inst1.ID)
	if inst2.Status != "success" || attempts != 2 {
		t.Fatalf("expected success on attempt 2, got status=%s attempts=%d err=%s", inst2.Status, attempts, inst2.Error)
	}
}

// F2 + T31: Staggered consumers (15 * * * * and 30 * * * *) sharing an hourly producer (0 * * * *)
// with default 24h Lookahead MUST bind to the producer's exact :00 firing and NEVER fabricate :15/:30 producer instances.
func TestF2OffsetAndSharedConsumers(t *testing.T) {
	ctx := t.Context()
	st, eng, wsID := setupSchedulerTest(t)
	if eng.Lookahead != 24*time.Hour {
		t.Fatalf("expected default Lookahead=24h, got %s", eng.Lookahead)
	}

	mUp, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "m_up", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
	m15, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "m_15", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
	m30, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "m_30", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})

	base := time.Date(2030, 1, 2, 3, 0, 0, 0, time.UTC)
	_ = st.SetSchedulerCursor(ctx, wsID, base.Add(-time.Minute).Format(time.RFC3339))

	tUp, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: mUp.ID, Name: "up_hourly",
		OutputName: "default.up_hourly", Cron: "0 * * * *", Timezone: "UTC",
		ScheduleMode: "cron", FirstPlannedAt: base.Format(time.RFC3339),
	})
	tUp, err := eng.PublishTask(ctx, wsID, tUp.ID)
	if err != nil {
		t.Fatalf("publish up: %v", err)
	}
	t15, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: m15.ID, Name: "dn_15",
		OutputName: "default.dn_15", Cron: "15 * * * *", Timezone: "UTC",
		ScheduleMode: "cron", FirstPlannedAt: base.Add(15 * time.Minute).Format(time.RFC3339),
		Dependencies: []model.TaskDependency{{UpstreamTaskID: tUp.ID, UpstreamOutputName: tUp.OutputName, DepType: "same_cycle", Source: "manual"}},
	})
	t15, err = eng.PublishTask(ctx, wsID, t15.ID)
	if err != nil {
		t.Fatalf("publish dn_15: %v", err)
	}
	t30, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: m30.ID, Name: "dn_30",
		OutputName: "default.dn_30", Cron: "30 * * * *", Timezone: "UTC",
		ScheduleMode: "cron", FirstPlannedAt: base.Add(30 * time.Minute).Format(time.RFC3339),
		Dependencies: []model.TaskDependency{{UpstreamTaskID: tUp.ID, UpstreamOutputName: tUp.OutputName, DepType: "same_cycle", Source: "manual"}},
	})
	t30, err = eng.PublishTask(ctx, wsID, t30.ID)
	if err != nil {
		t.Fatalf("publish dn_30: %v", err)
	}

	if _, err := eng.PlanWorkspace(ctx, wsID, base.Add(30*time.Minute)); err != nil {
		t.Fatalf("plan: %v", err)
	}
	upList, _ := st.ListTaskInstances(ctx, wsID, tUp.ID, "", "all", "schedule", 100)
	for _, u := range upList {
		pt, _ := time.Parse(time.RFC3339, u.PlannedAtUTC)
		if pt.Minute() != 0 {
			t.Fatalf("phantom off-schedule upstream instance generated: %s", u.PlannedAtUTC)
		}
	}
	up03, err := st.GetScheduledTaskInstance(ctx, wsID, tUp.ID, base.Format(time.RFC3339))
	if err != nil {
		t.Fatalf("expected upstream@03:00: %v", err)
	}
	dn15, err := st.GetScheduledTaskInstance(ctx, wsID, t15.ID, base.Add(15*time.Minute).Format(time.RFC3339))
	if err != nil {
		t.Fatalf("expected dn_15@03:15: %v", err)
	}
	dn30, err := st.GetScheduledTaskInstance(ctx, wsID, t30.ID, base.Add(30*time.Minute).Format(time.RFC3339))
	if err != nil {
		t.Fatalf("expected dn_30@03:30: %v", err)
	}
	if len(dn15.Dependencies) != 1 || dn15.Dependencies[0].UpstreamInstanceID != up03.ID || dn15.Dependencies[0].ExpectedPlannedAtUTC != base.Format(time.RFC3339) {
		t.Fatalf("dn_15@03:15 must bind upstream@03:00 (%s), got %+v", up03.ID, dn15.Dependencies)
	}
	if len(dn30.Dependencies) != 1 || dn30.Dependencies[0].UpstreamInstanceID != up03.ID || dn30.Dependencies[0].ExpectedPlannedAtUTC != base.Format(time.RFC3339) {
		t.Fatalf("dn_30@03:30 must bind upstream@03:00 (%s), got %+v", up03.ID, dn30.Dependencies)
	}
}

// U2: Changing schedule cancels superseded unstarted instances; restart/replan does not resurrect old plan.
func TestU2ChangeCronCancelsOldUnstarted(t *testing.T) {
	ctx := t.Context()
	st, eng, wsID := setupSchedulerTest(t)
	eng.Lookahead = 2 * time.Hour
	m, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "u2_model", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
	at := time.Date(2030, 1, 2, 3, 0, 0, 0, time.UTC)
	_ = st.SetSchedulerCursor(ctx, wsID, at.Add(-time.Minute).Format(time.RFC3339))

	tk, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: m.ID, Name: "u2_task", OutputName: "default.u2_task",
		Cron: "0 * * * *", Timezone: "UTC", ScheduleMode: "cron", FirstPlannedAt: at.Format(time.RFC3339),
	})
	tk, err := eng.PublishTask(ctx, wsID, tk.ID)
	if err != nil {
		t.Fatal(err)
	}
	runs := []string{}
	eng.Exec = func(_ context.Context, i model.TaskInstance, _ model.ScheduledTask, _ map[string]string) (ExecResult, error) {
		runs = append(runs, i.PlannedAtUTC)
		return ExecResult{OutputVersionID: "v-ok"}, nil
	}
	_, _ = eng.PlanWorkspace(ctx, wsID, at)
	_, _ = eng.DispatchOnce(ctx, at, false)
	runs = nil
	// Change cron 0 -> 30 via draft + publish.
	draft := model.TaskDraftConfig{
		Name: tk.Name, OutputName: tk.OutputName, Cron: "30 * * * *", Timezone: "UTC",
		ScheduleMode: "cron", EmptyPolicy: "block", MaxConcurrent: 1, RetryIntervalSec: 30, TimeoutSec: 300,
		Dependencies: []model.TaskDependency{},
	}
	db, _ := json.Marshal(draft)
	_, _ = st.SaveTaskDraft(ctx, wsID, tk.ID, db, 0)
	if _, err := eng.PublishTask(ctx, wsID, tk.ID); err != nil {
		t.Fatal(err)
	}
	old04, err := st.GetScheduledTaskInstance(ctx, wsID, tk.ID, at.Add(time.Hour).Format(time.RFC3339))
	if err == nil && old04.Status != "canceled" {
		t.Fatalf("old unstarted instance at 04:00 must be canceled, got %s", old04.Status)
	}
	_, _ = eng.PlanWorkspace(ctx, wsID, at.Add(time.Minute))
	_, _ = eng.DispatchOnce(ctx, at.Add(90*time.Minute), false)
	if len(runs) != 2 || runs[0] != at.Add(30*time.Minute).Format(time.RFC3339) || runs[1] != at.Add(90*time.Minute).Format(time.RFC3339) {
		t.Fatalf("expected exactly [03:30, 04:30], got %v", runs)
	}
	canceledCheck, _ := st.GetScheduledTaskInstance(ctx, wsID, tk.ID, at.Add(time.Hour).Format(time.RFC3339))
	if canceledCheck.Status != "canceled" {
		t.Fatalf("old instance resurrected: %s", canceledCheck.Status)
	}
}

// U3: Historical manual run resolves exact bizDate/offset/planned point (exists & missing cases).
func TestU3HistoricalManualBinding(t *testing.T) {
	ctx := t.Context()
	st, eng, wsID := setupSchedulerTest(t)
	mUp, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "u3_up", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
	mDn, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "u3_dn", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
	up, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: mUp.ID, Name: "u3_up", OutputName: "default.u3_up",
		Cron: "0 * * * *", Timezone: "UTC", ScheduleMode: "cron",
	})
	up, _ = eng.PublishTask(ctx, wsID, up.ID)
	dn, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: mDn.ID, Name: "u3_dn", OutputName: "default.u3_dn",
		Cron: "0 * * * *", Timezone: "UTC", ScheduleMode: "cron",
		Dependencies: []model.TaskDependency{{UpstreamTaskID: up.ID, UpstreamOutputName: up.OutputName, DepType: "same_cycle", Source: "manual"}},
	})
	dn, _ = eng.PublishTask(ctx, wsID, dn.ID)

	histPlanned := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	histInst, _, err := st.CreateTaskInstanceWithDeps(ctx, model.TaskInstance{
		WorkspaceID: wsID, TaskID: up.ID, TaskName: up.Name, TaskKind: up.Kind,
		OutputID: up.OutputID, OutputName: up.OutputName, TriggerKind: "schedule",
		PlannedAtUTC: histPlanned.Format(time.RFC3339), BizDate: "2026-12-21", Timezone: "UTC",
		Status: "success", OutputVersionID: "ver-hist-20261221",
		IdempotencyKey: "hist-up-20261221",
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	runExists, _, err := eng.TriggerManual(ctx, wsID, dn.ID, "2026-12-21", "u3-exists")
	if err != nil {
		t.Fatal(err)
	}
	gotExists, _ := st.GetTaskInstance(ctx, wsID, runExists.ID)
	if len(gotExists.Dependencies) != 1 || gotExists.Dependencies[0].UpstreamInstanceID != histInst.ID || gotExists.Dependencies[0].Reason == "" {
		t.Fatalf("expected historical dep -> %s, got %+v", histInst.ID, gotExists.Dependencies)
	}
	runMissing, _, err := eng.TriggerManual(ctx, wsID, dn.ID, "2026-12-20", "u3-missing")
	if err != nil {
		t.Fatal(err)
	}
	gotMissing, _ := st.GetTaskInstance(ctx, wsID, runMissing.ID)
	if len(gotMissing.Dependencies) != 1 {
		t.Fatalf("missing dep edge: %+v", gotMissing.Dependencies)
	}
	dep := gotMissing.Dependencies[0]
	if dep.UpstreamInstanceID != "" || dep.ExpectedPlannedAtUTC != "2026-12-20T00:00:00Z" || dep.Reason == "" {
		t.Fatalf("missing historical day must wait explicitly, got %+v", dep)
	}
}

// U4: Shadow instances never execute after cutover; first formal point runs exactly once.
func TestU4ShadowIsolationAndFirstFormalRun(t *testing.T) {
	ctx := t.Context()
	st, eng, wsID := setupSchedulerTest(t)
	eng.Lookahead = 2 * time.Hour
	m, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "u4_m", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
	at := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	_ = st.SetSchedulerCursor(ctx, wsID, at.Add(-time.Minute).Format(time.RFC3339))
	tk, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: m.ID, Name: "u4_t", OutputName: "default.u4_t",
		Cron: "0 * * * *", Timezone: "UTC", ScheduleMode: "cron", FirstPlannedAt: at.Format(time.RFC3339),
	})
	tk, _ = eng.PublishTask(ctx, wsID, tk.ID)
	wf, _ := st.CreateWorkflow(ctx, model.Workflow{
		WorkspaceID: wsID, Name: "u4_wf", Cron: "0 * * * *", Time: "00:00", Timezone: "UTC",
		Enabled: true, Steps: []model.WorkflowStep{{ID: "s1", Kind: "model", Ref: m.ID, Label: "u4_t"}},
	})
	if _, err := eng.CutoverWorkflow(ctx, wsID, wf.ID, "shadow"); err != nil {
		t.Fatal(err)
	}
	runs := []string{}
	eng.Exec = func(_ context.Context, i model.TaskInstance, _ model.ScheduledTask, _ map[string]string) (ExecResult, error) {
		runs = append(runs, i.PlannedAtUTC)
		return ExecResult{OutputVersionID: "v"}, nil
	}
	_, _ = eng.PlanWorkspace(ctx, wsID, at)
	_, _ = eng.DispatchOnce(ctx, at, false)
	if len(runs) != 0 {
		t.Fatalf("shadow dispatched: %v", runs)
	}
	if _, err := eng.CutoverWorkflow(ctx, wsID, wf.ID, "node"); err != nil {
		t.Fatal(err)
	}
	_, _ = eng.DispatchOnce(ctx, at.Add(2*time.Minute), false)
	if len(runs) != 0 {
		t.Fatalf("historical shadow instance executed after cutover: %v", runs)
	}
	formalAt := time.Now().UTC().Truncate(time.Hour).Add(time.Hour)
	_, _ = eng.PlanWorkspace(ctx, wsID, formalAt)
	_, _ = eng.DispatchOnce(ctx, formalAt, false)
	if len(runs) != 1 || runs[0] != formalAt.Format(time.RFC3339) {
		t.Fatalf("expected first formal point %s once, got %v", formalAt.Format(time.RFC3339), runs)
	}
	shadowInst, err := st.GetScheduledTaskInstance(ctx, wsID, tk.ID, at.Format(time.RFC3339))
	if err != nil || !shadowInst.IsShadow {
		t.Fatalf("expected historical shadow record at %s, err=%v inst=%+v", at, err, shadowInst)
	}
	_ = st.UpdateTaskInstance(ctx, model.TaskInstance{ID: shadowInst.ID, Status: "failed", IsShadow: true, MaxAttempts: 1})
	if _, err := eng.RetryInstance(ctx, wsID, shadowInst.ID); err == nil {
		t.Fatal("retrying shadow record must be rejected")
	}
}

// U5: While legacy workflow is enabled, matching node task is not double-dispatched; unrelated task runs.
func TestU5LegacyOwnershipAndIndependentTask(t *testing.T) {
	ctx := t.Context()
	st, eng, wsID := setupSchedulerTest(t)
	m1, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "u5_legacy", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
	m2, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "u5_indep", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 2"})
	at := time.Date(2030, 1, 2, 3, 0, 0, 0, time.UTC)
	_ = st.SetSchedulerCursor(ctx, wsID, at.Add(-time.Minute).Format(time.RFC3339))
	tL, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{WorkspaceID: wsID, Kind: "model", RefID: m1.ID, Name: "u5_legacy", OutputName: "default.u5_legacy", Cron: "0 * * * *", Timezone: "UTC", ScheduleMode: "cron", FirstPlannedAt: at.Format(time.RFC3339)})
	tL, _ = eng.PublishTask(ctx, wsID, tL.ID)
	tI, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{WorkspaceID: wsID, Kind: "model", RefID: m2.ID, Name: "u5_indep", OutputName: "default.u5_indep", Cron: "0 * * * *", Timezone: "UTC", ScheduleMode: "cron", FirstPlannedAt: at.Format(time.RFC3339)})
	tI, _ = eng.PublishTask(ctx, wsID, tI.ID)
	wf, _ := st.CreateWorkflow(ctx, model.Workflow{
		WorkspaceID: wsID, Name: "u5_wf", Cron: "0 * * * *", Time: "00:00", Timezone: "UTC", Enabled: true,
		Steps: []model.WorkflowStep{{ID: "s1", Kind: "model", Ref: m1.ID, Label: "u5_legacy"}},
	})
	runs := []string{}
	eng.Exec = func(_ context.Context, i model.TaskInstance, _ model.ScheduledTask, _ map[string]string) (ExecResult, error) {
		runs = append(runs, i.TaskName)
		return ExecResult{OutputVersionID: "v"}, nil
	}
	_, _ = eng.PlanWorkspace(ctx, wsID, at)
	_, _ = eng.DispatchOnce(ctx, at, false)
	if len(runs) != 1 || runs[0] != "u5_indep" {
		t.Fatalf("expected only independent task u5_indep to run under legacy, got %v", runs)
	}
	if _, err := eng.CutoverWorkflow(ctx, wsID, wf.ID, "node"); err != nil {
		t.Fatal(err)
	}
	runs = nil
	nextHour := at.Add(time.Hour)
	_, _ = eng.PlanWorkspace(ctx, wsID, nextHour)
	_, _ = eng.DispatchOnce(ctx, nextHour, false)
	hasLegacy, hasIndep := false, false
	for _, r := range runs {
		if r == "u5_legacy" {
			hasLegacy = true
		}
		if r == "u5_indep" {
			hasIndep = true
		}
	}
	if !hasLegacy || !hasIndep {
		t.Fatalf("after node cutover expected both tasks once, got %v", runs)
	}
}

// U6: Minute 30 -> minute 00 cutover rejected; matching schedules can cut over without replaying old plan.
func TestU6CutoverTimeRejectionAndMatch(t *testing.T) {
	ctx := t.Context()
	st, eng, wsID := setupSchedulerTest(t)
	m, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "u6_m", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
	tk, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: m.ID, Name: "u6_t", OutputName: "default.u6_t",
		Cron: "0 * * * *", Timezone: "UTC", ScheduleMode: "cron",
	})
	tk, _ = eng.PublishTask(ctx, wsID, tk.ID)
	wfBad, _ := st.CreateWorkflow(ctx, model.Workflow{
		WorkspaceID: wsID, Name: "u6_bad", Cron: "30 * * * *", Time: "00:30", Timezone: "UTC", Enabled: true,
		Steps: []model.WorkflowStep{{ID: "s1", Kind: "model", Ref: m.ID, Label: "u6_t"}},
	})
	if _, err := eng.CutoverWorkflow(ctx, wsID, wfBad.ID, "node"); err == nil {
		t.Fatal("expected minute 30 -> minute 00 cutover rejected")
	}
	_, _ = st.SetWorkflowEnabled(ctx, wsID, wfBad.ID, false)
	wfOK, _ := st.CreateWorkflow(ctx, model.Workflow{
		WorkspaceID: wsID, Name: "u6_ok", Cron: "0 * * * *", Time: "00:00", Timezone: "UTC", Enabled: true,
		Steps: []model.WorkflowStep{{ID: "s1", Kind: "model", Ref: m.ID, Label: "u6_t"}},
	})
	if _, err := eng.CutoverWorkflow(ctx, wsID, wfOK.ID, "node"); err != nil {
		t.Fatalf("matching schedule cutover failed: %v", err)
	}
	at := time.Now().UTC().Truncate(time.Hour).Add(time.Hour)
	_ = st.SetSchedulerCursor(ctx, wsID, at.Add(-time.Minute).Format(time.RFC3339))
	runs := []string{}
	eng.Exec = func(_ context.Context, i model.TaskInstance, _ model.ScheduledTask, _ map[string]string) (ExecResult, error) {
		runs = append(runs, i.PlannedAtUTC)
		return ExecResult{OutputVersionID: "v"}, nil
	}
	_, _ = eng.PlanWorkspace(ctx, wsID, at)
	_, _ = eng.DispatchOnce(ctx, at, false)
	if len(runs) != 1 || runs[0] != at.Format(time.RFC3339) {
		t.Fatalf("expected single node run at %s after cutover, got %v", at.Format(time.RFC3339), runs)
	}
}

// U7: Weekday producer rejected for daily consumer with concrete weekend dates; valid staggered & cross-period allowed.
func TestU7WeekdayErrorDetailsAndValidStaggered(t *testing.T) {
	ctx := t.Context()
	st, eng, wsID := setupSchedulerTest(t)
	m1, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "u7_up", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
	m2, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "u7_dn", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
	u, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: m1.ID, Name: "u7_up", OutputName: "default.u7_up",
		Cron: "0 3 * * 1-5", Timezone: "UTC", ScheduleMode: "cron",
	})
	u, err := eng.PublishTask(ctx, wsID, u.ID)
	if err != nil {
		t.Fatal(err)
	}
	bad, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: m2.ID, Name: "u7_daily", OutputName: "default.u7_daily",
		Cron: "0 3 * * *", Timezone: "UTC", ScheduleMode: "cron",
		Dependencies: []model.TaskDependency{{UpstreamTaskID: u.ID, UpstreamOutputName: u.OutputName, DepType: "same_cycle", Source: "manual"}},
	})
	if _, err := eng.PublishTask(ctx, wsID, bad.ID); err == nil {
		t.Fatal("weekday producer accepted for daily consumer")
	} else if !containsAny(err.Error(), "2026-01-03", "2026-01-04", "2026-01-10", "2026-01-11") {
		t.Fatalf("U7 error should include concrete weekend dates, got: %v", err)
	}
	m3, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "u7_daily_up", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
	m4, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "u7_daily_dn", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
	du, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{WorkspaceID: wsID, Kind: "model", RefID: m3.ID, Name: "u7_du", OutputName: "default.u7_du", Cron: "0 3 * * *", Timezone: "UTC", ScheduleMode: "cron"})
	du, _ = eng.PublishTask(ctx, wsID, du.ID)
	dd, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: m4.ID, Name: "u7_dd", OutputName: "default.u7_dd",
		Cron: "0 4 * * *", Timezone: "UTC", ScheduleMode: "cron", DependsOnPrev: true,
		Dependencies: []model.TaskDependency{{UpstreamTaskID: du.ID, UpstreamOutputName: du.OutputName, DepType: "same_cycle", Source: "manual"}},
	})
	if _, err := eng.PublishTask(ctx, wsID, dd.ID); err != nil {
		t.Fatalf("valid staggered daily dependency rejected: %v", err)
	}
	m5, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "u7_cross", Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
	cross, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: m5.ID, Name: "u7_cross", OutputName: "default.u7_cross",
		Cron: "0 3 * * *", Timezone: "UTC", ScheduleMode: "cron",
		Dependencies: []model.TaskDependency{{UpstreamTaskID: u.ID, UpstreamOutputName: u.OutputName, DepType: "read_existing", Source: "manual"}},
	})
	if _, err := eng.PublishTask(ctx, wsID, cross.ID); err != nil {
		t.Fatalf("explicit read_existing dependency rejected: %v", err)
	}
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}
