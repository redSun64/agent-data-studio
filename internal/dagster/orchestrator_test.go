package dagster

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/scheduler"
	"github.com/redSun64/agent-data-studio/internal/store"
)

func setupTestOrchestrator(t *testing.T) (*Orchestrator, *store.Store, string) {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "ads.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	eng := engine.New(dir)
	orch := NewOrchestrator(st, eng, nil, nil, dir, "test-token")
	return orch, st, "default"
}

func seedTestSyncAndModel(t *testing.T, st *store.Store, wsID string) (model.SyncJob, model.SqlModel) {
	t.Helper()
	ctx := context.Background()
	conn, err := st.CreateConnection(ctx, model.Connection{
		WorkspaceID: wsID, Name: "pg_src", Kind: "postgres", Purpose: "sync",
		Host: "127.0.0.1", Port: 5432, Database: "db", Username: "u", AllowSync: true,
	})
	if err != nil {
		t.Fatalf("create conn: %v", err)
	}
	sj, err := st.CreateSyncJob(ctx, model.SyncJob{
		WorkspaceID: wsID, Name: "sync_a", ConnectionID: conn.ID,
		SourceSchema: "public", SourceTable: "orders", TargetTable: "raw_orders",
		Mode: "full", StorageMode: "local",
	})
	if err != nil {
		t.Fatalf("create sync: %v", err)
	}
	mdl, err := st.CreateModel(ctx, model.SqlModel{
		WorkspaceID: wsID, Name: "rpt_b", Materialization: "table",
		SQL: "SELECT * FROM {{ source('main', 'raw_orders') }}",
	})
	if err != nil {
		t.Fatalf("create model: %v", err)
	}
	return sj, mdl
}

func TestPublishReleaseValidationsAndRollback(t *testing.T) {
	orch, st, wsID := setupTestOrchestrator(t)
	ctx := context.Background()
	sj, mdl := seedTestSyncAndModel(t, st, wsID)

	taskA, err := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "sync", RefID: sj.ID, Name: "task_a",
		OutputName: "default.raw_orders", ScheduleMode: "cron",
		Cron: "0 * * * *", Timezone: "UTC", BizDateOffsetDays: 0,
	})
	if err != nil {
		t.Fatalf("create task A: %v", err)
	}
	taskB, err := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: mdl.ID, Name: "task_b",
		OutputName: "default.rpt_b", ScheduleMode: "cron",
		Cron: "15 * * * *", Timezone: "UTC", BizDateOffsetDays: 0,
		Dependencies: []model.TaskDependency{{
			UpstreamTaskID: taskA.ID, UpstreamOutputName: taskA.OutputName,
			DepType: "same_cycle", Source: "manual",
		}},
	})
	if err != nil {
		t.Fatalf("create task B: %v", err)
	}

	// Missing revision -> 409
	if _, err := orch.PublishRelease(ctx, PublishOptions{
		PublishRequest: scheduler.PublishRequest{
			WorkspaceID: wsID, TaskIDs: []string{taskA.ID},
		},
	}); err == nil {
		t.Fatalf("expected missing revision to fail")
	}

	// Unpublished upstream -> 409 when publishing only B
	if _, err := orch.PublishRelease(ctx, PublishOptions{
		PublishRequest: scheduler.PublishRequest{
			WorkspaceID:               wsID,
			TaskIDs:                   []string{taskB.ID},
			ExpectedScheduleRevisions: map[string]int{taskB.ID: taskB.ScheduleRevision},
		},
	}); err == nil {
		t.Fatalf("expected publishing B without unpublished A to fail")
	}

	// Atomic batch publish A & B succeeds
	res1, err := orch.PublishRelease(ctx, PublishOptions{
		PublishRequest: scheduler.PublishRequest{
			WorkspaceID: wsID,
			TaskIDs:     []string{taskA.ID, taskB.ID},
			ExpectedScheduleRevisions: map[string]int{
				taskA.ID: taskA.ScheduleRevision,
				taskB.ID: taskB.ScheduleRevision,
			},
			IdempotencyKey: "pub-test-1",
		},
	})
	if err != nil {
		t.Fatalf("batch publish failed: %v", err)
	}
	rel1 := res1["releaseId"].(string)

	// Reusing identical idempotency key returns reused=true
	reusedRes, err := orch.PublishRelease(ctx, PublishOptions{
		PublishRequest: scheduler.PublishRequest{
			WorkspaceID: wsID,
			TaskIDs:     []string{taskA.ID, taskB.ID},
			ExpectedScheduleRevisions: map[string]int{
				taskA.ID: taskA.ScheduleRevision,
				taskB.ID: taskB.ScheduleRevision,
			},
			IdempotencyKey: "pub-test-1",
		},
	})
	if err != nil || reusedRes["reused"] != true {
		t.Fatalf("expected idempotent reuse, got %v err=%v", reusedRes, err)
	}

	// Pause + save draft + resume must NOT publish draft!
	curA, _ := st.GetScheduledTask(ctx, wsID, taskA.ID)
	curA, err = orch.SetTaskEnabled(ctx, wsID, taskA.ID, false, curA.ScheduleRevision)
	if err != nil || curA.Enabled {
		t.Fatalf("pause failed: %v", err)
	}
	draftBytes, _ := json.Marshal(model.TaskDraftConfig{
		Name: curA.Name, OutputName: curA.OutputName,
		Cron: "30 * * * *", Timezone: "UTC", ScheduleMode: "cron",
		Dependencies: []model.TaskDependency{},
	})
	curA, err = st.SaveTaskDraft(ctx, wsID, taskA.ID, draftBytes, curA.ScheduleRevision)
	if err != nil {
		t.Fatalf("save draft failed: %v", err)
	}
	curA, err = orch.SetTaskEnabled(ctx, wsID, taskA.ID, true, curA.ScheduleRevision)
	if err != nil {
		t.Fatalf("resume failed: %v", err)
	}
	if curA.Cron != "0 * * * *" || !curA.HasUnpublishedDraft {
		t.Fatalf("resume must NOT activate draft: cron=%s hasDraft=%v", curA.Cron, curA.HasUnpublishedDraft)
	}

	// Candidate load failure leaves rel1 active with zero partial activation!
	if _, err := orch.PublishRelease(ctx, PublishOptions{
		PublishRequest: scheduler.PublishRequest{
			WorkspaceID:               wsID,
			TaskIDs:                   []string{taskA.ID},
			ExpectedScheduleRevisions: map[string]int{taskA.ID: curA.ScheduleRevision},
		},
		TestFailLoad:       true,
		TestFailLoadReason: "unit test load failure",
	}); err == nil {
		t.Fatalf("expected candidate load failure to block commit")
	}
	stateAfterFail, _ := st.GetDagsterState(ctx, wsID)
	if stateAfterFail.ActiveReleaseID != rel1 {
		t.Fatalf("expected activeReleaseId=%s, got %s", rel1, stateAfterFail.ActiveReleaseID)
	}

	// True cycle (A depends on B while B depends on A) -> blocked
	cycleDraft, _ := json.Marshal(model.TaskDraftConfig{
		Name: curA.Name, OutputName: curA.OutputName,
		Cron: "0 * * * *", Timezone: "UTC", ScheduleMode: "cron",
		Dependencies: []model.TaskDependency{{
			UpstreamTaskID: taskB.ID, UpstreamOutputName: taskB.OutputName, DepType: "same_cycle",
		}},
	})
	curA, _ = st.SaveTaskDraft(ctx, wsID, taskA.ID, cycleDraft, curA.ScheduleRevision)
	for _, ids := range [][]string{{taskA.ID}, {taskA.ID, taskB.ID}} {
		preview, err := orch.PreviewPublish(ctx, scheduler.PublishRequest{WorkspaceID: wsID, TaskIDs: ids})
		if err != nil || preview["canPublish"] != false {
			t.Fatalf("cycle allowed in preview: %v %#v", err, preview)
		}
	}
	if _, err := orch.PublishRelease(ctx, PublishOptions{
		PublishRequest: scheduler.PublishRequest{
			WorkspaceID:               wsID,
			TaskIDs:                   []string{taskA.ID},
			ExpectedScheduleRevisions: map[string]int{taskA.ID: curA.ScheduleRevision},
		},
	}); err == nil {
		t.Fatalf("expected cycle to be rejected")
	}

	// Legal atomic edge reversal (A->B becomes B->A) in a SINGLE batch publish succeeds!
	curB, _ := st.GetScheduledTask(ctx, wsID, taskB.ID)
	bEmptyDraft, _ := json.Marshal(model.TaskDraftConfig{
		Name: curB.Name, OutputName: curB.OutputName,
		Cron: "0 * * * *", Timezone: "UTC", ScheduleMode: "cron",
		Dependencies: []model.TaskDependency{},
	})
	curB, _ = st.SaveTaskDraft(ctx, wsID, taskB.ID, bEmptyDraft, curB.ScheduleRevision)
	aFromBDraft, _ := json.Marshal(model.TaskDraftConfig{
		Name: curA.Name, OutputName: curA.OutputName,
		Cron: "15 * * * *", Timezone: "UTC", ScheduleMode: "cron",
		Dependencies: []model.TaskDependency{{
			UpstreamTaskID: taskB.ID, UpstreamOutputName: taskB.OutputName, DepType: "same_cycle",
		}},
	})
	curA, _ = st.SaveTaskDraft(ctx, wsID, taskA.ID, aFromBDraft, curA.ScheduleRevision)
	resRev, err := orch.PublishRelease(ctx, PublishOptions{
		PublishRequest: scheduler.PublishRequest{
			WorkspaceID: wsID,
			TaskIDs:     []string{taskA.ID, taskB.ID},
			ExpectedScheduleRevisions: map[string]int{
				taskA.ID: curA.ScheduleRevision,
				taskB.ID: curB.ScheduleRevision,
			},
		},
	})
	if err != nil {
		t.Fatalf("legal edge reversal batch publish failed: %v", err)
	}
	if resRev["releaseId"].(string) == rel1 {
		t.Fatalf("expected new releaseId after edge reversal")
	}
	afterA, _ := st.GetScheduledTask(ctx, wsID, taskA.ID)
	afterB, _ := st.GetScheduledTask(ctx, wsID, taskB.ID)
	if len(afterA.Dependencies) != 1 || afterA.Dependencies[0].UpstreamTaskID != taskB.ID || len(afterB.Dependencies) != 0 {
		t.Fatalf("unexpected reversed deps: A=%+v B=%+v", afterA.Dependencies, afterB.Dependencies)
	}

	// Unselected live consumer incompatibility (changing B from hourly to daily while A consumes B hourly) -> blocked!
	bDailyDraft, _ := json.Marshal(model.TaskDraftConfig{
		Name: afterB.Name, OutputName: afterB.OutputName,
		Cron: "0 3 * * *", Timezone: "UTC", ScheduleMode: "cron",
		Dependencies: []model.TaskDependency{},
	})
	afterB, _ = st.SaveTaskDraft(ctx, wsID, taskB.ID, bDailyDraft, afterB.ScheduleRevision)
	if _, err := orch.PublishRelease(ctx, PublishOptions{
		PublishRequest: scheduler.PublishRequest{
			WorkspaceID:               wsID,
			TaskIDs:                   []string{taskB.ID},
			ExpectedScheduleRevisions: map[string]int{taskB.ID: afterB.ScheduleRevision},
		},
	}); err == nil {
		t.Fatalf("expected unselected hourly consumer incompatibility to block daily change")
	}
}

func TestExecuteNodeIdempotentReuse(t *testing.T) {
	orch, st, wsID := setupTestOrchestrator(t)
	ctx := context.Background()
	execKey := "sched:default:task-1:2026-12-25-03:00"
	if err := st.UpsertDagsterExecution(ctx, store.DagsterExecution{
		ExecKey: execKey, WorkspaceID: wsID, ReleaseID: "rel-1",
		TaskID: "task-1", TaskRevision: 1, Status: "success",
		OutputAssetID: "asset-1", OutputVersionID: "ver-1", RowCount: 42, BatchID: "batch-1",
	}); err != nil {
		t.Fatalf("seed execution: %v", err)
	}
	res := orch.ExecuteNode(ctx, ExecuteRequest{
		WorkspaceID: wsID, ReleaseID: "rel-1", TaskID: "task-1", ExecKey: execKey, Attempt: 2,
	})
	if !res.OK || !res.Reused || res.OutputVersionID != "ver-1" || res.RowCount != 42 {
		t.Fatalf("expected idempotent reuse of committed output, got %+v", res)
	}
}

func TestD4ConcurrentDraftSaveDuringProbePreserved(t *testing.T) {
	orch, st, wsID := setupTestOrchestrator(t)
	ctx := context.Background()
	sj, _ := seedTestSyncAndModel(t, st, wsID)
	taskA, err := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "sync", RefID: sj.ID, Name: "task_race",
		OutputName: "default.race_out", ScheduleMode: "cron",
		Cron: "0 * * * *", Timezone: "UTC", BizDateOffsetDays: 0,
	})
	if err != nil {
		t.Fatalf("create task: %v", err)
	}
	// Initial publish
	if _, err := orch.PublishRelease(ctx, PublishOptions{
		PublishRequest: scheduler.PublishRequest{
			WorkspaceID:               wsID,
			TaskIDs:                   []string{taskA.ID},
			ExpectedScheduleRevisions: map[string]int{taskA.ID: taskA.ScheduleRevision},
		},
	}); err != nil {
		t.Fatalf("initial publish: %v", err)
	}
	// Window A saves draft :35
	cur, _ := st.GetScheduledTask(ctx, wsID, taskA.ID)
	d35, _ := json.Marshal(model.TaskDraftConfig{
		Name: cur.Name, OutputName: cur.OutputName, Cron: "35 * * * *",
		Timezone: "UTC", ScheduleMode: "cron", Dependencies: []model.TaskDependency{},
	})
	cur, err = st.SaveTaskDraft(ctx, wsID, taskA.ID, d35, cur.ScheduleRevision)
	if err != nil {
		t.Fatalf("save draft 35: %v", err)
	}
	// Deterministic barrier: Window B saves draft :42 RIGHT between Phase 2 probe and Phase 3 commit!
	raced := false
	orch.PublishProbeHook = func(wID, candID string) {
		d42, _ := json.Marshal(model.TaskDraftConfig{
			Name: cur.Name, OutputName: cur.OutputName, Cron: "42 * * * *",
			Timezone: "UTC", ScheduleMode: "cron", Dependencies: []model.TaskDependency{},
		})
		if _, serr := st.SaveTaskDraft(ctx, wID, taskA.ID, d42, cur.ScheduleRevision); serr == nil {
			raced = true
		}
	}
	_, pubErr := orch.PublishRelease(ctx, PublishOptions{
		PublishRequest: scheduler.PublishRequest{
			WorkspaceID:               wsID,
			TaskIDs:                   []string{taskA.ID},
			ExpectedScheduleRevisions: map[string]int{taskA.ID: cur.ScheduleRevision},
		},
	})
	if !raced || pubErr == nil {
		t.Fatalf("expected deterministic D4 conflict (raced=%v, err=%v)", raced, pubErr)
	}
	after, _ := st.GetScheduledTask(ctx, wsID, taskA.ID)
	if after.Cron != "0 * * * *" {
		t.Fatalf("expected live cron to remain 0 * * * *, got %s", after.Cron)
	}
	var savedDraft model.TaskDraftConfig
	if err := json.Unmarshal(after.DraftDef, &savedDraft); err != nil || savedDraft.Cron != "42 * * * *" {
		t.Fatalf("expected Window B's draft 42 * * * * to be preserved, got %q (err=%v)", savedDraft.Cron, err)
	}
}

func TestD5UpstreamLaterThanDownstreamBlocked(t *testing.T) {
	orch, st, wsID := setupTestOrchestrator(t)
	ctx := context.Background()
	sj, mdl := seedTestSyncAndModel(t, st, wsID)
	a, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "sync", RefID: sj.ID, Name: "a",
		OutputName: "default.a", ScheduleMode: "cron", Cron: "0 * * * *", Timezone: "UTC",
	})
	b, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: mdl.ID, Name: "b",
		OutputName: "default.b", ScheduleMode: "cron", Cron: "4 * * * *", Timezone: "UTC",
		Dependencies: []model.TaskDependency{{UpstreamTaskID: a.ID, UpstreamOutputName: a.OutputName, DepType: "same_cycle"}},
	})
	if _, err := orch.PublishRelease(ctx, PublishOptions{
		PublishRequest: scheduler.PublishRequest{
			WorkspaceID: wsID, TaskIDs: []string{a.ID, b.ID},
			ExpectedScheduleRevisions: map[string]int{a.ID: a.ScheduleRevision, b.ID: b.ScheduleRevision},
		},
	}); err != nil {
		t.Fatalf("initial publish: %v", err)
	}
	curA, _ := st.GetScheduledTask(ctx, wsID, a.ID)
	d10, _ := json.Marshal(model.TaskDraftConfig{
		Name: curA.Name, OutputName: curA.OutputName, Cron: "10 * * * *",
		Timezone: "UTC", ScheduleMode: "cron", Dependencies: []model.TaskDependency{},
	})
	curA, _ = st.SaveTaskDraft(ctx, wsID, a.ID, d10, curA.ScheduleRevision)
	if _, err := orch.PublishRelease(ctx, PublishOptions{
		PublishRequest: scheduler.PublishRequest{
			WorkspaceID: wsID, TaskIDs: []string{a.ID},
			ExpectedScheduleRevisions: map[string]int{a.ID: curA.ScheduleRevision},
		},
	}); err == nil {
		t.Fatalf("expected moving upstream :00 -> :10 while downstream is :04 to be rejected")
	}
	// Moving BOTH A (:10) and B (:45) together in one batch succeeds!
	curB, _ := st.GetScheduledTask(ctx, wsID, b.ID)
	d45, _ := json.Marshal(model.TaskDraftConfig{
		Name: curB.Name, OutputName: curB.OutputName, Cron: "45 * * * *",
		Timezone: "UTC", ScheduleMode: "cron", Dependencies: curB.Dependencies,
	})
	curB, _ = st.SaveTaskDraft(ctx, wsID, b.ID, d45, curB.ScheduleRevision)
	if _, err := orch.PublishRelease(ctx, PublishOptions{
		PublishRequest: scheduler.PublishRequest{
			WorkspaceID: wsID, TaskIDs: []string{a.ID, b.ID},
			ExpectedScheduleRevisions: map[string]int{a.ID: curA.ScheduleRevision, b.ID: curB.ScheduleRevision},
		},
	}); err != nil {
		t.Fatalf("batch moving A->:10 and B->:45 should succeed, got %v", err)
	}
}

func TestD7ManualRequestReservationAtomic(t *testing.T) {
	_, st, wsID := setupTestOrchestrator(t)
	ctx := context.Background()
	_, won1, err1 := st.ReserveDagsterManualRequest(ctx, wsID, "idem-x", "hash-1")
	_, won2, err2 := st.ReserveDagsterManualRequest(ctx, wsID, "idem-x", "hash-1")
	if err1 != nil || err2 != nil || !won1 || won2 {
		t.Fatalf("expected exactly one winner: won1=%v won2=%v err1=%v err2=%v", won1, won2, err1, err2)
	}
	if err := st.CompleteDagsterManualRequest(ctx, wsID, "idem-x", []string{"run-1"}, `{"dagsterRunId":"run-1"}`); err != nil {
		t.Fatalf("complete failed: %v", err)
	}
	got, err := st.GetDagsterManualRequest(ctx, wsID, "idem-x")
	if err != nil || got.Status != "launched" || got.RequestHash != "hash-1" {
		t.Fatalf("unexpected reserved record: %+v err=%v", got, err)
	}
}

func TestR05ResolveLogicalPeriodAndDateOnlyRejected(t *testing.T) {
	loc, _ := time.LoadLocation("Asia/Shanghai")
	hourly := model.ScheduledTask{
		Name: "h_orders", ScheduleMode: "cron", Cron: "15 * * * *", Timezone: "Asia/Shanghai",
	}
	// 08:10 -> 07:00
	pk1, bd1, _, _, _, _, err := ResolveLogicalPeriod(hourly, "", "", time.Date(2026, 12, 25, 8, 10, 0, 0, loc))
	if err != nil || pk1 != "2026-12-25-07:00" || bd1 != "2026-12-25" {
		t.Fatalf("08:10 expected 2026-12-25-07:00, got pk=%s bd=%s err=%v", pk1, bd1, err)
	}
	// 08:16 -> 08:00
	pk2, bd2, _, _, _, _, err := ResolveLogicalPeriod(hourly, "", "", time.Date(2026, 12, 25, 8, 16, 0, 0, loc))
	if err != nil || pk2 != "2026-12-25-08:00" || bd2 != "2026-12-25" {
		t.Fatalf("08:16 expected 2026-12-25-08:00, got pk=%s bd=%s err=%v", pk2, bd2, err)
	}
	// 00:10 -> prev day 23:00
	pk3, bd3, _, _, _, _, err := ResolveLogicalPeriod(hourly, "", "", time.Date(2026, 12, 25, 0, 10, 0, 0, loc))
	if err != nil || pk3 != "2026-12-24-23:00" || bd3 != "2026-12-24" {
		t.Fatalf("00:10 expected 2026-12-24-23:00, got pk=%s bd=%s err=%v", pk3, bd3, err)
	}
	// Date-only hourly input MUST be rejected (never silently folded to 00:00!)
	if _, _, _, _, _, _, err := ResolveLogicalPeriod(hourly, "2026-12-25", "", time.Date(2026, 12, 25, 8, 16, 0, 0, loc)); err == nil {
		t.Fatalf("expected date-only hourly input to be rejected")
	}
	// Daily T-1 must NOT double subtract when bizDate is explicit
	daily := model.ScheduledTask{
		Name: "d_rpt", ScheduleMode: "cron", Cron: "0 2 * * *", Timezone: "Asia/Shanghai", BizDateOffsetDays: -1,
	}
	dpk, dbd, _, _, _, _, err := ResolveLogicalPeriod(daily, "", "", time.Date(2026, 12, 25, 2, 10, 0, 0, loc))
	if err != nil || dpk != "2026-12-24" || dbd != "2026-12-24" {
		t.Fatalf("daily T-1 expected 2026-12-24, got pk=%s bd=%s err=%v", dpk, dbd, err)
	}
	dpk2, _, _, _, _, _, err := ResolveLogicalPeriod(daily, "2026-12-25", "", time.Date(2026, 12, 25, 2, 10, 0, 0, loc))
	if err != nil || dpk2 != "2026-12-25" {
		t.Fatalf("daily explicit date expected 2026-12-25, got %s err=%v", dpk2, err)
	}
}

func TestR02AndR06FormalPlanSeparatedFromManual(t *testing.T) {
	orch, st, wsID := setupTestOrchestrator(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Minute)
	futureHour := now.Add(2 * time.Hour)
	pastHour := now.Add(-1 * time.Hour)

	mA, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "r02_a", SQL: "select 1"})
	mB, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "r02_b", SQL: "select 1"})
	a, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: mA.ID, Name: "task_r02_a", OutputName: "default.r02_a",
		Cron: "55 * * * *", Timezone: "UTC", ScheduleMode: "cron",
	})
	b, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: mB.ID, Name: "task_r02_b", OutputName: "default.r02_b",
		Cron: "55 * * * *", Timezone: "UTC", ScheduleMode: "cron",
		Dependencies: []model.TaskDependency{{UpstreamTaskID: a.ID, UpstreamOutputName: a.OutputName, DepType: "same_cycle"}},
	})
	if _, err := orch.PublishRelease(ctx, PublishOptions{
		PublishRequest: scheduler.PublishRequest{
			WorkspaceID: wsID, TaskIDs: []string{a.ID, b.ID},
			ExpectedScheduleRevisions: map[string]int{a.ID: a.ScheduleRevision, b.ID: b.ScheduleRevision},
		},
	}); err != nil {
		t.Fatalf("publish failed: %v", err)
	}

	// R02: Manual success on future slot MUST leave formal slot 'waiting_time' with manualCount=1!
	futurePK := futureHour.Format("2006-01-02-15:00")
	_ = st.UpsertDagsterExecution(ctx, store.DagsterExecution{
		ExecKey: "manual:default:m-b", WorkspaceID: wsID, ReleaseID: "rel-1",
		TaskID: b.ID, TaskRevision: 1, DagsterRunID: "run-man-b",
		LogicalPeriod: futurePK, BizDate: futurePK[:10], Timezone: "UTC",
		TriggerKind: "manual", Status: "success", OutputVersionID: "ver-man-b", RowCount: 4,
	})
	// R06: Manual success of upstream A on past slot MUST NOT unblock formal downstream B (must stay waiting_upstream)!
	pastPK := pastHour.Format("2006-01-02-15:00")
	_ = st.UpsertDagsterExecution(ctx, store.DagsterExecution{
		ExecKey: "manual:default:m-a-past", WorkspaceID: wsID, ReleaseID: "rel-1",
		TaskID: a.ID, TaskRevision: 1, DagsterRunID: "run-man-a",
		LogicalPeriod: pastPK, BizDate: pastPK[:10], Timezone: "UTC",
		TriggerKind: "manual", Status: "success", OutputVersionID: "ver-man-a", RowCount: 2,
	})

	plans, err := orch.BuildSchedulePlanView(ctx, wsID, b.ID, "", 6, 6)
	if err != nil {
		t.Fatalf("plan view failed: %v", err)
	}
	foundR02, foundR06 := false, false
	for _, p := range plans {
		if p["logicalPeriod"] == futurePK {
			foundR02 = true
			if p["status"] != "waiting_time" || p["triggerKind"] == "manual" || p["manualCount"] != 1 {
				t.Fatalf("R02 violated: formal future slot overwritten by manual: %+v", p)
			}
		}
		if p["logicalPeriod"] == pastPK {
			foundR06 = true
			if p["status"] != "waiting_upstream" {
				t.Fatalf("R06 violated: manual upstream unblocked formal slot: %+v", p)
			}
		}
	}
	if !foundR02 || !foundR06 {
		t.Fatalf("expected both future (%v) and past (%v) slots in plan view", foundR02, foundR06)
	}
}

func TestR09MissedOverdueAndPausedWindow(t *testing.T) {
	orch, st, wsID := setupTestOrchestrator(t)
	ctx := context.Background()
	m, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "r09_m", SQL: "select 1"})
	tk, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: m.ID, Name: "task_r09", OutputName: "default.r09_m",
		Cron: "0 * * * *", Timezone: "UTC", ScheduleMode: "cron",
	})
	if _, err := orch.PublishRelease(ctx, PublishOptions{
		PublishRequest: scheduler.PublishRequest{
			WorkspaceID: wsID, TaskIDs: []string{tk.ID},
			ExpectedScheduleRevisions: map[string]int{tk.ID: tk.ScheduleRevision},
		},
	}); err != nil {
		t.Fatalf("publish failed: %v", err)
	}
	// Look back 48h -> slots older than 24h MUST be classified as 'missed'!
	plans, err := orch.BuildSchedulePlanView(ctx, wsID, tk.ID, "", 48, 2)
	if err != nil {
		t.Fatalf("plan view failed: %v", err)
	}
	missedCount := 0
	for _, p := range plans {
		if p["status"] == "missed" {
			missedCount++
		}
	}
	if missedCount == 0 {
		t.Fatalf("expected overdue (>24h) unrun slots to be classified as 'missed'")
	}

	// Verify paused window [paused_at, resumed_at) prevents auto-catchup display!
	now := time.Now().UTC().Truncate(time.Hour)
	pa := now.Add(-3 * time.Hour).Format(time.RFC3339)
	ra := now.Add(-1 * time.Hour).Format(time.RFC3339)
	_, _ = st.DB().ExecContext(ctx, `UPDATE scheduled_tasks SET paused_at=?, resumed_at=?, enabled=1 WHERE workspace_id=? AND id=?`, pa, ra, wsID, tk.ID)
	plans2, _ := orch.BuildSchedulePlanView(ctx, wsID, tk.ID, "", 6, 2)
	pausedSlot := now.Add(-2 * time.Hour).Format("2006-01-02-15:00")
	foundPaused := false
	for _, p := range plans2 {
		if p["logicalPeriod"] == pausedSlot {
			foundPaused = true
			if p["status"] != "paused" {
				t.Fatalf("expected slot %s inside pause window to stay paused, got %s", pausedSlot, p["status"])
			}
		}
	}
	if !foundPaused {
		t.Fatalf("missing pausedSlot %s", pausedSlot)
	}
}

func TestR07PreviewPublishMatchesSameCycleOrder(t *testing.T) {
	orch, st, wsID := setupTestOrchestrator(t)
	ctx := context.Background()
	mA, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "r07_a", SQL: "select 1"})
	mB, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "r07_b", SQL: "select 1"})
	a, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: mA.ID, Name: "task_r07_a", OutputName: "default.r07_a",
		Cron: "30 * * * *", Timezone: "UTC", ScheduleMode: "cron",
	})
	b, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: wsID, Kind: "model", RefID: mB.ID, Name: "task_r07_b", OutputName: "default.r07_b",
		Cron: "10 * * * *", Timezone: "UTC", ScheduleMode: "cron",
		Dependencies: []model.TaskDependency{{UpstreamTaskID: a.ID, UpstreamOutputName: a.OutputName, DepType: "same_cycle"}},
	})
	prev, err := orch.PreviewPublish(ctx, scheduler.PublishRequest{WorkspaceID: wsID, TaskIDs: []string{a.ID, b.ID}})
	if err != nil {
		t.Fatalf("preview publish errored: %v", err)
	}
	if can, _ := prev["canPublish"].(bool); can {
		t.Fatalf("expected preview publish to flag upstream-later-than-downstream conflict: %+v", prev)
	}
}
