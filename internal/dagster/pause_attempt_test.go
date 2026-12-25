package dagster

import (
	"context"
	"testing"
	"time"

	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/scheduler"
	"github.com/redSun64/agent-data-studio/internal/store"
)

func TestP1TwoPauseWindowsAndAttemptChain(t *testing.T) {
	orch, st, wsID := setupTestOrchestrator(t)
	ctx := context.Background()
	m, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "pause_m", SQL: "select 1"})
	tk, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{WorkspaceID: wsID, Kind: "model", RefID: m.ID,
		Name: "pause_task", OutputName: "default.pause_m", Cron: "0 * * * *", Timezone: "UTC", ScheduleMode: "cron"})
	if _, err := orch.PublishRelease(ctx, PublishOptions{PublishRequest: scheduler.PublishRequest{
		WorkspaceID: wsID, TaskIDs: []string{tk.ID}, ExpectedScheduleRevisions: map[string]int{tk.ID: tk.ScheduleRevision},
	}}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	cur, _ := st.GetScheduledTask(ctx, wsID, tk.ID)
	var err error
	cur, err = st.SetScheduledTaskEnabled(ctx, wsID, tk.ID, false, cur.ScheduleRevision)
	if err != nil {
		t.Fatal(err)
	}
	cur, _ = st.SetScheduledTaskEnabled(ctx, wsID, tk.ID, true, cur.ScheduleRevision)
	time.Sleep(1100 * time.Millisecond)
	cur, _ = st.SetScheduledTaskEnabled(ctx, wsID, tk.ID, false, cur.ScheduleRevision)
	cur, _ = st.SetScheduledTaskEnabled(ctx, wsID, tk.ID, true, cur.ScheduleRevision)
	wins := st.ListTaskPauseWindows(ctx, wsID, tk.ID)
	if len(wins) != 2 || wins[0].ResumedAt == "" || wins[1].ResumedAt == "" || wins[0].PausedAt == wins[1].PausedAt {
		t.Fatalf("two independent pause windows must be preserved: %#v", wins)
	}

	execKey := "manual:default:attempt-chain"
	a1, err := st.StartDagsterExecutionAttempt(ctx, store.DagsterExecutionAttempt{
		ExecKey: execKey, DagsterRunID: "run-1", WorkspaceID: wsID, TaskID: tk.ID}, 1)
	if err != nil || a1 != 1 {
		t.Fatalf("first attempt: %d %v", a1, err)
	}
	_ = st.FinishDagsterExecutionAttempt(ctx, execKey, "run-1", "failed", "first failed", "", 0)
	a2, err := st.StartDagsterExecutionAttempt(ctx, store.DagsterExecutionAttempt{
		ExecKey: execKey, DagsterRunID: "run-2", WorkspaceID: wsID, TaskID: tk.ID}, 1)
	if err != nil || a2 != 2 {
		t.Fatalf("second attempt: %d %v", a2, err)
	}
	_ = st.FinishDagsterExecutionAttempt(ctx, execKey, "run-2", "success", "", "ver-2", 1)
	attempts, err := st.ListDagsterExecutionAttempts(ctx, execKey)
	if err != nil || len(attempts) != 2 || attempts[0].DagsterRunID != "run-1" || attempts[1].Attempt != 2 || attempts[1].Status != "success" {
		t.Fatalf("attempt chain wrong: %#v err=%v", attempts, err)
	}
}
