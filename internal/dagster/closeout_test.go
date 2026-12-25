package dagster

import (
	"context"
	"fmt"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/scheduler"
	"github.com/redSun64/agent-data-studio/internal/store"
	"testing"
	"time"
)

func TestCloseout(t *testing.T) {
	orch, st, wsID := setupTestOrchestrator(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Minute)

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

	pastPK := pastHour.Format("2006-01-02-15:00")
	put := func(key, kind, ver string) {
		err := st.UpsertDagsterExecution(ctx, store.DagsterExecution{ExecKey: key, WorkspaceID: wsID, TaskID: a.ID, ReleaseID: "rel", DagsterRunID: key, TaskRevision: 1, LogicalPeriod: pastPK, BizDate: pastPK[:10], Timezone: "UTC", TriggerKind: kind, Status: "success", OutputVersionID: ver})
		if err != nil {
			t.Fatal(err)
		}
	}
	put("formal", "schedule", "V")
	for _, filter := range []string{"", b.ID} {
		found := false
		list, err := orch.BuildSchedulePlanView(ctx, wsID, filter, "", 6, 6)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range list {
			if p["taskId"] == b.ID && p["logicalPeriod"] == pastPK {
				found = true
				t.Log("filtered", filter != "", "B status", p["status"], p["waitReason"])
				if p["status"] != "pending_dispatch" {
					t.Error("formal upstream lost")
				}
			}
		}
		if !found {
			t.Fatal("missing plan slot", pastPK)
		}
	}
	prev := func() {
		p, err := orch.PreviewManualRun(ctx, wsID, []string{b.ID}, pastPK[:10], pastPK, "default")
		if err != nil {
			t.Fatal(err)
		}
		it := p["items"].([]map[string]any)[0]
		t.Log("preview", it["boundVersionId"], it["plannedAtLocal"], "cron", b.Cron)
		if it["plannedAtLocal"] != pastHour.Format("2006-01-02 15")+":55" {
			t.Error("lost cron minute", it["plannedAtLocal"])
		}
		if it["boundVersionId"] != "V" {
			t.Error("preview lost formal version")
		}
	}
	prev()
	time.Sleep(1100 * time.Millisecond)
	for i := 0; i < 60; i++ {
		put(fmt.Sprint("manual-", i), "manual", "M")
	}
	prev()

	for _, c := range []struct{ bd, pk string }{{"2026-12-25", "2026-12-25-08:37"}, {"2026-12-24", "2026-12-25-08:00"}, {"2026-12-25", "2026-12-25-08:37"}} {
		a.BizDateOffsetDays = 0
		if _, _, _, _, _, _, err := ResolveLogicalPeriod(a, c.bd, c.pk, now); err == nil {
			t.Errorf("accepted invalid combination %+v", c)
		}
	}
}
