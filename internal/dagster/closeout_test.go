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
	for pass := 0; pass < 2; pass++ {
		if pass == 1 {
			for i := 0; i < 500; i++ {
				key := fmt.Sprintf("unrelated-%d", i)
				if err := st.UpsertDagsterExecution(ctx, store.DagsterExecution{ExecKey: key, WorkspaceID: wsID, TaskID: key, ReleaseID: "rel", DagsterRunID: key, TaskRevision: 1, LogicalPeriod: pastPK, BizDate: pastPK[:10], Timezone: "UTC", TriggerKind: "schedule", Status: "success", OutputVersionID: key}); err != nil {
					t.Fatal(err)
				}
			}
		}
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
	old, ok, err := st.GetBestUpstreamExecution(ctx, wsID, a.ID, pastPK, "manual-0")
	if err != nil || !ok || old.DagsterRunID != "manual-0" {
		t.Fatalf("preferred run: %v %+v", err, old)
	}
	original := pastPK
	pastPK = pastHour.Add(-time.Hour).Format("2006-01-02-15:00")
	put("other", "schedule", "other")
	pastPK = original
	prev()
	for _, c := range []struct{ bd, pk string }{{"2026-12-25", "2026-12-25-08:37"}, {"2026-12-24", "2026-12-25-08:00"}, {"2026-12-25", "2026-12-25-08:37"}} {
		a.BizDateOffsetDays = 0
		if _, _, _, _, _, _, err := ResolveLogicalPeriod(a, c.bd, c.pk, now); err == nil {
			t.Errorf("accepted invalid combination %+v", c)
		}
	}
}

func TestN03N06ManualValidationBeforeLaunch(t *testing.T) {
	o, st, ws := setupTestOrchestrator(t)
	ctx := context.Background()
	var ids []string
	revs := map[string]int{}
	for i, cron := range []string{"55 * * * *", "0 0 * * *"} {
		name := fmt.Sprintf("n06_%d", i)
		m, err := st.CreateModel(ctx, model.SqlModel{WorkspaceID: ws, Name: name, SQL: "select 1"})
		if err != nil {
			t.Fatal(err)
		}
		task, err := st.CreateScheduledTask(ctx, model.ScheduledTask{WorkspaceID: ws, Kind: "model", RefID: m.ID, Name: name, OutputName: "default." + name, ScheduleMode: "cron", Cron: cron, Timezone: "Asia/Shanghai"})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, task.ID)
		revs[task.ID] = task.ScheduleRevision
	}
	if _, err := o.PublishRelease(ctx, PublishOptions{PublishRequest: scheduler.PublishRequest{WorkspaceID: ws, TaskIDs: ids, ExpectedScheduleRevisions: revs}}); err != nil {
		t.Fatal(err)
	}
	for i, c := range []struct {
		tasks       []string
		day, period string
	}{
		{ids, "", ""}, {[]string{ids[1], ids[0]}, "", ""}, {ids, "2026-12-25", "2026-12-25-08:00"},
		{ids[:1], "2026-12-25", "2026-12-25-08:37"},
		{ids[:1], "2026-12-24", "2026-12-25-08:00"},
		{ids[:1], "2026-12-24", "2026-12-25-08:37"},
	} {
		key := fmt.Sprintf("invalid-%d", i)
		if _, err := o.PreviewManualRun(ctx, ws, c.tasks, c.day, c.period, "default"); err == nil {
			t.Errorf("%s preview accepted", key)
		}
		for j := 0; j < 2; j++ {
			if _, err := o.LaunchManualRun(ctx, ws, c.tasks, c.day, c.period, "default", key, ""); err == nil {
				t.Errorf("%s launch accepted", key)
			}
		}
		if _, err := st.GetDagsterManualRequest(ctx, ws, key); err == nil {
			t.Errorf("%s reserved before rejection", key)
		}
	}
}

func TestCurrentAndLastCompletionRemainDistinct(t *testing.T) {
	_, st, ws := setupTestOrchestrator(t)
	ctx := context.Background()
	for i := 0; i < 36; i++ {
		key := fmt.Sprintf("v%02d", i)
		if err := st.UpsertDagsterExecution(ctx, store.DagsterExecution{ExecKey: key, WorkspaceID: ws, TaskID: "A", ReleaseID: "r", DagsterRunID: key, TaskRevision: 1, LogicalPeriod: "2026-12-25", BizDate: "2026-12-25", Timezone: "UTC", TriggerKind: "schedule", Status: "success", OutputAssetID: "a", OutputVersionID: key, IsHistorical: i > 0, FinishedAt: fmt.Sprintf("2026-12-26T01:00:%02dZ", i)}); err != nil {
			t.Fatal(err)
		}
	}
	for v, want := range map[string]string{"v00": "v00", "": "v35"} {
		got, ok, err := st.SuccessfulAssetExecution(ctx, ws, "a", v)
		if err != nil || !ok || got.OutputVersionID != want {
			t.Fatalf("version %q got %s, %v", v, got.OutputVersionID, err)
		}
	}
}
