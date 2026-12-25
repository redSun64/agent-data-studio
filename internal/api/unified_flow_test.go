package api_test

import (
	"encoding/json"
	"testing"

	"github.com/redSun64/agent-data-studio/internal/model"
)

func decodeInto(t *testing.T, data []byte, out any) {
	t.Helper()
	if err := json.Unmarshal(data, out); err != nil {
		t.Fatalf("decode %s: %v", string(data), err)
	}
}

func TestT37T38UnifiedTaskOrchestration(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()
	base := "/api/workspaces/default"

	mkModel := func(name string) model.SqlModel {
		m, err := env.st.CreateModel(ctx, model.SqlModel{WorkspaceID: "default", Name: name, Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	mA, mB, mC, mD := mkModel("t37_a"), mkModel("t37_b"), mkModel("t37_c"), mkModel("t37_d")
	mkPubTask := func(name string, m model.SqlModel) model.ScheduledTask {
		code, data := env.do("POST", base+"/tasks", map[string]any{
			"kind": "model", "refId": m.ID, "name": name, "outputName": "default." + name,
			"cron": "0 * * * *", "timezone": "UTC", "scheduleMode": "cron", "bizDateOffsetDays": 0,
			"firstPlannedAt": "2030-01-02T03:00:00Z",
		}, "")
		if code != 201 {
			t.Fatalf("create task %s: %d %s", name, code, string(data))
		}
		var tk model.ScheduledTask
		decodeInto(t, data, &tk)
		code, data = env.do("POST", base+"/tasks/"+tk.ID+"/publish", map[string]any{"expectedScheduleRevision": tk.ScheduleRevision}, "")
		if code != 200 {
			t.Fatalf("publish task %s: %d %s", name, code, string(data))
		}
		decodeInto(t, data, &tk)
		return tk
	}
	tA := mkPubTask("task_a", mA)
	tB := mkPubTask("task_b", mB)
	tC := mkPubTask("task_c", mC)
	tD := mkPubTask("task_d", mD)

	// Save draft on D so later batch publish of B,C MUST preserve D's draft.
	code, data := env.do("PATCH", base+"/tasks/"+tD.ID, map[string]any{
		"kind": "model", "refId": mD.ID, "name": "task_d", "outputName": "default.task_d",
		"cron": "15 * * * *", "timezone": "UTC", "scheduleMode": "cron",
		"expectedScheduleRevision": tD.ScheduleRevision, "dependencies": []any{},
	}, "")
	if code != 200 {
		t.Fatalf("draft D: %d %s", code, string(data))
	}

	// Draft on B adds dependency on A (A -> B).
	code, data = env.do("PATCH", base+"/tasks/"+tB.ID, map[string]any{
		"kind": "model", "refId": mB.ID, "name": "task_b", "outputName": "default.task_b",
		"cron": "0 * * * *", "timezone": "UTC", "scheduleMode": "cron",
		"expectedScheduleRevision": tB.ScheduleRevision,
		"dependencies":             []map[string]any{{"upstreamTaskId": tA.ID, "upstreamOutputName": tA.OutputName, "depType": "same_cycle", "source": "manual"}},
	}, "")
	if code != 200 {
		t.Fatalf("draft B: %d %s", code, string(data))
	}
	// Draft on C adds dependency on B (B -> C).
	code, data = env.do("PATCH", base+"/tasks/"+tC.ID, map[string]any{
		"kind": "model", "refId": mC.ID, "name": "task_c", "outputName": "default.task_c",
		"cron": "0 * * * *", "timezone": "UTC", "scheduleMode": "cron",
		"expectedScheduleRevision": tC.ScheduleRevision,
		"dependencies":             []map[string]any{{"upstreamTaskId": tB.ID, "upstreamOutputName": tB.OutputName, "depType": "same_cycle", "source": "manual"}},
	}, "")
	if code != 200 {
		t.Fatalf("draft C: %d %s", code, string(data))
	}

	// Workflow 甲 references A->B->C using stable TaskIDs; Workflow 乙 reuses C.
	code, data = env.do("POST", base+"/workflows", map[string]any{
		"name": "wf_jia", "cron": "0 * * * *", "time": "00:00", "timezone": "UTC", "enabled": false,
		"steps": []map[string]any{
			{"id": "sA", "kind": "model", "ref": mA.ID, "taskId": tA.ID, "label": "A", "parents": []string{}},
			{"id": "sB", "kind": "model", "ref": mB.ID, "taskId": tB.ID, "label": "B", "parents": []string{"sA"}},
			{"id": "sC", "kind": "model", "ref": mC.ID, "taskId": tC.ID, "label": "C", "parents": []string{"sB"}},
		},
	}, "")
	if code != 201 {
		t.Fatalf("create wf_jia: %d %s", code, string(data))
	}
	var wfJia model.Workflow
	decodeInto(t, data, &wfJia)
	for _, st := range wfJia.Steps {
		if st.TaskID == "" {
			t.Fatalf("step %s missing stable taskId: %+v", st.Label, st)
		}
	}
	code, data = env.do("POST", base+"/workflows", map[string]any{
		"name": "wf_yi", "cron": "0 * * * *", "time": "00:00", "timezone": "UTC", "enabled": false,
		"steps": []map[string]any{
			{"id": "yC", "kind": "model", "ref": mC.ID, "taskId": tC.ID, "label": "C", "parents": []string{}},
		},
	}, "")
	if code != 201 {
		t.Fatalf("create wf_yi: %d %s", code, string(data))
	}

	// Draft C now adds refund sync D in addition to B (A -> B -> C, D -> C).
	liveC, _ := env.st.GetScheduledTask(ctx, "default", tC.ID)
	code, data = env.do("PATCH", base+"/tasks/"+tC.ID, map[string]any{
		"kind": "model", "refId": mC.ID, "name": "task_c", "outputName": "default.task_c",
		"cron": "0 * * * *", "timezone": "UTC", "scheduleMode": "cron",
		"expectedScheduleRevision": liveC.ScheduleRevision,
		"dependencies": []map[string]any{
			{"upstreamTaskId": tB.ID, "upstreamOutputName": tB.OutputName, "depType": "same_cycle", "source": "manual"},
			{"upstreamTaskId": tD.ID, "upstreamOutputName": tD.OutputName, "depType": "same_cycle", "source": "manual"},
		},
	}, "")
	if code != 200 {
		t.Fatalf("draft C+D: %d %s", code, string(data))
	}
	liveC, _ = env.st.GetScheduledTask(ctx, "default", tC.ID)
	if len(liveC.Dependencies) != 0 || len(liveC.DraftDependencies) != 2 {
		t.Fatalf("C live must stay 0 while draft has 2 deps, got live=%d draft=%d", len(liveC.Dependencies), len(liveC.DraftDependencies))
	}

	// Layout-only draft save on wf_jia must NOT alter shared task deps or live versions.
	code, data = env.do("POST", base+"/workflows/"+wfJia.ID+"/draft", map[string]any{
		"name": wfJia.Name, "cron": wfJia.Cron, "time": wfJia.Time, "timezone": wfJia.Timezone,
		"steps": []map[string]any{
			{"id": "sA", "kind": "model", "ref": mA.ID, "taskId": tA.ID, "label": "A", "parents": []string{}, "x": 10, "y": 20},
			{"id": "sB", "kind": "model", "ref": mB.ID, "taskId": tB.ID, "label": "B", "parents": []string{"sA"}, "x": 300, "y": 20},
			{"id": "sC", "kind": "model", "ref": mC.ID, "taskId": tC.ID, "label": "C", "parents": []string{"sB"}, "x": 600, "y": 20},
		},
	}, "")
	if code != 200 {
		t.Fatalf("layout draft: %d %s", code, string(data))
	}
	liveCAfterLayout, _ := env.st.GetScheduledTask(ctx, "default", tC.ID)
	if len(liveCAfterLayout.Dependencies) != 0 || len(liveCAfterLayout.DraftDependencies) != 2 {
		t.Fatalf("layout save mutated task deps: live=%d draft=%d", len(liveCAfterLayout.Dependencies), len(liveCAfterLayout.DraftDependencies))
	}

	// Preview batch publish for B and C: canPublish true, C draft has 2 deps, affected workflows include both.
	code, data = env.do("GET", base+"/task-publish-preview?taskIds="+tB.ID+","+tC.ID, nil, "")
	if code != 200 {
		t.Fatalf("preview: %d %s", code, string(data))
	}
	var prev struct {
		CanPublish bool             `json:"canPublish"`
		Conflicts  []map[string]any `json:"conflicts"`
		Items      []struct {
			TaskID              string           `json:"taskId"`
			DraftDependencies   int              `json:"draftDependencies"`
			AffectedWorkflows   []map[string]any `json:"affectedWorkflows"`
			SharedConsumers     []map[string]any `json:"sharedConsumers"`
			EffectiveFrom       string           `json:"effectiveFrom"`
			PublishedRevision   int              `json:"publishedRevision"`
		} `json:"items"`
	}
	decodeInto(t, data, &prev)
	if !prev.CanPublish || len(prev.Conflicts) != 0 {
		t.Fatalf("expected preview canPublish=true, got %s", string(data))
	}
	if len(prev.Items) != 2 || prev.Items[1].DraftDependencies != 2 || len(prev.Items[1].AffectedWorkflows) != 2 {
		t.Fatalf("unexpected preview items: %s", string(data))
	}
	if prev.Items[0].EffectiveFrom == "" {
		t.Fatalf("expected next effective instant for B, got %s", string(data))
	}

	// Stale revision conflict must reject the whole batch with ZERO partial publish.
	code, data = env.do("POST", base+"/tasks/batch-publish", map[string]any{
		"taskIds":                   []string{tB.ID, tC.ID},
		"expectedScheduleRevisions": map[string]int{tB.ID: 999},
		"idempotencyKey":            "batch-stale-1",
	}, "")
	if code != 409 {
		t.Fatalf("expected 409 stale conflict, got %d %s", code, string(data))
	}
	afterB, _ := env.st.GetScheduledTask(ctx, "default", tB.ID)
	if afterB.PublishedRevision != 1 {
		t.Fatalf("partial publish occurred on conflict! B rev=%d", afterB.PublishedRevision)
	}

	// Valid batch publish B, C; D unselected draft preserved.
	bRev, _ := env.st.GetScheduledTask(ctx, "default", tB.ID)
	cRev, _ := env.st.GetScheduledTask(ctx, "default", tC.ID)
	code, data = env.do("POST", base+"/tasks/batch-publish", map[string]any{
		"taskIds":                   []string{tB.ID, tC.ID},
		"expectedScheduleRevisions": map[string]int{tB.ID: bRev.ScheduleRevision, tC.ID: cRev.ScheduleRevision},
		"idempotencyKey":            "batch-ok-1",
	}, "")
	if code != 200 {
		t.Fatalf("batch publish B,C: %d %s", code, string(data))
	}
	afterB, _ = env.st.GetScheduledTask(ctx, "default", tB.ID)
	afterC, _ := env.st.GetScheduledTask(ctx, "default", tC.ID)
	afterD, _ := env.st.GetScheduledTask(ctx, "default", tD.ID)
	if afterB.PublishedRevision != 2 || afterC.PublishedRevision != 2 {
		t.Fatalf("expected B,C rev 2, got B=%d C=%d", afterB.PublishedRevision, afterC.PublishedRevision)
	}
	if len(afterC.Dependencies) != 2 {
		t.Fatalf("C published deps should include B and D, got %+v", afterC.Dependencies)
	}
	if !afterD.HasUnpublishedDraft || afterD.PublishedRevision != 1 || afterD.DraftRevision == 0 {
		t.Fatalf("unselected D draft must be preserved, got %+v", afterD)
	}

	// Network resend with same idempotencyKey must NOT create new versions.
	code, data = env.do("POST", base+"/tasks/batch-publish", map[string]any{
		"taskIds":                   []string{tB.ID, tC.ID},
		"expectedScheduleRevisions": map[string]int{tB.ID: bRev.ScheduleRevision, tC.ID: cRev.ScheduleRevision},
		"idempotencyKey":            "batch-ok-1",
	}, "")
	if code != 200 {
		t.Fatalf("resend batch publish: %d %s", code, string(data))
	}
	afterB2, _ := env.st.GetScheduledTask(ctx, "default", tB.ID)
	afterC2, _ := env.st.GetScheduledTask(ctx, "default", tC.ID)
	if afterB2.PublishedRevision != 2 || afterC2.PublishedRevision != 2 {
		t.Fatalf("idempotent resend created new versions: B=%d C=%d", afterB2.PublishedRevision, afterC2.PublishedRevision)
	}

	// Cycle rejection: draft B depends on C while C depends on B.
	code, data = env.do("PATCH", base+"/tasks/"+tB.ID, map[string]any{
		"kind": "model", "refId": mB.ID, "name": "task_b", "outputName": "default.task_b",
		"cron": "0 * * * *", "timezone": "UTC", "scheduleMode": "cron",
		"expectedScheduleRevision": afterB2.ScheduleRevision,
		"dependencies":             []map[string]any{{"upstreamTaskId": tC.ID, "upstreamOutputName": tC.OutputName, "depType": "same_cycle", "source": "manual"}},
	}, "")
	if code != 200 {
		t.Fatalf("draft B cycle: %d %s", code, string(data))
	}
	var draftBCycle model.ScheduledTask
	decodeInto(t, data, &draftBCycle)
	code, data = env.do("POST", base+"/tasks/batch-publish", map[string]any{
		"taskIds":                   []string{tB.ID},
		"expectedScheduleRevisions": map[string]int{tB.ID: draftBCycle.ScheduleRevision},
	}, "")
	if code != 409 {
		t.Fatalf("expected 409 cycle conflict, got %d %s", code, string(data))
	}

	// Unpublished upstream conflict.
	mUnpub := mkModel("t37_unpub")
	code, data = env.do("POST", base+"/tasks", map[string]any{
		"kind": "model", "refId": mUnpub.ID, "name": "task_unpub", "outputName": "default.task_unpub",
		"cron": "0 * * * *", "timezone": "UTC", "scheduleMode": "cron",
	}, "")
	if code != 201 {
		t.Fatalf("create unpublished task: %d %s", code, string(data))
	}
	tUnpub, _ := env.st.GetScheduledTaskByOutputName(ctx, "default", "default.task_unpub")
	code, data = env.do("PATCH", base+"/tasks/"+tB.ID, map[string]any{
		"kind": "model", "refId": mB.ID, "name": "task_b", "outputName": "default.task_b",
		"cron": "0 * * * *", "timezone": "UTC", "scheduleMode": "cron",
		"expectedScheduleRevision": afterB2.ScheduleRevision + 1,
		"dependencies":             []map[string]any{{"upstreamTaskId": tUnpub.ID, "upstreamOutputName": tUnpub.OutputName, "depType": "same_cycle", "source": "manual"}},
	}, "")
	if code != 200 {
		t.Fatalf("draft B unpub dep: %d %s", code, string(data))
	}
	var draftB model.ScheduledTask
	decodeInto(t, data, &draftB)
	code, data = env.do("POST", base+"/tasks/batch-publish", map[string]any{"taskIds": []string{tB.ID}, "expectedScheduleRevisions": map[string]int{tB.ID: draftB.ScheduleRevision}}, "")
	if code != 409 {
		t.Fatalf("expected 409 unpublished upstream conflict, got %d %s", code, string(data))
	}
}

func TestT39RunPreviewAndBatchRun(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()
	base := "/api/workspaces/default"

	mkModel := func(name string) model.SqlModel {
		m, err := env.st.CreateModel(ctx, model.SqlModel{WorkspaceID: "default", Name: name, Dialect: "duckdb", Materialization: "table", SQL: "SELECT 1"})
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	mA, mB, mC := mkModel("t39_a"), mkModel("t39_b"), mkModel("t39_c")
	mkTask := func(name string, m model.SqlModel, deps []model.TaskDependency) model.ScheduledTask {
		code, data := env.do("POST", base+"/tasks", map[string]any{
			"kind": "model", "refId": m.ID, "name": name, "outputName": "default." + name,
			"cron": "0 * * * *", "timezone": "UTC", "scheduleMode": "cron",
			"dependencies": deps,
		}, "")
		if code != 201 {
			t.Fatalf("create task %s: %d %s", name, code, string(data))
		}
		var tk model.ScheduledTask
		decodeInto(t, data, &tk)
		code, data = env.do("POST", base+"/tasks/"+tk.ID+"/publish", map[string]any{"expectedScheduleRevision": tk.ScheduleRevision}, "")
		if code != 200 {
			t.Fatalf("publish %s: %d %s", name, code, string(data))
		}
		decodeInto(t, data, &tk)
		return tk
	}
	tA := mkTask("task_a39", mA, nil)
	tB := mkTask("task_b39", mB, []model.TaskDependency{{UpstreamTaskID: tA.ID, UpstreamOutputName: tA.OutputName, DepType: "same_cycle", Source: "manual"}})
	tC := mkTask("task_c39", mC, []model.TaskDependency{{UpstreamTaskID: tA.ID, UpstreamOutputName: tA.OutputName, DepType: "same_cycle", Source: "manual"}})

	code, data := env.do("GET", base+"/tasks/run-preview?taskIds="+tB.ID+","+tC.ID+"&bizDate=2026-12-25&mode=with_upstream", nil, "")
	if code != 200 {
		t.Fatalf("run preview: %d %s", code, string(data))
	}
	var prev struct {
		ExecutionOrder  []string `json:"executionOrder"`
		SharedUpstreams []string `json:"sharedUpstreams"`
		Items           []struct {
			TaskID string `json:"taskId"`
			Role   string `json:"role"`
		} `json:"items"`
	}
	decodeInto(t, data, &prev)
	if len(prev.SharedUpstreams) != 1 || prev.SharedUpstreams[0] != tA.ID || len(prev.ExecutionOrder) != 3 || prev.ExecutionOrder[0] != tA.ID {
		t.Fatalf("unexpected run preview: %s", string(data))
	}

	code, data = env.do("POST", base+"/tasks/batch-run", map[string]any{
		"taskIds": []string{tB.ID, tC.ID}, "bizDate": "2026-12-25", "mode": "with_upstream", "idempotencyKey": "batchrun-1",
	}, "")
	if code != 201 {
		t.Fatalf("batch run: %d %s", code, string(data))
	}
	// Resend same request must reuse instances (dedupe shared upstream).
	code, data2 := env.do("POST", base+"/tasks/batch-run", map[string]any{
		"taskIds": []string{tB.ID, tC.ID}, "bizDate": "2026-12-25", "mode": "with_upstream", "idempotencyKey": "batchrun-1",
	}, "")
	if code != 201 {
		t.Fatalf("batch run resend: %d %s", code, string(data2))
	}
	var r1, r2 struct {
		Instances []model.TaskInstance `json:"instances"`
	}
	decodeInto(t, data, &r1)
	decodeInto(t, data2, &r2)
	if len(r1.Instances) != 2 || len(r2.Instances) != 2 {
		t.Fatalf("expected 2 target instances, got %d / %d", len(r1.Instances), len(r2.Instances))
	}
	if r1.Instances[0].ID != r2.Instances[0].ID || r1.Instances[1].ID != r2.Instances[1].ID {
		t.Fatalf("batch run resend created duplicate instances: %v vs %v", r1.Instances, r2.Instances)
	}
	// Both targets must bind the SAME upstream manual instance (A triggered once).
	aInstID := ""
	for _, inst := range r1.Instances {
		if len(inst.Dependencies) != 1 || inst.Dependencies[0].UpstreamInstanceID == "" {
			t.Fatalf("target %s missing upstream instance: %+v", inst.TaskName, inst.Dependencies)
		}
		if aInstID == "" {
			aInstID = inst.Dependencies[0].UpstreamInstanceID
		} else if inst.Dependencies[0].UpstreamInstanceID != aInstID {
			t.Fatalf("shared upstream A triggered twice: %s vs %s", aInstID, inst.Dependencies[0].UpstreamInstanceID)
		}
	}
	aManual, err := env.st.ListTaskInstances(ctx, "default", tA.ID, "", "all", "manual", 50)
	if err != nil || len(aManual) != 1 {
		t.Fatalf("expected exactly 1 manual upstream A instance, got %d err=%v", len(aManual), err)
	}
}
