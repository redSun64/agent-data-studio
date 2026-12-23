package store

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/redSun64/agent-data-studio/internal/model"
)

func TestPhase3WorkflowRunAndChangeRequestStore(t *testing.T) {
	ctx := context.Background()
	st, err := Open(filepath.Join(t.TempDir(), "ads.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ws, err := st.GetWorkspace(ctx, "default")
	if err != nil {
		t.Fatal(err)
	}
	wf, err := st.CreateWorkflow(ctx, model.Workflow{
		WorkspaceID: ws.ID, Name: "daily_flow", Time: "03:00", Cron: "0 3 * * *", Timezone: "Asia/Shanghai",
		Steps: []model.WorkflowStep{{ID: "q1", Kind: "query", Ref: "query", Label: "probe", Parents: []string{}, SQL: "SELECT 1"}},
	})
	if err != nil || wf.ID == "" || wf.Revision != 1 {
		t.Fatalf("create workflow: %+v %v", wf, err)
	}
	// Stale revision must conflict.
	stale := wf
	stale.Revision = 99
	stale.Description = "stale"
	if _, err := st.UpdateWorkflow(ctx, stale); err != ErrConflict {
		t.Fatalf("expected conflict, got %v", err)
	}
	wf.Description = "updated"
	updated, err := st.UpdateWorkflow(ctx, wf)
	if err != nil || updated.Revision != 2 || updated.Description != "updated" {
		t.Fatalf("update workflow: %+v %v", updated, err)
	}
	if _, err := st.UpdateWorkflow(ctx, stale); err != ErrConflict {
		t.Fatalf("stale update should still conflict, got %v", err)
	}

	run, err := st.CreateRun(ctx, model.Run{
		WorkspaceID: ws.ID, TargetType: "workflow", TargetID: wf.ID, TargetName: wf.Name, Trigger: "manual",
		BizDate: "2026-01-01", Status: "queued", IdempotencyKey: "wf:test:2026-01-01", Timezone: "Asia/Shanghai",
		WorkflowID: wf.ID, WorkflowRevision: 2, DefinitionVersion: 2, Definition: []byte(`{"name":"daily_flow"}`), InputSnapshot: []byte(`{"assetVersions":{}}`),
	})
	if err != nil || run.ID == "" {
		t.Fatalf("create run: %+v %v", run, err)
	}
	got, err := st.GetRun(ctx, ws.ID, run.ID)
	if err != nil || got.WorkflowRevision != 2 || got.Timezone != "Asia/Shanghai" || !got.CancelRequested == false {
		t.Fatalf("get run: %+v %v", got, err)
	}
	dup, err := st.GetRunByIdempotency(ctx, ws.ID, wf.ID, "wf:test:2026-01-01")
	if err != nil || dup.ID != run.ID {
		t.Fatalf("idempotency lookup: %+v %v", dup, err)
	}
	rs, err := st.CreateRunStep(ctx, model.RunStep{RunID: run.ID, WorkspaceID: ws.ID, StepID: "q1", Kind: "query", Ref: "query", Label: "probe", Status: "pending", MaxAttempts: 3})
	if err != nil {
		t.Fatal(err)
	}
	rs.Status, rs.Attempt, rs.Detail = "success", 1, "ok"
	if err := st.UpdateRunStep(ctx, rs); err != nil {
		t.Fatal(err)
	}
	steps, err := st.ListRunSteps(ctx, run.ID)
	if err != nil || len(steps) != 1 || steps[0].Status != "success" {
		t.Fatalf("steps: %+v %v", steps, err)
	}
	for i := 0; i < 3; i++ {
		if _, err := st.AppendRunLog(ctx, model.RunLog{WorkspaceID: ws.ID, RunID: run.ID, Level: "info", Message: "line"}); err != nil {
			t.Fatal(err)
		}
	}
	logs, err := st.ListRunLogs(ctx, run.ID, 1, 10)
	if err != nil || len(logs) != 2 || logs[0].Seq != 2 {
		t.Fatalf("logs: %+v %v", logs, err)
	}
	if _, err := st.RequestRunCancel(ctx, ws.ID, run.ID); err != nil {
		t.Fatal(err)
	}
	if !st.IsRunCancelRequested(ctx, run.ID) {
		t.Fatal("cancel flag not persisted")
	}
	if err := st.SetRunRunning(ctx, run.ID, ""); err != nil {
		t.Fatal(err)
	}
	if err := st.ResetRunForRecovery(ctx, run.ID); err != nil {
		t.Fatal(err)
	}
	recovered, _ := st.GetRun(ctx, ws.ID, run.ID)
	if recovered.Status != "queued" {
		t.Fatalf("recovery status = %s", recovered.Status)
	}

	cr, err := st.CreateChangeRequest(ctx, model.ChangeRequest{
		WorkspaceID: ws.ID, Title: "draft", Summary: "test", TargetType: "workflow", Action: "update",
		ValidationPassed: true, ValidationNotes: []string{"ok"}, DryRunReport: []model.DryRunItem{{Label: "n", Value: "1"}},
		YAMLBefore: "a: 1", YAMLAfter: "a: 2", Proposed: []byte(`{"name":"daily_flow"}`), BaseRevision: 2,
	})
	if err != nil || cr.ID == "" || cr.Status != "pending" {
		t.Fatalf("create cr: %+v %v", cr, err)
	}
	if err := st.UpdateChangeRequestStatus(ctx, ws.ID, cr.ID, "approved", "admin", []byte(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}
	gotCR, err := st.GetChangeRequest(ctx, ws.ID, cr.ID)
	if err != nil || gotCR.Status != "approved" || gotCR.ReviewedBy != "admin" || len(gotCR.ValidationNotes) != 1 {
		t.Fatalf("get cr: %+v %v", gotCR, err)
	}
	list, err := st.ListChangeRequests(ctx, ws.ID, 10)
	if err != nil || len(list) != 1 {
		t.Fatalf("list cr: %+v %v", list, err)
	}
}

func TestSQLiteVacuumIntoParameter(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := Open(filepath.Join(dir, "ads.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	dst := filepath.Join(dir, "snapshot.db")
	if _, err := st.DB().ExecContext(ctx, "VACUUM INTO ?", dst); err != nil {
		t.Fatalf("VACUUM INTO parameter failed: %v", err)
	}
	st2, err := Open(dst)
	if err != nil {
		t.Fatalf("open snapshot: %v", err)
	}
	defer st2.Close()
	if _, err := st2.GetWorkspace(ctx, "default"); err != nil {
		t.Fatalf("snapshot content missing: %v", err)
	}
}

func TestFindAssetVersionByRunKey(t *testing.T) {
	ctx := context.Background()
	st, err := Open(filepath.Join(t.TempDir(), "ads.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ws, _ := st.GetWorkspace(ctx, "default")
	asset, err := st.CreateAssetWithVersion(ctx, model.Asset{WorkspaceID: ws.ID, Name: "raw_orders", Schema: "main", Origin: "pipeline"}, model.AssetVersion{
		WorkspaceID: ws.ID, StoragePath: "/tmp/data.parquet", Files: []string{"/tmp/data.parquet"},
		Manifest: []byte(`{"runKey":"rk-123","version":1}`), RowCount: 1, SizeBytes: 10,
		Columns: []model.Column{{Name: "id", Type: "BIGINT"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	v, err := st.FindAssetVersionByRunKey(ctx, ws.ID, asset.ID, "rk-123")
	if err != nil || v.ID != asset.CurrentVersionID {
		t.Fatalf("find by run key: %+v %v", v, err)
	}
	if _, err := st.FindAssetVersionByRunKey(ctx, ws.ID, asset.ID, "missing"); err != ErrNotFound {
		t.Fatalf("missing run key err = %v", err)
	}
}
