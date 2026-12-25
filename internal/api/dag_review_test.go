// Place in internal/api and run go test ./internal/api -run '^TestReview' -count=1 -v.
// Uses the project test environment and a temporary database. Run in a network-isolated
// Linux test container without PostgreSQL on localhost so the sync step fails.
package api_test

import (
	"encoding/json"

	"net/http"
	"testing"

	"github.com/redSun64/agent-data-studio/internal/dagster"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/scheduler"
)

func reviewFixture(t *testing.T) (*testEnv, model.Workflow) {
	t.Helper()
	env := newTestEnv(t)
	t.Cleanup(env.srv.Close)
	base := "/api/workspaces/default"

	conn, err := env.st.CreateConnection(t.Context(), model.Connection{
		WorkspaceID: "default", Name: "pg_t11", Role: "source", Kind: "postgres", Dialect: "postgres",
		Purpose: "sync", AllowSync: true, AllowDirectQuery: false, Host: "127.0.0.1", Port: 5432, Database: "shop", Username: "r",
		Tables: []model.TableMeta{{
			Schema: "public", Name: "orders",
			Columns: []model.Column{{Name: "id", Type: "int", PrimaryKey: true}, {Name: "updated_at", Type: "timestamptz"}},
		}},
	})
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	targetJob, err := env.st.CreateSyncJob(t.Context(), model.SyncJob{
		WorkspaceID: "default", ConnectionID: conn.ID, Name: "target_sync",
		SourceSchema: "public", SourceTable: "orders", TargetTable: "raw_orders_t11",
		PrimaryKey: "id", CursorField: "updated_at", Mode: "incremental", StorageMode: "local",
		ConfirmedWatermark: "100", CurrentAssetID: "",
	})
	if err != nil {
		t.Fatalf("target job: %v", err)
	}
	_, err = env.st.CreateSyncJob(t.Context(), model.SyncJob{
		WorkspaceID: "default", ConnectionID: conn.ID, Name: "unrelated_sync",
		SourceSchema: "public", SourceTable: "orders", TargetTable: "raw_other_t11",
		PrimaryKey: "id", CursorField: "updated_at", Mode: "incremental", StorageMode: "local",
	})
	if err != nil {
		t.Fatalf("unrelated job: %v", err)
	}

	// Publish workflow referencing ONLY target_sync.
	code, data := env.do(http.MethodPost, base+"/workflows", map[string]any{
		"name": "wf_t11", "cron": "0 3 * * *", "timezone": "Asia/Shanghai", "enabled": true,
		"steps": []map[string]any{{"id": "s1", "kind": "sync", "ref": targetJob.ID, "label": "target_sync", "parents": []string{}}},
	}, "")
	if code != http.StatusCreated {
		t.Fatalf("create wf: %d %s", code, string(data))
	}
	var wf model.Workflow
	_ = json.Unmarshal(data, &wf)

	// T15: Check frozen snapshot contains ONLY target_sync and strips runtime watermark/assetId!
	pub, err := env.st.GetPublishedWorkflow(t.Context(), "default", wf.ID)
	if err != nil {
		t.Fatalf("get published: %v", err)
	}
	if len(pub.PublishedSyncJobs) != 1 || pub.PublishedSyncJobs[0].ID != targetJob.ID {
		t.Fatalf("T15 expected only target_sync frozen, got %+v", pub.PublishedSyncJobs)
	}
	if pub.PublishedSyncJobs[0].ConfirmedWatermark != "" || pub.PublishedSyncJobs[0].CurrentAssetID != "" {
		t.Fatalf("T11 frozen snapshot must NOT capture runtime watermark/assetId: %+v", pub.PublishedSyncJobs[0])
	}

	// Advance live watermark to 200 and asset to asset2 AFTER publish.
	if err := env.st.UpdateSyncJobRuntime(t.Context(), "default", targetJob.ID, "success", model.NowISO(), "", "200", "asset2"); err != nil {
		t.Fatalf("advance live runtime: %v", err)
	}
	liveAfter, _ := env.st.GetSyncJob(t.Context(), "default", targetJob.ID)
	if liveAfter.ConfirmedWatermark != "200" || liveAfter.CurrentAssetID != "asset2" {
		t.Fatalf("expected live 200/asset2, got %+v", liveAfter)
	}

	return env, wf
}
func TestReviewFailedSyncRetainsStart(t *testing.T) {
	env, wf := reviewFixture(t)
	ctx := t.Context()
	// Publish the sync task via Dagster orchestrator and confirm failed ExecuteNode
	// retains pinned startWatermark=200 and startAssetId=asset2 in dagster_executions!
	syncRef := wf.Steps[0].Ref
	tk, err := env.st.CreateScheduledTask(ctx, model.ScheduledTask{
		WorkspaceID: "default", Kind: "sync", RefID: syncRef, Name: "target_sync_dag",
		OutputName: "default.target_sync_dag", ScheduleMode: "cron", Cron: "0 3 * * *", Timezone: "Asia/Shanghai",
	})
	if err != nil {
		t.Fatalf("create task: %v", err)
	}
	orch := dagster.NewOrchestrator(env.st, nil, nil, nil, t.TempDir(), "test-tok")
	pubRes, err := orch.PublishRelease(ctx, dagster.PublishOptions{
		PublishRequest: scheduler.PublishRequest{
			WorkspaceID: "default", TaskIDs: []string{tk.ID},
			ExpectedScheduleRevisions: map[string]int{tk.ID: tk.ScheduleRevision},
		},
	})
	if err != nil {
		t.Fatalf("publish release: %v", err)
	}
	execKey := "review-failed-sync-start"
	res := orch.ExecuteNode(ctx, dagster.ExecuteRequest{
		ReleaseID: pubRes["releaseId"].(string), WorkspaceID: "default", TaskID: tk.ID,
		TaskRevision: 1, DagsterRunID: "test-run-fail", LogicalPeriod: "2026-12-25",
		BizDate: "2026-12-25", Timezone: "Asia/Shanghai", TriggerKind: "manual",
		ExecKey: execKey, Attempt: 1,
	})
	if res.OK {
		t.Fatalf("expected unreachable sync to fail")
	}
	rec, err := env.st.GetDagsterExecution(ctx, execKey)
	if err != nil || !rec.HasStartState || rec.StartWatermark != "200" || rec.StartAssetID != "asset2" {
		t.Fatalf("expected persisted start 200/asset2 after failure, got %+v err=%v", rec, err)
	}
}
func TestReviewCorruptWorkflowIsolation(t *testing.T) {
	env, wf := reviewFixture(t)
	healthy, err := env.st.CreateWorkflow(t.Context(), model.Workflow{Name: "other", WorkspaceID: "default", Enabled: true, Revision: 1, Cron: "0 3 * * *", Steps: wf.Steps})
	if err != nil {
		t.Fatal(err)
	}
	all, err := env.st.ListAllEnabledWorkflows(t.Context())
	t.Logf("before: %d err=%v", len(all), err)
	_, err = env.st.DB().Exec("UPDATE workflows SET published_defs_json='bad' WHERE id=?", wf.ID)
	if err != nil {
		t.Fatal(err)
	}
	all, err = env.st.ListAllEnabledWorkflows(t.Context())
	t.Logf("after: %d err=%v", len(all), err)
	if err != nil || len(all) != 1 || all[0].ID != healthy.ID {
		t.Error("expected only the healthy workflow to remain schedulable")
	}
}
func TestReviewCDCReadinessCheck(t *testing.T) {
	env := newTestEnv(t)
	defer env.srv.Close()
	base := "/api/workspaces/default"

	asset, err := env.st.CreateAssetWithVersion(t.Context(), model.Asset{
		WorkspaceID: "default", Name: "cdc_orders", Schema: "main", ConnectionID: model.LocalConnectionID,
		StorageEngine: "duckdb", Dialect: "duckdb", Origin: "cdc", RowCount: 10,
	}, model.AssetVersion{
		WorkspaceID: "default", Version: 1, RowCount: 10, IsCurrent: true,
	})
	if err != nil {
		t.Fatalf("asset: %v", err)
	}

	conn, _ := env.st.CreateConnection(t.Context(), model.Connection{
		WorkspaceID: "default", Name: "pg_cdc", Role: "source", Kind: "postgres", Dialect: "postgres",
		Purpose: "sync", AllowSync: true, AllowDirectQuery: false, Host: "127.0.0.1", Port: 5432, Database: "shop", Username: "r",
	})
	cdcJob, err := env.st.CreateCDCJob(t.Context(), model.CDCJob{
		WorkspaceID: "default", ConnectionID: conn.ID, Name: "orders_cdc",
		SourceSchema: "public", SourceTable: "orders", TargetSchema: "main", TargetTable: "cdc_orders",
		PrimaryKeys: []string{"id"}, Status: "stopped", CurrentAssetID: asset.ID,
	})
	if err != nil {
		t.Fatalf("cdc job: %v", err)
	}

	wfCode, wfData := env.do(http.MethodPost, base+"/workflows", map[string]any{
		"name": "wf_cdc_ready", "cron": "0 3 * * *", "timezone": "Asia/Shanghai", "enabled": true,
		"steps": []map[string]any{{"id": "r1", "kind": "ready", "ref": asset.ID, "label": "cdc_orders", "parents": []string{}}},
	}, "")
	if wfCode != http.StatusCreated {
		t.Fatalf("create wf: %d %s", wfCode, string(wfData))
	}
	var wf model.Workflow
	_ = json.Unmarshal(wfData, &wf)

	_, err = env.st.DB().Exec("UPDATE cdc_jobs SET status='running',last_error='',persisted_position='pos2',published_position='pos1',last_run_at='' WHERE id=?", cdcJob.ID)
	if err != nil {
		t.Fatal(err)
	}
	sc := scheduler.New(env.st, nil, nil, t.TempDir(), 1)
	if msg := sc.CheckCDCReady(t.Context(), "default", asset.ID, "cdc_orders"); msg == "" {
		t.Error("CDC backlog without a timestamp was marked ready")
	}
	_ = wf
}
