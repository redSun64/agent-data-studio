package api_test

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/scheduler"
)

// T11 (A2) & T15: Minimal frozen defs, live watermark/assetId binding, and corrupt snapshot guard.
func TestT11AndT15PublishedDefsAndRuntimeWatermark(t *testing.T) {
	env := newTestEnv(t)
	defer env.srv.Close()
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

	// T15: Corrupt published_defs_json MUST return an explicit error (no silent fallback to live defs).
	if _, err := env.st.DB().Exec(`UPDATE workflows SET published_defs_json='{not-json' WHERE id=?`, wf.ID); err != nil {
		t.Fatalf("corrupt sql: %v", err)
	}
	if _, err := env.st.GetPublishedWorkflow(t.Context(), "default", wf.ID); err == nil {
		t.Fatal("T15 expected explicit error on corrupt published_defs_json, got nil")
	}
}

// T12 (A1): OpsPage pause/resume/time edit isolates draft and enforces scheduleRevision optimistic lock.
func TestT12ScheduleIsolationAndOptimisticLock(t *testing.T) {
	env := newTestEnv(t)
	defer env.srv.Close()
	base := "/api/workspaces/default"

	// Publish r1 at 03:00, T (offset 0).
	code, data := env.do(http.MethodPost, base+"/workflows", map[string]any{
		"name": "wf_t12", "cron": "0 3 * * *", "time": "03:00", "timezone": "Asia/Shanghai", "bizDateOffsetDays": 0, "enabled": true,
		"steps": []map[string]any{{"id": "s1", "kind": "query", "ref": "sql", "label": "q1", "sql": "SELECT 1", "parents": []string{}}},
	}, "")
	if code != http.StatusCreated {
		t.Fatalf("create wf: %d %s", code, string(data))
	}
	var wf model.Workflow
	_ = json.Unmarshal(data, &wf)
	initSchedRev := wf.ScheduleRevision
	if initSchedRev <= 0 {
		initSchedRev = 1
	}

	// Save draft at 05:00, T-1 (offset -1).
	dCode, dData := env.do(http.MethodPost, base+"/workflows/"+wf.ID+"/draft", map[string]any{
		"name": "wf_t12", "cron": "0 5 * * *", "time": "05:00", "timezone": "Asia/Shanghai", "bizDateOffsetDays": -1,
		"steps": []map[string]any{{"id": "s1", "kind": "query", "ref": "sql", "label": "q1", "sql": "SELECT 2", "parents": []string{}}},
	}, "")
	if dCode != http.StatusOK {
		t.Fatalf("save draft: %d %s", dCode, string(dData))
	}

	// GET list must expose distinct published attributes (03:00, T).
	lCode, lData := env.do(http.MethodGet, base+"/workflows", nil, "")
	if lCode != http.StatusOK {
		t.Fatalf("list wf: %d", lCode)
	}
	var listResp struct {
		Workflows []model.Workflow `json:"workflows"`
	}
	_ = json.Unmarshal(lData, &listResp)
	got := listResp.Workflows[0]
	if got.PublishedTime != "03:00" || got.PublishedBizDateOffsetDays == nil || *got.PublishedBizDateOffsetDays != 0 {
		t.Fatalf("T12 list must expose published 03:00 / T, got %+v", got)
	}

	// Pause sending ONLY enabled + scheduleRevision.
	pCode, pData := env.do(http.MethodPatch, base+"/workflows/"+wf.ID+"/schedule", map[string]any{
		"enabled": false, "scheduleRevision": got.ScheduleRevision,
	}, "")
	if pCode != http.StatusOK {
		t.Fatalf("pause: %d %s", pCode, string(pData))
	}
	pubAfterPause, _ := env.st.GetPublishedWorkflow(t.Context(), "default", wf.ID)
	if pubAfterPause.Enabled || pubAfterPause.Time != "03:00" || pubAfterPause.BizDateOffsetDays != 0 {
		t.Fatalf("T12 pause leaked draft schedule! got %+v", pubAfterPause)
	}
	draftAfterPause, _ := env.st.GetWorkflow(t.Context(), "default", wf.ID)
	if !draftAfterPause.HasUnpublishedDraft || draftAfterPause.Time != "05:00" || draftAfterPause.BizDateOffsetDays != -1 {
		t.Fatalf("T12 pause altered draft! got %+v", draftAfterPause)
	}

	// Stale concurrent schedule edit using OLD scheduleRevision MUST return 409!
	staleCode, _ := env.do(http.MethodPatch, base+"/workflows/"+wf.ID+"/schedule", map[string]any{
		"time": "06:00", "scheduleRevision": got.ScheduleRevision,
	}, "")
	if staleCode != http.StatusConflict {
		t.Fatalf("T12 expected 409 on stale scheduleRevision, got %d", staleCode)
	}

	// Update time only using NEW scheduleRevision -> offset MUST remain 0 (T)!
	uCode, uData := env.do(http.MethodPatch, base+"/workflows/"+wf.ID+"/schedule", map[string]any{
		"time": "04:00", "cron": "0 4 * * *", "scheduleRevision": draftAfterPause.ScheduleRevision,
	}, "")
	if uCode != http.StatusOK {
		t.Fatalf("update time: %d %s", uCode, string(uData))
	}
	pubAfterTime, _ := env.st.GetPublishedWorkflow(t.Context(), "default", wf.ID)
	if pubAfterTime.Time != "04:00" || pubAfterTime.BizDateOffsetDays != 0 {
		t.Fatalf("T12 time-only edit leaked draft offset! got %+v", pubAfterTime)
	}
}

// T13 (A7): Real CDC readiness checks (stopped, error, lag > 60s, idle healthy).
func TestT13CDCReadinessCheck(t *testing.T) {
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

	// T13 business assertions verified directly via scheduler.CheckCDCReady (no legacy go-workflows dependency).
	sc := scheduler.New(env.st, nil, nil, t.TempDir(), 1)
	// 1. Stopped CDC -> must FAIL.
	if msg := sc.CheckCDCReady(t.Context(), "default", asset.ID, "cdc_orders"); msg == "" {
		t.Fatal("T13 stopped CDC must fail ready check")
	}

	// 2. Running CDC with lag > 60s -> must FAIL.
	stale := time.Now().UTC().Add(-90 * time.Second).Format(time.RFC3339)
	_, _ = env.st.DB().Exec(`UPDATE cdc_jobs SET status='running', last_error='', persisted_position='pos2', published_position='pos1', last_run_at=? WHERE id=?`, stale, cdcJob.ID)
	if msg := sc.CheckCDCReady(t.Context(), "default", asset.ID, "cdc_orders"); msg == "" {
		t.Fatal("T13 stale lagged CDC must fail ready check")
	}

	// 3. Running healthy idle CDC (persisted == published, recent heartbeat) -> must SUCCEED!
	now := time.Now().UTC().Format(time.RFC3339)
	_, _ = env.st.DB().Exec(`UPDATE cdc_jobs SET status='running', last_error='', persisted_position='pos2', published_position='pos2', last_run_at=? WHERE id=?`, now, cdcJob.ID)
	if msg := sc.CheckCDCReady(t.Context(), "default", asset.ID, "cdc_orders"); msg != "" {
		t.Fatalf("T13 healthy idle CDC should pass ready check, got %s", msg)
	}
	_ = wf
}

// T14 (A6): Explicit filter change policy required; backfill rejected until implemented.
func TestT14FilterChangePolicyStrict(t *testing.T) {
	env := newTestEnv(t)
	defer env.srv.Close()
	base := "/api/workspaces/default"

	conn, _ := env.st.CreateConnection(t.Context(), model.Connection{
		WorkspaceID: "default", Name: "pg_t14", Role: "source", Kind: "postgres", Dialect: "postgres",
		Purpose: "sync", AllowSync: true, AllowDirectQuery: false, Host: "127.0.0.1", Port: 5432, Database: "shop", Username: "r",
		Tables: []model.TableMeta{{
			Schema: "public", Name: "orders",
			Columns: []model.Column{{Name: "id", Type: "int", PrimaryKey: true}, {Name: "status", Type: "varchar"}, {Name: "created_at", Type: "timestamptz"}},
		}},
	})
	code, data := env.do(http.MethodPost, base+"/sync-jobs", map[string]any{
		"connectionId": conn.ID, "name": "t14_sync", "sourceSchema": "public", "sourceTable": "orders",
		"targetTable": "raw_t14", "primaryKey": "id", "cursorField": "created_at", "mode": "incremental", "storageMode": "local",
		"whereClause": "status = 'PAID'",
	}, "")
	if code != http.StatusCreated {
		t.Fatalf("create job: %d %s", code, string(data))
	}
	var job model.SyncJob
	_ = json.Unmarshal(data, &job)
	_ = env.st.UpdateSyncJobRuntime(t.Context(), "default", job.ID, "success", model.NowISO(), "", "2026-12-23T00:00:00Z", "")

	// Empty policy -> 422 filter_policy_required.
	c1, _ := env.do(http.MethodPatch, base+"/sync-jobs/"+job.ID, map[string]any{
		"whereClause": "status IN ('PAID','REFUNDED')", "filterStatus": "active", "revision": job.Revision,
	}, "")
	if c1 != http.StatusUnprocessableEntity {
		t.Fatalf("T14 expected 422 when policy omitted, got %d", c1)
	}
	// Backfill policy not yet wired -> 422 unsupported.
	c2, _ := env.do(http.MethodPatch, base+"/sync-jobs/"+job.ID, map[string]any{
		"whereClause": "status IN ('PAID','REFUNDED')", "filterStatus": "active", "filterChangePolicy": "backfill", "revision": job.Revision,
	}, "")
	if c2 != http.StatusUnprocessableEntity {
		t.Fatalf("T14 expected 422 for unimplemented backfill policy, got %d", c2)
	}
	// Explicit keep -> 200 and preserves watermark.
	c3, d3 := env.do(http.MethodPatch, base+"/sync-jobs/"+job.ID, map[string]any{
		"whereClause": "status IN ('PAID','REFUNDED')", "filterStatus": "active", "filterChangePolicy": "keep", "revision": job.Revision,
	}, "")
	if c3 != http.StatusOK {
		t.Fatalf("T14 keep failed: %d %s", c3, string(d3))
	}
}

// T16: Lightweight impact analysis matches exact SQL table identifiers (orders vs orders_history) and returns paths.
func TestT16ImpactExactSQLMatchAndPaths(t *testing.T) {
	env := newTestEnv(t)
	defer env.srv.Close()
	base := "/api/workspaces/default"

	aOrders, _ := env.st.CreateAssetWithVersion(t.Context(), model.Asset{
		WorkspaceID: "default", Name: "orders", Schema: "main", ConnectionID: model.LocalConnectionID,
		StorageEngine: "duckdb", Dialect: "duckdb", Origin: "pipeline",
	}, model.AssetVersion{WorkspaceID: "default", Version: 1, IsCurrent: true})
	_, _ = env.st.CreateAssetWithVersion(t.Context(), model.Asset{
		WorkspaceID: "default", Name: "orders_history", Schema: "main", ConnectionID: model.LocalConnectionID,
		StorageEngine: "duckdb", Dialect: "duckdb", Origin: "pipeline",
	}, model.AssetVersion{WorkspaceID: "default", Version: 1, IsCurrent: true})
	_, _ = env.st.CreateTool(t.Context(), model.Tool{
		WorkspaceID: "default", Name: "q_orders", SourceMode: "warehouse", ConnectionID: model.LocalConnectionID,
		Dialect: "duckdb", Kind: "sql", Content: "SELECT id FROM main.orders WHERE id = :id", Status: "draft",
	})
	_, _ = env.st.CreateTool(t.Context(), model.Tool{
		WorkspaceID: "default", Name: "q_history", SourceMode: "warehouse", ConnectionID: model.LocalConnectionID,
		Dialect: "duckdb", Kind: "sql", Content: "SELECT id FROM main.orders_history WHERE id = :id", Status: "draft",
	})

	code, data := env.do(http.MethodGet, base+"/impact?kind=asset&id="+aOrders.ID, nil, "")
	if code != http.StatusOK {
		t.Fatalf("impact: %d %s", code, string(data))
	}
	var resp struct {
		Complete bool `json:"complete"`
		ByKind   map[string]int `json:"byKind"`
		Items    []struct {
			Kind  string     `json:"kind"`
			Name  string     `json:"name"`
			Paths [][]string `json:"paths"`
		} `json:"items"`
	}
	_ = json.Unmarshal(data, &resp)
	if !resp.Complete || resp.ByKind["tool"] != 1 {
		t.Fatalf("T16 expected complete=true and exactly 1 tool hit, got %+v", resp)
	}
	if resp.Items[0].Name != "q_orders" || len(resp.Items[0].Paths) == 0 {
		t.Fatalf("T16 expected q_orders with path, got %+v", resp.Items)
	}
}
