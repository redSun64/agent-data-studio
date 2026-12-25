package api_test

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/syncfilter"
)

func TestDAGAndSyncFilterAPI(t *testing.T) {
	env := newTestEnv(t)
	defer env.srv.Close()

	// Seed a sync-purpose postgres connection with metadata columns.
	conn, err := env.st.CreateConnection(t.Context(), model.Connection{
		WorkspaceID: "default", Name: "pg_orders", Role: "source", Kind: "postgres", Dialect: "postgres",
		Purpose: "sync", AllowSync: true, AllowDirectQuery: false, Host: "127.0.0.1", Port: 5432, Database: "shop", Username: "reader",
		Tables: []model.TableMeta{{
			Schema: "public", Name: "orders",
			Columns: []model.Column{
				{Name: "id", Type: "int", PrimaryKey: true},
				{Name: "status", Type: "varchar"},
				{Name: "amount", Type: "decimal(18,2)"},
				{Name: "created_at", Type: "timestamptz"},
			},
		}},
	})
	if err != nil {
		t.Fatalf("create conn: %v", err)
	}
	base := "/api/workspaces/default"

	// 1. CDC rejects batch filter fields.
	for _, payload := range []map[string]any{
		{"connectionId": conn.ID, "sourceSchema": "public", "sourceTable": "orders", "whereClause": "status = 'PAID'"},
		{"connectionId": conn.ID, "sourceSchema": "public", "sourceTable": "orders", "filterExpr": "status = 'PAID'"},
	} {
		code, data := env.do(http.MethodPost, base+"/cdc-jobs", payload, "")
		if code != http.StatusUnprocessableEntity {
			t.Fatalf("expected CDC filter rejection 422, got %d body=%s", code, string(data))
		}
	}

	// 2. Sync job rejects unsafe or invalid filter expressions.
	badFilters := []string{
		"WHERE status = 'PAID'",
		"status = 'PAID'; DROP TABLE orders",
		"status = 'PAID' -- comment",
		"id IN (SELECT id FROM other)",
		"created_at >= ${unknown_var}",
		"missing_col = 'x'",
		"amount = 'not_a_number'",
	}
	for i, expr := range badFilters {
		code, data := env.do(http.MethodPost, base+"/sync-jobs", map[string]any{
			"connectionId": conn.ID, "name": "bad_" + string(rune('a'+i)), "sourceSchema": "public", "sourceTable": "orders",
			"targetTable": "raw_orders", "primaryKey": "id", "mode": "full", "whereClause": expr,
		}, "")
		if code != http.StatusUnprocessableEntity {
			t.Fatalf("expected 422 for bad filter %q, got %d body=%s", expr, code, string(data))
		}
	}

	// 3. Valid filter expression is compiled and stored as active.
	code, data := env.do(http.MethodPost, base+"/sync-jobs", map[string]any{
		"connectionId": conn.ID, "name": "orders_daily_sync", "sourceSchema": "public", "sourceTable": "orders",
		"targetTable": "raw_orders", "primaryKey": "id", "cursorField": "created_at", "mode": "incremental", "storageMode": "local",
		"whereClause": "status = 'PAID' AND created_at >= ${biz_start} AND created_at < ${biz_end}",
	}, "")
	if code != http.StatusCreated {
		t.Fatalf("expected 201 for valid filter, got %d body=%s", code, string(data))
	}
	var createdJob model.SyncJob
	_ = json.Unmarshal(data, &createdJob)
	if createdJob.FilterStatus != "active" || createdJob.FilterRule == nil || !createdJob.FilterRule.HasBizDatePlaceholder {
		t.Fatalf("unexpected createdJob filter state: %+v", createdJob)
	}

	// 4. Workflow draft isolation & publish-preview blockers.
	wfCode, wfData := env.do(http.MethodPost, base+"/workflows", map[string]any{
		"name": "orders_wf", "cron": "0 3 * * *", "timezone": "Asia/Shanghai", "enabled": true,
		"steps": []map[string]any{{"id": "s1", "kind": "query", "ref": "sql", "label": "q1", "sql": "SELECT 1", "parents": []string{}}},
	}, "")
	if wfCode != http.StatusCreated {
		t.Fatalf("create wf failed: %d %s", wfCode, string(wfData))
	}
	var wf model.Workflow
	_ = json.Unmarshal(wfData, &wf)

	// Save draft with unsupported externalDeps -> must NOT mutate published r1.
	draftCode, draftData := env.do(http.MethodPost, base+"/workflows/"+wf.ID+"/draft", map[string]any{
		"name": "orders_wf", "cron": "0 4 * * *", "timezone": "Asia/Shanghai",
		"steps": []map[string]any{{
			"id": "s1", "kind": "query", "ref": "sql", "label": "q1", "sql": "SELECT 2",
			"parents": []string{}, "externalDeps": []string{"default.other_out"},
		}},
	}, "")
	if draftCode != http.StatusOK {
		t.Fatalf("save draft failed: %d %s", draftCode, string(draftData))
	}
	pubCheck, _ := env.st.GetPublishedWorkflow(t.Context(), "default", wf.ID)
	if pubCheck.Steps[0].SQL != "SELECT 1" || pubCheck.Cron != "0 3 * * *" {
		t.Fatalf("published r1 was altered by draft! got %+v", pubCheck)
	}

	// Publish preview flags blocker and prevents publishing.
	prevCode, prevData := env.do(http.MethodGet, base+"/workflows/"+wf.ID+"/publish-preview", nil, "")
	if prevCode != http.StatusOK {
		t.Fatalf("publish preview failed: %d %s", prevCode, string(prevData))
	}
	var prev struct {
		CanPublish bool     `json:"canPublish"`
		Blockers   []string `json:"blockers"`
		NextRuns   []string `json:"nextRuns"`
	}
	_ = json.Unmarshal(prevData, &prev)
	if prev.CanPublish || len(prev.Blockers) == 0 || len(prev.NextRuns) != 3 {
		t.Fatalf("unexpected publish preview: %+v", prev)
	}
	pubFailCode, pubFailData := env.do(http.MethodPost, base+"/workflows/"+wf.ID+"/publish", map[string]any{}, "")
	if pubFailCode != http.StatusUnprocessableEntity {
		t.Fatalf("expected publish blocked 422, got %d body=%s", pubFailCode, string(pubFailData))
	}

	// Remove unsupported dep and publish cleanly -> r2.
	env.do(http.MethodPost, base+"/workflows/"+wf.ID+"/draft", map[string]any{
		"name": "orders_wf", "cron": "0 4 * * *", "timezone": "Asia/Shanghai",
		"steps": []map[string]any{{"id": "s1", "kind": "query", "ref": "sql", "label": "q1", "sql": "SELECT 2", "parents": []string{}}},
	}, "")
	pubOKCode, pubOKData := env.do(http.MethodPost, base+"/workflows/"+wf.ID+"/publish", map[string]any{}, "")
	if pubOKCode != http.StatusOK {
		t.Fatalf("expected publish 200, got %d body=%s", pubOKCode, string(pubOKData))
	}
	pubCheck2, _ := env.st.GetPublishedWorkflow(t.Context(), "default", wf.ID)
	if pubCheck2.PublishedRevision != 2 || pubCheck2.Steps[0].SQL != "SELECT 2" {
		t.Fatalf("expected published r2, got %+v", pubCheck2)
	}

	// 5. Legacy workflow without taskId returns explicit 422 not_migrated; draft & schedule isolation verified.
	trialCode, trialData := env.do(http.MethodPost, base+"/workflows/"+wf.ID+"/run", map[string]any{
		"bizDate": "2026-12-24", "timezone": "Asia/Shanghai", "isTrial": true,
	}, "")
	if trialCode != http.StatusUnprocessableEntity || !strings.Contains(string(trialData), "not_migrated") {
		t.Fatalf("expected legacy query workflow run 422 not_migrated, got %d body=%s", trialCode, string(trialData))
	}

	// 6. T01: Save a new draft (r3 candidate) while r2 is live, then verify:
	//    - PATCH /schedule updates time/enabled WITHOUT touching steps or discarding draft
	//    - legacy PATCH /workflows/{id} returns 409 unpublished_draft_exists
	//    - published r2 stays immutable (SELECT 2) while draft holds SELECT 3
	env.do(http.MethodPost, base+"/workflows/"+wf.ID+"/draft", map[string]any{
		"name": "orders_wf", "cron": "0 6 * * *", "timezone": "Asia/Shanghai", "bizDateOffsetDays": -1,
		"steps": []map[string]any{{"id": "s1", "kind": "query", "ref": "sql", "label": "q1", "sql": "SELECT 3", "parents": []string{}}},
	}, "")
	schedCode, schedData := env.do(http.MethodPatch, base+"/workflows/"+wf.ID+"/schedule", map[string]any{
		"time": "05:30", "timezone": "Asia/Shanghai", "bizDateOffsetDays": -1, "enabled": true, "revision": 2,
	}, "")
	if schedCode != http.StatusOK {
		t.Fatalf("PATCH /schedule failed: %d %s", schedCode, string(schedData))
	}
	pubAfterSched, _ := env.st.GetPublishedWorkflow(t.Context(), "default", wf.ID)
	if pubAfterSched.Steps[0].SQL != "SELECT 2" || pubAfterSched.Time != "05:30" || pubAfterSched.BizDateOffsetDays != -1 {
		t.Fatalf("T01 schedule patch corrupted published steps: %+v", pubAfterSched)
	}
	draftAfterSched, _ := env.st.GetWorkflow(t.Context(), "default", wf.ID)
	if !draftAfterSched.HasUnpublishedDraft || draftAfterSched.Steps[0].SQL != "SELECT 3" {
		t.Fatalf("T01 schedule patch discarded draft: %+v", draftAfterSched)
	}
	legacyCode, _ := env.do(http.MethodPatch, base+"/workflows/"+wf.ID, map[string]any{
		"name": "orders_wf", "enabled": true, "revision": 2,
		"steps": []map[string]any{{"id": "s1", "kind": "query", "ref": "sql", "label": "q1", "sql": "SELECT 99", "parents": []string{}}},
	}, "")
	if legacyCode != http.StatusConflict {
		t.Fatalf("A1 legacy PATCH must return 409 when draft exists, got %d", legacyCode)
	}
	// T03: Verify T-1 bizDate & half-open window at 2026-12-25 02:00+08:00 via syncfilter.BuildRunContext!
	pTime, _ := time.Parse(time.RFC3339, "2026-12-25T02:00:00+08:00")
	rc, rcErr := syncfilter.BuildRunContext(pTime, "Asia/Shanghai", "", -1)
	if rcErr != nil {
		t.Fatalf("BuildRunContext failed: %v", rcErr)
	}
	if rc.BizDate != "2026-12-24" {
		t.Fatalf("expected T-1 bizDate 2026-12-24, got %s", rc.BizDate)
	}
	if rc.BizStart != "2026-12-24T00:00:00+08:00" || rc.BizEnd != "2026-12-25T00:00:00+08:00" {
		t.Fatalf("T03 unexpected window: %+v", rc)
	}

	// 7. T02: Same-day 01:00 and 02:00 scheduled execKeys do NOT collide; duplicate 01:00 reuses.
	_, won1, err1 := env.st.ReserveDagsterManualRequest(t.Context(), "default", "sched-2026-12-25-01:00", "h1")
	_, won1Dup, err1Dup := env.st.ReserveDagsterManualRequest(t.Context(), "default", "sched-2026-12-25-01:00", "h1")
	_, won2, err2 := env.st.ReserveDagsterManualRequest(t.Context(), "default", "sched-2026-12-25-02:00", "h2")
	if err1 != nil || err1Dup != nil || err2 != nil || !won1 || won1Dup || !won2 {
		t.Fatalf("T02 idempotency broken: won1=%v dup=%v won2=%v", won1, won1Dup, won2)
	}

	// 8. A6: Filter change policy keep vs reset vs invalid.
	_ = env.st.UpdateSyncJobRuntime(t.Context(), "default", createdJob.ID, "success", "2026-12-24T00:00:00Z", "", "2026-12-24T00:00:00Z", "")
	badPol, _ := env.do(http.MethodPatch, base+"/sync-jobs/"+createdJob.ID, map[string]any{
		"whereClause": "status = 'PAID'", "filterStatus": "active", "filterChangePolicy": "yolo", "revision": createdJob.Revision,
	}, "")
	if badPol != http.StatusUnprocessableEntity {
		t.Fatalf("A6 expected 422 for invalid policy, got %d", badPol)
	}
	keepCode, keepData := env.do(http.MethodPatch, base+"/sync-jobs/"+createdJob.ID, map[string]any{
		"whereClause": "status = 'PAID'", "filterStatus": "active", "filterChangePolicy": "keep", "revision": createdJob.Revision,
	}, "")
	if keepCode != http.StatusOK {
		t.Fatalf("A6 keep failed: %d %s", keepCode, string(keepData))
	}
	var keptJob model.SyncJob
	_ = json.Unmarshal(keepData, &keptJob)
	if keptJob.ConfirmedWatermark != "2026-12-24T00:00:00Z" || keptJob.FilterChangePolicy != "keep" {
		t.Fatalf("A6 keep must preserve watermark, got %+v", keptJob)
	}
	resetCode, resetData := env.do(http.MethodPatch, base+"/sync-jobs/"+createdJob.ID, map[string]any{
		"whereClause": "status IN ('PAID','SHIPPED')", "filterStatus": "active", "filterChangePolicy": "reset", "revision": keptJob.Revision,
	}, "")
	if resetCode != http.StatusOK {
		t.Fatalf("A6 reset failed: %d %s", resetCode, string(resetData))
	}
	var resetJob model.SyncJob
	_ = json.Unmarshal(resetData, &resetJob)
	if resetJob.ConfirmedWatermark != "" || resetJob.FilterChangePolicy != "reset" {
		t.Fatalf("A6 reset must clear watermark, got %+v", resetJob)
	}
}
