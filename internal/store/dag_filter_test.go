package store

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/redSun64/agent-data-studio/internal/model"
)

func TestWorkflowDraftPublishIsolation(t *testing.T) {
	ctx := context.Background()
	st, err := Open(filepath.Join(t.TempDir(), "ads.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer st.Close()
	if err := st.ensureDefaultWorkspace(ctx); err != nil {
		t.Fatalf("ws: %v", err)
	}
	wss, err := st.ListWorkspaces(ctx)
	if err != nil || len(wss) == 0 {
		t.Fatalf("list ws: %v", err)
	}
	ws := wss[0]
	wf, err := st.CreateWorkflow(ctx, model.Workflow{
		WorkspaceID: ws.ID,
		Name:        "orders_daily",
		Cron:        "0 3 * * *",
		Time:        "03:00",
		Timezone:    "Asia/Shanghai",
		Enabled:     true,
		Status:      "published",
		Revision:    1,
		Steps:       []model.WorkflowStep{{ID: "s1", Kind: "query", Ref: "sql", Label: "v1_query", SQL: "SELECT 1", Parents: []string{}}},
	})
	if err != nil {
		t.Fatalf("create wf: %v", err)
	}
	if wf.PublishedRevision != 1 {
		t.Fatalf("expected publishedRevision=1, got %d", wf.PublishedRevision)
	}
	// Save a draft modifying name and SQL; published version MUST stay r1.
	draft, err := st.SaveWorkflowDraft(ctx, model.Workflow{
		WorkspaceID: ws.ID,
		ID:          wf.ID,
		Name:        "orders_daily_draft",
		Cron:        "0 5 * * *",
		Time:        "05:00",
		Timezone:    "Asia/Shanghai",
		Steps:       []model.WorkflowStep{{ID: "s1", Kind: "query", Ref: "sql", Label: "v2_query", SQL: "SELECT 2", Parents: []string{}}},
	})
	if err != nil {
		t.Fatalf("save draft: %v", err)
	}
	if !draft.HasUnpublishedDraft || draft.Name != "orders_daily_draft" || draft.PublishedRevision != 1 {
		t.Fatalf("unexpected draft view: %+v", draft)
	}
	pub, err := st.GetPublishedWorkflow(ctx, ws.ID, wf.ID)
	if err != nil {
		t.Fatalf("get published: %v", err)
	}
	if pub.Name != "orders_daily" || pub.Cron != "0 3 * * *" || pub.Steps[0].SQL != "SELECT 1" {
		t.Fatalf("published snapshot was mutated by draft! got %+v", pub)
	}
	enabledList, err := st.ListAllEnabledWorkflows(ctx)
	if err != nil || len(enabledList) != 1 || enabledList[0].Steps[0].SQL != "SELECT 1" {
		t.Fatalf("scheduler must read published snapshot, got %+v err=%v", enabledList, err)
	}
	// Now publish the draft -> r2.
	promoted, err := st.PublishWorkflow(ctx, ws.ID, wf.ID, draft)
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if promoted.HasUnpublishedDraft || promoted.PublishedRevision != 2 || promoted.Steps[0].SQL != "SELECT 2" {
		t.Fatalf("unexpected promoted workflow: %+v", promoted)
	}
	pub2, _ := st.GetPublishedWorkflow(ctx, ws.ID, wf.ID)
	if pub2.Steps[0].SQL != "SELECT 2" || pub2.Cron != "0 5 * * *" {
		t.Fatalf("published r2 mismatch: %+v", pub2)
	}
	// Pause preserves published snapshot.
	paused, err := st.SetWorkflowEnabled(ctx, ws.ID, wf.ID, false)
	if err != nil || paused.Enabled || paused.PublishedRevision != 2 {
		t.Fatalf("pause mismatch: %+v err=%v", paused, err)
	}
}

func TestSyncLegacyWhereMigrationPreserved(t *testing.T) {
	ctx := context.Background()
	st, err := Open(filepath.Join(t.TempDir(), "ads.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer st.Close()
	_ = st.ensureDefaultWorkspace(ctx)
	wss, _ := st.ListWorkspaces(ctx)
	ws := wss[0]
	conn, err := st.CreateConnection(ctx, model.Connection{
		WorkspaceID: ws.ID, Name: "pg_sync", Role: "source", Kind: "postgres", Dialect: "postgres",
		Purpose: "sync", AllowSync: true, AllowDirectQuery: false,
	})
	if err != nil {
		t.Fatalf("create conn: %v", err)
	}
	job, err := st.CreateSyncJob(ctx, model.SyncJob{
		WorkspaceID: ws.ID, ConnectionID: conn.ID, Name: "orders_sync",
		SourceSchema: "public", SourceTable: "orders", TargetTable: "orders",
		PrimaryKey: "id", Mode: "full", WhereClause: "status = 'PAID'", WhereClauseLegacy: "status = 'PAID'",
		FilterStatus: "legacy_pending",
	})
	if err != nil {
		t.Fatalf("create job: %v", err)
	}
	got, err := st.GetSyncJob(ctx, ws.ID, job.ID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if got.FilterStatus != "legacy_pending" || got.WhereClauseLegacy != "status = 'PAID'" || got.FilterRule != nil {
		t.Fatalf("unexpected legacy filter state: %+v", got)
	}
}
