package store

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/redSun64/agent-data-studio/internal/model"
)

func TestConfirmCDCPublicationAtomic(t *testing.T) {
	ctx := context.Background()
	st, err := Open(filepath.Join(t.TempDir(), "ads.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ws, err := st.CreateWorkspace(ctx, model.Workspace{Slug: "cdc-store", Name: "cdc", DuckLakeEnabled: true})
	if err != nil {
		t.Fatal(err)
	}
	now := model.NowISO()
	if _, err := st.DB().ExecContext(ctx, `INSERT INTO connections (id, workspace_id, name, kind, dialect, purpose, created_at, updated_at) VALUES ('c1', ?, 'mysql', 'mysql', 'mysql', 'sync', ?, ?)`, ws.ID, now, now); err != nil {
		t.Fatal(err)
	}
	job, err := st.CreateCDCJob(ctx, model.CDCJob{
		WorkspaceID: ws.ID, ConnectionID: "c1", Name: "orders_cdc", SourceSchema: "shop", SourceTable: "orders",
		TargetSchema: "main", TargetTable: "orders", PrimaryKeys: []string{"id"},
	})
	if err != nil {
		t.Fatal(err)
	}
	batch, err := st.UpsertCDCBatch(ctx, model.CDCBatch{
		WorkspaceID: ws.ID, JobID: job.ID, BatchKey: "bk1", Mode: "snapshot", PositionStart: "", PositionEnd: "pos1",
		RowCount: 2, Status: "staged", AssetVersionID: "ver-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	makePub := func(batchKey, posEnd, assetID, versionID string, versionNo int, isNew bool, expectedParent string, prevPos, prevBatch string) model.DuckLakePublication {
		entry := model.DuckLakePublicationEntry{
			EntryKey: batchKey, Kind: "cdc", Schema: "main", Table: "orders",
			AssetID: assetID, AssetVersionID: versionID, AssetVersionNumber: versionNo, AssetName: "orders",
			Origin: "pipeline", IsNewAsset: isNew, ExpectedParentVersion: expectedParent,
			CandidateHash: "cand", DefinitionHash: "def", InputHash: "in", PayloadHash: "pay-" + batchKey,
			Columns: []model.Column{{Name: "id", Type: "BIGINT"}}, RowCount: 2, JobID: job.ID, PrimaryKeys: []string{"id"},
			RunKey: batchKey, BatchKey: batchKey, WatermarkStart: prevPos, WatermarkEnd: posEnd,
		}
		return model.DuckLakePublication{
			ID: "pub-" + batchKey, WorkspaceID: ws.ID, CatalogID: ws.DuckLakeCatalogID, Kind: "cdc", OwnerID: job.ID,
			RunKey: batchKey, JobID: job.ID, BatchKey: batchKey, TargetAssetID: assetID, Schema: "main", Table: "orders",
			CandidateHash: "cand", DefinitionHash: "def", InputHash: "in", ExpectedParentVersionID: expectedParent,
			ExpectedPrevWatermark: prevPos, ExpectedPrevBatchID: "", ExpectedPrevBatchKey: prevBatch, ExpectedParentAssetID: "",
			WatermarkStart: prevPos, WatermarkEnd: posEnd, Mode: "snapshot", PrimaryKey: "id", PrimaryKeys: []string{"id"},
			Entries: []model.DuckLakePublicationEntry{entry}, Status: "pending",
		}
	}
	pub1 := makePub("bk1", "pos1", "asset-1", "ver-1", 1, true, "", "", "")
	if _, err := st.CreatePublication(ctx, pub1); err != nil {
		t.Fatal(err)
	}
	if err := st.ConfirmCDCPublication(ctx, pub1, 11); err != nil {
		t.Fatal(err)
	}
	got, err := st.GetCDCJob(ctx, ws.ID, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.PublishedPosition != "pos1" || got.CurrentAssetID != "asset-1" || got.CurrentVersionID != "ver-1" || got.ConfirmedBatchKey != "bk1" || got.ConfirmedBatchID != batch.ID {
		t.Fatalf("unexpected job after confirm: %+v", got)
	}
	// Idempotent confirm with the same snapshot.
	if err := st.ConfirmCDCPublication(ctx, pub1, 11); err != nil {
		t.Fatalf("idempotent confirm: %v", err)
	}
	// Second publication with stale previous position must be rejected.
	batch2, _ := st.UpsertCDCBatch(ctx, model.CDCBatch{
		WorkspaceID: ws.ID, JobID: job.ID, BatchKey: "bk2", Mode: "incremental", PositionStart: "pos1", PositionEnd: "pos2",
		RowCount: 1, Status: "staged", AssetVersionID: "ver-2",
	})
	pub2 := makePub("bk2", "pos2", "asset-1", "ver-2", 2, false, "ver-1", "pos1", "bk1")
	pub2.ID = "pub-bk2"
	pub2.ExpectedPrevBatchID = batch.ID
	pub2.ExpectedParentAssetID = "asset-1"
	if _, err := st.CreatePublication(ctx, pub2); err != nil {
		t.Fatal(err)
	}
	pub2.ExpectedPrevWatermark = "stale"
	if err := st.ConfirmCDCPublication(ctx, pub2, 12); err == nil {
		t.Fatal("expected stale checkpoint conflict")
	}
	// Retry with correct expectation succeeds and advances the batch.
	pub2.ExpectedPrevWatermark = "pos1"
	if err := st.ConfirmCDCPublication(ctx, pub2, 12); err != nil {
		t.Fatal(err)
	}
	got, _ = st.GetCDCJob(ctx, ws.ID, job.ID)
	if got.PublishedPosition != "pos2" || got.CurrentVersionID != "ver-2" || got.ConfirmedBatchKey != "bk2" || got.ConfirmedBatchID != batch2.ID {
		t.Fatalf("unexpected job after second confirm: %+v", got)
	}
	// Reset clears positions and batches but refuses while running.
	if err := st.UpdateCDCJobStatus(ctx, ws.ID, job.ID, "running", ""); err != nil {
		t.Fatal(err)
	}
	if err := st.ResetCDCJobPositions(ctx, ws.ID, job.ID); err == nil {
		t.Fatal("expected reset to fail while running")
	}
	if err := st.UpdateCDCJobStatus(ctx, ws.ID, job.ID, "stopped", ""); err != nil {
		t.Fatal(err)
	}
	if err := st.ResetCDCJobPositions(ctx, ws.ID, job.ID); err != nil {
		t.Fatal(err)
	}
	got, _ = st.GetCDCJob(ctx, ws.ID, job.ID)
	if got.PublishedPosition != "" || got.ConfirmedBatchKey != "" {
		t.Fatalf("reset did not clear positions: %+v", got)
	}
	if _, err := st.GetCDCBatchByKey(ctx, job.ID, "bk2"); err == nil {
		t.Fatal("reset should delete batches")
	}
}

func TestCDCJobColumnMappingsRoundTrip(t *testing.T) {
	ctx := context.Background()
	st, err := Open(filepath.Join(t.TempDir(), "ads.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ws, err := st.CreateWorkspace(ctx, model.Workspace{Slug: "cdc-mapping", Name: "cdc", DuckLakeEnabled: true})
	if err != nil {
		t.Fatal(err)
	}
	now := model.NowISO()
	if _, err := st.DB().ExecContext(ctx, `INSERT INTO connections (id, workspace_id, name, kind, dialect, purpose, created_at, updated_at) VALUES ('c1', ?, 'mysql', 'mysql', 'mysql', 'sync', ?, ?)`, ws.ID, now, now); err != nil {
		t.Fatal(err)
	}
	mappings := []model.SyncColumnMapping{
		{SourceColumn: "id", SourceType: "BIGINT", TargetColumn: "order_id", TargetType: "BIGINT", Enabled: true, Transform: "passthrough"},
		{SourceColumn: "phone", SourceType: "VARCHAR", TargetColumn: "phone_mask", TargetType: "VARCHAR", Enabled: true, Transform: "mask_phone"},
	}
	job, err := st.CreateCDCJob(ctx, model.CDCJob{
		WorkspaceID: ws.ID, ConnectionID: "c1", Name: "orders_cdc", SourceSchema: "shop", SourceTable: "orders",
		TargetSchema: "main", TargetTable: "orders", PrimaryKeys: []string{"id"}, ColumnMappings: mappings,
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := st.GetCDCJob(ctx, ws.ID, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.ColumnMappings) != 2 || got.ColumnMappings[0].TargetColumn != "order_id" || got.ColumnMappings[1].Transform != "mask_phone" {
		t.Fatalf("mappings not persisted: %#v", got.ColumnMappings)
	}
}

