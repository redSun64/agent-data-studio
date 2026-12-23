package store

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/redSun64/agent-data-studio/internal/model"
)

func TestPhase2StoreRoundTrip(t *testing.T) {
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
	conn, err := st.CreateConnection(ctx, model.Connection{
		WorkspaceID: ws.ID, Name: "pg_direct", Kind: "postgres", Dialect: "postgres", Purpose: "direct",
		Host: "127.0.0.1", Port: 5432, Database: "erp", Schema: "public", Username: "ads", SecretRef: "env:PG_PASSWORD",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !conn.AllowDirectQuery || conn.AllowSync || conn.Role != "source" {
		t.Fatalf("unexpected connection mapping: %+v", conn)
	}
	gotConn, err := st.GetConnection(ctx, ws.ID, conn.ID)
	if err != nil || gotConn.Name != "pg_direct" || gotConn.SecretRef != "env:PG_PASSWORD" {
		t.Fatalf("get connection: %+v %v", gotConn, err)
	}
	conn.Database = "erp2"
	updated, err := st.UpdateConnection(ctx, conn)
	if err != nil || updated.Database != "erp2" || updated.Revision != 2 {
		t.Fatalf("update connection: %+v %v", updated, err)
	}
	job, err := st.CreateSyncJob(ctx, model.SyncJob{
		WorkspaceID: ws.ID, ConnectionID: conn.ID, Name: "orders_sync", SourceSchema: "public",
		SourceTable: "orders", TargetTable: "raw_orders", PrimaryKey: "order_id", CursorField: "updated_at",
		Mode: "incremental", StorageMode: "local",
	})
	if err != nil {
		t.Fatal(err)
	}
	batch, err := st.UpsertSyncBatch(ctx, model.SyncBatch{
		WorkspaceID: ws.ID, JobID: job.ID, RunKey: "rk-1", Status: "staged",
		Files: []model.SyncFile{{Path: "/tmp/a.parquet", SizeBytes: 10}}, RowCount: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if batch.ID == "" {
		t.Fatal("batch ID empty")
	}
	reloaded, err := st.GetSyncBatchByRunKey(ctx, job.ID, "rk-1")
	if err != nil || len(reloaded.Files) != 1 || reloaded.RowCount != 3 {
		t.Fatalf("reload batch: %+v %v", reloaded, err)
	}

	// A failed checkpoint write must also undo the confirmed flag.
	if _, err = st.DB().ExecContext(ctx, `CREATE TRIGGER fail_checkpoint BEFORE UPDATE OF confirmed_watermark ON sync_jobs BEGIN SELECT RAISE(ABORT, 'fault'); END`); err != nil {
		t.Fatal(err)
	}
	batch.AssetVersionID = "version-test"
	if err = st.ConfirmSyncBatch(ctx, batch, "2026-12-22", "asset-test"); err == nil {
		t.Fatal("expected checkpoint failure")
	}
	if got, err := st.GetSyncBatchByRunKey(ctx, job.ID, batch.RunKey); err != nil || got.Status != "staged" || got.AssetVersionID != "" {
		t.Fatalf("partial confirmation: %+v %v", got, err)
	}
	if _, err = st.DB().ExecContext(ctx, "DROP TRIGGER fail_checkpoint"); err != nil {
		t.Fatal(err)
	}
	if err = st.ConfirmSyncBatch(ctx, batch, "2026-12-22", "asset-test"); err != nil {
		t.Fatal(err)
	}
	if got, err := st.GetSyncJob(ctx, ws.ID, job.ID); err != nil || got.ConfirmedWatermark != "2026-12-22" {
		t.Fatalf("checkpoint: %+v %v", got, err)
	}

	asset, err := st.CreateAssetWithVersion(ctx, model.Asset{
		WorkspaceID: ws.ID, Name: "raw_orders", Schema: "main", Origin: "pipeline", SourceJobID: job.ID,
	}, model.AssetVersion{
		WorkspaceID: ws.ID, StoragePath: "/data/v1/data.parquet", Files: []string{"/data/v1/data.parquet"},
		Manifest: []byte(`{"files":[{"path":"data.parquet"}]}`), StorageKind: "local",
		RowCount: 3, SizeBytes: 100, Columns: []model.Column{{Name: "order_id", Type: "BIGINT", PrimaryKey: true}},
		SampleRows: []model.Row{{"order_id": int64(1)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	ver, err := st.GetAssetVersion(ctx, asset.CurrentVersionID)
	if err != nil || len(ver.Files) != 1 || ver.StorageKind != "local" || len(ver.Manifest) == 0 {
		t.Fatalf("version metadata: %+v %v", ver, err)
	}
	pins, _, err := st.CurrentAssetPins(ctx, ws.ID)
	if err != nil || len(pins) != 1 || len(pins[0].Files) != 1 {
		t.Fatalf("pins: %+v %v", pins, err)
	}

	m, err := st.CreateModel(ctx, model.SqlModel{
		WorkspaceID: ws.ID, Name: "stg_orders", Materialization: "incremental", SQL: "select * from x",
		Tests: []model.ModelTest{{Type: "unique", Column: "order_id"}}, DestinationID: "local-duckdb", Dialect: "duckdb",
	})
	if err != nil {
		t.Fatal(err)
	}
	gotM, err := st.GetModelByName(ctx, ws.ID, "STG_ORDERS")
	if err != nil || len(gotM.Tests) != 1 {
		t.Fatalf("model roundtrip: %+v %v", gotM, err)
	}
	build, err := st.CreateModelBuild(ctx, model.ModelBuild{
		WorkspaceID: ws.ID, ModelID: m.ID, RunKey: "b1", Status: "running",
	})
	if err != nil {
		t.Fatal(err)
	}
	build.Status = "published"
	build.PublishedVersionIDs = map[string]string{"m": "v1"}
	if err := st.UpdateModelBuild(ctx, build); err != nil {
		t.Fatal(err)
	}
	rebuilt, err := st.GetModelBuild(ctx, ws.ID, build.ID)
	if err != nil || rebuilt.Status != "published" || rebuilt.PublishedVersionIDs["m"] != "v1" {
		t.Fatalf("build reload: %+v %v", rebuilt, err)
	}
	_ = st.UpdateModelRuntime(ctx, ws.ID, m.ID, "published", build.ID, model.NowISO(), 120, 4, "", asset.ID)
	gotM, _ = st.GetModel(ctx, ws.ID, m.ID)
	if gotM.Status != "published" || gotM.RowCount != 4 || gotM.PublishedAssetID != asset.ID {
		t.Fatalf("model runtime: %+v", gotM)
	}
}
