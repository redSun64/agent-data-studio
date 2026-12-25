package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/redSun64/agent-data-studio/internal/model"
)

func TestConfirmSyncPublicationAtomicConditions(t *testing.T) {
	ctx := context.Background()
	st, err := Open(filepath.Join(t.TempDir(), "ads.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ws, err := st.CreateWorkspace(ctx, model.Workspace{Slug: "dl-test", Name: "dl", DuckLakeEnabled: true})
	if err != nil {
		t.Fatal(err)
	}
	if !ws.DuckLakeEnabled || ws.DuckLakeCatalogID == "" {
		t.Fatalf("workspace ducklake fields not persisted: %+v", ws)
	}
	now := model.NowISO()
	if _, err := st.DB().ExecContext(ctx, `INSERT INTO connections (id, workspace_id, name, kind, dialect, purpose, created_at, updated_at) VALUES ('c1', ?, 'pg', 'postgres', 'postgres', 'sync', ?, ?)`, ws.ID, now, now); err != nil {
		t.Fatal(err)
	}
	if _, err := st.DB().ExecContext(ctx, `INSERT INTO sync_jobs (id, workspace_id, connection_id, name, source_table, target_table, primary_key, created_at, updated_at) VALUES ('j1', ?, 'c1', 'job', 'orders', 'raw_orders', 'order_id', ?, ?)`, ws.ID, now, now); err != nil {
		t.Fatal(err)
	}

	makePub := func(pubID, batchKey, versionID, assetID string, versionNo int, isNew bool, expectedParent, wmStart, wmEnd, prevWM, prevBatchID, prevBatchKey, prevAsset string) model.DuckLakePublication {
		entry := model.DuckLakePublicationEntry{
			EntryKey: batchKey, Kind: "sync", Schema: "main", Table: "raw_orders",
			AssetID: assetID, AssetVersionID: versionID, AssetVersionNumber: versionNo,
			AssetName: "raw_orders", Origin: "pipeline", Description: "raw", Folder: "ODS",
			IsNewAsset: isNew, ExpectedParentVersion: expectedParent, CandidateHash: "cand-" + pubID,
			DefinitionHash: "def", InputHash: "in", PayloadHash: "payload-" + pubID,
			Columns:    []model.Column{{Name: "order_id", Type: "BIGINT"}},
			SampleRows: []model.Row{{"order_id": int64(1)}}, RowCount: 3, SizeBytes: 128,
			JobID: "j1", RunKey: pubID, BatchKey: batchKey, WatermarkStart: wmStart, WatermarkEnd: wmEnd,
			RawRowCount: 3, PublishedAt: now,
		}
		return model.DuckLakePublication{
			ID: pubID, WorkspaceID: ws.ID, CatalogID: ws.DuckLakeCatalogID, Kind: "sync", OwnerID: "j1",
			RunKey: pubID, JobID: "j1", BatchKey: batchKey, TargetAssetID: assetID, Schema: "main",
			Table: "raw_orders", CandidateHash: "cand-" + pubID, InputHash: "in", DefinitionHash: "def",
			ExpectedParentVersionID: expectedParent, ExpectedPrevWatermark: prevWM, ExpectedPrevBatchID: prevBatchID,
			ExpectedPrevBatchKey: prevBatchKey, ExpectedParentAssetID: prevAsset,
			WatermarkStart: wmStart, WatermarkEnd: wmEnd, RawRowCount: 3, Mode: "full", PrimaryKey: "order_id",
			Entries: []model.DuckLakePublicationEntry{entry}, Status: "pending",
		}
	}

	b1 := model.SyncBatch{WorkspaceID: ws.ID, JobID: "j1", RunKey: "b1", Status: "publishing", BatchKey: "bk1", WatermarkEnd: "2026-01-01", Files: []model.SyncFile{}}
	if b1, err = st.UpsertSyncBatch(ctx, b1); err != nil {
		t.Fatal(err)
	}
	bcheck, berr := st.GetSyncBatchByRunKey(ctx, "j1", "b1")
	if berr != nil || bcheck.BatchKey != "bk1" || bcheck.Status != "publishing" {
		t.Fatalf("batch precondition: %+v err=%v", bcheck, berr)
	}
	p1 := makePub("pub1", "bk1", "ver1", "asset1", 1, true, "", "", "2026-01-01", "", "", "", "")
	p1.RunKey = "b1"
	p1.Entries[0].RunKey = "b1"
	if _, err := st.CreatePublication(ctx, p1); err != nil {
		t.Fatal(err)
	}
	if err := st.ConfirmSyncPublication(ctx, p1, 11); err != nil {
		t.Fatalf("confirm1: %v", err)
	}
	// Idempotent re-confirm of the same confirmed publication/snapshot.
	if err := st.ConfirmSyncPublication(ctx, p1, 11); err != nil {
		t.Fatal(err)
	}
	job, _ := st.GetSyncJob(ctx, ws.ID, "j1")
	if job.ConfirmedWatermark != "2026-01-01" || job.ConfirmedBatchKey != "bk1" || job.CurrentAssetID != "asset1" || job.ConfirmedBatchID != b1.ID {
		t.Fatalf("unexpected job checkpoint: %+v", job)
	}
	a1, _ := st.GetAsset(ctx, ws.ID, "asset1")
	v1, err := st.GetAssetVersion(ctx, "ver1")
	if err != nil || a1.CurrentVersionID != "ver1" || v1.DuckLake == nil || v1.DuckLake.SnapshotID != 11 {
		t.Fatalf("unexpected asset/version: %+v %+v err=%v", a1, v1, err)
	}
	pins, _, err := st.CurrentAssetPins(ctx, ws.ID)
	if err != nil || len(pins) != 1 || pins[0].DuckLake == nil || pins[0].DuckLake.SnapshotID != 11 {
		t.Fatalf("pin missing ducklake ref: %+v err=%v", pins, err)
	}

	// The MCP release transaction uses this loader to capture immutable pins.
	tx, err := st.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	releaseVersion, err := st.getVersionByIDTx(ctx, tx, "ver1")
	tx.Rollback()
	if err != nil || releaseVersion.DuckLake == nil || releaseVersion.DuckLake.SnapshotID != 11 {
		t.Fatalf("release transaction lost DuckLake reference: %+v, %v", releaseVersion.DuckLake, err)
	}

	// Next batch: same watermark but different batch identity must be accepted
	// only when the previous batch identity matches.
	b2 := model.SyncBatch{WorkspaceID: ws.ID, JobID: "j1", RunKey: "b2", Status: "publishing", BatchKey: "bk2", WatermarkEnd: "2026-01-01", Files: []model.SyncFile{}}
	if _, err = st.UpsertSyncBatch(ctx, b2); err != nil {
		t.Fatal(err)
	}
	p2 := makePub("pub2", "bk2", "ver2", "asset1", 2, false, "ver1", "2026-01-01", "2026-01-01", job.ConfirmedWatermark, job.ConfirmedBatchID, job.ConfirmedBatchKey, job.CurrentAssetID)
	p2.RunKey = "b2"
	p2.Entries[0].RunKey = "b2"
	if _, err := st.CreatePublication(ctx, p2); err != nil {
		t.Fatal(err)
	}
	if err := st.ConfirmSyncPublication(ctx, p2, 12); err != nil {
		t.Fatal(err)
	}
	v2, _ := st.GetAssetVersion(ctx, "ver2")
	if v2.DuckLake == nil || v2.DuckLake.SnapshotID != 12 || v2.Version != 2 {
		t.Fatalf("unexpected v2: %+v", v2)
	}

	// Stale expected previous batch must fail without switching pointer.
	b3 := model.SyncBatch{WorkspaceID: ws.ID, JobID: "j1", RunKey: "b3", Status: "publishing", BatchKey: "bk3", WatermarkEnd: "2026-01-02", Files: []model.SyncFile{}}
	if _, err = st.UpsertSyncBatch(ctx, b3); err != nil {
		t.Fatal(err)
	}
	p3 := makePub("pub3", "bk3", "ver3", "asset1", 3, false, "ver2", "2026-01-01", "2026-01-02", "2026-01-01", "stale-batch", "bk1", "asset1")
	p3.RunKey = "b3"
	p3.Entries[0].RunKey = "b3"
	if _, err := st.CreatePublication(ctx, p3); err != nil {
		t.Fatal(err)
	}
	if err := st.ConfirmSyncPublication(ctx, p3, 13); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected conflict, got %v", err)
	}
	aAfter, _ := st.GetAsset(ctx, ws.ID, "asset1")
	if aAfter.CurrentVersionID != "ver2" {
		t.Fatalf("pointer changed on failed confirm: %s", aAfter.CurrentVersionID)
	}
	if _, err := st.GetAssetVersion(ctx, "ver3"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("failed confirm left version behind: %v", err)
	}
	b3After, _ := st.GetSyncBatchByRunKey(ctx, "j1", "b3")
	if b3After.Status == "confirmed" {
		t.Fatalf("failed confirm marked batch confirmed")
	}
}

func TestConfirmModelPublicationAtomic(t *testing.T) {
	ctx := context.Background()
	st, err := Open(filepath.Join(t.TempDir(), "ads.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ws, err := st.CreateWorkspace(ctx, model.Workspace{Slug: "dl-model", Name: "dlm", DuckLakeEnabled: true})
	if err != nil {
		t.Fatal(err)
	}
	m, err := st.CreateModel(ctx, model.SqlModel{WorkspaceID: ws.ID, Name: "mart", SQL: "select 1"})
	if err != nil {
		t.Fatal(err)
	}
	build, err := st.CreateModelBuild(ctx, model.ModelBuild{WorkspaceID: ws.ID, ModelID: m.ID, RunKey: "b1", Status: "built", StartedAt: model.NowISO()})
	if err != nil {
		t.Fatal(err)
	}
	now := model.NowISO()
	entry := model.DuckLakePublicationEntry{
		EntryKey: "pubm:mart", Kind: "model", Schema: "main", Table: "mart",
		AssetID: "am", AssetVersionID: "vm1", AssetVersionNumber: 1, AssetName: "mart",
		ModelID: m.ID, ModelName: "mart", Origin: "sql_model", Description: "desc", Folder: "f",
		IsNewAsset: true, CandidateHash: "ch", DefinitionHash: "dh", InputHash: "ih", PayloadHash: "ph",
		Columns: []model.Column{{Name: "x", Type: "BIGINT"}}, SampleRows: []model.Row{{"x": int64(1)}},
		RowCount: 1, SizeBytes: 42, PublishedAt: now,
	}
	pub := model.DuckLakePublication{
		ID: "pubm", WorkspaceID: ws.ID, CatalogID: ws.DuckLakeCatalogID, Kind: "model", OwnerID: m.ID,
		RunKey: "b1", BuildID: build.ID, ModelID: m.ID, TargetAssetID: "am", Schema: "main", Table: "mart",
		CandidateHash: "ch", DefinitionHash: "dh", InputHash: "ih", BuildDurationMs: 55,
		Entries:             []model.DuckLakePublicationEntry{entry},
		PublishedVersionIDs: map[string]string{m.ID: "vm1", "asset:am": "vm1"}, Status: "pending",
	}
	if _, err := st.CreatePublication(ctx, pub); err != nil {
		t.Fatal(err)
	}
	if err := st.ConfirmModelPublication(ctx, pub, 21); err != nil {
		t.Fatal(err)
	}
	if err := st.ConfirmModelPublication(ctx, pub, 21); err != nil {
		t.Fatal(err)
	}
	gotModel, _ := st.GetModel(ctx, ws.ID, m.ID)
	if gotModel.Status != "published" || gotModel.PublishedAssetID != "am" || gotModel.RowCount != 1 {
		t.Fatalf("unexpected model after confirm: %+v", gotModel)
	}
	gotBuild, _ := st.GetModelBuild(ctx, ws.ID, build.ID)
	if gotBuild.Status != "published" || gotBuild.PublicationID != "pubm" || gotBuild.PublishedVersionIDs[m.ID] != "vm1" {
		t.Fatalf("unexpected build after confirm: %+v", gotBuild)
	}
	ver, err := st.GetAssetVersion(ctx, "vm1")
	if err != nil || ver.DuckLake == nil || ver.DuckLake.SnapshotID != 21 || ver.DuckLake.Table != "mart" {
		t.Fatalf("unexpected model version: %+v err=%v", ver, err)
	}
}

func TestD1HistoricalDoesNotDemoteCurrent(t *testing.T) {
	ctx := context.Background()
	st, err := Open(filepath.Join(t.TempDir(), "ads.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ws, err := st.CreateWorkspace(ctx, model.Workspace{Slug: "d1-hist", Name: "d1", DuckLakeEnabled: true})
	if err != nil {
		t.Fatal(err)
	}
	m, err := st.CreateModel(ctx, model.SqlModel{WorkspaceID: ws.ID, Name: "report", SQL: "select 1"})
	if err != nil {
		t.Fatal(err)
	}
	// First publish newer period p2 (2026-12-25-04:00) with 4 rows.
	b2, err := st.CreateModelBuild(ctx, model.ModelBuild{WorkspaceID: ws.ID, ModelID: m.ID, RunKey: "b2", Status: "built", StartedAt: model.NowISO()})
	if err != nil {
		t.Fatal(err)
	}
	now := model.NowISO()
	p2 := model.DuckLakePublication{
		ID: "pub2", WorkspaceID: ws.ID, CatalogID: ws.DuckLakeCatalogID, Kind: "model", OwnerID: m.ID,
		RunKey: "b2", BuildID: b2.ID, ModelID: m.ID, TargetAssetID: "a-rep", Schema: "main", Table: "report",
		LogicalPeriod: "2026-12-25-04:00",
		CandidateHash: "ch2", DefinitionHash: "dh", InputHash: "ih2", BuildDurationMs: 10,
		Entries: []model.DuckLakePublicationEntry{{
			EntryKey: "pub2:report", Kind: "model", Schema: "main", Table: "report",
			AssetID: "a-rep", AssetVersionID: "v-p2", AssetVersionNumber: 1, AssetName: "report",
			ModelID: m.ID, ModelName: "report", Origin: "sql_model", IsNewAsset: true,
			CandidateHash: "ch2", DefinitionHash: "dh", InputHash: "ih2", PayloadHash: "ph2",
			Columns: []model.Column{{Name: "cnt", Type: "BIGINT"}}, SampleRows: []model.Row{{"cnt": int64(4)}},
			RowCount: 4, SizeBytes: 40, PublishedAt: now,
		}},
		PublishedVersionIDs: map[string]string{m.ID: "v-p2", "asset:a-rep": "v-p2"}, Status: "pending",
	}
	if _, err := st.CreatePublication(ctx, p2); err != nil {
		t.Fatal(err)
	}
	reloaded2, err := st.GetPublication(ctx, "pub2")
	if err != nil || reloaded2.LogicalPeriod != "2026-12-25-04:00" {
		t.Fatalf("logical_period not persisted: %+v err=%v", reloaded2, err)
	}
	if err := st.ConfirmModelPublication(ctx, reloaded2, 102); err != nil {
		t.Fatal(err)
	}

	// Then publish older period p1 (2026-12-25-03:00) with 2 rows.
	b1, err := st.CreateModelBuild(ctx, model.ModelBuild{WorkspaceID: ws.ID, ModelID: m.ID, RunKey: "b1", Status: "built", StartedAt: model.NowISO()})
	if err != nil {
		t.Fatal(err)
	}
	p1 := model.DuckLakePublication{
		ID: "pub1", WorkspaceID: ws.ID, CatalogID: ws.DuckLakeCatalogID, Kind: "model", OwnerID: m.ID,
		RunKey: "b1", BuildID: b1.ID, ModelID: m.ID, TargetAssetID: "a-rep", Schema: "main", Table: "report",
		LogicalPeriod: "2026-12-25-03:00",
		CandidateHash: "ch1", DefinitionHash: "dh", InputHash: "ih1", BuildDurationMs: 12,
		Entries: []model.DuckLakePublicationEntry{{
			EntryKey: "pub1:report", Kind: "model", Schema: "main", Table: "report",
			AssetID: "a-rep", AssetVersionID: "v-p1", AssetVersionNumber: 2, AssetName: "report",
			ModelID: m.ID, ModelName: "report", Origin: "sql_model", IsNewAsset: false, ExpectedParentVersion: "v-p2",
			CandidateHash: "ch1", DefinitionHash: "dh", InputHash: "ih1", PayloadHash: "ph1",
			Columns: []model.Column{{Name: "cnt", Type: "BIGINT"}}, SampleRows: []model.Row{{"cnt": int64(2)}},
			RowCount: 2, SizeBytes: 20, PublishedAt: now,
		}},
		PublishedVersionIDs: map[string]string{m.ID: "v-p1", "asset:a-rep": "v-p1"}, Status: "pending",
	}
	if _, err := st.CreatePublication(ctx, p1); err != nil {
		t.Fatal(err)
	}
	reloaded1, err := st.GetPublication(ctx, "pub1")
	if err != nil || reloaded1.LogicalPeriod != "2026-12-25-03:00" {
		t.Fatalf("logical_period not persisted for p1: %+v err=%v", reloaded1, err)
	}
	if err := st.ConfirmModelPublication(ctx, reloaded1, 101); err != nil {
		t.Fatal(err)
	}

	// Assert: current asset pointer, logical period, and model row_count MUST remain at p2!
	asset, err := st.GetAsset(ctx, ws.ID, "a-rep")
	if err != nil {
		t.Fatal(err)
	}
	curPeriod := st.GetAssetCurrentLogicalPeriod(ctx, ws.ID, "a-rep")
	if asset.CurrentVersionID != "v-p2" || curPeriod != "2026-12-25-04:00" {
		t.Fatalf("historical run demoted formal asset pointer: %+v period=%q", asset, curPeriod)
	}
	gotModel, err := st.GetModel(ctx, ws.ID, m.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotModel.RowCount != 4 || gotModel.LastBuildID != b2.ID {
		t.Fatalf("historical run demoted model stats: %+v", gotModel)
	}
	// Historical immutable version MUST still exist and be readable.
	vp1, err := st.GetAssetVersion(ctx, "v-p1")
	if err != nil || vp1.DuckLake == nil || vp1.DuckLake.SnapshotID != 101 || vp1.RowCount != 2 {
		t.Fatalf("historical version missing or invalid: %+v err=%v", vp1, err)
	}

	// Regression check (Scenario 07): A subsequent formal run computed from existing.CurrentVersion+1 (==2)
	// MUST NOT collide with historical version 2; it must allocate version 3 and advance current_version_id.
	b3, err := st.CreateModelBuild(ctx, model.ModelBuild{WorkspaceID: ws.ID, ModelID: m.ID, RunKey: "b3", Status: "built", StartedAt: model.NowISO()})
	if err != nil {
		t.Fatal(err)
	}
	p3 := model.DuckLakePublication{
		ID: "pub3", WorkspaceID: ws.ID, CatalogID: ws.DuckLakeCatalogID, Kind: "model", OwnerID: m.ID,
		RunKey: "b3", BuildID: b3.ID, ModelID: m.ID, TargetAssetID: "a-rep", Schema: "main", Table: "report",
		LogicalPeriod: "2026-12-25-05:00",
		CandidateHash: "ch3", DefinitionHash: "dh", InputHash: "ih3", BuildDurationMs: 9,
		Entries: []model.DuckLakePublicationEntry{{
			EntryKey: "pub3:report", Kind: "model", Schema: "main", Table: "report",
			AssetID: "a-rep", AssetVersionID: "v-p3", AssetVersionNumber: 2, // intentionally collides with v-p1!
			AssetName: "report", ModelID: m.ID, ModelName: "report", Origin: "sql_model",
			IsNewAsset: false, ExpectedParentVersion: "v-p2",
			CandidateHash: "ch3", DefinitionHash: "dh", InputHash: "ih3", PayloadHash: "ph3",
			Columns: []model.Column{{Name: "cnt", Type: "BIGINT"}}, SampleRows: []model.Row{{"cnt": int64(5)}},
			RowCount: 5, SizeBytes: 50, PublishedAt: now,
		}},
		PublishedVersionIDs: map[string]string{m.ID: "v-p3", "asset:a-rep": "v-p3"}, Status: "pending",
	}
	if _, err := st.CreatePublication(ctx, p3); err != nil {
		t.Fatal(err)
	}
	if err := st.ConfirmModelPublication(ctx, p3, 103); err != nil {
		t.Fatalf("subsequent formal run collided with historical version: %v", err)
	}
	assetAfter, _ := st.GetAsset(ctx, ws.ID, "a-rep")
	vp3, err := st.GetAssetVersion(ctx, "v-p3")
	if err != nil || vp3.Version != 3 || assetAfter.CurrentVersionID != "v-p3" || st.GetAssetCurrentLogicalPeriod(ctx, ws.ID, "a-rep") != "2026-12-25-05:00" {
		t.Fatalf("unexpected state after p3: asset=%+v vp3=%+v err=%v", assetAfter, vp3, err)
	}
}
