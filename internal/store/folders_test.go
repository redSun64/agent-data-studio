package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/redSun64/agent-data-studio/internal/model"
)

func TestAssetFolderRenameAndDelete(t *testing.T) {
	ctx := context.Background()
	st, err := Open(filepath.Join(t.TempDir(), "ads.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ws, err := st.CreateWorkspace(ctx, model.Workspace{Slug: "folders", Name: "folders", AssetFolders: []string{"报表", "临时"}})
	if err != nil {
		t.Fatal(err)
	}
	now := model.NowISO()
	if _, err := st.DB().ExecContext(ctx, `INSERT INTO assets (id, workspace_id, name, folder, created_at, updated_at) VALUES ('a1', ?, 'orders_report', '报表', ?, ?)`, ws.ID, now, now); err != nil {
		t.Fatal(err)
	}
	if _, err := st.DB().ExecContext(ctx, `INSERT INTO models (id, workspace_id, name, folder, sql, created_at, updated_at) VALUES ('m1', ?, 'dm_orders', '报表', 'select 1', ?, ?)`, ws.ID, now, now); err != nil {
		t.Fatal(err)
	}

	updated, err := st.RenameAssetFolder(ctx, ws.ID, "报表", "经营分析")
	if err != nil {
		t.Fatal(err)
	}
	if len(updated.AssetFolders) != 2 || updated.AssetFolders[0] != "经营分析" || updated.AssetFolders[1] != "临时" {
		t.Fatalf("unexpected folders after rename: %#v", updated.AssetFolders)
	}
	asset, err := st.GetAsset(ctx, ws.ID, "a1")
	if err != nil || asset.Folder != "经营分析" {
		t.Fatalf("asset folder not renamed: %+v err=%v", asset, err)
	}
	mdl, err := st.GetModel(ctx, ws.ID, "m1")
	if err != nil || mdl.Folder != "经营分析" || mdl.Revision != 1 || mdl.Status != "draft" {
		t.Fatalf("model folder/revision unexpected: %+v err=%v", mdl, err)
	}
	if _, err := st.RenameAssetFolder(ctx, ws.ID, "经营分析", "临时"); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected conflict for existing target folder, got %v", err)
	}

	updated, err = st.DeleteAssetFolder(ctx, ws.ID, "经营分析")
	if err != nil {
		t.Fatal(err)
	}
	if len(updated.AssetFolders) != 1 || updated.AssetFolders[0] != "临时" {
		t.Fatalf("unexpected folders after delete: %#v", updated.AssetFolders)
	}
	asset, _ = st.GetAsset(ctx, ws.ID, "a1")
	mdl, _ = st.GetModel(ctx, ws.ID, "m1")
	if asset.Folder != "" || mdl.Folder != "" {
		t.Fatalf("folder content should move to ungrouped: asset=%q model=%q", asset.Folder, mdl.Folder)
	}
}
