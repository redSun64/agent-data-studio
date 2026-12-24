package workflow

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/redSun64/agent-data-studio/internal/ducklake"
	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/store"
)

// Backfills can publish to their own catalog but never move live pointers
// or advance live watermarks. Retries and process restarts share this catalog.
func (m *Manager) backfill(ctx context.Context, run model.Run) (*Manager, error) {
	root := run
	for root.RetryOf != "" {
		parent, err := m.Store.GetRun(ctx, run.WorkspaceID, root.RetryOf)
		if err != nil {
			return nil, err
		}
		root = parent
	}
	dir := filepath.Join(m.DataDir, "backfills", root.ID)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	db := filepath.Join(dir, "catalog.db")
	if _, err := os.Stat(db); os.IsNotExist(err) {
		tmp, err := os.CreateTemp(dir, "snapshot-*")
		if err != nil {
			return nil, err
		}
		tmp.Close()
		defer os.Remove(tmp.Name())
		if _, err = m.Store.DB().ExecContext(ctx, "VACUUM INTO ?", tmp.Name()); err != nil {
			return nil, err
		}
		if err = os.Rename(tmp.Name(), db); err != nil {
			return nil, err
		}
	}
	st, err := store.Open(db)
	if err != nil {
		return nil, err
	}
	readRoot := dir
	if m.DuckLake != nil && m.DuckLake.DataDir != "" {
		readRoot = m.DuckLake.DataDir
	}
	isoLake := ducklake.NewIsolatedManager(st, dir, readRoot)
	isoEngine := engine.New(dir)
	isoEngine.PinResolver = isoLake
	return &Manager{Store: st, DataDir: dir, Engine: isoEngine, DuckLake: isoLake}, nil
}

func applyOutputs(snap runSnapshot, step model.RunStep) {
	var out struct {
		AssetID             string
		VersionID           string
		PublishedVersionIDs map[string]string
	}
	if json.Unmarshal(step.Output, &out) != nil {
		return
	}
	if out.AssetID != "" && out.VersionID != "" {
		snap.AssetVersions[out.AssetID] = out.VersionID
	}
	for key, id := range out.PublishedVersionIDs {
		if len(key) > 6 && key[:6] == "asset:" {
			snap.AssetVersions[key[6:]] = id
		}
	}
}

func (m *Manager) pinnedAsset(ctx context.Context, ws, ref string, snap runSnapshot) (model.Asset, error) {
	a, err := m.resolveAsset(ctx, ws, ref)
	if err != nil {
		return a, err
	}
	id := snap.AssetVersions[a.ID]
	if id == "" {
		return a, fmt.Errorf("资产 %s 不在运行快照中", a.Name)
	}
	v, err := m.Store.GetAssetVersion(ctx, id)
	if err != nil {
		return a, err
	}
	a.CurrentVersionID = id
	a.CurrentVersion = v.Version
	a.RowCount = v.RowCount
	return a, nil
}
