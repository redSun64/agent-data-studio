package store

import (
	"context"
	"encoding/json"

	"github.com/redSun64/agent-data-studio/internal/model"
)

// CurrentAssetPins returns the immutable version pointers for all current
// assets in a workspace, together with their metadata.
func (s *Store) CurrentAssetPins(ctx context.Context, wsID string) ([]model.AssetPin, []model.Asset, error) {
	assets, err := s.ListAssets(ctx, wsID)
	if err != nil {
		return nil, nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT a.id, a.name, a.schema_name, v.id, v.version, v.storage_path, v.columns_json, v.files_json, v.lake_ref_json
		FROM assets a JOIN asset_versions v ON v.id = a.current_version_id WHERE a.workspace_id = ?`, wsID)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	pins := []model.AssetPin{}
	for rows.Next() {
		var p model.AssetPin
		var cols, files, lakeRef string
		if err := rows.Scan(&p.AssetID, &p.Name, &p.Schema, &p.VersionID, &p.Version, &p.Path, &cols, &files, &lakeRef); err != nil {
			return nil, nil, err
		}
		_ = json.Unmarshal([]byte(cols), &p.Columns)
		_ = json.Unmarshal([]byte(files), &p.Files)
		p.DuckLake = decodeLakeRef(lakeRef, wsID)
		pins = append(pins, p)
	}
	return pins, assets, rows.Err()
}

// PinnedInputs selects only the versions captured at submission or produced
// by earlier steps of this run. A missing file/version fails closed.
func (s *Store) PinnedInputs(ctx context.Context, ws string, versions map[string]string) ([]model.AssetPin, error) {
	pins, _, err := s.CurrentAssetPins(ctx, ws)
	if err != nil || versions == nil {
		return pins, err
	}
	out := []model.AssetPin{}
	for _, pin := range pins {
		id, ok := versions[pin.AssetID]
		if !ok {
			continue
		}
		if id != pin.VersionID {
			v, err := s.GetAssetVersion(ctx, id)
			if err != nil {
				return nil, err
			}
			if v.AssetID != pin.AssetID {
				return nil, ErrConflict
			}
			pin.VersionID = id
			pin.Version = v.Version
			pin.Columns = v.Columns
			pin.Path = v.StoragePath
			pin.Files = v.Files
			pin.DuckLake = v.DuckLake
		}
		out = append(out, pin)
	}
	if len(out) != len(versions) {
		return nil, ErrNotFound
	}
	return out, nil
}
