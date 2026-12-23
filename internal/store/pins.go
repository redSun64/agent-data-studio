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
	rows, err := s.db.QueryContext(ctx, `SELECT a.id, a.name, a.schema_name, v.id, v.version, v.storage_path, v.columns_json, v.files_json
		FROM assets a JOIN asset_versions v ON v.id = a.current_version_id WHERE a.workspace_id = ?`, wsID)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	pins := []model.AssetPin{}
	for rows.Next() {
		var p model.AssetPin
		var cols, files string
		if err := rows.Scan(&p.AssetID, &p.Name, &p.Schema, &p.VersionID, &p.Version, &p.Path, &cols, &files); err != nil {
			return nil, nil, err
		}
		_ = json.Unmarshal([]byte(cols), &p.Columns)
		_ = json.Unmarshal([]byte(files), &p.Files)
		pins = append(pins, p)
	}
	return pins, assets, rows.Err()
}
