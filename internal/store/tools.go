package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/model"
)

const toolCols = `id, workspace_id, name, description, source_mode, connection_id, dialect, kind, content, params_json, has_app, app_uri, output_config_json, ui_config_json, read_only_guard, status, revision, calls_today, avg_latency_ms, created_by, created_at, updated_at`

func scanTool(row interface{ Scan(...any) error }) (model.Tool, error) {
	var t model.Tool
	var params, outCfg, uiCfg string
	var hasApp, guard int
	err := row.Scan(&t.ID, &t.WorkspaceID, &t.Name, &t.Description, &t.SourceMode, &t.ConnectionID, &t.Dialect, &t.Kind, &t.Content, &params, &hasApp, &t.AppURI, &outCfg, &uiCfg, &guard, &t.Status, &t.Revision, &t.CallsToday, &t.AvgLatencyMs, &t.CreatedBy, &t.CreatedAt, &t.UpdatedAt)
	if err != nil {
		return t, err
	}
	_ = json.Unmarshal([]byte(params), &t.Params)
	if t.Params == nil {
		t.Params = []model.ToolParam{}
	}
	if outCfg != "" {
		t.OutputConfig = json.RawMessage(outCfg)
	}
	if uiCfg != "" {
		t.UIConfig = json.RawMessage(uiCfg)
	}
	t.HasApp, t.ReadOnlyGuard = hasApp != 0, guard != 0
	return t, nil
}

func (s *Store) ListTools(ctx context.Context, wsID string) ([]model.Tool, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+toolCols+` FROM tools WHERE workspace_id = ? ORDER BY created_at DESC`, wsID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.Tool{}
	for rows.Next() {
		t, err := scanTool(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (s *Store) GetTool(ctx context.Context, wsID, toolID string) (model.Tool, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+toolCols+` FROM tools WHERE workspace_id = ? AND id = ?`, wsID, toolID)
	t, err := scanTool(row)
	if errors.Is(err, sql.ErrNoRows) {
		return t, ErrNotFound
	}
	return t, err
}

func paramsJSON(t model.Tool) string {
	if t.Params == nil {
		t.Params = []model.ToolParam{}
	}
	b, _ := json.Marshal(t.Params)
	return string(b)
}

func (s *Store) CreateTool(ctx context.Context, t model.Tool) (model.Tool, error) {
	now := model.NowISO()
	if t.ID == "" {
		t.ID = NewID("tool")
	}
	if t.Revision <= 0 {
		t.Revision = 1
	}
	if t.Status == "" {
		t.Status = "draft"
	}
	if t.Kind == "" {
		t.Kind = "sql"
	}
	if t.SourceMode == "" {
		t.SourceMode = "warehouse"
	}
	if t.ConnectionID == "" {
		t.ConnectionID = model.LocalConnectionID
	}
	if t.Dialect == "" {
		t.Dialect = "duckdb"
	}
	if t.CreatedBy == "" {
		t.CreatedBy = "human"
	}
	hasApp := 0
	if t.HasApp {
		hasApp = 1
	}
	guard := 0
	if t.ReadOnlyGuard {
		guard = 1
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO tools (id, workspace_id, name, description, source_mode, connection_id, dialect, kind, content, params_json, has_app, app_uri, output_config_json, ui_config_json, read_only_guard, status, revision, calls_today, avg_latency_ms, created_by, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, ?, ?)`,
		t.ID, t.WorkspaceID, t.Name, t.Description, t.SourceMode, t.ConnectionID, t.Dialect, t.Kind, t.Content, paramsJSON(t), hasApp, t.AppURI, string(t.OutputConfig), string(t.UIConfig), guard, t.Status, t.Revision, t.CreatedBy, now, now)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.Tool{}, ErrConflict
		}
		return model.Tool{}, err
	}
	t.CreatedAt, t.UpdatedAt = now, now
	t.CallsToday, t.AvgLatencyMs = 0, 0
	t.ReadOnlyGuard = guard != 0
	return t, nil
}

func (s *Store) UpdateTool(ctx context.Context, t model.Tool) (model.Tool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, err := s.GetTool(ctx, t.WorkspaceID, t.ID)
	if err != nil {
		return t, err
	}
	// Clients send the next local revision; reject stale writes instead of
	// silently overwriting a newer edit.
	if t.Revision > 0 && existing.Revision != t.Revision-1 {
		return t, ErrConflict
	}
	if t.Revision <= 0 {
		t.Revision = existing.Revision + 1
	}
	if t.Status == "" || t.Status == "published" {
		if existing.Status == "published" || existing.Status == "modified" {
			t.Status = "modified"
		} else {
			t.Status = "draft"
		}
	} else if t.Status == "draft" && existing.Status == "published" {
		t.Status = "modified"
	}
	hasApp := 0
	if t.HasApp {
		hasApp = 1
	}
	guard := 0
	if t.ReadOnlyGuard {
		guard = 1
	}
	now := model.NowISO()
	_, err = s.db.ExecContext(ctx, `UPDATE tools SET name=?, description=?, source_mode=?, connection_id=?, dialect=?, kind=?, content=?, params_json=?, has_app=?, app_uri=?, output_config_json=?, ui_config_json=?, read_only_guard=?, status=?, revision=?, updated_at=? WHERE id=? AND workspace_id=?`,
		t.Name, t.Description, t.SourceMode, t.ConnectionID, t.Dialect, t.Kind, t.Content, paramsJSON(t), hasApp, t.AppURI, string(t.OutputConfig), string(t.UIConfig), guard, t.Status, t.Revision, now, t.ID, t.WorkspaceID)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.Tool{}, ErrConflict
		}
		return model.Tool{}, err
	}
	t.UpdatedAt = now
	t.CreatedAt = existing.CreatedAt
	t.CallsToday, t.AvgLatencyMs = existing.CallsToday, existing.AvgLatencyMs
	t.CreatedBy = existing.CreatedBy
	t.ReadOnlyGuard = guard != 0
	return t, nil
}

func (s *Store) DeleteTool(ctx context.Context, wsID, toolID string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM tools WHERE workspace_id=? AND id=?`, wsID, toolID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) CreateToolVersion(ctx context.Context, wsID string, tv model.ToolVersion) (model.ToolVersion, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var next int
	if err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(version), 0) + 1 FROM tool_versions WHERE tool_id = ?`, tv.ToolID).Scan(&next); err != nil {
		return tv, err
	}
	if tv.ID == "" {
		tv.ID = NewID("tv")
	}
	tv.WorkspaceID, tv.Version, tv.CreatedAt = wsID, next, model.NowISO()
	if tv.CreatedBy == "" {
		tv.CreatedBy = "human"
	}
	params, _ := json.Marshal(tv.Params)
	assets, _ := json.Marshal(tv.Assets)
	_, err := s.db.ExecContext(ctx, `INSERT INTO tool_versions (id, tool_id, workspace_id, version, name, description, source_mode, connection_id, dialect, kind, content, params_json, output_config_json, assets_json, created_at, created_by)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		tv.ID, tv.ToolID, tv.WorkspaceID, tv.Version, tv.Name, tv.Description, tv.SourceMode, tv.ConnectionID, tv.Dialect, tv.Kind, tv.Content, string(params), string(tv.OutputConfig), string(assets), tv.CreatedAt, tv.CreatedBy)
	if err != nil {
		return tv, err
	}
	return tv, nil
}

func scanToolVersion(row interface{ Scan(...any) error }) (model.ToolVersion, error) {
	var tv model.ToolVersion
	var params, outCfg, assets string
	err := row.Scan(&tv.ID, &tv.ToolID, &tv.WorkspaceID, &tv.Version, &tv.Name, &tv.Description, &tv.SourceMode, &tv.ConnectionID, &tv.Dialect, &tv.Kind, &tv.Content, &params, &outCfg, &assets, &tv.CreatedAt, &tv.CreatedBy)
	if err != nil {
		return tv, err
	}
	_ = json.Unmarshal([]byte(params), &tv.Params)
	_ = json.Unmarshal([]byte(assets), &tv.Assets)
	if tv.Params == nil {
		tv.Params = []model.ToolParam{}
	}
	if tv.Assets == nil {
		tv.Assets = []model.AssetPin{}
	}
	if outCfg != "" {
		tv.OutputConfig = json.RawMessage(outCfg)
	}
	return tv, nil
}

func (s *Store) GetToolVersion(ctx context.Context, id string) (model.ToolVersion, error) {
	row := s.db.QueryRowContext(ctx, `SELECT id, tool_id, workspace_id, version, name, description, source_mode, connection_id, dialect, kind, content, params_json, output_config_json, assets_json, created_at, created_by FROM tool_versions WHERE id = ?`, id)
	tv, err := scanToolVersion(row)
	if errors.Is(err, sql.ErrNoRows) {
		return tv, ErrNotFound
	}
	return tv, err
}

func (s *Store) IncrementToolCall(ctx context.Context, toolID string, latencyMs float64) {
	_, _ = s.db.ExecContext(ctx, `UPDATE tools SET calls_today = calls_today + 1, avg_latency_ms = CASE WHEN calls_today = 0 THEN ? ELSE (avg_latency_ms * calls_today + ?) / (calls_today + 1) END WHERE id = ?`, latencyMs, latencyMs, toolID)
}
