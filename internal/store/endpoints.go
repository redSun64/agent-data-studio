package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/model"
)

const endpointCols = `e.id, e.workspace_id, e.slug, e.name, e.description, e.auth_mode, e.tool_ids_json, e.prebuilt_tool_keys_json, e.app_ids_json, e.calls_today, e.avg_latency_ms, e.created_at, e.updated_at,
COALESCE((SELECT r.version FROM releases r WHERE r.workspace_id = e.workspace_id AND r.is_current = 1 LIMIT 1), '')`

func scanEndpoint(row interface{ Scan(...any) error }) (model.Endpoint, error) {
	var e model.Endpoint
	var tools, prebuilt, apps string
	err := row.Scan(&e.ID, &e.WorkspaceID, &e.Slug, &e.Name, &e.Description, &e.AuthMode, &tools, &prebuilt, &apps, &e.CallsToday, &e.AvgLatencyMs, &e.CreatedAt, &e.UpdatedAt, &e.PublishedVersion)
	if err != nil {
		return e, err
	}
	_ = json.Unmarshal([]byte(tools), &e.ToolIDs)
	_ = json.Unmarshal([]byte(prebuilt), &e.PrebuiltToolKeys)
	_ = json.Unmarshal([]byte(apps), &e.AppIDs)
	if e.ToolIDs == nil {
		e.ToolIDs = []string{}
	}
	if e.PrebuiltToolKeys == nil {
		e.PrebuiltToolKeys = []string{}
	}
	if e.AppIDs == nil {
		e.AppIDs = []string{}
	}
	if e.PublishedVersion == "" {
		e.PublishedVersion = "未发布"
	}
	e.Tokens = []model.EndpointToken{}
	return e, nil
}

func (s *Store) ListEndpoints(ctx context.Context, wsID string) ([]model.Endpoint, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+endpointCols+` FROM endpoints e WHERE e.workspace_id = ? ORDER BY e.created_at ASC`, wsID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.Endpoint{}
	for rows.Next() {
		e, err := scanEndpoint(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range out {
		tokens, err := s.ListEndpointTokens(ctx, out[i].ID)
		if err != nil {
			return nil, err
		}
		out[i].Tokens = tokens
	}
	return out, nil
}

func (s *Store) GetEndpoint(ctx context.Context, wsID, endpointID string) (model.Endpoint, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+endpointCols+` FROM endpoints e WHERE e.workspace_id = ? AND e.id = ?`, wsID, endpointID)
	e, err := scanEndpoint(row)
	if errors.Is(err, sql.ErrNoRows) {
		return e, ErrNotFound
	}
	if err != nil {
		return e, err
	}
	e.Tokens, err = s.ListEndpointTokens(ctx, e.ID)
	return e, err
}

func (s *Store) GetEndpointBySlug(ctx context.Context, workspaceID, slug string) (model.Endpoint, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+endpointCols+` FROM endpoints e WHERE e.workspace_id = ? AND e.slug = ?`, workspaceID, slug)
	e, err := scanEndpoint(row)
	if errors.Is(err, sql.ErrNoRows) {
		return e, ErrNotFound
	}
	return e, err
}

func commonJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func (s *Store) CreateEndpoint(ctx context.Context, e model.Endpoint) (model.Endpoint, error) {
	now := model.NowISO()
	if e.ID == "" {
		e.ID = NewID("ep")
	}
	if e.AuthMode == "" {
		e.AuthMode = "token"
	}
	if e.ToolIDs == nil {
		e.ToolIDs = []string{}
	}
	if e.PrebuiltToolKeys == nil {
		e.PrebuiltToolKeys = []string{}
	}
	if e.AppIDs == nil {
		e.AppIDs = []string{}
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO endpoints (id, workspace_id, slug, name, description, auth_mode, tool_ids_json, prebuilt_tool_keys_json, app_ids_json, calls_today, avg_latency_ms, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, ?)`,
		e.ID, e.WorkspaceID, e.Slug, e.Name, e.Description, e.AuthMode, commonJSON(e.ToolIDs), commonJSON(e.PrebuiltToolKeys), commonJSON(e.AppIDs), now, now)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.Endpoint{}, ErrConflict
		}
		return model.Endpoint{}, err
	}
	e.CreatedAt, e.UpdatedAt = now, now
	e.Tokens, e.PublishedVersion = []model.EndpointToken{}, "未发布"
	return e, nil
}

func (s *Store) UpdateEndpoint(ctx context.Context, e model.Endpoint) (model.Endpoint, error) {
	now := model.NowISO()
	if e.AuthMode != "none" {
		e.AuthMode = "token"
	}
	if e.ToolIDs == nil {
		e.ToolIDs = []string{}
	}
	if e.PrebuiltToolKeys == nil {
		e.PrebuiltToolKeys = []string{}
	}
	if e.AppIDs == nil {
		e.AppIDs = []string{}
	}
	res, err := s.db.ExecContext(ctx, `UPDATE endpoints SET name=?, description=?, auth_mode=?, tool_ids_json=?, prebuilt_tool_keys_json=?, app_ids_json=?, updated_at=? WHERE workspace_id=? AND id=?`,
		e.Name, e.Description, e.AuthMode, commonJSON(e.ToolIDs), commonJSON(e.PrebuiltToolKeys), commonJSON(e.AppIDs), now, e.WorkspaceID, e.ID)
	if err != nil {
		return e, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return e, ErrNotFound
	}
	return s.GetEndpoint(ctx, e.WorkspaceID, e.ID)
}

func (s *Store) DeleteEndpoint(ctx context.Context, wsID, id string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM endpoints WHERE workspace_id=? AND id=?`, wsID, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) ListEndpointTokens(ctx context.Context, endpointID string) ([]model.EndpointToken, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, endpoint_id, label, prefix, created_at, last_used_at, revoked_at FROM endpoint_tokens WHERE endpoint_id = ? ORDER BY created_at DESC`, endpointID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.EndpointToken{}
	for rows.Next() {
		var t model.EndpointToken
		var revokedAt string
		if err := rows.Scan(&t.ID, &t.EndpointID, &t.Label, &t.Prefix, &t.CreatedAt, &t.LastUsedAt, &revokedAt); err != nil {
			return nil, err
		}
		if t.LastUsedAt == "" {
			t.LastUsedAt = "未使用"
		}
		t.Revoked = revokedAt != ""
		out = append(out, t)
	}
	return out, rows.Err()
}

func (s *Store) CreateEndpointToken(ctx context.Context, token model.EndpointToken, hash string) (model.EndpointToken, error) {
	now := model.NowISO()
	if token.ID == "" {
		token.ID = NewID("tk")
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO endpoint_tokens (id, endpoint_id, workspace_id, label, token_hash, prefix, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		token.ID, token.EndpointID, token.WorkspaceID, token.Label, hash, token.Prefix, now)
	if err != nil {
		return token, err
	}
	token.CreatedAt, token.LastUsedAt, token.Revoked = now, "未使用", false
	return token, nil
}

func (s *Store) RevokeEndpointToken(ctx context.Context, wsID, endpointID, tokenID string) error {
	res, err := s.db.ExecContext(ctx, `UPDATE endpoint_tokens SET revoked_at = ? WHERE id = ? AND endpoint_id = ? AND workspace_id = ? AND revoked_at = ''`, model.NowISO(), tokenID, endpointID, wsID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// FindActiveEndpointToken validates a hashed bearer token and returns its
// endpoint metadata. Revocation takes effect immediately.
func (s *Store) FindActiveEndpointToken(ctx context.Context, hash string) (model.Endpoint, model.EndpointToken, error) {
	var token model.EndpointToken
	var tokenHash, revokedAt string
	err := s.db.QueryRowContext(ctx, `SELECT id, endpoint_id, label, token_hash, prefix, created_at, last_used_at, revoked_at FROM endpoint_tokens WHERE token_hash = ?`, hash).Scan(
		&token.ID, &token.EndpointID, &token.Label, &tokenHash, &token.Prefix, &token.CreatedAt, &token.LastUsedAt, &revokedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Endpoint{}, token, ErrNotFound
	}
	if err != nil {
		return model.Endpoint{}, token, err
	}
	if revokedAt != "" {
		return model.Endpoint{}, token, ErrNotFound
	}
	token.Revoked = false
	var wsID string
	if err := s.db.QueryRowContext(ctx, `SELECT workspace_id FROM endpoints WHERE id = ?`, token.EndpointID).Scan(&wsID); err != nil {
		return model.Endpoint{}, token, err
	}
	ep, err := s.GetEndpoint(ctx, wsID, token.EndpointID)
	if err != nil {
		return ep, token, err
	}
	return ep, token, nil
}

func (s *Store) TouchEndpointToken(ctx context.Context, tokenID string) {
	_, _ = s.db.ExecContext(ctx, `UPDATE endpoint_tokens SET last_used_at = ? WHERE id = ?`, model.NowISO(), tokenID)
}

func (s *Store) IncrementEndpointCall(ctx context.Context, endpointID string, latencyMs float64) {
	_, _ = s.db.ExecContext(ctx, `UPDATE endpoints SET calls_today = calls_today + 1, avg_latency_ms = CASE WHEN calls_today = 0 THEN ? ELSE (avg_latency_ms * calls_today + ?) / (calls_today + 1) END WHERE id = ?`, latencyMs, latencyMs, endpointID)
}
