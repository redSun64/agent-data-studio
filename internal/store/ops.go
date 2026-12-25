package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/model"
)

func jsonUnmarshal(s string, v any) error { return json.Unmarshal([]byte(s), v) }

const runCols = `id, workspace_id, target_type, target_id, target_name, trigger_kind, biz_date, status, started_at, finished_at, duration_ms, rows_read, rows_written, dlq_count, log_excerpt, error,
	workflow_id, workflow_revision, idempotency_key, timezone, definition_version, definition_json, input_snapshot_json, retry_of, retry_count, cancel_requested, current_step_id, run_context_json, is_trial`

func scanRun(row interface{ Scan(...any) error }) (model.Run, error) {
	var r model.Run
	var def, snap, rc string
	var cancel, isTrial int
	err := row.Scan(&r.ID, &r.WorkspaceID, &r.TargetType, &r.TargetID, &r.TargetName, &r.Trigger, &r.BizDate, &r.Status, &r.StartedAt, &r.FinishedAt, &r.DurationMs, &r.RowsRead, &r.RowsWritten, &r.DlqCount, &r.LogExcerpt, &r.Error,
		&r.WorkflowID, &r.WorkflowRevision, &r.IdempotencyKey, &r.Timezone, &r.DefinitionVersion, &def, &snap, &r.RetryOf, &r.RetryCount, &cancel, &r.CurrentStepID, &rc, &isTrial)
	if def != "" {
		r.Definition = json.RawMessage(def)
	}
	if snap != "" && snap != "{}" {
		r.InputSnapshot = json.RawMessage(snap)
	}
	if rc != "" && rc != "{}" {
		r.RunContext = json.RawMessage(rc)
	}
	r.CancelRequested = cancel != 0
	r.IsTrial = isTrial != 0
	return r, err
}

func (s *Store) CreateRun(ctx context.Context, r model.Run, steps ...model.RunStep) (model.Run, error) {
	if r.ID == "" {
		r.ID = NewID("run")
	}
	if r.StartedAt == "" {
		r.StartedAt = model.NowISO()
	}
	if r.Trigger == "" {
		r.Trigger = "manual"
	}
	if r.Timezone == "" {
		r.Timezone = "UTC"
	}
	cancel := 0
	if r.CancelRequested {
		cancel = 1
	}
	isTrial := 0
	if r.IsTrial {
		isTrial = 1
	}
	rcJSON := string(r.RunContext)
	if rcJSON == "" {
		rcJSON = "{}"
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return r, err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO runs (id, workspace_id, target_type, target_id, target_name, trigger_kind, biz_date, status, started_at, finished_at, duration_ms, rows_read, rows_written, dlq_count, log_excerpt, error,
		workflow_id, workflow_revision, idempotency_key, timezone, definition_version, definition_json, input_snapshot_json, retry_of, retry_count, cancel_requested, current_step_id, run_context_json, is_trial)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		r.ID, r.WorkspaceID, r.TargetType, r.TargetID, r.TargetName, r.Trigger, r.BizDate, r.Status, r.StartedAt, r.FinishedAt, r.DurationMs, r.RowsRead, r.RowsWritten, r.DlqCount, r.LogExcerpt, r.Error,
		r.WorkflowID, r.WorkflowRevision, r.IdempotencyKey, r.Timezone, r.DefinitionVersion, string(r.Definition), string(r.InputSnapshot), r.RetryOf, r.RetryCount, cancel, r.CurrentStepID, rcJSON, isTrial)
	if err != nil {
		return r, err
	}
	for _, step := range steps {
		if _, err := insertStep(ctx, tx, step); err != nil {
			return r, err
		}
	}
	return r, tx.Commit()
}

func (s *Store) FinishRun(ctx context.Context, r model.Run) error {
	if r.FinishedAt == "" {
		r.FinishedAt = model.NowISO()
	}
	_, err := s.db.ExecContext(ctx, `UPDATE runs SET status=?, finished_at=?, duration_ms=?, rows_read=?, rows_written=?, dlq_count=?, log_excerpt=?, error=?, current_step_id=? WHERE id=?`,
		r.Status, r.FinishedAt, r.DurationMs, r.RowsRead, r.RowsWritten, r.DlqCount, r.LogExcerpt, r.Error, r.CurrentStepID, r.ID)
	return err
}

func (s *Store) GetRun(ctx context.Context, wsID, runID string) (model.Run, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+runCols+` FROM runs WHERE workspace_id=? AND id=?`, wsID, runID)
	r, err := scanRun(row)
	if errors.Is(err, sql.ErrNoRows) {
		return r, ErrNotFound
	}
	return r, err
}

type RunFilter struct {
	Status     string
	TargetType string
	Query      string
	Limit      int
	Offset     int
}

func (s *Store) ListRuns(ctx context.Context, wsID string, limit int) ([]model.Run, error) {
	runs, _, err := s.ListRunsFiltered(ctx, wsID, RunFilter{Limit: limit})
	return runs, err
}

func (s *Store) ListRunsFiltered(ctx context.Context, wsID string, f RunFilter) ([]model.Run, int, error) {
	limit := f.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	offset := f.Offset
	if offset < 0 {
		offset = 0
	}
	where := []string{"workspace_id = ?"}
	args := []any{wsID}
	if st := strings.TrimSpace(f.Status); st != "" && st != "all" {
		where = append(where, "status = ?")
		args = append(args, st)
	}
	if tt := strings.TrimSpace(f.TargetType); tt != "" && tt != "all" {
		where = append(where, "target_type = ?")
		args = append(args, tt)
	}
	if q := strings.TrimSpace(f.Query); q != "" {
		like := "%" + strings.ToLower(q) + "%"
		where = append(where, "(LOWER(target_name) LIKE ? OR LOWER(id) LIKE ? OR LOWER(biz_date) LIKE ?)")
		args = append(args, like, like, like)
	}
	whereSQL := strings.Join(where, " AND ")
	var total int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(1) FROM runs WHERE `+whereSQL, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	pageArgs := append(append([]any{}, args...), limit, offset)
	rows, err := s.db.QueryContext(ctx, `SELECT `+runCols+` FROM runs WHERE `+whereSQL+` ORDER BY started_at DESC, id DESC LIMIT ? OFFSET ?`, pageArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	out := []model.Run{}
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, r)
	}
	return out, total, rows.Err()
}

func (s *Store) AddAudit(ctx context.Context, e model.AuditEvent) (model.AuditEvent, error) {
	if e.ID == "" {
		e.ID = NewID("ev")
	}
	if e.Timestamp == "" {
		e.Timestamp = model.NowISO()
	}
	if e.Level == "" {
		e.Level = "info"
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO audit_events (id, workspace_id, category, level, actor, action, target, duration_ms, detail, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		e.ID, e.WorkspaceID, e.Category, e.Level, e.Actor, e.Action, e.Target, e.DurationMs, e.Detail, e.Timestamp)
	return e, err
}

func (s *Store) ListAudit(ctx context.Context, wsID string, limit int) ([]model.AuditEvent, error) {
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id, workspace_id, category, level, actor, action, target, duration_ms, detail, created_at FROM audit_events WHERE workspace_id = ? ORDER BY created_at DESC, id DESC LIMIT ?`, wsID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.AuditEvent{}
	for rows.Next() {
		var e model.AuditEvent
		if err := rows.Scan(&e.ID, &e.WorkspaceID, &e.Category, &e.Level, &e.Actor, &e.Action, &e.Target, &e.DurationMs, &e.Detail, &e.Timestamp); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) CreateAPIKey(ctx context.Context, k model.APIKey, hash string) (model.APIKey, error) {
	now := model.NowISO()
	if k.ID == "" {
		k.ID = NewID("ak")
	}
	if k.Scopes == nil {
		k.Scopes = []string{"read", "write"}
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO api_keys (id, workspace_id, label, token_hash, prefix, scopes_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		k.ID, k.WorkspaceID, k.Label, hash, k.Prefix, commonJSON(k.Scopes), now)
	if err != nil {
		return k, err
	}
	k.CreatedAt, k.LastUsedAt, k.Revoked = now, "未使用", false
	return k, nil
}

func (s *Store) ListAPIKeys(ctx context.Context, wsID string) ([]model.APIKey, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, workspace_id, label, prefix, scopes_json, created_at, last_used_at, revoked_at FROM api_keys WHERE workspace_id = ? ORDER BY created_at DESC`, wsID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.APIKey{}
	for rows.Next() {
		var k model.APIKey
		var scopes, revokedAt string
		if err := rows.Scan(&k.ID, &k.WorkspaceID, &k.Label, &k.Prefix, &scopes, &k.CreatedAt, &k.LastUsedAt, &revokedAt); err != nil {
			return nil, err
		}
		_ = jsonUnmarshal(scopes, &k.Scopes)
		if k.LastUsedAt == "" {
			k.LastUsedAt = "未使用"
		}
		k.Revoked = revokedAt != ""
		out = append(out, k)
	}
	return out, rows.Err()
}

func (s *Store) RevokeAPIKey(ctx context.Context, wsID, keyID string) error {
	res, err := s.db.ExecContext(ctx, `UPDATE api_keys SET revoked_at=? WHERE workspace_id=? AND id=? AND revoked_at=''`, model.NowISO(), wsID, keyID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) FindActiveAPIKey(ctx context.Context, hash string) (model.APIKey, error) {
	var k model.APIKey
	var scopes, revokedAt string
	err := s.db.QueryRowContext(ctx, `SELECT id, workspace_id, label, prefix, scopes_json, created_at, last_used_at, revoked_at FROM api_keys WHERE token_hash = ?`, hash).Scan(
		&k.ID, &k.WorkspaceID, &k.Label, &k.Prefix, &scopes, &k.CreatedAt, &k.LastUsedAt, &revokedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return k, ErrNotFound
	}
	if err != nil {
		return k, err
	}
	if revokedAt != "" {
		return k, ErrNotFound
	}
	_ = jsonUnmarshal(scopes, &k.Scopes)
	k.Revoked = false
	return k, nil
}

func (s *Store) TouchAPIKey(ctx context.Context, keyID string) {
	_, _ = s.db.ExecContext(ctx, `UPDATE api_keys SET last_used_at = ? WHERE id = ?`, model.NowISO(), keyID)
}

func (s *Store) CreateCredential(ctx context.Context, c model.Credential) (model.Credential, error) {
	if c.ID == "" {
		c.ID = NewID("cred")
	}
	c.CreatedAt = model.NowISO()
	_, err := s.db.ExecContext(ctx, `INSERT INTO credentials (id, workspace_id, name, kind, secret_ref, created_at) VALUES (?, ?, ?, ?, ?, ?)`,
		c.ID, c.WorkspaceID, c.Name, c.Kind, c.SecretRef, c.CreatedAt)
	return c, err
}

func (s *Store) ListCredentials(ctx context.Context, wsID string) ([]model.Credential, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, workspace_id, name, kind, secret_ref, created_at FROM credentials WHERE workspace_id = ? ORDER BY created_at DESC`, wsID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.Credential{}
	for rows.Next() {
		var c model.Credential
		if err := rows.Scan(&c.ID, &c.WorkspaceID, &c.Name, &c.Kind, &c.SecretRef, &c.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *Store) WorkspaceStats(ctx context.Context, wsID string) (assets, tools, endpoints, runs int, err error) {
	err = s.db.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) FROM assets WHERE workspace_id=?),
		(SELECT COUNT(*) FROM tools WHERE workspace_id=?),
		(SELECT COUNT(*) FROM endpoints WHERE workspace_id=?),
		(SELECT COUNT(*) FROM runs WHERE workspace_id=?)`, wsID, wsID, wsID, wsID).Scan(&assets, &tools, &endpoints, &runs)
	if err != nil && strings.Contains(err.Error(), "no such") {
		err = sql.ErrNoRows
	}
	return
}
