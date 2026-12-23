package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/model"
)

const workflowCols = `id, workspace_id, name, description, steps_json, cron_spec, time_label, timezone, enabled, status, revision, created_by, last_run_at, created_at, updated_at`

func scanWorkflow(row interface{ Scan(...any) error }) (model.Workflow, error) {
	var w model.Workflow
	var steps string
	var enabled int
	err := row.Scan(&w.ID, &w.WorkspaceID, &w.Name, &w.Description, &steps, &w.Cron, &w.Time, &w.Timezone, &enabled, &w.Status, &w.Revision, &w.CreatedBy, &w.LastRunAt, &w.CreatedAt, &w.UpdatedAt)
	if err != nil {
		return w, err
	}
	_ = json.Unmarshal([]byte(steps), &w.Steps)
	if w.Steps == nil {
		w.Steps = []model.WorkflowStep{}
	}
	w.Enabled = enabled != 0
	if w.Timezone == "" {
		w.Timezone = "UTC"
	}
	return w, nil
}

func (s *Store) ListWorkflows(ctx context.Context, wsID string) ([]model.Workflow, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+workflowCols+` FROM workflows WHERE workspace_id=? ORDER BY created_at ASC`, wsID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.Workflow{}
	for rows.Next() {
		w, err := scanWorkflow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

func (s *Store) GetWorkflow(ctx context.Context, wsID, id string) (model.Workflow, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+workflowCols+` FROM workflows WHERE workspace_id=? AND id=?`, wsID, id)
	w, err := scanWorkflow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return w, ErrNotFound
	}
	return w, err
}

func (s *Store) GetWorkflowByName(ctx context.Context, wsID, name string) (model.Workflow, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+workflowCols+` FROM workflows WHERE workspace_id=? AND lower(name)=lower(?)`, wsID, name)
	w, err := scanWorkflow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return w, ErrNotFound
	}
	return w, err
}

func workflowJSON(w model.Workflow) string {
	steps, _ := json.Marshal(w.Steps)
	return string(steps)
}

func (s *Store) saveWorkflowVersion(ctx context.Context, w model.Workflow) {
	b, _ := json.Marshal(w)
	_, _ = s.db.ExecContext(ctx, `INSERT INTO workflow_versions (id, workflow_id, workspace_id, version, definition_json, created_at) VALUES (?, ?, ?, ?, ?, ?)`,
		NewID("wfver"), w.ID, w.WorkspaceID, w.Revision, string(b), model.NowISO())
}

func (s *Store) CreateWorkflow(ctx context.Context, w model.Workflow) (model.Workflow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := model.NowISO()
	if w.ID == "" {
		w.ID = NewID("wf")
	}
	if w.Revision <= 0 {
		w.Revision = 1
	}
	if w.Status == "" {
		if w.Enabled {
			w.Status = "published"
		} else {
			w.Status = "draft"
		}
	}
	if w.Timezone == "" {
		w.Timezone = "UTC"
	}
	if w.Steps == nil {
		w.Steps = []model.WorkflowStep{}
	}
	if w.CreatedBy == "" {
		w.CreatedBy = "human"
	}
	enabled := 0
	if w.Enabled {
		enabled = 1
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO workflows (id, workspace_id, name, description, steps_json, cron_spec, time_label, timezone, enabled, status, revision, created_by, last_run_at, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		w.ID, w.WorkspaceID, w.Name, w.Description, workflowJSON(w), w.Cron, w.Time, w.Timezone, enabled, w.Status, w.Revision, w.CreatedBy, w.LastRunAt, now, now)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.Workflow{}, ErrConflict
		}
		return model.Workflow{}, err
	}
	w.CreatedAt, w.UpdatedAt = now, now
	s.saveWorkflowVersion(ctx, w)
	return w, nil
}

func (s *Store) UpdateWorkflow(ctx context.Context, w model.Workflow) (model.Workflow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, err := s.GetWorkflow(ctx, w.WorkspaceID, w.ID)
	if err != nil {
		return w, err
	}
	if w.Revision > 0 && w.Revision != existing.Revision {
		return w, ErrConflict
	}
	w.Revision = existing.Revision + 1
	if w.Status == "" {
		if w.Enabled {
			w.Status = "published"
		} else {
			w.Status = "draft"
		}
	}
	if w.Timezone == "" {
		w.Timezone = existing.Timezone
	}
	if w.CreatedBy == "" {
		w.CreatedBy = existing.CreatedBy
	}
	if w.LastRunAt == "" {
		w.LastRunAt = existing.LastRunAt
	}
	enabled := 0
	if w.Enabled {
		enabled = 1
	}
	now := model.NowISO()
	_, err = s.db.ExecContext(ctx, `UPDATE workflows SET name=?, description=?, steps_json=?, cron_spec=?, time_label=?, timezone=?, enabled=?, status=?, revision=?, last_run_at=?, updated_at=? WHERE workspace_id=? AND id=?`,
		w.Name, w.Description, workflowJSON(w), w.Cron, w.Time, w.Timezone, enabled, w.Status, w.Revision, w.LastRunAt, now, w.WorkspaceID, w.ID)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.Workflow{}, ErrConflict
		}
		return model.Workflow{}, err
	}
	w.CreatedAt, w.UpdatedAt = existing.CreatedAt, now
	s.saveWorkflowVersion(ctx, w)
	return w, nil
}

func (s *Store) DeleteWorkflow(ctx context.Context, wsID, id string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM workflows WHERE workspace_id=? AND id=?`, wsID, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) SetWorkflowLastRun(ctx context.Context, wsID, id, at string) {
	_, _ = s.db.ExecContext(ctx, `UPDATE workflows SET last_run_at=?, updated_at=? WHERE workspace_id=? AND id=?`, at, model.NowISO(), wsID, id)
}

// GetRunByIdempotency returns an existing workflow run for an idempotency key.
func (s *Store) GetRunByIdempotency(ctx context.Context, wsID, targetID, key string) (model.Run, error) {
	if key == "" {
		return model.Run{}, ErrNotFound
	}
	row := s.db.QueryRowContext(ctx, `SELECT `+runCols+` FROM runs WHERE workspace_id=? AND target_type='workflow' AND target_id=? AND idempotency_key=? LIMIT 1`, wsID, targetID, key)
	r, err := scanRun(row)
	if errors.Is(err, sql.ErrNoRows) {
		return r, ErrNotFound
	}
	return r, err
}

func runStepCols() string {
	return `id, run_id, workspace_id, step_id, kind, ref, label, seq, status, attempt, max_attempts, started_at, finished_at, duration_ms, detail, error, output_json, run_key, reused, updated_at`
}

func scanRunStep(row interface{ Scan(...any) error }) (model.RunStep, error) {
	var rs model.RunStep
	var output string
	var reused int
	err := row.Scan(&rs.ID, &rs.RunID, &rs.WorkspaceID, &rs.StepID, &rs.Kind, &rs.Ref, &rs.Label, &rs.Seq, &rs.Status, &rs.Attempt, &rs.MaxAttempts,
		&rs.StartedAt, &rs.FinishedAt, &rs.DurationMs, &rs.Detail, &rs.Error, &output, &rs.RunKey, &reused, &rs.UpdatedAt)
	if output != "" {
		rs.Output = json.RawMessage(output)
	}
	rs.Reused = reused != 0
	return rs, err
}

func (s *Store) CreateRunStep(ctx context.Context, rs model.RunStep) (model.RunStep, error) {
	out, err := insertStep(ctx, s.db, rs)
	if err != nil && strings.Contains(strings.ToLower(err.Error()), "unique") {
		return s.GetRunStep(ctx, rs.RunID, rs.StepID)
	}
	return out, err
}
func insertStep(ctx context.Context, db interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, rs model.RunStep) (model.RunStep, error) {
	if rs.ID == "" {
		rs.ID = NewID("rst")
	}
	if rs.MaxAttempts <= 0 {
		rs.MaxAttempts = 1
	}
	if rs.UpdatedAt == "" {
		rs.UpdatedAt = model.NowISO()
	}
	reused := 0
	if rs.Reused {
		reused = 1
	}
	_, err := db.ExecContext(ctx, `INSERT INTO run_steps (id, run_id, workspace_id, step_id, kind, ref, label, seq, status, attempt, max_attempts, started_at, finished_at, duration_ms, detail, error, output_json, run_key, reused, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rs.ID, rs.RunID, rs.WorkspaceID, rs.StepID, rs.Kind, rs.Ref, rs.Label, rs.Seq, rs.Status, rs.Attempt, rs.MaxAttempts, rs.StartedAt, rs.FinishedAt, rs.DurationMs, rs.Detail, rs.Error, string(rs.Output), rs.RunKey, reused, rs.UpdatedAt)
	return rs, err
}

func (s *Store) GetRunStep(ctx context.Context, runID, stepID string) (model.RunStep, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+runStepCols()+` FROM run_steps WHERE run_id=? AND step_id=?`, runID, stepID)
	rs, err := scanRunStep(row)
	if errors.Is(err, sql.ErrNoRows) {
		return rs, ErrNotFound
	}
	return rs, err
}

func (s *Store) ListRunSteps(ctx context.Context, runID string) ([]model.RunStep, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+runStepCols()+` FROM run_steps WHERE run_id=? ORDER BY seq ASC, step_id ASC`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.RunStep{}
	for rows.Next() {
		rs, err := scanRunStep(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rs)
	}
	return out, rows.Err()
}

func (s *Store) UpdateRunStep(ctx context.Context, rs model.RunStep) error {
	if rs.UpdatedAt == "" {
		rs.UpdatedAt = model.NowISO()
	}
	reused := 0
	if rs.Reused {
		reused = 1
	}
	_, err := s.db.ExecContext(ctx, `UPDATE run_steps SET status=?, attempt=?, started_at=?, finished_at=?, duration_ms=?, detail=?, error=?, output_json=?, run_key=?, reused=?, updated_at=? WHERE run_id=? AND step_id=?`,
		rs.Status, rs.Attempt, rs.StartedAt, rs.FinishedAt, rs.DurationMs, rs.Detail, rs.Error, string(rs.Output), rs.RunKey, reused, rs.UpdatedAt, rs.RunID, rs.StepID)
	return err
}

func (s *Store) NextQueuedWorkflowRun(ctx context.Context) (model.Run, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+runCols+` FROM runs WHERE target_type='workflow' AND status='queued' ORDER BY started_at ASC, id ASC LIMIT 1`)
	r, err := scanRun(row)
	if errors.Is(err, sql.ErrNoRows) {
		return r, ErrNotFound
	}
	return r, err
}

func (s *Store) ListAllEnabledWorkflows(ctx context.Context) ([]model.Workflow, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+workflowCols+` FROM workflows WHERE enabled=1 ORDER BY workspace_id, created_at ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.Workflow{}
	for rows.Next() {
		w, err := scanWorkflow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

func (s *Store) SetRunRunning(ctx context.Context, runID, startedAt string) error {
	if startedAt == "" {
		startedAt = model.NowISO()
	}
	_, err := s.db.ExecContext(ctx, `UPDATE runs SET status='running', started_at=CASE WHEN started_at='' THEN ? ELSE started_at END WHERE id=? AND status IN ('queued','running')`, startedAt, runID)
	return err
}

func (s *Store) UpdateRunProgress(ctx context.Context, runID, currentStep string, rowsRead, rowsWritten int64) error {
	_, err := s.db.ExecContext(ctx, `UPDATE runs SET current_step_id=?, rows_read=?, rows_written=? WHERE id=?`, currentStep, rowsRead, rowsWritten, runID)
	return err
}

func (s *Store) RequestRunCancel(ctx context.Context, wsID, runID string) (model.Run, error) {
	r, err := s.GetRun(ctx, wsID, runID)
	if err != nil {
		return r, err
	}
	if r.Status == "success" || r.Status == "failed" || r.Status == "canceled" {
		return r, nil
	}
	_, err = s.db.ExecContext(ctx, `UPDATE runs SET cancel_requested=1 WHERE workspace_id=? AND id=?`, wsID, runID)
	r.CancelRequested = true
	return r, err
}

func (s *Store) IsRunCancelRequested(ctx context.Context, runID string) bool {
	var v int
	if err := s.db.QueryRowContext(ctx, `SELECT cancel_requested FROM runs WHERE id=?`, runID).Scan(&v); err != nil {
		return false
	}
	return v != 0
}

// ListUnfinishedWorkflowRuns returns queued/running runs across workspaces for
// crash recovery after a process restart.
func (s *Store) ListUnfinishedWorkflowRuns(ctx context.Context) ([]model.Run, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+runCols+` FROM runs WHERE target_type='workflow' AND status IN ('queued','running','pending') ORDER BY started_at ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.Run{}
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// ResetRunForRecovery turns interrupted running steps back into pending steps.
func (s *Store) ResetRunForRecovery(ctx context.Context, runID string) error {
	now := model.NowISO()
	if _, err := s.db.ExecContext(ctx, `UPDATE run_steps SET status='pending', attempt=CASE WHEN attempt>0 THEN attempt-1 ELSE 0 END, updated_at=? WHERE run_id=? AND status='running'`, now, runID); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `UPDATE runs SET status='queued' WHERE id=? AND status IN ('running','pending')`, runID)
	return err
}

func (s *Store) AppendRunLog(ctx context.Context, l model.RunLog) (model.RunLog, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if l.ID == "" {
		l.ID = NewID("rlog")
	}
	if l.CreatedAt == "" {
		l.CreatedAt = model.NowISO()
	}
	if l.Level == "" {
		l.Level = "info"
	}
	var maxSeq sql.NullInt64
	_ = s.db.QueryRowContext(ctx, `SELECT MAX(seq) FROM run_logs WHERE run_id=?`, l.RunID).Scan(&maxSeq)
	l.Seq = maxSeq.Int64 + 1
	_, err := s.db.ExecContext(ctx, `INSERT INTO run_logs (id, run_id, workspace_id, seq, level, step_id, message, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		l.ID, l.RunID, l.WorkspaceID, l.Seq, l.Level, l.StepID, l.Message, l.CreatedAt)
	return l, err
}

func (s *Store) ListRunLogs(ctx context.Context, runID string, afterSeq int64, limit int) ([]model.RunLog, error) {
	if limit <= 0 || limit > 2000 {
		limit = 500
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id, run_id, workspace_id, seq, level, step_id, message, created_at FROM run_logs WHERE run_id=? AND seq>? ORDER BY seq ASC LIMIT ?`, runID, afterSeq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.RunLog{}
	for rows.Next() {
		var l model.RunLog
		if err := rows.Scan(&l.ID, &l.RunID, &l.WorkspaceID, &l.Seq, &l.Level, &l.StepID, &l.Message, &l.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

// FindAssetVersionByRunKey locates an already published immutable version by
// its manifest runKey. It makes publish + checkpoint crash recovery idempotent.
func (s *Store) FindAssetVersionByRunKey(ctx context.Context, wsID, assetID, runKey string) (model.AssetVersion, error) {
	if runKey == "" {
		return model.AssetVersion{}, ErrNotFound
	}
	var id string
	err := s.db.QueryRowContext(ctx, `SELECT id FROM asset_versions WHERE workspace_id=? AND asset_id=? AND json_extract(manifest_json, '$.runKey')=? ORDER BY version DESC LIMIT 1`, wsID, assetID, runKey).Scan(&id)
	if err != nil {
		// Fallback for manifests produced by dbt models that key the field buildId.
		err = s.db.QueryRowContext(ctx, `SELECT id FROM asset_versions WHERE workspace_id=? AND asset_id=? AND json_extract(manifest_json, '$.buildId')=? ORDER BY version DESC LIMIT 1`, wsID, assetID, runKey).Scan(&id)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return model.AssetVersion{}, ErrNotFound
	}
	if err != nil {
		return model.AssetVersion{}, err
	}
	return s.GetAssetVersion(ctx, id)
}

// ---------- Change requests ----------

const changeRequestCols = `id, workspace_id, title, summary, agent_name, target_type, target_id, action, risk, status, validation_passed, validation_notes_json, dry_run_json, yaml_before, yaml_after, base_revision, proposed_json, result_json, created_at, reviewed_at, reviewed_by`

func scanChangeRequest(row interface{ Scan(...any) error }) (model.ChangeRequest, error) {
	var c model.ChangeRequest
	var notes, dry, proposed, result string
	var passed int
	err := row.Scan(&c.ID, &c.WorkspaceID, &c.Title, &c.Summary, &c.AgentName, &c.TargetType, &c.TargetID, &c.Action, &c.Risk, &c.Status, &passed, &notes, &dry, &c.YAMLBefore, &c.YAMLAfter, &c.BaseRevision, &proposed, &result, &c.CreatedAt, &c.ReviewedAt, &c.ReviewedBy)
	if err != nil {
		return c, err
	}
	c.ValidationPassed = passed != 0
	_ = json.Unmarshal([]byte(notes), &c.ValidationNotes)
	if c.ValidationNotes == nil {
		c.ValidationNotes = []string{}
	}
	_ = json.Unmarshal([]byte(dry), &c.DryRunReport)
	if c.DryRunReport == nil {
		c.DryRunReport = []model.DryRunItem{}
	}
	if proposed != "" {
		c.Proposed = json.RawMessage(proposed)
	}
	if result != "" {
		c.Result = json.RawMessage(result)
	}
	return c, nil
}

func (s *Store) CreateChangeRequest(ctx context.Context, c model.ChangeRequest) (model.ChangeRequest, error) {
	if c.ID == "" {
		c.ID = NewID("cr")
	}
	if c.Status == "" {
		c.Status = "pending"
	}
	if c.Risk == "" {
		c.Risk = "low"
	}
	if c.AgentName == "" {
		c.AgentName = "agent"
	}
	now := model.NowISO()
	if c.CreatedAt == "" {
		c.CreatedAt = now
	}
	notes, _ := json.Marshal(c.ValidationNotes)
	dry, _ := json.Marshal(c.DryRunReport)
	passed := 0
	if c.ValidationPassed {
		passed = 1
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO change_requests (id, workspace_id, title, summary, agent_name, target_type, target_id, action, risk, status, validation_passed, validation_notes_json, dry_run_json, yaml_before, yaml_after, base_revision, proposed_json, result_json, created_at, reviewed_at, reviewed_by)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		c.ID, c.WorkspaceID, c.Title, c.Summary, c.AgentName, c.TargetType, c.TargetID, c.Action, c.Risk, c.Status, passed, string(notes), string(dry), c.YAMLBefore, c.YAMLAfter, c.BaseRevision, string(c.Proposed), string(c.Result), c.CreatedAt, c.ReviewedAt, c.ReviewedBy)
	if err != nil {
		return c, err
	}
	return c, nil
}

func (s *Store) GetChangeRequest(ctx context.Context, wsID, id string) (model.ChangeRequest, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+changeRequestCols+` FROM change_requests WHERE workspace_id=? AND id=?`, wsID, id)
	c, err := scanChangeRequest(row)
	if errors.Is(err, sql.ErrNoRows) {
		return c, ErrNotFound
	}
	return c, err
}

func (s *Store) ListChangeRequests(ctx context.Context, wsID string, limit int) ([]model.ChangeRequest, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+changeRequestCols+` FROM change_requests WHERE workspace_id=? ORDER BY created_at DESC, id DESC LIMIT ?`, wsID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.ChangeRequest{}
	for rows.Next() {
		c, err := scanChangeRequest(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *Store) UpdateChangeRequestStatus(ctx context.Context, wsID, id, status, reviewedBy string, result json.RawMessage) error {
	_, err := s.db.ExecContext(ctx, `UPDATE change_requests SET status=?, reviewed_at=?, reviewed_by=?, result_json=? WHERE workspace_id=? AND id=?`,
		status, model.NowISO(), reviewedBy, string(result), wsID, id)
	return err
}
