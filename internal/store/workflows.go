package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/model"
)

const workflowCols = `id, workspace_id, name, description, steps_json, cron_spec, time_label, timezone, biz_date_offset_days, enabled, status, revision, schedule_revision, draft_json, draft_revision, published_json, published_defs_json, published_revision, published_at, created_by, last_run_at, created_at, updated_at`

type publishedDefsSnapshot struct {
	Models   []model.SqlModel `json:"models,omitempty"`
	SyncJobs []model.SyncJob  `json:"syncJobs,omitempty"`
}

func decodeWorkflowRow(row interface{ Scan(...any) error }, preferPublished bool) (model.Workflow, error) {
	var w model.Workflow
	var steps, draftJSON, pubJSON, pubDefsJSON string
	var enabled int
	err := row.Scan(&w.ID, &w.WorkspaceID, &w.Name, &w.Description, &steps, &w.Cron, &w.Time, &w.Timezone, &w.BizDateOffsetDays, &enabled, &w.Status, &w.Revision,
		&w.ScheduleRevision, &draftJSON, &w.DraftRevision, &pubJSON, &pubDefsJSON, &w.PublishedRevision, &w.PublishedAt, &w.CreatedBy, &w.LastRunAt, &w.CreatedAt, &w.UpdatedAt)
	if err != nil {
		return w, err
	}
	if w.ScheduleRevision <= 0 {
		w.ScheduleRevision = 1
	}
	_ = json.Unmarshal([]byte(steps), &w.Steps)
	if w.Steps == nil {
		w.Steps = []model.WorkflowStep{}
	}
	w.Enabled = enabled != 0
	if w.Timezone == "" {
		w.Timezone = "UTC"
	}
	if w.PublishedRevision == 0 && w.Enabled && w.Revision > 0 {
		w.PublishedRevision = w.Revision
	}
	if w.DraftRevision == 0 {
		w.DraftRevision = w.Revision
	}
	// Always expose published schedule attributes distinctly so OpsPage never leaks draft edits.
	pubCron, pubTime, pubTZ, pubOffset := w.Cron, w.Time, w.Timezone, w.BizDateOffsetDays
	if pubJSON != "" {
		var pub model.Workflow
		if json.Unmarshal([]byte(pubJSON), &pub) != nil {
			if preferPublished {
				return w, errors.New("已发布工作流快照损坏，无法安全执行")
			}
		} else {
			pubCron = pub.Cron
			pubTime = pub.Time
			if pub.Timezone != "" {
				pubTZ = pub.Timezone
			}
			pubOffset = pub.BizDateOffsetDays
			if preferPublished {
				w.Name = pub.Name
				w.Description = pub.Description
				if pub.Steps != nil {
					w.Steps = pub.Steps
				}
				w.Cron = pub.Cron
				w.Time = pub.Time
				if pub.Timezone != "" {
					w.Timezone = pub.Timezone
				}
				w.BizDateOffsetDays = pub.BizDateOffsetDays
				if w.PublishedRevision > 0 {
					w.Revision = w.PublishedRevision
				}
			}
		}
	}
	if w.PublishedRevision > 0 || w.Enabled || pubJSON != "" {
		w.PublishedCron = pubCron
		w.PublishedTime = pubTime
		w.PublishedTimezone = pubTZ
		offCopy := pubOffset
		w.PublishedBizDateOffsetDays = &offCopy
	}
	if preferPublished {
		if pubDefsJSON != "" {
			var defs publishedDefsSnapshot
			if err := json.Unmarshal([]byte(pubDefsJSON), &defs); err != nil {
				return w, errors.New("已发布任务定义快照损坏，拒绝回退至实时定义")
			}
			w.PublishedModels = defs.Models
			w.PublishedSyncJobs = defs.SyncJobs
		}
		return w, nil
	}
	if draftJSON != "" {
		var dr model.Workflow
		if json.Unmarshal([]byte(draftJSON), &dr) == nil {
			w.Name = dr.Name
			w.Description = dr.Description
			if dr.Steps != nil {
				w.Steps = dr.Steps
			}
			w.Cron = dr.Cron
			w.Time = dr.Time
			if dr.Timezone != "" {
				w.Timezone = dr.Timezone
			}
			w.BizDateOffsetDays = dr.BizDateOffsetDays
		}
		w.HasUnpublishedDraft = true
	} else if w.DraftRevision > w.PublishedRevision && w.PublishedRevision > 0 {
		w.HasUnpublishedDraft = true
	}
	return w, nil
}

func scanWorkflow(row interface{ Scan(...any) error }) (model.Workflow, error) {
	return decodeWorkflowRow(row, false)
}

func scanPublishedWorkflow(row interface{ Scan(...any) error }) (model.Workflow, error) {
	return decodeWorkflowRow(row, true)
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
	pubJSON := ""
	pubDefsJSON := ""
	pubRev := 0
	pubAt := ""
	if w.Enabled {
		enabled = 1
		pubBytes, _ := json.Marshal(map[string]any{
			"name":              w.Name,
			"description":       w.Description,
			"steps":             w.Steps,
			"cron":              w.Cron,
			"time":              w.Time,
			"timezone":          w.Timezone,
			"bizDateOffsetDays": w.BizDateOffsetDays,
		})
		pubJSON = string(pubBytes)
		if len(w.PublishedModels) > 0 || len(w.PublishedSyncJobs) > 0 {
			db, _ := json.Marshal(publishedDefsSnapshot{Models: w.PublishedModels, SyncJobs: w.PublishedSyncJobs})
			pubDefsJSON = string(db)
		}
		pubRev = w.Revision
		pubAt = now
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO workflows (id, workspace_id, name, description, steps_json, cron_spec, time_label, timezone, biz_date_offset_days, enabled, status, revision, draft_json, draft_revision, published_json, published_defs_json, published_revision, published_at, created_by, last_run_at, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		w.ID, w.WorkspaceID, w.Name, w.Description, workflowJSON(w), w.Cron, w.Time, w.Timezone, w.BizDateOffsetDays, enabled, w.Status, w.Revision, w.Revision, pubJSON, pubDefsJSON, pubRev, pubAt, w.CreatedBy, w.LastRunAt, now, now)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.Workflow{}, ErrConflict
		}
		return model.Workflow{}, err
	}
	w.CreatedAt, w.UpdatedAt = now, now
	w.DraftRevision = w.Revision
	if w.Enabled {
		w.PublishedRevision = pubRev
		w.PublishedAt = pubAt
	}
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
	// A1 Guard: Legacy UpdateWorkflow MUST NOT silently overwrite published_json
	// or discard an unpublished draft! Callers must use explicit /publish.
	if existing.HasUnpublishedDraft {
		return model.Workflow{}, ErrConflict
	}
	now := model.NowISO()
	pubSQL := ""
	args := []any{w.Name, w.Description, workflowJSON(w), w.Cron, w.Time, w.Timezone, w.BizDateOffsetDays, enabled, w.Status, w.Revision, w.LastRunAt, now}
	if w.Enabled && existing.PublishedRevision == 0 {
		// Only seed initial published snapshot if workflow has never been published.
		pubBytes, _ := json.Marshal(map[string]any{
			"name":              w.Name,
			"description":       w.Description,
			"steps":             w.Steps,
			"cron":              w.Cron,
			"time":              w.Time,
			"timezone":          w.Timezone,
			"bizDateOffsetDays": w.BizDateOffsetDays,
		})
		pubSQL = `, draft_json='', draft_revision=?, published_json=?, published_revision=?, published_at=?`
		args = append(args, w.Revision, string(pubBytes), w.Revision, now)
	}
	args = append(args, w.WorkspaceID, w.ID)
	_, err = s.db.ExecContext(ctx, `UPDATE workflows SET name=?, description=?, steps_json=?, cron_spec=?, time_label=?, timezone=?, biz_date_offset_days=?, enabled=?, status=?, revision=?, last_run_at=?, updated_at=?`+pubSQL+` WHERE workspace_id=? AND id=?`, args...)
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

func (s *Store) GetPublishedWorkflow(ctx context.Context, wsID, id string) (model.Workflow, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+workflowCols+` FROM workflows WHERE workspace_id=? AND id=?`, wsID, id)
	w, err := scanPublishedWorkflow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return w, ErrNotFound
	}
	return w, err
}

func (s *Store) SaveWorkflowDraft(ctx context.Context, w model.Workflow) (model.Workflow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, err := s.GetWorkflow(ctx, w.WorkspaceID, w.ID)
	if err != nil {
		return w, err
	}
	if w.Timezone == "" {
		w.Timezone = existing.Timezone
	}
	if w.Steps == nil {
		w.Steps = []model.WorkflowStep{}
	}
	draftBytes, _ := json.Marshal(map[string]any{
		"name":              w.Name,
		"description":       w.Description,
		"steps":             w.Steps,
		"cron":              w.Cron,
		"time":              w.Time,
		"timezone":          w.Timezone,
		"bizDateOffsetDays": w.BizDateOffsetDays,
	})
	nextDraftRev := existing.DraftRevision
	if nextDraftRev < existing.Revision {
		nextDraftRev = existing.Revision
	}
	nextDraftRev++
	now := model.NowISO()
	// IMPORTANT: Never overwrite published_json, steps_json, cron_spec, or enabled here!
	_, err = s.db.ExecContext(ctx, `UPDATE workflows SET draft_json=?, draft_revision=?, updated_at=? WHERE workspace_id=? AND id=?`,
		string(draftBytes), nextDraftRev, now, w.WorkspaceID, w.ID)
	if err != nil {
		return w, err
	}
	return s.GetWorkflow(ctx, w.WorkspaceID, w.ID)
}

func (s *Store) PublishWorkflow(ctx context.Context, wsID, id string, w model.Workflow) (model.Workflow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, err := s.GetWorkflow(ctx, wsID, id)
	if err != nil {
		return w, err
	}
	nextRev := existing.Revision + 1
	if existing.PublishedRevision >= nextRev {
		nextRev = existing.PublishedRevision + 1
	}
	if w.Timezone == "" {
		w.Timezone = existing.Timezone
	}
	if w.Steps == nil {
		w.Steps = []model.WorkflowStep{}
	}
	now := model.NowISO()
	pubBytes, _ := json.Marshal(map[string]any{
		"name":              w.Name,
		"description":       w.Description,
		"steps":             w.Steps,
		"cron":              w.Cron,
		"time":              w.Time,
		"timezone":          w.Timezone,
		"bizDateOffsetDays": w.BizDateOffsetDays,
	})
	pubDefsJSON := ""
	if len(w.PublishedModels) > 0 || len(w.PublishedSyncJobs) > 0 {
		db, _ := json.Marshal(publishedDefsSnapshot{Models: w.PublishedModels, SyncJobs: w.PublishedSyncJobs})
		pubDefsJSON = string(db)
	}
	w.ID, w.WorkspaceID = id, wsID
	w.Revision = nextRev
	w.DraftRevision = nextRev
	w.PublishedRevision = nextRev
	w.PublishedAt = now
	w.Enabled = true
	w.Status = "published"
	w.HasUnpublishedDraft = false
	w.CreatedBy = existing.CreatedBy
	w.LastRunAt = existing.LastRunAt
	_, err = s.db.ExecContext(ctx, `UPDATE workflows SET name=?, description=?, steps_json=?, cron_spec=?, time_label=?, timezone=?, biz_date_offset_days=?, enabled=1, status='published', revision=?, schedule_revision=schedule_revision+1, draft_json='', draft_revision=?, published_json=?, published_defs_json=?, published_revision=?, published_at=?, updated_at=? WHERE workspace_id=? AND id=?`,
		w.Name, w.Description, workflowJSON(w), w.Cron, w.Time, w.Timezone, w.BizDateOffsetDays, nextRev, nextRev, string(pubBytes), pubDefsJSON, nextRev, now, now, wsID, id)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.Workflow{}, ErrConflict
		}
		return w, err
	}
	w.CreatedAt, w.UpdatedAt = existing.CreatedAt, now
	s.saveWorkflowVersion(ctx, w)
	return w, nil
}

func (s *Store) UpdateWorkflowSchedule(ctx context.Context, wsID, id, cronExpr, timeLabel, timezone string, bizOffsetDays int, enabled bool, expectedScheduleRev int) (model.Workflow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, err := s.GetPublishedWorkflow(ctx, wsID, id)
	if err != nil {
		return model.Workflow{}, err
	}
	if expectedScheduleRev > 0 && expectedScheduleRev != existing.ScheduleRevision {
		return model.Workflow{}, ErrConflict
	}
	// Only update scheduling metadata on the published snapshot; NEVER touch draft_json or steps_json!
	pubBytes, _ := json.Marshal(map[string]any{
		"name":              existing.Name,
		"description":       existing.Description,
		"steps":             existing.Steps,
		"cron":              cronExpr,
		"time":              timeLabel,
		"timezone":          timezone,
		"bizDateOffsetDays": bizOffsetDays,
	})
	status := "paused"
	ev := 0
	if enabled {
		status = "published"
		ev = 1
	}
	var res sql.Result
	if expectedScheduleRev > 0 {
		res, err = s.db.ExecContext(ctx, `UPDATE workflows SET cron_spec=?, time_label=?, timezone=?, biz_date_offset_days=?, enabled=?, status=?, published_json=?, schedule_revision=schedule_revision+1, updated_at=? WHERE workspace_id=? AND id=? AND schedule_revision=?`,
			cronExpr, timeLabel, timezone, bizOffsetDays, ev, status, string(pubBytes), model.NowISO(), wsID, id, expectedScheduleRev)
	} else {
		res, err = s.db.ExecContext(ctx, `UPDATE workflows SET cron_spec=?, time_label=?, timezone=?, biz_date_offset_days=?, enabled=?, status=?, published_json=?, schedule_revision=schedule_revision+1, updated_at=? WHERE workspace_id=? AND id=?`,
			cronExpr, timeLabel, timezone, bizOffsetDays, ev, status, string(pubBytes), model.NowISO(), wsID, id)
	}
	if err != nil {
		return model.Workflow{}, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return model.Workflow{}, ErrConflict
	}
	return s.GetWorkflow(ctx, wsID, id)
}

func (s *Store) SetWorkflowEnabled(ctx context.Context, wsID, id string, enabled bool) (model.Workflow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	status := "paused"
	ev := 0
	if enabled {
		status = "published"
		ev = 1
	}
	_, err := s.db.ExecContext(ctx, `UPDATE workflows SET enabled=?, status=?, schedule_revision=schedule_revision+1, updated_at=? WHERE workspace_id=? AND id=?`,
		ev, status, model.NowISO(), wsID, id)
	if err != nil {
		return model.Workflow{}, err
	}
	return s.GetWorkflow(ctx, wsID, id)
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

type BrokenWorkflow struct {
	ID            string
	WorkspaceID   string
	Name          string
	Reason        string
	ManagedModels []string
}

// ListAllEnabledWorkflowsSafe isolates per-workflow snapshot corruption so one
// broken workflow never stops healthy workflows from being scheduled (R2/A2).
func (s *Store) ListAllEnabledWorkflowsSafe(ctx context.Context) ([]model.Workflow, []BrokenWorkflow, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+workflowCols+` FROM workflows WHERE enabled=1 ORDER BY workspace_id, created_at ASC`)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	out := []model.Workflow{}
	broken := []BrokenWorkflow{}
	for rows.Next() {
		var w model.Workflow
		var steps, draftJSON, pubJSON, pubDefsJSON string
		var enabled int
		if serr := rows.Scan(&w.ID, &w.WorkspaceID, &w.Name, &w.Description, &steps, &w.Cron, &w.Time, &w.Timezone, &w.BizDateOffsetDays, &enabled, &w.Status, &w.Revision,
			&w.ScheduleRevision, &draftJSON, &w.DraftRevision, &pubJSON, &pubDefsJSON, &w.PublishedRevision, &w.PublishedAt, &w.CreatedBy, &w.LastRunAt, &w.CreatedAt, &w.UpdatedAt); serr != nil {
			broken = append(broken, BrokenWorkflow{Reason: "读取启用工作流行失败: " + serr.Error()})
			continue
		}
		// Extract managed model refs even if published snapshot is corrupt to prevent duplicate standalone cron triggers.
		var rawSteps []model.WorkflowStep
		_ = json.Unmarshal([]byte(steps), &rawSteps)
		var managed []string
		for _, st := range rawSteps {
			if st.Kind == "model" && st.Ref != "" {
				managed = append(managed, st.Ref)
			}
		}
		if w.ScheduleRevision <= 0 {
			w.ScheduleRevision = 1
		}
		w.Enabled = enabled != 0
		if w.Timezone == "" {
			w.Timezone = "UTC"
		}
		if w.PublishedRevision == 0 && w.Enabled && w.Revision > 0 {
			w.PublishedRevision = w.Revision
		}
		if pubJSON != "" {
			var pub model.Workflow
			if uerr := json.Unmarshal([]byte(pubJSON), &pub); uerr != nil {
				broken = append(broken, BrokenWorkflow{ID: w.ID, WorkspaceID: w.WorkspaceID, Name: w.Name, Reason: "已发布工作流快照损坏: " + uerr.Error(), ManagedModels: managed})
				continue
			}
			w.Name = pub.Name
			w.Description = pub.Description
			if pub.Steps != nil {
				w.Steps = pub.Steps
			}
			w.Cron = pub.Cron
			w.Time = pub.Time
			if pub.Timezone != "" {
				w.Timezone = pub.Timezone
			}
			w.BizDateOffsetDays = pub.BizDateOffsetDays
			if w.PublishedRevision > 0 {
				w.Revision = w.PublishedRevision
			}
		} else {
			w.Steps = rawSteps
		}
		if w.Steps == nil {
			w.Steps = []model.WorkflowStep{}
		}
		if pubDefsJSON != "" {
			var defs publishedDefsSnapshot
			if uerr := json.Unmarshal([]byte(pubDefsJSON), &defs); uerr != nil {
				broken = append(broken, BrokenWorkflow{ID: w.ID, WorkspaceID: w.WorkspaceID, Name: w.Name, Reason: "已发布任务定义快照损坏，拒绝回退至实时定义: " + uerr.Error(), ManagedModels: managed})
				continue
			}
			w.PublishedModels = defs.Models
			w.PublishedSyncJobs = defs.SyncJobs
		}
		out = append(out, w)
	}
	return out, broken, rows.Err()
}

func (s *Store) ListAllEnabledWorkflows(ctx context.Context) ([]model.Workflow, error) {
	healthy, _, err := s.ListAllEnabledWorkflowsSafe(ctx)
	return healthy, err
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
