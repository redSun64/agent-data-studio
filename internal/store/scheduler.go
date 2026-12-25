package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/model"
)

const taskCols = `id, workspace_id, kind, ref_id, name, output_id, output_name, cron_spec, time_label, timezone, biz_date_offset_days, schedule_mode, enabled, depends_on_prev, first_planned_at, max_retries, retry_interval_sec, timeout_sec, max_concurrent, empty_policy, schedule_revision, published_revision, has_unpublished_draft, draft_revision, published_def_json, draft_def_json, published_at, created_at, updated_at`

func scanScheduledTask(row interface{ Scan(...any) error }) (model.ScheduledTask, error) {
	var t model.ScheduledTask
	var en, dop, hasDraft int
	var pubDef, draftDef string
	err := row.Scan(&t.ID, &t.WorkspaceID, &t.Kind, &t.RefID, &t.Name, &t.OutputID, &t.OutputName,
		&t.Cron, &t.Time, &t.Timezone, &t.BizDateOffsetDays, &t.ScheduleMode, &en, &dop, &t.FirstPlannedAt,
		&t.MaxRetries, &t.RetryIntervalSec, &t.TimeoutSec, &t.MaxConcurrent, &t.EmptyPolicy, &t.ScheduleRevision,
		&t.PublishedRevision, &hasDraft, &t.DraftRevision, &pubDef, &draftDef, &t.PublishedAt, &t.CreatedAt, &t.UpdatedAt)
	if err != nil {
		return t, err
	}
	t.Enabled = en != 0
	t.DependsOnPrev = dop != 0
	t.HasUnpublishedDraft = hasDraft != 0
	if pubDef != "" {
		t.PublishedDef = json.RawMessage(pubDef)
	}
	if draftDef != "" {
		t.DraftDef = json.RawMessage(draftDef)
		if t.HasUnpublishedDraft {
			var dc model.TaskDraftConfig
			if json.Unmarshal(t.DraftDef, &dc) == nil && dc.Dependencies != nil {
				t.DraftDependencies = dc.Dependencies
			}
		}
	}
	if t.MaxConcurrent <= 0 {
		t.MaxConcurrent = 1
	}
	if t.RetryIntervalSec <= 0 {
		t.RetryIntervalSec = 30
	}
	if t.EmptyPolicy == "" {
		t.EmptyPolicy = "block"
	}
	if t.ScheduleRevision <= 0 {
		t.ScheduleRevision = 1
	}
	return t, nil
}

func (s *Store) ListScheduledTasks(ctx context.Context, wsID string) ([]model.ScheduledTask, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+taskCols+` FROM scheduled_tasks WHERE workspace_id=? ORDER BY created_at ASC`, wsID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.ScheduledTask{}
	for rows.Next() {
		t, err := scanScheduledTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range out {
		if deps, derr := s.ListTaskDependencies(ctx, out[i].ID); derr == nil {
			out[i].Dependencies = deps
		}
	}
	return out, nil
}

func (s *Store) ListAllEnabledScheduledTasks(ctx context.Context) ([]model.ScheduledTask, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+taskCols+` FROM scheduled_tasks WHERE enabled=1 AND published_revision>0 ORDER BY workspace_id, created_at ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.ScheduledTask{}
	for rows.Next() {
		t, err := scanScheduledTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range out {
		if deps, derr := s.ListTaskDependencies(ctx, out[i].ID); derr == nil {
			out[i].Dependencies = deps
		}
	}
	return out, nil
}

func (s *Store) GetScheduledTask(ctx context.Context, wsID, id string) (model.ScheduledTask, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+taskCols+` FROM scheduled_tasks WHERE workspace_id=? AND id=?`, wsID, id)
	t, err := scanScheduledTask(row)
	if errors.Is(err, sql.ErrNoRows) {
		return t, ErrNotFound
	}
	if err != nil {
		return t, err
	}
	if deps, derr := s.ListTaskDependencies(ctx, t.ID); derr == nil {
		t.Dependencies = deps
	}
	return t, nil
}

func (s *Store) GetScheduledTaskByOutputName(ctx context.Context, wsID, outputName string) (model.ScheduledTask, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+taskCols+` FROM scheduled_tasks WHERE workspace_id=? AND lower(output_name)=lower(?)`, wsID, outputName)
	t, err := scanScheduledTask(row)
	if errors.Is(err, sql.ErrNoRows) {
		return t, ErrNotFound
	}
	if err != nil {
		return t, err
	}
	if deps, derr := s.ListTaskDependencies(ctx, t.ID); derr == nil {
		t.Dependencies = deps
	}
	return t, nil
}

func (s *Store) CreateScheduledTask(ctx context.Context, t model.ScheduledTask) (model.ScheduledTask, error) {
	now := model.NowISO()
	if t.ID == "" {
		t.ID = NewID("task")
	}
	if t.OutputID == "" {
		t.OutputID = NewID("out")
	}
	if t.OutputName == "" {
		t.OutputName = t.Name
	}
	if t.Timezone == "" {
		t.Timezone = "Asia/Shanghai"
	}
	if t.ScheduleMode == "" {
		t.ScheduleMode = "cron"
	}
	if t.MaxConcurrent <= 0 {
		t.MaxConcurrent = 1
	}
	if t.TimeoutSec <= 0 {
		t.TimeoutSec = 300
	}
	if t.RetryIntervalSec <= 0 {
		t.RetryIntervalSec = 30
	}
	if t.EmptyPolicy == "" {
		t.EmptyPolicy = "block"
	}
	if t.ScheduleRevision <= 0 {
		t.ScheduleRevision = 1
	}
	en, dop, hd := 0, 0, 0
	if t.Enabled {
		en = 1
	}
	if t.DependsOnPrev {
		dop = 1
	}
	if t.HasUnpublishedDraft {
		hd = 1
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO scheduled_tasks (id, workspace_id, kind, ref_id, name, output_id, output_name, cron_spec, time_label, timezone, biz_date_offset_days, schedule_mode, enabled, depends_on_prev, first_planned_at, max_retries, retry_interval_sec, timeout_sec, max_concurrent, empty_policy, schedule_revision, published_revision, has_unpublished_draft, draft_revision, published_def_json, draft_def_json, published_at, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		t.ID, t.WorkspaceID, t.Kind, t.RefID, t.Name, t.OutputID, t.OutputName,
		t.Cron, t.Time, t.Timezone, t.BizDateOffsetDays, t.ScheduleMode, en, dop, t.FirstPlannedAt,
		t.MaxRetries, t.RetryIntervalSec, t.TimeoutSec, t.MaxConcurrent, t.EmptyPolicy, t.ScheduleRevision,
		t.PublishedRevision, hd, t.DraftRevision, string(t.PublishedDef), string(t.DraftDef), t.PublishedAt, now, now)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.ScheduledTask{}, ErrConflict
		}
		return model.ScheduledTask{}, err
	}
	if t.Dependencies != nil {
		if err := s.ReplaceTaskDependencies(ctx, t.WorkspaceID, t.ID, t.Dependencies); err != nil {
			return model.ScheduledTask{}, err
		}
	}
	t.CreatedAt, t.UpdatedAt = now, now
	return t, nil
}

func (s *Store) UpdateScheduledTask(ctx context.Context, t model.ScheduledTask) (model.ScheduledTask, error) {
	now := model.NowISO()
	en, dop, hd := 0, 0, 0
	if t.Enabled {
		en = 1
	}
	if t.DependsOnPrev {
		dop = 1
	}
	if t.HasUnpublishedDraft {
		hd = 1
	}
	if t.MaxConcurrent <= 0 {
		t.MaxConcurrent = 1
	}
	if t.RetryIntervalSec <= 0 {
		t.RetryIntervalSec = 30
	}
	if t.EmptyPolicy == "" {
		t.EmptyPolicy = "block"
	}
	_, err := s.db.ExecContext(ctx, `UPDATE scheduled_tasks SET name=?, output_name=?, cron_spec=?, time_label=?, timezone=?, biz_date_offset_days=?, schedule_mode=?, enabled=?, depends_on_prev=?, first_planned_at=?, max_retries=?, retry_interval_sec=?, timeout_sec=?, max_concurrent=?, empty_policy=?, schedule_revision=schedule_revision+1, published_revision=?, has_unpublished_draft=?, draft_revision=?, published_def_json=?, draft_def_json=?, published_at=?, updated_at=? WHERE workspace_id=? AND id=?`,
		t.Name, t.OutputName, t.Cron, t.Time, t.Timezone, t.BizDateOffsetDays, t.ScheduleMode, en, dop, t.FirstPlannedAt,
		t.MaxRetries, t.RetryIntervalSec, t.TimeoutSec, t.MaxConcurrent, t.EmptyPolicy,
		t.PublishedRevision, hd, t.DraftRevision, string(t.PublishedDef), string(t.DraftDef), t.PublishedAt, now, t.WorkspaceID, t.ID)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.ScheduledTask{}, ErrConflict
		}
		return model.ScheduledTask{}, err
	}
	if t.Dependencies != nil {
		if err := s.ReplaceTaskDependencies(ctx, t.WorkspaceID, t.ID, t.Dependencies); err != nil {
			return model.ScheduledTask{}, err
		}
	}
	t.ScheduleRevision++
	t.UpdatedAt = now
	return t, nil
}

// SaveTaskDraft updates ONLY draft columns without touching the live planner row,
// published dependencies, or enabled state (F1). Supports optimistic concurrency.
func (s *Store) SaveTaskDraft(ctx context.Context, wsID, id string, draftBytes json.RawMessage, expectedScheduleRev int) (model.ScheduledTask, error) {
	now := model.NowISO()
	var res sql.Result
	var err error
	if expectedScheduleRev > 0 {
		res, err = s.db.ExecContext(ctx, `UPDATE scheduled_tasks SET draft_def_json=?, has_unpublished_draft=1, draft_revision=draft_revision+1, schedule_revision=schedule_revision+1, updated_at=? WHERE workspace_id=? AND id=? AND schedule_revision=?`,
			string(draftBytes), now, wsID, id, expectedScheduleRev)
	} else {
		res, err = s.db.ExecContext(ctx, `UPDATE scheduled_tasks SET draft_def_json=?, has_unpublished_draft=1, draft_revision=draft_revision+1, schedule_revision=schedule_revision+1, updated_at=? WHERE workspace_id=? AND id=?`,
			string(draftBytes), now, wsID, id)
	}
	if err != nil {
		return model.ScheduledTask{}, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		if _, gerr := s.GetScheduledTask(ctx, wsID, id); errors.Is(gerr, ErrNotFound) {
			return model.ScheduledTask{}, ErrNotFound
		}
		return model.ScheduledTask{}, ErrConflict
	}
	return s.GetScheduledTask(ctx, wsID, id)
}

// SetScheduledTaskEnabled ONLY toggles runtime enabled state without activating drafts
// or modifying published schedule columns (F1 / T29).
func (s *Store) SetScheduledTaskEnabled(ctx context.Context, wsID, id string, enabled bool, expectedScheduleRev int) (model.ScheduledTask, error) {
	now := model.NowISO()
	en := 0
	if enabled {
		en = 1
	}
	var res sql.Result
	var err error
	if expectedScheduleRev > 0 {
		if enabled {
			res, err = s.db.ExecContext(ctx, `UPDATE scheduled_tasks SET enabled=?, resumed_at=?, schedule_revision=schedule_revision+1, updated_at=? WHERE workspace_id=? AND id=? AND schedule_revision=?`,
				en, now, now, wsID, id, expectedScheduleRev)
		} else {
			res, err = s.db.ExecContext(ctx, `UPDATE scheduled_tasks SET enabled=?, paused_at=?, schedule_revision=schedule_revision+1, updated_at=? WHERE workspace_id=? AND id=? AND schedule_revision=?`,
				en, now, now, wsID, id, expectedScheduleRev)
		}
	} else {
		if enabled {
			res, err = s.db.ExecContext(ctx, `UPDATE scheduled_tasks SET enabled=?, resumed_at=?, schedule_revision=schedule_revision+1, updated_at=? WHERE workspace_id=? AND id=?`,
				en, now, now, wsID, id)
		} else {
			res, err = s.db.ExecContext(ctx, `UPDATE scheduled_tasks SET enabled=?, paused_at=?, schedule_revision=schedule_revision+1, updated_at=? WHERE workspace_id=? AND id=?`,
				en, now, now, wsID, id)
		}
	}
	if err != nil {
		return model.ScheduledTask{}, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		if _, gerr := s.GetScheduledTask(ctx, wsID, id); errors.Is(gerr, ErrNotFound) {
			return model.ScheduledTask{}, ErrNotFound
		}
		return model.ScheduledTask{}, ErrConflict
	}
	// N07: Record full history of pause/resume intervals so multiple pauses never overwrite earlier gaps.
	if enabled {
		_, _ = s.db.ExecContext(ctx, `UPDATE task_pause_windows SET resumed_at=? WHERE workspace_id=? AND task_id=? AND resumed_at=''`, now, wsID, id)
	} else {
		_, _ = s.db.ExecContext(ctx, `INSERT INTO task_pause_windows (id, workspace_id, task_id, paused_at, resumed_at) VALUES (?, ?, ?, ?, '')`,
			NewID("pw"), wsID, id, now)
	}
	return s.GetScheduledTask(ctx, wsID, id)
}

func (s *Store) DeleteScheduledTask(ctx context.Context, wsID, id string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM scheduled_tasks WHERE workspace_id=? AND id=?`, wsID, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) ListTaskDependencies(ctx context.Context, taskID string) ([]model.TaskDependency, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, workspace_id, task_id, upstream_output_name, upstream_task_id, upstream_asset_id, dep_type, source, ignored, created_at FROM task_dependencies WHERE task_id=? ORDER BY created_at ASC`, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.TaskDependency{}
	for rows.Next() {
		var d model.TaskDependency
		var ign int
		if err := rows.Scan(&d.ID, &d.WorkspaceID, &d.TaskID, &d.UpstreamOutputName, &d.UpstreamTaskID, &d.UpstreamAssetID, &d.DepType, &d.Source, &ign, &d.CreatedAt); err != nil {
			return nil, err
		}
		d.Ignored = ign != 0
		out = append(out, d)
	}
	return out, rows.Err()
}

func (s *Store) ReplaceTaskDependencies(ctx context.Context, wsID, taskID string, deps []model.TaskDependency) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `DELETE FROM task_dependencies WHERE task_id=?`, taskID); err != nil {
		return err
	}
	now := model.NowISO()
	for _, d := range deps {
		if d.ID == "" {
			d.ID = NewID("tdep")
		}
		if d.DepType == "" {
			d.DepType = "same_cycle"
		}
		if d.Source == "" {
			d.Source = "manual"
		}
		ign := 0
		if d.Ignored {
			ign = 1
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO task_dependencies (id, workspace_id, task_id, upstream_output_name, upstream_task_id, upstream_asset_id, dep_type, source, ignored, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			d.ID, wsID, taskID, d.UpstreamOutputName, d.UpstreamTaskID, d.UpstreamAssetID, d.DepType, d.Source, ign, now); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) ListTaskConsumers(ctx context.Context, wsID, upstreamTaskID string) ([]model.ScheduledTask, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT t.`+strings.ReplaceAll(taskCols, ", ", ", t.")+` FROM scheduled_tasks t JOIN task_dependencies d ON d.task_id = t.id WHERE t.workspace_id=? AND d.upstream_task_id=? AND d.ignored=0`, wsID, upstreamTaskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.ScheduledTask{}
	for rows.Next() {
		t, err := scanScheduledTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// ---------- Task Instances ----------

const taskInstCols = `id, workspace_id, task_id, task_name, task_kind, output_id, output_name, target_table, task_revision, instance_def_json, trigger_kind, manual_mode, empty_policy, planned_at_utc, biz_date, timezone, run_context_json, status, wait_reason, blocking_instance_id, attempt, max_attempts, retry_interval_sec, next_retry_at, has_start_state, start_watermark, start_asset_id, output_asset_id, output_version_id, no_new_version, run_id, batch_id, idempotency_key, is_shadow, error, log_text, started_at, finished_at, duration_ms, created_at, updated_at`

func scanTaskInstance(row interface{ Scan(...any) error }) (model.TaskInstance, error) {
	var ti model.TaskInstance
	var rc, instDef string
	var hasStart, noNew, isShadow int
	err := row.Scan(&ti.ID, &ti.WorkspaceID, &ti.TaskID, &ti.TaskName, &ti.TaskKind, &ti.OutputID, &ti.OutputName, &ti.TargetTable,
		&ti.TaskRevision, &instDef, &ti.TriggerKind, &ti.ManualMode, &ti.EmptyPolicy, &ti.PlannedAtUTC, &ti.BizDate, &ti.Timezone, &rc,
		&ti.Status, &ti.WaitReason, &ti.BlockingInstanceID, &ti.Attempt, &ti.MaxAttempts, &ti.RetryIntervalSec, &ti.NextRetryAt,
		&hasStart, &ti.StartWatermark, &ti.StartAssetID, &ti.OutputAssetID, &ti.OutputVersionID, &noNew,
		&ti.RunID, &ti.BatchID, &ti.IdempotencyKey, &isShadow, &ti.Error, &ti.LogText, &ti.StartedAt, &ti.FinishedAt, &ti.DurationMs,
		&ti.CreatedAt, &ti.UpdatedAt)
	if err != nil {
		return ti, err
	}
	if instDef != "" {
		ti.InstanceDef = json.RawMessage(instDef)
	}
	if rc != "" && rc != "{}" {
		ti.RunContext = json.RawMessage(rc)
	}
	if ti.EmptyPolicy == "" {
		ti.EmptyPolicy = "block"
	}
	ti.HasStartState = hasStart != 0
	ti.NoNewVersion = noNew != 0
	ti.IsShadow = isShadow != 0
	return ti, nil
}

// CreateTaskInstanceWithDeps inserts one instance and all its dependency edges
// atomically in a single SQLite transaction (no half-created zero-dep instances!).
func (s *Store) CreateTaskInstanceWithDeps(ctx context.Context, ti model.TaskInstance, deps []model.TaskInstanceDep) (model.TaskInstance, bool, error) {
	now := model.NowISO()
	if ti.ID == "" {
		ti.ID = NewID("tinst")
	}
	if ti.Status == "" {
		ti.Status = "waiting_time"
	}
	if ti.MaxAttempts <= 0 {
		ti.MaxAttempts = 1
	}
	if ti.RetryIntervalSec <= 0 {
		ti.RetryIntervalSec = 30
	}
	if ti.EmptyPolicy == "" {
		ti.EmptyPolicy = "block"
	}
	rc := string(ti.RunContext)
	if rc == "" {
		rc = "{}"
	}
	hs, nn, sh := 0, 0, 0
	if ti.HasStartState {
		hs = 1
	}
	if ti.NoNewVersion {
		nn = 1
	}
	if ti.IsShadow {
		sh = 1
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.TaskInstance{}, false, err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO task_instances (id, workspace_id, task_id, task_name, task_kind, output_id, output_name, target_table, task_revision, instance_def_json, trigger_kind, manual_mode, empty_policy, planned_at_utc, biz_date, timezone, run_context_json, status, wait_reason, blocking_instance_id, attempt, max_attempts, retry_interval_sec, next_retry_at, has_start_state, start_watermark, start_asset_id, output_asset_id, output_version_id, no_new_version, run_id, batch_id, idempotency_key, is_shadow, error, log_text, started_at, finished_at, duration_ms, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		ti.ID, ti.WorkspaceID, ti.TaskID, ti.TaskName, ti.TaskKind, ti.OutputID, ti.OutputName, ti.TargetTable,
		ti.TaskRevision, string(ti.InstanceDef), ti.TriggerKind, ti.ManualMode, ti.EmptyPolicy, ti.PlannedAtUTC, ti.BizDate, ti.Timezone, rc,
		ti.Status, ti.WaitReason, ti.BlockingInstanceID, ti.Attempt, ti.MaxAttempts, ti.RetryIntervalSec, ti.NextRetryAt,
		hs, ti.StartWatermark, ti.StartAssetID, ti.OutputAssetID, ti.OutputVersionID, nn,
		ti.RunID, ti.BatchID, ti.IdempotencyKey, sh, ti.Error, ti.LogText, ti.StartedAt, ti.FinishedAt, ti.DurationMs, now, now)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			_ = tx.Rollback()
			if ti.TriggerKind == "schedule" {
				if existing, gerr := s.GetScheduledTaskInstance(ctx, ti.WorkspaceID, ti.TaskID, ti.PlannedAtUTC); gerr == nil {
					return existing, false, nil
				}
			}
			if ti.IdempotencyKey != "" {
				if existing, gerr := s.GetTaskInstanceByIdempotency(ctx, ti.WorkspaceID, ti.IdempotencyKey); gerr == nil {
					return existing, false, nil
				}
			}
			return model.TaskInstance{}, false, ErrConflict
		}
		return model.TaskInstance{}, false, err
	}
	for i := range deps {
		d := &deps[i]
		if d.ID == "" {
			d.ID = NewID("tindep")
		}
		d.InstanceID = ti.ID
		sat := 0
		if d.Satisfied {
			sat = 1
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO task_instance_deps (id, instance_id, upstream_instance_id, upstream_task_id, upstream_output_name, upstream_asset_id, dep_type, expected_planned_at_utc, satisfied, bound_version_id, reason) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			d.ID, ti.ID, d.UpstreamInstanceID, d.UpstreamTaskID, d.UpstreamOutputName, d.UpstreamAssetID, d.DepType, d.ExpectedPlannedAtUTC, sat, d.BoundVersionID, d.Reason); err != nil {
			return model.TaskInstance{}, false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return model.TaskInstance{}, false, err
	}
	ti.Dependencies = deps
	ti.CreatedAt, ti.UpdatedAt = now, now
	return ti, true, nil
}

func (s *Store) CreateTaskInstance(ctx context.Context, ti model.TaskInstance) (model.TaskInstance, bool, error) {
	return s.CreateTaskInstanceWithDeps(ctx, ti, ti.Dependencies)
}

func (s *Store) GetTaskInstance(ctx context.Context, wsID, id string) (model.TaskInstance, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+taskInstCols+` FROM task_instances WHERE workspace_id=? AND id=?`, wsID, id)
	ti, err := scanTaskInstance(row)
	if errors.Is(err, sql.ErrNoRows) {
		return ti, ErrNotFound
	}
	if err != nil {
		return ti, err
	}
	if deps, derr := s.ListTaskInstanceDeps(ctx, ti.ID); derr == nil {
		ti.Dependencies = deps
	}
	return ti, nil
}

func (s *Store) GetScheduledTaskInstance(ctx context.Context, wsID, taskID, plannedAtUTC string) (model.TaskInstance, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+taskInstCols+` FROM task_instances WHERE workspace_id=? AND task_id=? AND planned_at_utc=? AND trigger_kind='schedule' LIMIT 1`, wsID, taskID, plannedAtUTC)
	ti, err := scanTaskInstance(row)
	if errors.Is(err, sql.ErrNoRows) {
		return ti, ErrNotFound
	}
	if err != nil {
		return ti, err
	}
	if deps, derr := s.ListTaskInstanceDeps(ctx, ti.ID); derr == nil {
		ti.Dependencies = deps
	}
	return ti, nil
}

func (s *Store) GetTaskInstanceByIdempotency(ctx context.Context, wsID, key string) (model.TaskInstance, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+taskInstCols+` FROM task_instances WHERE workspace_id=? AND idempotency_key=? LIMIT 1`, wsID, key)
	ti, err := scanTaskInstance(row)
	if errors.Is(err, sql.ErrNoRows) {
		return ti, ErrNotFound
	}
	if err != nil {
		return ti, err
	}
	if deps, derr := s.ListTaskInstanceDeps(ctx, ti.ID); derr == nil {
		ti.Dependencies = deps
	}
	return ti, nil
}

func (s *Store) UpdateTaskInstance(ctx context.Context, ti model.TaskInstance) error {
	hs, nn, sh := 0, 0, 0
	if ti.HasStartState {
		hs = 1
	}
	if ti.NoNewVersion {
		nn = 1
	}
	if ti.IsShadow {
		sh = 1
	}
	_, err := s.db.ExecContext(ctx, `UPDATE task_instances SET status=?, wait_reason=?, blocking_instance_id=?, attempt=?, max_attempts=?, next_retry_at=?, has_start_state=?, start_watermark=?, start_asset_id=?, output_asset_id=?, output_version_id=?, no_new_version=?, run_id=?, batch_id=?, is_shadow=?, error=?, log_text=?, started_at=?, finished_at=?, duration_ms=?, updated_at=? WHERE id=?`,
		ti.Status, ti.WaitReason, ti.BlockingInstanceID, ti.Attempt, ti.MaxAttempts, ti.NextRetryAt, hs, ti.StartWatermark, ti.StartAssetID,
		ti.OutputAssetID, ti.OutputVersionID, nn, ti.RunID, ti.BatchID, sh, ti.Error, ti.LogText, ti.StartedAt, ti.FinishedAt, ti.DurationMs, model.NowISO(), ti.ID)
	return err
}

// CancelUnstartedInstancesForTask cancels unstarted scheduled instances of a task
// when its published schedule changes, preserving history, running, and retrying instances (U2).
func (s *Store) CancelUnstartedInstancesForTask(ctx context.Context, wsID, taskID, reason string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM task_instances WHERE workspace_id=? AND task_id=? AND trigger_kind='schedule' AND attempt=0 AND started_at='' AND status IN ('waiting_time','waiting_upstream','waiting_resource')`, wsID, taskID)
	if err != nil {
		return nil, err
	}
	ids := []string{}
	for rows.Next() {
		var id string
		if serr := rows.Scan(&id); serr == nil {
			ids = append(ids, id)
		}
	}
	_ = rows.Close()
	if len(ids) == 0 {
		return ids, nil
	}
	now := model.NowISO()
	for _, id := range ids {
		_, _ = s.db.ExecContext(ctx, `UPDATE task_instances SET status='canceled', wait_reason=?, blocking_instance_id='', finished_at=?, updated_at=? WHERE id=? AND status IN ('waiting_time','waiting_upstream','waiting_resource')`,
			reason, now, now, id)
	}
	return ids, nil
}

// MarkTaskInstancesShadow isolates unstarted scheduled instances as shadow records (U4).
func (s *Store) MarkTaskInstancesShadow(ctx context.Context, wsID, taskID string) error {
	now := model.NowISO()
	_, err := s.db.ExecContext(ctx, `UPDATE task_instances SET is_shadow=1, wait_reason=CASE WHEN status='waiting_time' THEN '影子对比计划（不执行生产）' ELSE wait_reason END, updated_at=? WHERE workspace_id=? AND task_id=? AND trigger_kind='schedule' AND attempt=0 AND started_at='' AND status IN ('waiting_time','waiting_upstream','waiting_resource')`,
		now, wsID, taskID)
	return err
}

// DeleteFutureShadowInstances removes unstarted shadow comparison instances at or after
// the cutover instant so the first formal planned point after cutover materializes cleanly (U4).
func (s *Store) DeleteFutureShadowInstances(ctx context.Context, wsID string, taskIDs []string, fromUTC string) error {
	for _, taskID := range taskIDs {
		rows, err := s.db.QueryContext(ctx, `SELECT id FROM task_instances WHERE workspace_id=? AND task_id=? AND is_shadow=1 AND trigger_kind='schedule' AND attempt=0 AND started_at='' AND status IN ('waiting_time','waiting_upstream','waiting_resource') AND planned_at_utc >= ?`, wsID, taskID, fromUTC)
		if err != nil {
			continue
		}
		ids := []string{}
		for rows.Next() {
			var id string
			if rows.Scan(&id) == nil {
				ids = append(ids, id)
			}
		}
		_ = rows.Close()
		for _, id := range ids {
			_, _ = s.db.ExecContext(ctx, `DELETE FROM task_instance_deps WHERE instance_id=? OR upstream_instance_id=?`, id, id)
			_, _ = s.db.ExecContext(ctx, `DELETE FROM task_instances WHERE id=? AND is_shadow=1`, id)
		}
	}
	return nil
}

func (s *Store) SaveBatchPublishReceipt(ctx context.Context, key, wsID, respJSON string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO batch_publish_receipts (idempotency_key, workspace_id, response_json, created_at) VALUES (?, ?, ?, ?) ON CONFLICT(idempotency_key) DO UPDATE SET response_json=excluded.response_json`,
		key, wsID, respJSON, model.NowISO())
	return err
}

func (s *Store) GetBatchPublishReceipt(ctx context.Context, key string) (string, bool, error) {
	var resp string
	err := s.db.QueryRowContext(ctx, `SELECT response_json FROM batch_publish_receipts WHERE idempotency_key=?`, key).Scan(&resp)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return resp, true, nil
}

func (s *Store) ListTaskInstances(ctx context.Context, wsID, taskID, bizDate, status, trigger string, limit int) ([]model.TaskInstance, error) {
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	where := []string{"workspace_id=?"}
	args := []any{wsID}
	if taskID != "" {
		where = append(where, "task_id=?")
		args = append(args, taskID)
	}
	if bizDate != "" {
		where = append(where, "biz_date=?")
		args = append(args, bizDate)
	}
	if status != "" && status != "all" {
		where = append(where, "status=?")
		args = append(args, status)
	}
	if trigger != "" && trigger != "all" {
		where = append(where, "trigger_kind=?")
		args = append(args, trigger)
	}
	args = append(args, limit)
	rows, err := s.db.QueryContext(ctx, `SELECT `+taskInstCols+` FROM task_instances WHERE `+strings.Join(where, " AND ")+` ORDER BY planned_at_utc DESC, created_at DESC LIMIT ?`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.TaskInstance{}
	for rows.Next() {
		ti, err := scanTaskInstance(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ti)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range out {
		if deps, derr := s.ListTaskInstanceDeps(ctx, out[i].ID); derr == nil {
			out[i].Dependencies = deps
		}
	}
	return out, nil
}

func (s *Store) ListActiveTaskInstances(ctx context.Context) ([]model.TaskInstance, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+taskInstCols+` FROM task_instances WHERE status IN ('waiting_time','waiting_upstream','waiting_resource','running') ORDER BY planned_at_utc ASC, created_at ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.TaskInstance{}
	for rows.Next() {
		ti, err := scanTaskInstance(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ti)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range out {
		if deps, derr := s.ListTaskInstanceDeps(ctx, out[i].ID); derr == nil {
			out[i].Dependencies = deps
		}
	}
	return out, nil
}

func (s *Store) ListTaskInstanceDeps(ctx context.Context, instID string) ([]model.TaskInstanceDep, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, instance_id, upstream_instance_id, upstream_task_id, upstream_output_name, upstream_asset_id, dep_type, expected_planned_at_utc, satisfied, bound_version_id, reason FROM task_instance_deps WHERE instance_id=?`, instID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.TaskInstanceDep{}
	for rows.Next() {
		var d model.TaskInstanceDep
		var sat int
		if err := rows.Scan(&d.ID, &d.InstanceID, &d.UpstreamInstanceID, &d.UpstreamTaskID, &d.UpstreamOutputName, &d.UpstreamAssetID, &d.DepType, &d.ExpectedPlannedAtUTC, &sat, &d.BoundVersionID, &d.Reason); err != nil {
			return nil, err
		}
		d.Satisfied = sat != 0
		out = append(out, d)
	}
	return out, rows.Err()
}

// ListDownstreamTaskInstances finds all task instances directly depending on upstreamInstanceID (bidirectional DAG / T35).
func (s *Store) ListDownstreamTaskInstances(ctx context.Context, wsID, upstreamInstanceID string, limit int) ([]model.TaskInstance, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT ti.`+strings.ReplaceAll(taskInstCols, ", ", ", ti.")+` FROM task_instances ti JOIN task_instance_deps d ON d.instance_id = ti.id WHERE ti.workspace_id=? AND d.upstream_instance_id=? ORDER BY ti.planned_at_utc ASC LIMIT ?`, wsID, upstreamInstanceID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.TaskInstance{}
	for rows.Next() {
		ti, err := scanTaskInstance(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ti)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range out {
		if deps, derr := s.ListTaskInstanceDeps(ctx, out[i].ID); derr == nil {
			out[i].Dependencies = deps
		}
	}
	return out, nil
}

func (s *Store) ReplaceTaskInstanceDeps(ctx context.Context, instID string, deps []model.TaskInstanceDep) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `DELETE FROM task_instance_deps WHERE instance_id=?`, instID); err != nil {
		return err
	}
	for _, d := range deps {
		if d.ID == "" {
			d.ID = NewID("tindep")
		}
		sat := 0
		if d.Satisfied {
			sat = 1
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO task_instance_deps (id, instance_id, upstream_instance_id, upstream_task_id, upstream_output_name, upstream_asset_id, dep_type, expected_planned_at_utc, satisfied, bound_version_id, reason) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			d.ID, instID, d.UpstreamInstanceID, d.UpstreamTaskID, d.UpstreamOutputName, d.UpstreamAssetID, d.DepType, d.ExpectedPlannedAtUTC, sat, d.BoundVersionID, d.Reason); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) GetSchedulerCursor(ctx context.Context, wsID string) (string, error) {
	var v string
	err := s.db.QueryRowContext(ctx, `SELECT last_planned_utc FROM scheduler_cursors WHERE workspace_id=?`, wsID).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return v, err
}

func (s *Store) SetSchedulerCursor(ctx context.Context, wsID, lastPlannedUTC string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO scheduler_cursors (workspace_id, last_planned_utc, updated_at) VALUES (?, ?, ?) ON CONFLICT(workspace_id) DO UPDATE SET last_planned_utc=excluded.last_planned_utc, updated_at=excluded.updated_at`,
		wsID, lastPlannedUTC, model.NowISO())
	return err
}

// AdvanceSchedulerCursor updates the planning watermark monotonically so a
// concurrent/older tick can NEVER move the cursor backwards (U2 determinism).
func (s *Store) AdvanceSchedulerCursor(ctx context.Context, wsID, nextUTC string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO scheduler_cursors (workspace_id, last_planned_utc, updated_at) VALUES (?, ?, ?)
		ON CONFLICT(workspace_id) DO UPDATE SET last_planned_utc=excluded.last_planned_utc, updated_at=excluded.updated_at
		WHERE scheduler_cursors.last_planned_utc = '' OR excluded.last_planned_utc > scheduler_cursors.last_planned_utc`,
		wsID, nextUTC, model.NowISO())
	return err
}

func (s *Store) GetWorkflowCutover(ctx context.Context, wfID string) (model.WorkflowCutover, error) {
	var c model.WorkflowCutover
	var diff, inFlight, keptShared string
	var ack int
	err := s.db.QueryRowContext(ctx, `SELECT workflow_id, workspace_id, mode, actor, acknowledged_diff, in_flight_json, kept_shared_json, cutover_at, shadow_diff_json, updated_at FROM workflow_cutovers WHERE workflow_id=?`, wfID).
		Scan(&c.WorkflowID, &c.WorkspaceID, &c.Mode, &c.Actor, &ack, &inFlight, &keptShared, &c.CutoverAt, &diff, &c.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return model.WorkflowCutover{WorkflowID: wfID, Mode: "legacy"}, nil
	}
	c.AcknowledgedDiff = ack != 0
	if diff != "" {
		c.ShadowDiff = json.RawMessage(diff)
	}
	if inFlight != "" {
		c.InFlightJSON = json.RawMessage(inFlight)
	}
	if keptShared != "" {
		c.KeptSharedJSON = json.RawMessage(keptShared)
	}
	return c, err
}

func (s *Store) ListWorkflowCutovers(ctx context.Context, wsID string) ([]model.WorkflowCutover, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT workflow_id, workspace_id, mode, actor, acknowledged_diff, in_flight_json, kept_shared_json, cutover_at, shadow_diff_json, updated_at FROM workflow_cutovers WHERE workspace_id=?`, wsID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.WorkflowCutover{}
	for rows.Next() {
		var c model.WorkflowCutover
		var diff, inFlight, keptShared string
		var ack int
		if err := rows.Scan(&c.WorkflowID, &c.WorkspaceID, &c.Mode, &c.Actor, &ack, &inFlight, &keptShared, &c.CutoverAt, &diff, &c.UpdatedAt); err != nil {
			return nil, err
		}
		c.AcknowledgedDiff = ack != 0
		if diff != "" {
			c.ShadowDiff = json.RawMessage(diff)
		}
		if inFlight != "" {
			c.InFlightJSON = json.RawMessage(inFlight)
		}
		if keptShared != "" {
			c.KeptSharedJSON = json.RawMessage(keptShared)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *Store) UpsertWorkflowCutover(ctx context.Context, c model.WorkflowCutover) error {
	if c.Mode == "" {
		c.Mode = "legacy"
	}
	ack := 0
	if c.AcknowledgedDiff {
		ack = 1
	}
	inFlight := string(c.InFlightJSON)
	if inFlight == "" {
		inFlight = "[]"
	}
	keptShared := string(c.KeptSharedJSON)
	if keptShared == "" {
		keptShared = "[]"
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO workflow_cutovers (workflow_id, workspace_id, mode, actor, acknowledged_diff, in_flight_json, kept_shared_json, cutover_at, shadow_diff_json, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(workflow_id) DO UPDATE SET mode=excluded.mode, actor=excluded.actor, acknowledged_diff=excluded.acknowledged_diff, in_flight_json=excluded.in_flight_json, kept_shared_json=excluded.kept_shared_json, cutover_at=excluded.cutover_at, shadow_diff_json=excluded.shadow_diff_json, updated_at=excluded.updated_at`,
		c.WorkflowID, c.WorkspaceID, c.Mode, c.Actor, ack, inFlight, keptShared, c.CutoverAt, string(c.ShadowDiff), model.NowISO())
	return err
}
