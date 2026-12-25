package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/model"
)

// PublishReceipt persists an idempotent publish outcome together with the
// canonical request fingerprint so reusing a key with different content fails closed.
type PublishReceipt struct {
	IdempotencyKey string
	WorkspaceID    string
	RequestHash    string
	ResponseJSON   string
	CreatedAt      string
}

// WithTx executes fn inside a single SQLite transaction (WAL + MaxOpenConns=1).
// Any error returned by fn rolls back every write performed on tx.
func (s *Store) WithTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) GetPublishReceiptTx(ctx context.Context, tx *sql.Tx, key string) (PublishReceipt, bool, error) {
	var r PublishReceipt
	err := tx.QueryRowContext(ctx, `SELECT idempotency_key, workspace_id, request_hash, response_json, created_at FROM batch_publish_receipts WHERE idempotency_key=?`, key).
		Scan(&r.IdempotencyKey, &r.WorkspaceID, &r.RequestHash, &r.ResponseJSON, &r.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return r, false, nil
	}
	if err != nil {
		return r, false, err
	}
	return r, true, nil
}

func (s *Store) SavePublishReceiptTx(ctx context.Context, tx *sql.Tx, r PublishReceipt) error {
	now := r.CreatedAt
	if now == "" {
		now = model.NowISO()
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO batch_publish_receipts (idempotency_key, workspace_id, request_hash, response_json, created_at) VALUES (?, ?, ?, ?, ?)`,
		r.IdempotencyKey, r.WorkspaceID, r.RequestHash, r.ResponseJSON, now)
	return err
}

func (s *Store) ListScheduledTasksTx(ctx context.Context, tx *sql.Tx, wsID string) ([]model.ScheduledTask, error) {
	rows, err := tx.QueryContext(ctx, `SELECT `+taskCols+` FROM scheduled_tasks WHERE workspace_id=? ORDER BY created_at ASC`, wsID)
	if err != nil {
		return nil, err
	}
	out := []model.ScheduledTask{}
	for rows.Next() {
		t, err := scanScheduledTask(rows)
		if err != nil {
			_ = rows.Close()
			return nil, err
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()
	for i := range out {
		deps, derr := listTaskDependenciesTx(ctx, tx, out[i].ID)
		if derr != nil {
			return nil, derr
		}
		out[i].Dependencies = deps
	}
	return out, nil
}

func listTaskDependenciesTx(ctx context.Context, tx *sql.Tx, taskID string) ([]model.TaskDependency, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id, workspace_id, task_id, upstream_output_name, upstream_task_id, upstream_asset_id, dep_type, source, ignored, created_at FROM task_dependencies WHERE task_id=? ORDER BY created_at ASC`, taskID)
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

func (s *Store) GetSyncJobTx(ctx context.Context, tx *sql.Tx, wsID, id string) (model.SyncJob, error) {
	row := tx.QueryRowContext(ctx, `SELECT `+syncJobCols+` FROM sync_jobs WHERE workspace_id=? AND id=?`, wsID, id)
	j, err := scanSyncJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return j, ErrNotFound
	}
	return j, err
}

func (s *Store) GetModelTx(ctx context.Context, tx *sql.Tx, wsID, id string) (model.SqlModel, error) {
	row := tx.QueryRowContext(ctx, `SELECT `+modelCols+` FROM models WHERE workspace_id=? AND id=?`, wsID, id)
	m, err := scanModel(row)
	if errors.Is(err, sql.ErrNoRows) {
		return m, ErrNotFound
	}
	return m, err
}

func (s *Store) ListWorkflowsTx(ctx context.Context, tx *sql.Tx, wsID string) ([]model.Workflow, error) {
	rows, err := tx.QueryContext(ctx, `SELECT `+workflowCols+` FROM workflows WHERE workspace_id=? ORDER BY created_at ASC`, wsID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.Workflow{}
	for rows.Next() {
		w, err := decodeWorkflowRow(rows, false)
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

func (s *Store) ListWorkflowCutoversTx(ctx context.Context, tx *sql.Tx, wsID string) ([]model.WorkflowCutover, error) {
	rows, err := tx.QueryContext(ctx, `SELECT workflow_id, workspace_id, mode, actor, acknowledged_diff, in_flight_json, kept_shared_json, cutover_at, shadow_diff_json, updated_at FROM workflow_cutovers WHERE workspace_id=?`, wsID)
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

func (s *Store) UpdateScheduledTaskPublishedTx(ctx context.Context, tx *sql.Tx, t model.ScheduledTask) (model.ScheduledTask, error) {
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
	_, err := tx.ExecContext(ctx, `UPDATE scheduled_tasks SET name=?, output_name=?, cron_spec=?, time_label=?, timezone=?, biz_date_offset_days=?, schedule_mode=?, enabled=?, depends_on_prev=?, first_planned_at=?, max_retries=?, retry_interval_sec=?, timeout_sec=?, max_concurrent=?, empty_policy=?, schedule_revision=schedule_revision+1, published_revision=?, has_unpublished_draft=?, draft_revision=?, published_def_json=?, draft_def_json=?, published_at=?, updated_at=? WHERE workspace_id=? AND id=?`,
		t.Name, t.OutputName, t.Cron, t.Time, t.Timezone, t.BizDateOffsetDays, t.ScheduleMode, en, dop, t.FirstPlannedAt,
		t.MaxRetries, t.RetryIntervalSec, t.TimeoutSec, t.MaxConcurrent, t.EmptyPolicy,
		t.PublishedRevision, hd, t.DraftRevision, string(t.PublishedDef), string(t.DraftDef), t.PublishedAt, now, t.WorkspaceID, t.ID)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.ScheduledTask{}, ErrConflict
		}
		return model.ScheduledTask{}, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM task_dependencies WHERE task_id=?`, t.ID); err != nil {
		return model.ScheduledTask{}, err
	}
	for i := range t.Dependencies {
		d := &t.Dependencies[i]
		if d.ID == "" {
			d.ID = NewID("tdep")
		}
		d.WorkspaceID = t.WorkspaceID
		d.TaskID = t.ID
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
			d.ID, t.WorkspaceID, t.ID, d.UpstreamOutputName, d.UpstreamTaskID, d.UpstreamAssetID, d.DepType, d.Source, ign, now); err != nil {
			return model.ScheduledTask{}, err
		}
	}
	t.ScheduleRevision++
	t.UpdatedAt = now
	return t, nil
}

// UpdateScheduledTaskPublishedCASTx atomically updates a task ONLY if its live
// schedule_revision and draft_revision still match the caller's confirmed snapshot (D4).
func (s *Store) UpdateScheduledTaskPublishedCASTx(ctx context.Context, tx *sql.Tx, t model.ScheduledTask, expectedSchedRev, expectedDraftRev int) (model.ScheduledTask, error) {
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
	res, err := tx.ExecContext(ctx, `UPDATE scheduled_tasks SET name=?, output_name=?, cron_spec=?, time_label=?, timezone=?, biz_date_offset_days=?, schedule_mode=?, enabled=?, depends_on_prev=?, first_planned_at=?, max_retries=?, retry_interval_sec=?, timeout_sec=?, max_concurrent=?, empty_policy=?, schedule_revision=schedule_revision+1, published_revision=?, has_unpublished_draft=?, draft_revision=?, published_def_json=?, draft_def_json=?, published_at=?, updated_at=?
		WHERE workspace_id=? AND id=? AND schedule_revision=? AND draft_revision=?`,
		t.Name, t.OutputName, t.Cron, t.Time, t.Timezone, t.BizDateOffsetDays, t.ScheduleMode, en, dop, t.FirstPlannedAt,
		t.MaxRetries, t.RetryIntervalSec, t.TimeoutSec, t.MaxConcurrent, t.EmptyPolicy,
		t.PublishedRevision, hd, t.DraftRevision, string(t.PublishedDef), string(t.DraftDef), t.PublishedAt, now,
		t.WorkspaceID, t.ID, expectedSchedRev, expectedDraftRev)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.ScheduledTask{}, ErrConflict
		}
		return model.ScheduledTask{}, err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return model.ScheduledTask{}, ErrConflict
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM task_dependencies WHERE task_id=?`, t.ID); err != nil {
		return model.ScheduledTask{}, err
	}
	for i := range t.Dependencies {
		d := &t.Dependencies[i]
		if d.ID == "" {
			d.ID = NewID("tdep")
		}
		d.WorkspaceID = t.WorkspaceID
		d.TaskID = t.ID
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
			d.ID, t.WorkspaceID, t.ID, d.UpstreamOutputName, d.UpstreamTaskID, d.UpstreamAssetID, d.DepType, d.Source, ign, now); err != nil {
			return model.ScheduledTask{}, err
		}
	}
	t.ScheduleRevision = expectedSchedRev + 1
	t.UpdatedAt = now
	return t, nil
}

func (s *Store) ListUnstartedScheduledInstancesTx(ctx context.Context, tx *sql.Tx, wsID, taskID string) ([]model.TaskInstance, error) {
	rows, err := tx.QueryContext(ctx, `SELECT `+taskInstCols+` FROM task_instances WHERE workspace_id=? AND task_id=? AND trigger_kind='schedule' AND is_shadow=0 AND attempt=0 AND started_at='' AND status IN ('waiting_time','waiting_upstream','waiting_resource') ORDER BY planned_at_utc ASC`, wsID, taskID)
	if err != nil {
		return nil, err
	}
	out := []model.TaskInstance{}
	for rows.Next() {
		ti, err := scanTaskInstance(rows)
		if err != nil {
			_ = rows.Close()
			return nil, err
		}
		out = append(out, ti)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()
	for i := range out {
		deps, derr := listTaskInstanceDepsTx(ctx, tx, out[i].ID)
		if derr != nil {
			return nil, derr
		}
		out[i].Dependencies = deps
	}
	return out, nil
}

func listTaskInstanceDepsTx(ctx context.Context, tx *sql.Tx, instID string) ([]model.TaskInstanceDep, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id, instance_id, upstream_instance_id, upstream_task_id, upstream_output_name, upstream_asset_id, dep_type, expected_planned_at_utc, satisfied, bound_version_id, reason FROM task_instance_deps WHERE instance_id=?`, instID)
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

func (s *Store) CancelTaskInstanceTx(ctx context.Context, tx *sql.Tx, id, reason string) error {
	now := model.NowISO()
	_, err := tx.ExecContext(ctx, `UPDATE task_instances SET status='canceled', wait_reason=?, blocking_instance_id='', finished_at=?, updated_at=? WHERE id=? AND attempt=0 AND started_at='' AND status IN ('waiting_time','waiting_upstream','waiting_resource')`,
		reason, now, now, id)
	return err
}

func (s *Store) UpdateUnstartedInstanceInPlaceTx(ctx context.Context, tx *sql.Tx, ti model.TaskInstance, deps []model.TaskInstanceDep) error {
	now := model.NowISO()
	rc := string(ti.RunContext)
	if rc == "" {
		rc = "{}"
	}
	if ti.EmptyPolicy == "" {
		ti.EmptyPolicy = "block"
	}
	if ti.MaxAttempts <= 0 {
		ti.MaxAttempts = 1
	}
	if ti.RetryIntervalSec <= 0 {
		ti.RetryIntervalSec = 30
	}
	_, err := tx.ExecContext(ctx, `UPDATE task_instances SET task_name=?, output_name=?, target_table=?, task_revision=?, instance_def_json=?, biz_date=?, timezone=?, run_context_json=?, empty_policy=?, max_attempts=?, retry_interval_sec=?, status=?, wait_reason=?, blocking_instance_id=?, updated_at=? WHERE id=? AND attempt=0 AND started_at='' AND status IN ('waiting_time','waiting_upstream','waiting_resource')`,
		ti.TaskName, ti.OutputName, ti.TargetTable, ti.TaskRevision, string(ti.InstanceDef), ti.BizDate, ti.Timezone, rc,
		ti.EmptyPolicy, ti.MaxAttempts, ti.RetryIntervalSec, ti.Status, ti.WaitReason, ti.BlockingInstanceID, now, ti.ID)
	if err != nil {
		return err
	}
	return s.ReplaceTaskInstanceDepsTx(ctx, tx, ti.ID, deps)
}

func (s *Store) ListActiveTaskInstancesTx(ctx context.Context, tx *sql.Tx, wsID string) ([]model.TaskInstance, error) {
	rows, err := tx.QueryContext(ctx, `SELECT `+taskInstCols+` FROM task_instances WHERE workspace_id=? AND status IN ('waiting_time','waiting_upstream','waiting_resource','running') ORDER BY planned_at_utc ASC, created_at ASC`, wsID)
	if err != nil {
		return nil, err
	}
	out := []model.TaskInstance{}
	for rows.Next() {
		ti, err := scanTaskInstance(rows)
		if err != nil {
			_ = rows.Close()
			return nil, err
		}
		out = append(out, ti)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()
	for i := range out {
		deps, derr := listTaskInstanceDepsTx(ctx, tx, out[i].ID)
		if derr != nil {
			return nil, derr
		}
		out[i].Dependencies = deps
	}
	return out, nil
}

func (s *Store) GetScheduledTaskInstanceTx(ctx context.Context, tx *sql.Tx, wsID, taskID, plannedAtUTC string) (model.TaskInstance, error) {
	row := tx.QueryRowContext(ctx, `SELECT `+taskInstCols+` FROM task_instances WHERE workspace_id=? AND task_id=? AND planned_at_utc=? AND trigger_kind='schedule' LIMIT 1`, wsID, taskID, plannedAtUTC)
	ti, err := scanTaskInstance(row)
	if errors.Is(err, sql.ErrNoRows) {
		return ti, ErrNotFound
	}
	if err != nil {
		return ti, err
	}
	deps, derr := listTaskInstanceDepsTx(ctx, tx, ti.ID)
	if derr != nil {
		return ti, derr
	}
	ti.Dependencies = deps
	return ti, nil
}

func (s *Store) ReplaceTaskInstanceDepsTx(ctx context.Context, tx *sql.Tx, instID string, deps []model.TaskInstanceDep) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM task_instance_deps WHERE instance_id=?`, instID); err != nil {
		return err
	}
	for i := range deps {
		d := &deps[i]
		if d.ID == "" {
			d.ID = NewID("tindep")
		}
		d.InstanceID = instID
		sat := 0
		if d.Satisfied {
			sat = 1
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO task_instance_deps (id, instance_id, upstream_instance_id, upstream_task_id, upstream_output_name, upstream_asset_id, dep_type, expected_planned_at_utc, satisfied, bound_version_id, reason) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			d.ID, instID, d.UpstreamInstanceID, d.UpstreamTaskID, d.UpstreamOutputName, d.UpstreamAssetID, d.DepType, d.ExpectedPlannedAtUTC, sat, d.BoundVersionID, d.Reason); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) RecordAuditTx(ctx context.Context, tx *sql.Tx, e model.AuditEvent) error {
	if e.ID == "" {
		e.ID = NewID("ev")
	}
	if e.Timestamp == "" {
		e.Timestamp = model.NowISO()
	}
	if e.Level == "" {
		e.Level = "info"
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO audit_events (id, workspace_id, category, level, actor, action, target, duration_ms, detail, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		e.ID, e.WorkspaceID, e.Category, e.Level, e.Actor, e.Action, e.Target, e.DurationMs, e.Detail, e.Timestamp)
	return err
}
