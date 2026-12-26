package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/model"
)

// DagsterRelease stores an immutable published workspace orchestration snapshot.
type DagsterRelease struct {
	ID            string          `json:"releaseId"`
	WorkspaceID   string          `json:"workspaceId"`
	Seq           int             `json:"seq"`
	Status        string          `json:"status"` // candidate | probe_ok | active | superseded | failed | sync_pending
	BaseReleaseID string          `json:"baseReleaseId,omitempty"`
	Snapshot      json.RawMessage `json:"snapshot"`
	Diff          json.RawMessage `json:"diff,omitempty"`
	Actor         string          `json:"actor,omitempty"`
	ProbeError    string          `json:"probeError,omitempty"`
	DagsterLoaded bool            `json:"dagsterLoaded"`
	CreatedAt     string          `json:"createdAt"`
	ActivatedAt   string          `json:"activatedAt,omitempty"`
	UpdatedAt     string          `json:"updatedAt"`
}

// DagsterState tracks workspace-level active / pending / loaded release pointers.
type DagsterState struct {
	WorkspaceID        string `json:"workspaceId"`
	ActiveReleaseID    string `json:"activeReleaseId"`
	PendingCandidateID string `json:"pendingCandidateId"`
	LoadedReleaseID    string `json:"loadedReleaseId"`
	LastSyncAt         string `json:"lastSyncAt,omitempty"`
	LastSyncError      string `json:"lastSyncError,omitempty"`
	UpdatedAt          string `json:"updatedAt"`
}

// DagsterExecution is the durable idempotent execution ledger per node exec_key.
type DagsterExecution struct {
	ExecKey         string          `json:"execKey"`
	WorkspaceID     string          `json:"workspaceId"`
	ReleaseID       string          `json:"releaseId"`
	TaskID          string          `json:"taskId"`
	TaskName        string          `json:"taskName"`
	TaskKind        string          `json:"taskKind"`
	TaskRevision    int             `json:"taskRevision"`
	DagsterRunID    string          `json:"dagsterRunId"`
	LogicalPeriod   string          `json:"logicalPeriod"`
	BizDate         string          `json:"bizDate"`
	Timezone        string          `json:"timezone"`
	TriggerKind     string          `json:"triggerKind"`
	SourceExecKey   string          `json:"sourceExecKey,omitempty"`
	Attempt         int             `json:"attempt"`
	Status          string          `json:"status"` // running | success | failed
	HasStartState   bool            `json:"hasStartState"`
	StartWatermark  string          `json:"startWatermark,omitempty"`
	StartAssetID    string          `json:"startAssetId,omitempty"`
	BoundInputs     json.RawMessage `json:"boundInputs,omitempty"`
	OutputAssetID   string          `json:"outputAssetId,omitempty"`
	OutputVersionID string          `json:"outputVersionId,omitempty"`
	Outputs         json.RawMessage `json:"outputs,omitempty"`
	RowCount        int64           `json:"rowCount"`
	NoNewVersion    bool            `json:"noNewVersion"`
	BatchID         string          `json:"batchId,omitempty"`
	Error           string          `json:"error,omitempty"`
	LogText         string          `json:"logText,omitempty"`
	StartedAt       string          `json:"startedAt,omitempty"`
	FinishedAt      string          `json:"finishedAt,omitempty"`
	DurationMs      int64           `json:"durationMs"`
	IsHistorical    bool            `json:"isHistorical,omitempty"`
	CreatedAt       string          `json:"createdAt"`
	UpdatedAt       string          `json:"updatedAt"`
}

// DagsterRunLink maps a Dagster runId to Studio task/request context.
type DagsterRunLink struct {
	DagsterRunID  string   `json:"dagsterRunId"`
	WorkspaceID   string   `json:"workspaceId"`
	ReleaseID     string   `json:"releaseId"`
	TaskID        string   `json:"taskId"`
	TaskIDs       []string `json:"taskIds,omitempty"`
	ExecKey       string   `json:"execKey"`
	LogicalPeriod string   `json:"logicalPeriod"`
	BizDate       string   `json:"bizDate"`
	TriggerKind   string   `json:"triggerKind"`
	ManualMode    string   `json:"manualMode"`
	SourceRunID   string   `json:"sourceRunId,omitempty"`
	RequestID     string   `json:"requestId,omitempty"`
	LaunchKey     string   `json:"launchKey,omitempty"`
	JobName       string   `json:"jobName,omitempty"`
	Status        string   `json:"status"`
	CreatedAt     string   `json:"createdAt"`
	UpdatedAt     string   `json:"updatedAt"`
}

func scanDagsterRelease(row interface{ Scan(...any) error }) (DagsterRelease, error) {
	var r DagsterRelease
	var snap, diff string
	var loaded int
	if err := row.Scan(&r.ID, &r.WorkspaceID, &r.Seq, &r.Status, &r.BaseReleaseID, &snap, &diff, &r.Actor, &r.ProbeError, &loaded, &r.CreatedAt, &r.ActivatedAt, &r.UpdatedAt); err != nil {
		return r, err
	}
	r.Snapshot = json.RawMessage(snap)
	if diff != "" {
		r.Diff = json.RawMessage(diff)
	}
	r.DagsterLoaded = loaded != 0
	return r, nil
}

const dagsterReleaseCols = `id, workspace_id, seq, status, base_release_id, snapshot_json, diff_json, actor, probe_error, dagster_loaded, created_at, activated_at, updated_at`

func (s *Store) NextDagsterReleaseSeq(ctx context.Context, wsID string) (int, error) {
	var seq int
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) + 1 FROM dagster_releases WHERE workspace_id=?`, wsID).Scan(&seq)
	return seq, err
}

func (s *Store) CreateDagsterRelease(ctx context.Context, r DagsterRelease) (DagsterRelease, error) {
	now := model.NowISO()
	if r.ID == "" {
		r.ID = NewID("rel")
	}
	if r.Seq <= 0 {
		seq, err := s.NextDagsterReleaseSeq(ctx, r.WorkspaceID)
		if err != nil {
			return r, err
		}
		r.Seq = seq
	}
	if r.Status == "" {
		r.Status = "candidate"
	}
	diffStr := string(r.Diff)
	if diffStr == "" {
		diffStr = "{}"
	}
	loaded := 0
	if r.DagsterLoaded {
		loaded = 1
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO dagster_releases (id, workspace_id, seq, status, base_release_id, snapshot_json, diff_json, actor, probe_error, dagster_loaded, created_at, activated_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		r.ID, r.WorkspaceID, r.Seq, r.Status, r.BaseReleaseID, string(r.Snapshot), diffStr, r.Actor, r.ProbeError, loaded, now, r.ActivatedAt, now)
	if err != nil {
		return r, err
	}
	r.CreatedAt, r.UpdatedAt = now, now
	return r, nil
}

func (s *Store) GetDagsterRelease(ctx context.Context, releaseID string) (DagsterRelease, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+dagsterReleaseCols+` FROM dagster_releases WHERE id=?`, releaseID)
	r, err := scanDagsterRelease(row)
	if errors.Is(err, sql.ErrNoRows) {
		return r, ErrNotFound
	}
	return r, err
}

func (s *Store) ListDagsterReleases(ctx context.Context, wsID string, limit int) ([]DagsterRelease, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+dagsterReleaseCols+` FROM dagster_releases WHERE workspace_id=? ORDER BY seq DESC LIMIT ?`, wsID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []DagsterRelease{}
	for rows.Next() {
		r, err := scanDagsterRelease(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) UpdateDagsterReleaseProbe(ctx context.Context, releaseID string, ok bool, probeErr string) error {
	now := model.NowISO()
	status := "probe_ok"
	if !ok {
		status = "failed"
	}
	_, err := s.db.ExecContext(ctx, `UPDATE dagster_releases SET status=?, probe_error=?, updated_at=? WHERE id=? AND status IN ('candidate', 'probe_ok')`, status, probeErr, now, releaseID)
	return err
}

func (s *Store) UpdateDagsterReleaseStatus(ctx context.Context, releaseID, status string, loaded bool, syncErr string) error {
	now := model.NowISO()
	lv := 0
	if loaded {
		lv = 1
	}
	_, err := s.db.ExecContext(ctx, `UPDATE dagster_releases SET status=?, dagster_loaded=?, probe_error=?, updated_at=? WHERE id=?`, status, lv, syncErr, now, releaseID)
	return err
}

func (s *Store) MarkDagsterReleaseActiveTx(ctx context.Context, tx *sql.Tx, wsID, releaseID string) error {
	now := model.NowISO()
	if _, err := tx.ExecContext(ctx, `UPDATE dagster_releases SET status='superseded', updated_at=? WHERE workspace_id=? AND status IN ('active', 'sync_pending') AND id<>?`, now, wsID, releaseID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE dagster_releases SET status='active', activated_at=?, updated_at=? WHERE id=? AND workspace_id=?`, now, now, releaseID, wsID); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO dagster_state (workspace_id, active_release_id, pending_candidate_id, loaded_release_id, last_sync_at, last_sync_error, updated_at)
		VALUES (?, ?, '', '', '', '', ?)
		ON CONFLICT(workspace_id) DO UPDATE SET active_release_id=excluded.active_release_id, pending_candidate_id='', updated_at=excluded.updated_at`,
		wsID, releaseID, now)
	return err
}

func (s *Store) GetDagsterState(ctx context.Context, wsID string) (DagsterState, error) {
	var st DagsterState
	err := s.db.QueryRowContext(ctx, `SELECT workspace_id, active_release_id, pending_candidate_id, loaded_release_id, last_sync_at, last_sync_error, updated_at FROM dagster_state WHERE workspace_id=?`, wsID).
		Scan(&st.WorkspaceID, &st.ActiveReleaseID, &st.PendingCandidateID, &st.LoadedReleaseID, &st.LastSyncAt, &st.LastSyncError, &st.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return DagsterState{WorkspaceID: wsID}, nil
	}
	return st, err
}

func (s *Store) GetDagsterStateTx(ctx context.Context, tx *sql.Tx, wsID string) (DagsterState, error) {
	var st DagsterState
	err := tx.QueryRowContext(ctx, `SELECT workspace_id, active_release_id, pending_candidate_id, loaded_release_id, last_sync_at, last_sync_error, updated_at FROM dagster_state WHERE workspace_id=?`, wsID).
		Scan(&st.WorkspaceID, &st.ActiveReleaseID, &st.PendingCandidateID, &st.LoadedReleaseID, &st.LastSyncAt, &st.LastSyncError, &st.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return DagsterState{WorkspaceID: wsID}, nil
	}
	return st, err
}

func (s *Store) SetDagsterPendingCandidate(ctx context.Context, wsID, candidateID string) error {
	now := model.NowISO()
	_, err := s.db.ExecContext(ctx, `INSERT INTO dagster_state (workspace_id, active_release_id, pending_candidate_id, loaded_release_id, last_sync_at, last_sync_error, updated_at)
		VALUES (?, '', ?, '', '', '', ?)
		ON CONFLICT(workspace_id) DO UPDATE SET pending_candidate_id=excluded.pending_candidate_id, updated_at=excluded.updated_at`,
		wsID, candidateID, now)
	return err
}

func (s *Store) SetDagsterLoaded(ctx context.Context, wsID, loadedReleaseID, syncErr string) error {
	now := model.NowISO()
	_, err := s.db.ExecContext(ctx, `INSERT INTO dagster_state (workspace_id, active_release_id, pending_candidate_id, loaded_release_id, last_sync_at, last_sync_error, updated_at)
		VALUES (?, '', '', ?, ?, ?, ?)
		ON CONFLICT(workspace_id) DO UPDATE SET loaded_release_id=excluded.loaded_release_id, last_sync_at=excluded.last_sync_at, last_sync_error=excluded.last_sync_error, updated_at=excluded.updated_at`,
		wsID, loadedReleaseID, now, syncErr, now)
	return err
}

// ---------- Dagster Executions (Idempotency Ledger) ----------

const dagsterExecCols = `exec_key, workspace_id, release_id, task_id, task_name, task_kind, task_revision, dagster_run_id, logical_period, biz_date, timezone, trigger_kind, source_exec_key, attempt, status, has_start_state, start_watermark, start_asset_id, bound_inputs_json, output_asset_id, output_version_id, outputs_json, row_count, no_new_version, batch_id, error, log_text, started_at, finished_at, duration_ms, is_historical, created_at, updated_at`

func scanDagsterExecution(row interface{ Scan(...any) error }) (DagsterExecution, error) {
	var e DagsterExecution
	var bound, outs string
	var hasStart, noNew, isHist int
	err := row.Scan(&e.ExecKey, &e.WorkspaceID, &e.ReleaseID, &e.TaskID, &e.TaskName, &e.TaskKind, &e.TaskRevision,
		&e.DagsterRunID, &e.LogicalPeriod, &e.BizDate, &e.Timezone, &e.TriggerKind, &e.SourceExecKey,
		&e.Attempt, &e.Status, &hasStart, &e.StartWatermark, &e.StartAssetID, &bound,
		&e.OutputAssetID, &e.OutputVersionID, &outs, &e.RowCount, &noNew, &e.BatchID, &e.Error, &e.LogText,
		&e.StartedAt, &e.FinishedAt, &e.DurationMs, &isHist, &e.CreatedAt, &e.UpdatedAt)
	if err != nil {
		return e, err
	}
	e.HasStartState = hasStart != 0
	e.NoNewVersion = noNew != 0
	e.IsHistorical = isHist != 0
	if bound != "" {
		e.BoundInputs = json.RawMessage(bound)
	}
	if outs != "" {
		e.Outputs = json.RawMessage(outs)
	}
	return e, nil
}

func (s *Store) GetDagsterExecution(ctx context.Context, execKey string) (DagsterExecution, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+dagsterExecCols+` FROM dagster_executions WHERE exec_key=?`, execKey)
	e, err := scanDagsterExecution(row)
	if errors.Is(err, sql.ErrNoRows) {
		return e, ErrNotFound
	}
	return e, err
}

func (s *Store) UpsertDagsterExecution(ctx context.Context, e DagsterExecution) error {
	now := model.NowISO()
	if e.CreatedAt == "" {
		e.CreatedAt = now
	}
	e.UpdatedAt = now
	hs, nn, ih := 0, 0, 0
	if e.HasStartState {
		hs = 1
	}
	if e.NoNewVersion {
		nn = 1
	}
	if e.IsHistorical {
		ih = 1
	}
	bound := string(e.BoundInputs)
	if bound == "" {
		bound = "{}"
	}
	outs := string(e.Outputs)
	if outs == "" {
		outs = "[]"
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO dagster_executions (
		exec_key, workspace_id, release_id, task_id, task_name, task_kind, task_revision,
		dagster_run_id, logical_period, biz_date, timezone, trigger_kind, source_exec_key,
		attempt, status, has_start_state, start_watermark, start_asset_id, bound_inputs_json,
		output_asset_id, output_version_id, outputs_json, row_count, no_new_version, batch_id,
		error, log_text, started_at, finished_at, duration_ms, is_historical, created_at, updated_at
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	ON CONFLICT(exec_key) DO UPDATE SET
		dagster_run_id=excluded.dagster_run_id,
		attempt=excluded.attempt,
		status=excluded.status,
		has_start_state=excluded.has_start_state,
		start_watermark=excluded.start_watermark,
		start_asset_id=excluded.start_asset_id,
		bound_inputs_json=excluded.bound_inputs_json,
		output_asset_id=excluded.output_asset_id,
		output_version_id=excluded.output_version_id,
		outputs_json=excluded.outputs_json,
		row_count=excluded.row_count,
		no_new_version=excluded.no_new_version,
		batch_id=excluded.batch_id,
		error=excluded.error,
		log_text=excluded.log_text,
		started_at=excluded.started_at,
		finished_at=excluded.finished_at,
		duration_ms=excluded.duration_ms,
		is_historical=excluded.is_historical,
		updated_at=excluded.updated_at`,
		e.ExecKey, e.WorkspaceID, e.ReleaseID, e.TaskID, e.TaskName, e.TaskKind, e.TaskRevision,
		e.DagsterRunID, e.LogicalPeriod, e.BizDate, e.Timezone, e.TriggerKind, e.SourceExecKey,
		e.Attempt, e.Status, hs, e.StartWatermark, e.StartAssetID, bound,
		e.OutputAssetID, e.OutputVersionID, outs, e.RowCount, nn, e.BatchID,
		e.Error, e.LogText, e.StartedAt, e.FinishedAt, e.DurationMs, ih, e.CreatedAt, e.UpdatedAt)
	return err
}

func (s *Store) ListDagsterExecutions(ctx context.Context, wsID, taskID, bizDate, status, assetID string, limit int) ([]DagsterExecution, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	q := `SELECT ` + dagsterExecCols + ` FROM dagster_executions WHERE workspace_id=?`
	args := []any{wsID}
	if taskID != "" {
		q += ` AND task_id=?`
		args = append(args, taskID)
	}
	if bizDate != "" {
		q += ` AND biz_date=?`
		args = append(args, bizDate)
	}
	if status != "" {
		q += ` AND status=?`
		args = append(args, status)
	}
	if assetID != "" {
		q += ` AND output_asset_id=?`
		args = append(args, assetID)
	}
	q += ` ORDER BY updated_at DESC LIMIT ?`
	args = append(args, limit)
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []DagsterExecution{}
	for rows.Next() {
		e, err := scanDagsterExecution(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// ---------- Dagster Manual Request Reservation (D7 Idempotency) ----------

type DagsterManualRequest struct {
	WorkspaceID    string          `json:"workspaceId"`
	IdempotencyKey string          `json:"idempotencyKey"`
	RequestHash    string          `json:"requestHash"`
	Status         string          `json:"status"` // launching | launched | failed
	ReleaseID      string          `json:"releaseId,omitempty"`
	PlanJSON       string          `json:"planJson,omitempty"`
	DagsterRunIDs  json.RawMessage `json:"dagsterRunIds,omitempty"`
	ResponseJSON   string          `json:"responseJson,omitempty"`
	Error          string          `json:"error,omitempty"`
	CreatedAt      string          `json:"createdAt"`
	UpdatedAt      string          `json:"updatedAt"`
}

// ReserveDagsterManualRequest atomically claims (workspace_id, idempotency_key) BEFORE
// calling Dagster GraphQL LaunchRun so concurrent identical requests never double-launch!
func (s *Store) ReserveDagsterManualRequest(ctx context.Context, wsID, idemKey, reqHash string) (DagsterManualRequest, bool, error) {
	now := model.NowISO()
	s.mu.Lock()
	defer s.mu.Unlock()
	res, err := s.db.ExecContext(ctx, `INSERT INTO dagster_manual_requests (workspace_id, idempotency_key, request_hash, status, dagster_run_ids_json, response_json, error, created_at, updated_at)
		VALUES (?, ?, ?, 'launching', '[]', '{}', '', ?, ?)
		ON CONFLICT(workspace_id, idempotency_key) DO NOTHING`, wsID, idemKey, reqHash, now, now)
	if err != nil {
		return DagsterManualRequest{}, false, err
	}
	if n, _ := res.RowsAffected(); n == 1 {
		return DagsterManualRequest{
			WorkspaceID: wsID, IdempotencyKey: idemKey, RequestHash: reqHash,
			Status: "launching", CreatedAt: now, UpdatedAt: now,
		}, true, nil
	}
	rec, gerr := s.getDagsterManualRequestLocked(ctx, wsID, idemKey)
	return rec, false, gerr
}

func (s *Store) getDagsterManualRequestLocked(ctx context.Context, wsID, idemKey string) (DagsterManualRequest, error) {
	var r DagsterManualRequest
	var runIDs string
	err := s.db.QueryRowContext(ctx, `SELECT workspace_id, idempotency_key, request_hash, status, release_id, plan_json, dagster_run_ids_json, response_json, error, created_at, updated_at FROM dagster_manual_requests WHERE workspace_id=? AND idempotency_key=?`, wsID, idemKey).
		Scan(&r.WorkspaceID, &r.IdempotencyKey, &r.RequestHash, &r.Status, &r.ReleaseID, &r.PlanJSON, &runIDs, &r.ResponseJSON, &r.Error, &r.CreatedAt, &r.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return r, ErrNotFound
	}
	if runIDs != "" {
		r.DagsterRunIDs = json.RawMessage(runIDs)
	}
	return r, err
}

// ListDagsterManualRequestsByStatus returns bounded recovery work. It is used
// by startup/ticker reconciliation to finish requests that were claimed before
// a Studio process died.
func (s *Store) ListDagsterManualRequestsByStatus(ctx context.Context, status string, limit int) ([]DagsterManualRequest, error) {
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `SELECT workspace_id, idempotency_key, request_hash, status, release_id, plan_json, dagster_run_ids_json, response_json, error, created_at, updated_at FROM dagster_manual_requests WHERE status=? ORDER BY updated_at ASC LIMIT ?`, status, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []DagsterManualRequest{}
	for rows.Next() {
		var r DagsterManualRequest
		var runIDs string
		if err := rows.Scan(&r.WorkspaceID, &r.IdempotencyKey, &r.RequestHash, &r.Status, &r.ReleaseID, &r.PlanJSON, &runIDs, &r.ResponseJSON, &r.Error, &r.CreatedAt, &r.UpdatedAt); err != nil {
			return nil, err
		}
		if runIDs != "" {
			r.DagsterRunIDs = json.RawMessage(runIDs)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// SetDagsterManualRequestPlan durably records the immutable group plan before
// any Dagster launch is attempted. Recovery never has to guess which groups
// were intended after a process restart.
func (s *Store) SetDagsterManualRequestPlan(ctx context.Context, wsID, idemKey, releaseID, planJSON string) error {
	now := model.NowISO()
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `UPDATE dagster_manual_requests SET release_id=?, plan_json=?, updated_at=? WHERE workspace_id=? AND idempotency_key=? AND status='launching'`,
		releaseID, planJSON, now, wsID, idemKey)
	return err
}

func (s *Store) GetDagsterManualRequest(ctx context.Context, wsID, idemKey string) (DagsterManualRequest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.getDagsterManualRequestLocked(ctx, wsID, idemKey)
}

func (s *Store) CompleteDagsterManualRequest(ctx context.Context, wsID, idemKey string, runIDs []string, respJSON string) error {
	now := model.NowISO()
	b, _ := json.Marshal(runIDs)
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `UPDATE dagster_manual_requests SET status='launched', dagster_run_ids_json=?, response_json=?, error='', updated_at=? WHERE workspace_id=? AND idempotency_key=?`,
		string(b), respJSON, now, wsID, idemKey)
	return err
}

func (s *Store) FailDagsterManualRequest(ctx context.Context, wsID, idemKey, errMsg string) error {
	now := model.NowISO()
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `UPDATE dagster_manual_requests SET status='failed', error=?, updated_at=? WHERE workspace_id=? AND idempotency_key=? AND status='launching'`,
		errMsg, now, wsID, idemKey)
	return err
}

func (s *Store) GetAssetCurrentLogicalPeriod(ctx context.Context, wsID, assetID string) string {
	var p string
	_ = s.db.QueryRowContext(ctx, `SELECT current_logical_period FROM assets WHERE workspace_id=? AND id=?`, wsID, assetID).Scan(&p)
	return p
}

// GetTaskPauseWindow returns recorded RFC3339 paused_at/resumed_at timestamps for a task (R09).
func (s *Store) GetTaskPauseWindow(ctx context.Context, wsID, taskID string) (pausedAt, resumedAt string) {
	_ = s.db.QueryRowContext(ctx, `SELECT paused_at, resumed_at FROM scheduled_tasks WHERE workspace_id=? AND id=?`, wsID, taskID).Scan(&pausedAt, &resumedAt)
	return pausedAt, resumedAt
}

// PauseWindow records one [PausedAt, ResumedAt) interval during which automatic scheduling was paused (N07).
type PauseWindow struct {
	PausedAt  string `json:"pausedAt"`
	ResumedAt string `json:"resumedAt,omitempty"`
}

// ListTaskPauseWindows returns ALL pause intervals for a task in chronological order (N07).
func (s *Store) ListTaskPauseWindows(ctx context.Context, wsID, taskID string) []PauseWindow {
	rows, err := s.db.QueryContext(ctx, `SELECT paused_at, resumed_at FROM task_pause_windows WHERE workspace_id=? AND task_id=? ORDER BY paused_at ASC`, wsID, taskID)
	if err != nil {
		pa, ra := s.GetTaskPauseWindow(ctx, wsID, taskID)
		if pa != "" {
			return []PauseWindow{{PausedAt: pa, ResumedAt: ra}}
		}
		return nil
	}
	defer rows.Close()
	out := []PauseWindow{}
	for rows.Next() {
		var pw PauseWindow
		if rows.Scan(&pw.PausedAt, &pw.ResumedAt) == nil && pw.PausedAt != "" {
			out = append(out, pw)
		}
	}
	// Fallback for legacy single-window rows created before 0019 migration.
	if len(out) == 0 {
		pa, ra := s.GetTaskPauseWindow(ctx, wsID, taskID)
		if pa != "" {
			out = append(out, PauseWindow{PausedAt: pa, ResumedAt: ra})
		}
	}
	return out
}

// GetBestUpstreamExecution locates the exact upstream success execution for (wsID, taskID, logicalPeriod)
// without any fixed limit truncation (N04 / R08):
//  1. If preferRunID is non-empty and succeeded on that slot, return it.
//  2. Otherwise ALWAYS prefer formal trigger_kind='schedule' over any number of manual runs.
//  3. Otherwise (only if no formal scheduled execution exists), return latest manual success.
func (s *Store) GetBestUpstreamExecution(ctx context.Context, wsID, taskID, logicalPeriod, preferRunID string) (DagsterExecution, bool, error) {
	var e DagsterExecution
	var bound, outs string
	var noNew, hasStart, isHist int
	if strings.TrimSpace(preferRunID) != "" {
		err := s.db.QueryRowContext(ctx, `SELECT exec_key, workspace_id, release_id, task_id, task_name, task_kind, task_revision, dagster_run_id, logical_period, biz_date, timezone, trigger_kind, source_exec_key, attempt, status, bound_inputs_json, start_watermark, start_asset_id, has_start_state, output_asset_id, output_version_id, outputs_json, row_count, no_new_version, is_historical, batch_id, duration_ms, error, log_text, started_at, finished_at, updated_at
			FROM dagster_executions WHERE workspace_id=? AND task_id=? AND logical_period=? AND dagster_run_id=? AND status='success'
			ORDER BY attempt DESC, updated_at DESC, rowid DESC LIMIT 1`, wsID, taskID, logicalPeriod, preferRunID).
			Scan(&e.ExecKey, &e.WorkspaceID, &e.ReleaseID, &e.TaskID, &e.TaskName, &e.TaskKind, &e.TaskRevision, &e.DagsterRunID, &e.LogicalPeriod, &e.BizDate, &e.Timezone, &e.TriggerKind, &e.SourceExecKey, &e.Attempt, &e.Status, &bound, &e.StartWatermark, &e.StartAssetID, &hasStart, &e.OutputAssetID, &e.OutputVersionID, &outs, &e.RowCount, &noNew, &isHist, &e.BatchID, &e.DurationMs, &e.Error, &e.LogText, &e.StartedAt, &e.FinishedAt, &e.UpdatedAt)
		if err == nil {
			e.NoNewVersion = noNew != 0
			e.HasStartState = hasStart != 0
			e.IsHistorical = isHist != 0
			if bound != "" {
				e.BoundInputs = json.RawMessage(bound)
			}
			if outs != "" {
				e.Outputs = json.RawMessage(outs)
			}
			return e, true, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return e, false, err
		}
	}
	err := s.db.QueryRowContext(ctx, `SELECT exec_key, workspace_id, release_id, task_id, task_name, task_kind, task_revision, dagster_run_id, logical_period, biz_date, timezone, trigger_kind, source_exec_key, attempt, status, bound_inputs_json, start_watermark, start_asset_id, has_start_state, output_asset_id, output_version_id, outputs_json, row_count, no_new_version, is_historical, batch_id, duration_ms, error, log_text, started_at, finished_at, updated_at
		FROM dagster_executions WHERE workspace_id=? AND task_id=? AND logical_period=? AND status='success'
		ORDER BY CASE WHEN trigger_kind='schedule' THEN 0 ELSE 1 END ASC, attempt DESC, updated_at DESC, rowid DESC LIMIT 1`, wsID, taskID, logicalPeriod).
		Scan(&e.ExecKey, &e.WorkspaceID, &e.ReleaseID, &e.TaskID, &e.TaskName, &e.TaskKind, &e.TaskRevision, &e.DagsterRunID, &e.LogicalPeriod, &e.BizDate, &e.Timezone, &e.TriggerKind, &e.SourceExecKey, &e.Attempt, &e.Status, &bound, &e.StartWatermark, &e.StartAssetID, &hasStart, &e.OutputAssetID, &e.OutputVersionID, &outs, &e.RowCount, &noNew, &isHist, &e.BatchID, &e.DurationMs, &e.Error, &e.LogText, &e.StartedAt, &e.FinishedAt, &e.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return e, false, nil
	}
	if err != nil {
		return e, false, err
	}
	e.NoNewVersion = noNew != 0
	e.HasStartState = hasStart != 0
	e.IsHistorical = isHist != 0
	if bound != "" {
		e.BoundInputs = json.RawMessage(bound)
	}
	if outs != "" {
		e.Outputs = json.RawMessage(outs)
	}
	return e, true, nil
}

// ListDagsterExecutionsForTasks loads ALL executions for the given task IDs without a 500-row cap (N02).
func (s *Store) ListDagsterExecutionsForTasks(ctx context.Context, wsID string, taskIDs []string) ([]DagsterExecution, error) {
	if len(taskIDs) == 0 {
		return []DagsterExecution{}, nil
	}
	placeholders := make([]string, len(taskIDs))
	args := make([]any, 0, len(taskIDs)+1)
	args = append(args, wsID)
	for i, id := range taskIDs {
		placeholders[i] = "?"
		args = append(args, id)
	}
	q := fmt.Sprintf(`SELECT exec_key, workspace_id, release_id, task_id, task_name, task_kind, task_revision, dagster_run_id, logical_period, biz_date, timezone, trigger_kind, source_exec_key, attempt, status, bound_inputs_json, start_watermark, start_asset_id, has_start_state, output_asset_id, output_version_id, outputs_json, row_count, no_new_version, is_historical, batch_id, duration_ms, error, log_text, started_at, finished_at, updated_at
		FROM dagster_executions WHERE workspace_id=? AND task_id IN (%s) ORDER BY updated_at DESC`, strings.Join(placeholders, ","))
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []DagsterExecution{}
	for rows.Next() {
		var e DagsterExecution
		var bound, outs string
		var noNew, hasStart, isHist int
		if err := rows.Scan(&e.ExecKey, &e.WorkspaceID, &e.ReleaseID, &e.TaskID, &e.TaskName, &e.TaskKind, &e.TaskRevision, &e.DagsterRunID, &e.LogicalPeriod, &e.BizDate, &e.Timezone, &e.TriggerKind, &e.SourceExecKey, &e.Attempt, &e.Status, &bound, &e.StartWatermark, &e.StartAssetID, &hasStart, &e.OutputAssetID, &e.OutputVersionID, &outs, &e.RowCount, &noNew, &isHist, &e.BatchID, &e.DurationMs, &e.Error, &e.LogText, &e.StartedAt, &e.FinishedAt, &e.UpdatedAt); err != nil {
			return nil, err
		}
		e.NoNewVersion = noNew != 0
		e.HasStartState = hasStart != 0
		e.IsHistorical = isHist != 0
		if bound != "" {
			e.BoundInputs = json.RawMessage(bound)
		}
		if outs != "" {
			e.Outputs = json.RawMessage(outs)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// GetDagsterExecutionByRunID looks up the latest execution row matching a Dagster run ID (R07).
func (s *Store) GetDagsterExecutionByRunID(ctx context.Context, wsID, runID string) (DagsterExecution, error) {
	var e DagsterExecution
	var bound, outs string
	var noNew, hasStart, isHist int
	err := s.db.QueryRowContext(ctx, `SELECT exec_key, workspace_id, release_id, task_id, task_name, task_kind, task_revision, dagster_run_id, logical_period, biz_date, timezone, trigger_kind, source_exec_key, attempt, status, bound_inputs_json, start_watermark, start_asset_id, has_start_state, output_asset_id, output_version_id, outputs_json, row_count, no_new_version, is_historical, batch_id, duration_ms, error, log_text, started_at, finished_at, updated_at
		FROM dagster_executions WHERE workspace_id=? AND dagster_run_id=? ORDER BY attempt DESC, updated_at DESC LIMIT 1`, wsID, runID).
		Scan(&e.ExecKey, &e.WorkspaceID, &e.ReleaseID, &e.TaskID, &e.TaskName, &e.TaskKind, &e.TaskRevision, &e.DagsterRunID, &e.LogicalPeriod, &e.BizDate, &e.Timezone, &e.TriggerKind, &e.SourceExecKey, &e.Attempt, &e.Status, &bound, &e.StartWatermark, &e.StartAssetID, &hasStart, &e.OutputAssetID, &e.OutputVersionID, &outs, &e.RowCount, &noNew, &isHist, &e.BatchID, &e.DurationMs, &e.Error, &e.LogText, &e.StartedAt, &e.FinishedAt, &e.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return e, ErrNotFound
	}
	if err != nil {
		return e, err
	}
	e.NoNewVersion = noNew != 0
	e.HasStartState = hasStart != 0
	e.IsHistorical = isHist != 0
	if bound != "" {
		e.BoundInputs = json.RawMessage(bound)
	}
	if outs != "" {
		e.Outputs = json.RawMessage(outs)
	}
	return e, nil
}

// ListStaleRunningDagsterExecutions returns in-flight rows updated before cutoffISO for crash reconciliation (06/R10).
func (s *Store) ListStaleRunningDagsterExecutions(ctx context.Context, cutoffISO string, limit int) ([]DagsterExecution, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `SELECT exec_key, workspace_id, release_id, task_id, task_name, task_kind, task_revision, dagster_run_id, logical_period, biz_date, timezone, trigger_kind, source_exec_key, attempt, status, bound_inputs_json, start_watermark, start_asset_id, has_start_state, output_asset_id, output_version_id, outputs_json, row_count, no_new_version, is_historical, batch_id, duration_ms, error, log_text, started_at, finished_at, updated_at
		FROM dagster_executions WHERE status='running' AND updated_at < ? ORDER BY updated_at ASC LIMIT ?`, cutoffISO, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []DagsterExecution{}
	for rows.Next() {
		var e DagsterExecution
		var bound, outs string
		var noNew, hasStart, isHist int
		if err := rows.Scan(&e.ExecKey, &e.WorkspaceID, &e.ReleaseID, &e.TaskID, &e.TaskName, &e.TaskKind, &e.TaskRevision, &e.DagsterRunID, &e.LogicalPeriod, &e.BizDate, &e.Timezone, &e.TriggerKind, &e.SourceExecKey, &e.Attempt, &e.Status, &bound, &e.StartWatermark, &e.StartAssetID, &hasStart, &e.OutputAssetID, &e.OutputVersionID, &outs, &e.RowCount, &noNew, &isHist, &e.BatchID, &e.DurationMs, &e.Error, &e.LogText, &e.StartedAt, &e.FinishedAt, &e.UpdatedAt); err != nil {
			return nil, err
		}
		e.NoNewVersion = noNew != 0
		e.HasStartState = hasStart != 0
		e.IsHistorical = isHist != 0
		if bound != "" {
			e.BoundInputs = json.RawMessage(bound)
		}
		if outs != "" {
			e.Outputs = json.RawMessage(outs)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) SaveDagsterRunLink(ctx context.Context, l DagsterRunLink) error {
	now := model.NowISO()
	if l.CreatedAt == "" {
		l.CreatedAt = now
	}
	l.UpdatedAt = now
	taskIDsJSON, _ := json.Marshal(l.TaskIDs)
	if len(l.TaskIDs) == 0 && l.TaskID != "" {
		taskIDsJSON, _ = json.Marshal([]string{l.TaskID})
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO dagster_run_links (dagster_run_id, workspace_id, release_id, task_id, task_ids_json, exec_key, logical_period, biz_date, trigger_kind, manual_mode, source_run_id, request_id, launch_key, job_name, status, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(dagster_run_id) DO UPDATE SET status=excluded.status, release_id=excluded.release_id, task_id=excluded.task_id, task_ids_json=excluded.task_ids_json, exec_key=excluded.exec_key, logical_period=excluded.logical_period, biz_date=excluded.biz_date, trigger_kind=excluded.trigger_kind, manual_mode=excluded.manual_mode, source_run_id=excluded.source_run_id, request_id=excluded.request_id, launch_key=excluded.launch_key, job_name=excluded.job_name, updated_at=excluded.updated_at`,
		l.DagsterRunID, l.WorkspaceID, l.ReleaseID, l.TaskID, string(taskIDsJSON), l.ExecKey, l.LogicalPeriod, l.BizDate, l.TriggerKind, l.ManualMode, l.SourceRunID, l.RequestID, l.LaunchKey, l.JobName, l.Status, l.CreatedAt, l.UpdatedAt)
	return err
}

func (s *Store) ListDagsterRunLinks(ctx context.Context, wsID, taskID string, limit int) ([]DagsterRunLink, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	q := `SELECT dagster_run_id, workspace_id, release_id, task_id, task_ids_json, exec_key, logical_period, biz_date, trigger_kind, manual_mode, source_run_id, request_id, launch_key, job_name, status, created_at, updated_at FROM dagster_run_links WHERE workspace_id=?`
	args := []any{wsID}
	if taskID != "" {
		q += ` AND task_id=?`
		args = append(args, taskID)
	}
	q += ` ORDER BY created_at DESC LIMIT ?`
	args = append(args, limit)
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []DagsterRunLink{}
	for rows.Next() {
		var l DagsterRunLink
		var taskIDsJSON string
		if err := rows.Scan(&l.DagsterRunID, &l.WorkspaceID, &l.ReleaseID, &l.TaskID, &taskIDsJSON, &l.ExecKey, &l.LogicalPeriod, &l.BizDate, &l.TriggerKind, &l.ManualMode, &l.SourceRunID, &l.RequestID, &l.LaunchKey, &l.JobName, &l.Status, &l.CreatedAt, &l.UpdatedAt); err != nil {
			return nil, err
		}
		if taskIDsJSON != "" {
			_ = json.Unmarshal([]byte(taskIDsJSON), &l.TaskIDs)
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

// ListDagsterRunLinksByLaunchKey is the durable idempotency check used before
// any retry of a launch group.
func (s *Store) ListDagsterRunLinksByLaunchKey(ctx context.Context, wsID, launchKey string) ([]DagsterRunLink, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT dagster_run_id, workspace_id, release_id, task_id, task_ids_json, exec_key, logical_period, biz_date, trigger_kind, manual_mode, source_run_id, request_id, launch_key, job_name, status, created_at, updated_at FROM dagster_run_links WHERE workspace_id=? AND launch_key=? ORDER BY created_at ASC`, wsID, launchKey)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []DagsterRunLink{}
	for rows.Next() {
		var l DagsterRunLink
		var taskIDsJSON string
		if err := rows.Scan(&l.DagsterRunID, &l.WorkspaceID, &l.ReleaseID, &l.TaskID, &taskIDsJSON, &l.ExecKey, &l.LogicalPeriod, &l.BizDate, &l.TriggerKind, &l.ManualMode, &l.SourceRunID, &l.RequestID, &l.LaunchKey, &l.JobName, &l.Status, &l.CreatedAt, &l.UpdatedAt); err != nil {
			return nil, err
		}
		if taskIDsJSON != "" {
			_ = json.Unmarshal([]byte(taskIDsJSON), &l.TaskIDs)
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

// DagsterExecutionAttempt preserves each real Dagster run attempt for a
// business execution key. The business ledger row stays unique per exec_key.
type DagsterExecutionAttempt struct {
	ExecKey         string `json:"execKey"`
	DagsterRunID    string `json:"dagsterRunId"`
	WorkspaceID     string `json:"workspaceId"`
	TaskID          string `json:"taskId"`
	Attempt         int    `json:"attempt"`
	Status          string `json:"status"`
	Error           string `json:"error,omitempty"`
	OutputVersionID string `json:"outputVersionId,omitempty"`
	RowCount        int64  `json:"rowCount"`
	StartedAt       string `json:"startedAt,omitempty"`
	FinishedAt      string `json:"finishedAt,omitempty"`
	CreatedAt       string `json:"createdAt"`
	UpdatedAt       string `json:"updatedAt"`
}

// StartDagsterExecutionAttempt records a new real run and returns its
// monotonically increasing business-execution attempt number.
func (s *Store) StartDagsterExecutionAttempt(ctx context.Context, e DagsterExecutionAttempt, requestedAttempt int) (int, error) {
	now := model.NowISO()
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.db.ExecContext(ctx, `INSERT INTO dagster_execution_attempts (exec_key, dagster_run_id, workspace_id, task_id, attempt, status, error, output_version_id, row_count, started_at, finished_at, created_at, updated_at)
		VALUES (?, ?, ?, ?, 1, 'running', '', '', 0, ?, '', ?, ?)
		ON CONFLICT(exec_key, dagster_run_id) DO UPDATE SET status='running', error='', updated_at=excluded.updated_at`,
		e.ExecKey, e.DagsterRunID, e.WorkspaceID, e.TaskID, e.StartedAt, now, now); err != nil {
		return 0, err
	}
	var count int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM dagster_execution_attempts WHERE exec_key=?`, e.ExecKey).Scan(&count); err != nil {
		return 0, err
	}
	attempt := count
	if requestedAttempt > attempt {
		attempt = requestedAttempt
	}
	if attempt < 1 {
		attempt = 1
	}
	_, err := s.db.ExecContext(ctx, `UPDATE dagster_execution_attempts SET attempt=? WHERE exec_key=? AND dagster_run_id=?`, attempt, e.ExecKey, e.DagsterRunID)
	return attempt, err
}

// FinishDagsterExecutionAttempt updates the attempt row; it never touches the
// business ledger or the formal asset pointer.
func (s *Store) FinishDagsterExecutionAttempt(ctx context.Context, execKey, runID, status, errMsg, outputVersionID string, rowCount int64) error {
	now := model.NowISO()
	_, err := s.db.ExecContext(ctx, `UPDATE dagster_execution_attempts SET status=?, error=?, output_version_id=?, row_count=?, finished_at=?, updated_at=? WHERE exec_key=? AND dagster_run_id=?`,
		status, errMsg, outputVersionID, rowCount, now, now, execKey, runID)
	return err
}

func (s *Store) ListDagsterExecutionAttempts(ctx context.Context, execKey string) ([]DagsterExecutionAttempt, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT exec_key, dagster_run_id, workspace_id, task_id, attempt, status, error, output_version_id, row_count, started_at, finished_at, created_at, updated_at FROM dagster_execution_attempts WHERE exec_key=? ORDER BY attempt ASC, created_at ASC`, execKey)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []DagsterExecutionAttempt{}
	for rows.Next() {
		var e DagsterExecutionAttempt
		if err := rows.Scan(&e.ExecKey, &e.DagsterRunID, &e.WorkspaceID, &e.TaskID, &e.Attempt, &e.Status, &e.Error, &e.OutputVersionID, &e.RowCount, &e.StartedAt, &e.FinishedAt, &e.CreatedAt, &e.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// SuccessfulAssetExecution selects by completion time, independent of the
// recent log page. Pass a version to locate the actual producer of a pointer.
func (s *Store) SuccessfulAssetExecution(ctx context.Context, wsID, assetID, versionID string) (DagsterExecution, bool, error) {
	q := "SELECT " + dagsterExecCols + " FROM dagster_executions WHERE workspace_id=? AND output_asset_id=? AND status='success'"
	args := []any{wsID, assetID}
	if versionID != "" {
		q += " AND output_version_id=? AND no_new_version=0"
		args = append(args, versionID)
	}
	e, err := scanDagsterExecution(s.db.QueryRowContext(ctx, q+" ORDER BY finished_at DESC, rowid DESC LIMIT 1", args...))
	if errors.Is(err, sql.ErrNoRows) {
		return DagsterExecution{}, false, nil
	}
	return e, err == nil, err
}
