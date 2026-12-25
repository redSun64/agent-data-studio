package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/model"
)

const syncJobCols = `id, workspace_id, connection_id, name, description, source_schema, source_table, target_table, primary_key, cursor_field, mode, storage_mode, where_clause, where_clause_legacy, filter_rule_json, filter_status, filter_change_policy, column_mappings_json, s3_endpoint, s3_bucket, s3_prefix, s3_region, s3_path_style, s3_access_ref, s3_secret_ref, status, last_run_at, last_error, confirmed_watermark, current_asset_id, confirmed_batch_id, confirmed_batch_key, confirmed_publication_id, revision, created_at, updated_at`

func scanSyncJob(row interface{ Scan(...any) error }) (model.SyncJob, error) {
	var j model.SyncJob
	var pathStyle int
	var mappingsJSON, filterRuleJSON string
	err := row.Scan(&j.ID, &j.WorkspaceID, &j.ConnectionID, &j.Name, &j.Description, &j.SourceSchema, &j.SourceTable, &j.TargetTable, &j.PrimaryKey, &j.CursorField,
		&j.Mode, &j.StorageMode, &j.WhereClause, &j.WhereClauseLegacy, &filterRuleJSON, &j.FilterStatus, &j.FilterChangePolicy, &mappingsJSON, &j.S3Endpoint, &j.S3Bucket, &j.S3Prefix, &j.S3Region, &pathStyle, &j.S3AccessRef, &j.S3SecretRef,
		&j.Status, &j.LastRunAt, &j.LastError, &j.ConfirmedWatermark, &j.CurrentAssetID, &j.ConfirmedBatchID, &j.ConfirmedBatchKey, &j.ConfirmedPublicationID, &j.Revision, &j.CreatedAt, &j.UpdatedAt)
	j.S3PathStyle = pathStyle != 0
	if filterRuleJSON != "" {
		var rule model.SyncFilterRule
		if json.Unmarshal([]byte(filterRuleJSON), &rule) == nil {
			j.FilterRule = &rule
		}
	}
	if j.FilterStatus == "" {
		if j.FilterRule != nil {
			j.FilterStatus = "active"
		} else if strings.TrimSpace(j.WhereClauseLegacy) != "" {
			j.FilterStatus = "legacy_pending"
		} else {
			j.FilterStatus = "none"
		}
	}
	if mappingsJSON != "" {
		_ = json.Unmarshal([]byte(mappingsJSON), &j.ColumnMappings)
	}
	if j.ColumnMappings == nil {
		j.ColumnMappings = []model.SyncColumnMapping{}
	}
	return j, err
}

func (s *Store) ListSyncJobs(ctx context.Context, wsID string) ([]model.SyncJob, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+syncJobCols+` FROM sync_jobs WHERE workspace_id=? ORDER BY created_at ASC`, wsID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.SyncJob{}
	for rows.Next() {
		j, err := scanSyncJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// Populate lightweight operational stats from sync_batches.
	for i := range out {
		_ = s.db.QueryRowContext(ctx, `SELECT
			COALESCE(SUM(CASE WHEN status='confirmed' THEN row_count ELSE 0 END), 0),
			COALESCE((SELECT duration_ms FROM sync_batches WHERE job_id=? ORDER BY created_at DESC, id DESC LIMIT 1), 0),
			COALESCE(SUM(CASE WHEN status IN ('failed','publish_blocked','conflict') THEN 1 ELSE 0 END), 0)
			FROM sync_batches WHERE job_id=?`, out[i].ID, out[i].ID).
			Scan(&out[i].RowsSynced24h, &out[i].LastDurationMs, &out[i].FailedBatchCount)
	}
	return out, nil
}

func (s *Store) GetSyncJob(ctx context.Context, wsID, id string) (model.SyncJob, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+syncJobCols+` FROM sync_jobs WHERE workspace_id=? AND id=?`, wsID, id)
	j, err := scanSyncJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return j, ErrNotFound
	}
	return j, err
}

func (s *Store) CreateSyncJob(ctx context.Context, j model.SyncJob) (model.SyncJob, error) {
	now := model.NowISO()
	if j.ID == "" {
		j.ID = NewID("sync")
	}
	if j.Revision <= 0 {
		j.Revision = 1
	}
	if j.SourceSchema == "" {
		j.SourceSchema = "public"
	}
	if j.Mode == "" {
		j.Mode = "incremental"
	}
	if j.StorageMode == "" {
		j.StorageMode = "local"
	}
	if j.Status == "" {
		j.Status = "idle"
	}
	ps := 0
	if j.S3PathStyle {
		ps = 1
	}
	if j.ColumnMappings == nil {
		j.ColumnMappings = []model.SyncColumnMapping{}
	}
	mappingsJSON, _ := json.Marshal(j.ColumnMappings)
	filterRuleJSON := ""
	if j.FilterRule != nil {
		b, _ := json.Marshal(j.FilterRule)
		filterRuleJSON = string(b)
	}
	if j.FilterStatus == "" {
		if j.FilterRule != nil {
			j.FilterStatus = "active"
		} else {
			j.FilterStatus = "none"
		}
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO sync_jobs (id, workspace_id, connection_id, name, description, source_schema, source_table, target_table, primary_key, cursor_field, mode, storage_mode, where_clause, where_clause_legacy, filter_rule_json, filter_status, filter_change_policy, column_mappings_json, s3_endpoint, s3_bucket, s3_prefix, s3_region, s3_path_style, s3_access_ref, s3_secret_ref, status, last_run_at, last_error, confirmed_watermark, current_asset_id, confirmed_batch_id, confirmed_batch_key, confirmed_publication_id, revision, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		j.ID, j.WorkspaceID, j.ConnectionID, j.Name, j.Description, j.SourceSchema, j.SourceTable, j.TargetTable, j.PrimaryKey, j.CursorField,
		j.Mode, j.StorageMode, j.WhereClause, j.WhereClauseLegacy, filterRuleJSON, j.FilterStatus, j.FilterChangePolicy, string(mappingsJSON), j.S3Endpoint, j.S3Bucket, j.S3Prefix, j.S3Region, ps, j.S3AccessRef, j.S3SecretRef,
		j.Status, j.LastRunAt, j.LastError, j.ConfirmedWatermark, j.CurrentAssetID, j.ConfirmedBatchID, j.ConfirmedBatchKey, j.ConfirmedPublicationID, j.Revision, now, now)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.SyncJob{}, ErrConflict
		}
		return model.SyncJob{}, err
	}
	j.CreatedAt, j.UpdatedAt = now, now
	return j, nil
}

func (s *Store) UpdateSyncJob(ctx context.Context, j model.SyncJob) (model.SyncJob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, err := s.GetSyncJob(ctx, j.WorkspaceID, j.ID)
	if err != nil {
		return j, err
	}
	if j.Revision > 0 && existing.Revision > j.Revision {
		return j, ErrConflict
	}
	if j.Revision <= existing.Revision {
		j.Revision = existing.Revision + 1
	}
	if j.Status == "" {
		j.Status = existing.Status
	}
	now := model.NowISO()
	ps := 0
	if j.S3PathStyle {
		ps = 1
	}
	if j.ColumnMappings == nil {
		j.ColumnMappings = existing.ColumnMappings
	}
	if j.ColumnMappings == nil {
		j.ColumnMappings = []model.SyncColumnMapping{}
	}
	mappingsJSON, _ := json.Marshal(j.ColumnMappings)
	filterRuleJSON := ""
	if j.FilterRule != nil {
		b, _ := json.Marshal(j.FilterRule)
		filterRuleJSON = string(b)
	}
	if j.FilterStatus == "" {
		if j.FilterRule != nil {
			j.FilterStatus = "active"
		} else if strings.TrimSpace(j.WhereClauseLegacy) != "" {
			j.FilterStatus = "legacy_pending"
		} else {
			j.FilterStatus = "none"
		}
	}
	_, err = s.db.ExecContext(ctx, `UPDATE sync_jobs SET connection_id=?, name=?, description=?, source_schema=?, source_table=?, target_table=?, primary_key=?, cursor_field=?, mode=?, storage_mode=?, where_clause=?, where_clause_legacy=?, filter_rule_json=?, filter_status=?, filter_change_policy=?, column_mappings_json=?, s3_endpoint=?, s3_bucket=?, s3_prefix=?, s3_region=?, s3_path_style=?, s3_access_ref=?, s3_secret_ref=?, status=?, last_run_at=?, last_error=?, confirmed_watermark=?, current_asset_id=?, revision=?, updated_at=? WHERE workspace_id=? AND id=?`,
		j.ConnectionID, j.Name, j.Description, j.SourceSchema, j.SourceTable, j.TargetTable, j.PrimaryKey, j.CursorField, j.Mode, j.StorageMode, j.WhereClause, j.WhereClauseLegacy, filterRuleJSON, j.FilterStatus, j.FilterChangePolicy, string(mappingsJSON), j.S3Endpoint, j.S3Bucket, j.S3Prefix, j.S3Region, ps, j.S3AccessRef, j.S3SecretRef,
		j.Status, j.LastRunAt, j.LastError, j.ConfirmedWatermark, j.CurrentAssetID, j.Revision, now, j.WorkspaceID, j.ID)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.SyncJob{}, ErrConflict
		}
		return j, err
	}
	j.CreatedAt, j.UpdatedAt = existing.CreatedAt, now
	return j, nil
}

func (s *Store) DeleteSyncJob(ctx context.Context, wsID, id string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM sync_jobs WHERE workspace_id=? AND id=?`, wsID, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) UpdateSyncJobRuntime(ctx context.Context, wsID, id, status, lastRun, lastErr, watermark, assetID string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE sync_jobs SET status=?, last_run_at=?, last_error=?, confirmed_watermark=CASE WHEN ?<>'' THEN ? ELSE confirmed_watermark END, current_asset_id=CASE WHEN ?<>'' THEN ? ELSE current_asset_id END, updated_at=? WHERE workspace_id=? AND id=?`,
		status, lastRun, lastErr, watermark, watermark, assetID, assetID, model.NowISO(), wsID, id)
	return err
}

const syncBatchCols = `id, workspace_id, job_id, run_key, status, stage, progress_rows, duration_ms, started_at, finished_at, staging_path, storage_mode, files_json, manifest_path, watermark_start, watermark_end, row_count, no_new_version, asset_version_id, dlt_state_path, log_text, error, batch_key, publication_id, definition_hash, input_hash, candidate_hash, ducklake_snapshot_id, created_at, updated_at`

func scanSyncBatch(row interface{ Scan(...any) error }) (model.SyncBatch, error) {
	var b model.SyncBatch
	var files string
	var noNew int
	err := row.Scan(&b.ID, &b.WorkspaceID, &b.JobID, &b.RunKey, &b.Status, &b.Stage, &b.ProgressRows, &b.DurationMs, &b.StartedAt, &b.FinishedAt, &b.StagingPath, &b.StorageMode, &files, &b.ManifestPath,
		&b.WatermarkStart, &b.WatermarkEnd, &b.RowCount, &noNew, &b.AssetVersionID, &b.DLTStatePath, &b.LogText, &b.Error, &b.BatchKey, &b.PublicationID, &b.DefinitionHash, &b.InputHash, &b.CandidateHash, &b.DuckLakeSnapshotID, &b.CreatedAt, &b.UpdatedAt)
	if err != nil {
		return b, err
	}
	b.NoNewVersion = noNew != 0
	_ = json.Unmarshal([]byte(files), &b.Files)
	if b.Files == nil {
		b.Files = []model.SyncFile{}
	}
	return b, nil
}

func (s *Store) UpdateSyncBatchProgress(ctx context.Context, batchID, stage string, progressRows, durationMs int64) error {
	_, err := s.db.ExecContext(ctx, `UPDATE sync_batches SET stage=?, progress_rows=?, duration_ms=?, updated_at=? WHERE id=?`,
		stage, progressRows, durationMs, model.NowISO(), batchID)
	return err
}

// UpdateSyncJobAndOptionallyReset atomically updates a sync job config and
// optionally clears its confirmed watermark in a single SQLite transaction (A6).
func (s *Store) UpdateSyncJobAndOptionallyReset(ctx context.Context, j model.SyncJob, resetWatermark bool) (model.SyncJob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, err := s.GetSyncJob(ctx, j.WorkspaceID, j.ID)
	if err != nil {
		return j, err
	}
	if j.Revision > 0 && existing.Revision > j.Revision {
		return j, ErrConflict
	}
	if j.Revision <= existing.Revision {
		j.Revision = existing.Revision + 1
	}
	if j.Status == "" {
		j.Status = existing.Status
	}
	if j.ColumnMappings == nil {
		j.ColumnMappings = existing.ColumnMappings
	}
	if j.ColumnMappings == nil {
		j.ColumnMappings = []model.SyncColumnMapping{}
	}
	ps := 0
	if j.S3PathStyle {
		ps = 1
	}
	mappingsJSON, _ := json.Marshal(j.ColumnMappings)
	filterRuleJSON := ""
	if j.FilterRule != nil {
		b, _ := json.Marshal(j.FilterRule)
		filterRuleJSON = string(b)
	}
	if j.FilterStatus == "" {
		if j.FilterRule != nil {
			j.FilterStatus = "active"
		} else if strings.TrimSpace(j.WhereClauseLegacy) != "" {
			j.FilterStatus = "legacy_pending"
		} else {
			j.FilterStatus = "none"
		}
	}
	now := model.NowISO()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return j, err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `UPDATE sync_jobs SET connection_id=?, name=?, description=?, source_schema=?, source_table=?, target_table=?, primary_key=?, cursor_field=?, mode=?, storage_mode=?, where_clause=?, where_clause_legacy=?, filter_rule_json=?, filter_status=?, filter_change_policy=?, column_mappings_json=?, s3_endpoint=?, s3_bucket=?, s3_prefix=?, s3_region=?, s3_path_style=?, s3_access_ref=?, s3_secret_ref=?, status=?, last_run_at=?, last_error=?, confirmed_watermark=?, current_asset_id=?, revision=?, updated_at=? WHERE workspace_id=? AND id=?`,
		j.ConnectionID, j.Name, j.Description, j.SourceSchema, j.SourceTable, j.TargetTable, j.PrimaryKey, j.CursorField, j.Mode, j.StorageMode, j.WhereClause, j.WhereClauseLegacy, filterRuleJSON, j.FilterStatus, j.FilterChangePolicy, string(mappingsJSON), j.S3Endpoint, j.S3Bucket, j.S3Prefix, j.S3Region, ps, j.S3AccessRef, j.S3SecretRef,
		j.Status, j.LastRunAt, j.LastError, j.ConfirmedWatermark, j.CurrentAssetID, j.Revision, now, j.WorkspaceID, j.ID)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return j, ErrConflict
		}
		return j, err
	}
	if resetWatermark {
		if _, err = tx.ExecContext(ctx, `UPDATE sync_jobs SET confirmed_watermark='', confirmed_batch_id='', confirmed_batch_key='', confirmed_publication_id='', last_error='', status='idle', updated_at=? WHERE workspace_id=? AND id=?`,
			now, j.WorkspaceID, j.ID); err != nil {
			return j, err
		}
		j.ConfirmedWatermark = ""
		j.ConfirmedBatchID = ""
		j.ConfirmedBatchKey = ""
		j.ConfirmedPublicationID = ""
		j.Status = "idle"
		j.LastError = ""
	}
	if err := tx.Commit(); err != nil {
		return j, err
	}
	j.CreatedAt, j.UpdatedAt = existing.CreatedAt, now
	return j, nil
}

func (s *Store) ResetSyncJobWatermark(ctx context.Context, wsID, id string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE sync_jobs SET confirmed_watermark='', confirmed_batch_id='', confirmed_batch_key='', confirmed_publication_id='', last_error='', status='idle', updated_at=? WHERE workspace_id=? AND id=?`,
		model.NowISO(), wsID, id)
	return err
}

func (s *Store) GetSyncBatchByRunKey(ctx context.Context, jobID, runKey string) (model.SyncBatch, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+syncBatchCols+` FROM sync_batches WHERE job_id=? AND run_key=?`, jobID, runKey)
	b, err := scanSyncBatch(row)
	if errors.Is(err, sql.ErrNoRows) {
		return b, ErrNotFound
	}
	return b, err
}

func (s *Store) GetLatestSyncBatch(ctx context.Context, jobID string) (model.SyncBatch, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+syncBatchCols+` FROM sync_batches WHERE job_id=? ORDER BY created_at DESC, id DESC LIMIT 1`, jobID)
	b, err := scanSyncBatch(row)
	if errors.Is(err, sql.ErrNoRows) {
		return b, ErrNotFound
	}
	return b, err
}

func (s *Store) ListSyncBatches(ctx context.Context, jobID string, limit int) ([]model.SyncBatch, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+syncBatchCols+` FROM sync_batches WHERE job_id=? ORDER BY created_at DESC, id DESC LIMIT ?`, jobID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.SyncBatch{}
	for rows.Next() {
		b, err := scanSyncBatch(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

func (s *Store) UpsertSyncBatch(ctx context.Context, b model.SyncBatch) (model.SyncBatch, error) {
	now := model.NowISO()
	if b.ID == "" {
		existing, err := s.GetSyncBatchByRunKey(ctx, b.JobID, b.RunKey)
		if err == nil {
			b.ID = existing.ID
			b.CreatedAt = existing.CreatedAt
		} else if errors.Is(err, ErrNotFound) {
			b.ID = NewID("batch")
		} else {
			return b, err
		}
	}
	if b.CreatedAt == "" {
		b.CreatedAt = now
	}
	files, _ := json.Marshal(b.Files)
	noNew := 0
	if b.NoNewVersion {
		noNew = 1
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO sync_batches (id, workspace_id, job_id, run_key, status, stage, progress_rows, duration_ms, started_at, finished_at, staging_path, storage_mode, files_json, manifest_path, watermark_start, watermark_end, row_count, no_new_version, asset_version_id, dlt_state_path, log_text, error, batch_key, publication_id, definition_hash, input_hash, candidate_hash, ducklake_snapshot_id, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(job_id, run_key) DO UPDATE SET status=excluded.status, stage=excluded.stage, progress_rows=excluded.progress_rows, duration_ms=excluded.duration_ms, started_at=excluded.started_at, finished_at=excluded.finished_at, staging_path=excluded.staging_path, storage_mode=excluded.storage_mode, files_json=excluded.files_json, manifest_path=excluded.manifest_path, watermark_start=excluded.watermark_start, watermark_end=excluded.watermark_end, row_count=excluded.row_count, no_new_version=excluded.no_new_version, asset_version_id=excluded.asset_version_id, dlt_state_path=excluded.dlt_state_path, log_text=excluded.log_text, error=excluded.error, batch_key=excluded.batch_key, publication_id=excluded.publication_id, definition_hash=excluded.definition_hash, input_hash=excluded.input_hash, candidate_hash=excluded.candidate_hash, ducklake_snapshot_id=excluded.ducklake_snapshot_id, updated_at=excluded.updated_at`,
		b.ID, b.WorkspaceID, b.JobID, b.RunKey, b.Status, b.Stage, b.ProgressRows, b.DurationMs, b.StartedAt, b.FinishedAt, b.StagingPath, b.StorageMode, string(files), b.ManifestPath,
		b.WatermarkStart, b.WatermarkEnd, b.RowCount, noNew, b.AssetVersionID, b.DLTStatePath, b.LogText, b.Error, b.BatchKey, b.PublicationID, b.DefinitionHash, b.InputHash, b.CandidateHash, b.DuckLakeSnapshotID, b.CreatedAt, now)
	if err != nil {
		return b, err
	}
	b.UpdatedAt = now
	return b, nil
}

// ListAssetsByOrigin returns workspace assets filtered by origin (used for
// breaking-change impact and source listings).
func (s *Store) ListAssetsByOrigin(ctx context.Context, wsID, origin string) ([]model.Asset, error) {
	all, err := s.ListAssets(ctx, wsID)
	if err != nil {
		return nil, err
	}
	out := []model.Asset{}
	for _, a := range all {
		if a.Origin == origin {
			out = append(out, a)
		}
	}
	return out, nil
}

// ConfirmSyncBatch makes confirmation and its corresponding checkpoint
// indivisible. Publication has already committed and is reusable by run key.
func (s *Store) ConfirmSyncBatch(ctx context.Context, b model.SyncBatch, watermark, asset string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	now := model.NowISO()
	res, err := tx.ExecContext(ctx, `UPDATE sync_batches SET status='confirmed',error='',asset_version_id=?,row_count=?,updated_at=? WHERE workspace_id=? AND job_id=? AND run_key=?`, b.AssetVersionID, b.RowCount, now, b.WorkspaceID, b.JobID, b.RunKey)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return ErrNotFound
	}
	res, err = tx.ExecContext(ctx, `UPDATE sync_jobs SET status='success',last_error='',last_run_at=?,updated_at=?,current_asset_id=?,confirmed_watermark=CASE WHEN ?<>'' AND confirmed_watermark=? THEN ? ELSE confirmed_watermark END WHERE workspace_id=? AND id=?`, now, now, asset, watermark, b.WatermarkStart, watermark, b.WorkspaceID, b.JobID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return ErrNotFound
	}
	return tx.Commit()
}
