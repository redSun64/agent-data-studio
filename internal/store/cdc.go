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

const cdcJobCols = `id, workspace_id, connection_id, name, description, source_schema, source_table, target_schema, target_table,
primary_keys_json, schema_json, column_mappings_json, status, slot_name, publication_name, persisted_position, applied_position, published_position,
current_asset_id, current_version_id, confirmed_batch_id, confirmed_batch_key, confirmed_publication_id, last_error,
last_run_at, created_at, updated_at`

func scanCDCJob(row interface{ Scan(...any) error }) (model.CDCJob, error) {
	var j model.CDCJob
	var pks, schema, mappings string
	err := row.Scan(
		&j.ID, &j.WorkspaceID, &j.ConnectionID, &j.Name, &j.Description, &j.SourceSchema, &j.SourceTable,
		&j.TargetSchema, &j.TargetTable, &pks, &schema, &mappings, &j.Status, &j.SlotName, &j.PublicationName,
		&j.PersistedPosition, &j.AppliedPosition, &j.PublishedPosition, &j.CurrentAssetID, &j.CurrentVersionID,
		&j.ConfirmedBatchID, &j.ConfirmedBatchKey, &j.ConfirmedPublicationID, &j.LastError, &j.LastRunAt,
		&j.CreatedAt, &j.UpdatedAt,
	)
	if err != nil {
		return j, err
	}
	_ = json.Unmarshal([]byte(pks), &j.PrimaryKeys)
	if j.PrimaryKeys == nil {
		j.PrimaryKeys = []string{}
	}
	_ = json.Unmarshal([]byte(schema), &j.Columns)
	if j.Columns == nil {
		j.Columns = []model.Column{}
	}
	_ = json.Unmarshal([]byte(mappings), &j.ColumnMappings)
	if j.ColumnMappings == nil {
		j.ColumnMappings = []model.SyncColumnMapping{}
	}
	return j, nil
}

func (s *Store) ListCDCJobs(ctx context.Context, wsID string) ([]model.CDCJob, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+cdcJobCols+` FROM cdc_jobs WHERE workspace_id=? ORDER BY created_at ASC, id ASC`, wsID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.CDCJob{}
	for rows.Next() {
		j, err := scanCDCJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

func (s *Store) ListAllCDCJobs(ctx context.Context) ([]model.CDCJob, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+cdcJobCols+` FROM cdc_jobs ORDER BY created_at ASC, id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.CDCJob{}
	for rows.Next() {
		j, err := scanCDCJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

func (s *Store) GetCDCJob(ctx context.Context, wsID, id string) (model.CDCJob, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+cdcJobCols+` FROM cdc_jobs WHERE workspace_id=? AND id=?`, wsID, id)
	j, err := scanCDCJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return j, ErrNotFound
	}
	return j, err
}

func (s *Store) CreateCDCJob(ctx context.Context, j model.CDCJob) (model.CDCJob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := model.NowISO()
	if j.ID == "" {
		j.ID = NewID("cdc")
	}
	if j.TargetSchema == "" {
		j.TargetSchema = "main"
	}
	if j.Status == "" {
		j.Status = "stopped"
	}
	if j.PrimaryKeys == nil {
		j.PrimaryKeys = []string{}
	}
	if j.Columns == nil {
		j.Columns = []model.Column{}
	}
	if j.ColumnMappings == nil {
		j.ColumnMappings = []model.SyncColumnMapping{}
	}
	pks, _ := json.Marshal(j.PrimaryKeys)
	cols, _ := json.Marshal(j.Columns)
	mappings, _ := json.Marshal(j.ColumnMappings)
	_, err := s.db.ExecContext(ctx, `INSERT INTO cdc_jobs (id, workspace_id, connection_id, name, description, source_schema, source_table,
		target_schema, target_table, primary_keys_json, schema_json, column_mappings_json, status, slot_name, publication_name, persisted_position,
		applied_position, published_position, current_asset_id, current_version_id, confirmed_batch_id, confirmed_batch_key,
		confirmed_publication_id, last_error, last_run_at, created_at, updated_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		j.ID, j.WorkspaceID, j.ConnectionID, j.Name, j.Description, j.SourceSchema, j.SourceTable,
		j.TargetSchema, j.TargetTable, string(pks), string(cols), string(mappings), j.Status, j.SlotName, j.PublicationName,
		j.PersistedPosition, j.AppliedPosition, j.PublishedPosition, j.CurrentAssetID, j.CurrentVersionID,
		j.ConfirmedBatchID, j.ConfirmedBatchKey, j.ConfirmedPublicationID, j.LastError, j.LastRunAt, now, now)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.CDCJob{}, ErrConflict
		}
		return model.CDCJob{}, err
	}
	j.CreatedAt, j.UpdatedAt = now, now
	return j, nil
}

func (s *Store) UpdateCDCJobConfig(ctx context.Context, j model.CDCJob) (model.CDCJob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, err := s.GetCDCJob(ctx, j.WorkspaceID, j.ID)
	if err != nil {
		return j, err
	}
	if existing.Status == "running" {
		return j, fmt.Errorf("CDC 任务运行中，请先停止再修改")
	}
	now := model.NowISO()
	if j.ColumnMappings == nil {
		j.ColumnMappings = []model.SyncColumnMapping{}
	}
	pks, _ := json.Marshal(j.PrimaryKeys)
	cols, _ := json.Marshal(j.Columns)
	mappings, _ := json.Marshal(j.ColumnMappings)
	res, err := s.db.ExecContext(ctx, `UPDATE cdc_jobs SET connection_id=?, name=?, description=?, source_schema=?, source_table=?,
		target_schema=?, target_table=?, primary_keys_json=?, schema_json=?, column_mappings_json=?, updated_at=? WHERE workspace_id=? AND id=?`,
		j.ConnectionID, j.Name, j.Description, j.SourceSchema, j.SourceTable, j.TargetSchema, j.TargetTable,
		string(pks), string(cols), string(mappings), now, j.WorkspaceID, j.ID)
	if err != nil {
		return j, err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return j, ErrNotFound
	}
	j.CreatedAt, j.UpdatedAt = existing.CreatedAt, now
	return j, nil
}

func (s *Store) DeleteCDCJob(ctx context.Context, wsID, id string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM cdc_jobs WHERE workspace_id=? AND id=?`, wsID, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) UpdateCDCJobStatus(ctx context.Context, wsID, id, status, lastErr string) error {
	now := model.NowISO()
	_, err := s.db.ExecContext(ctx, `UPDATE cdc_jobs SET status=?, last_error=?, last_run_at=?, updated_at=? WHERE workspace_id=? AND id=?`,
		status, lastErr, now, now, wsID, id)
	return err
}

func (s *Store) UpdateCDCJobMeta(ctx context.Context, wsID, id, slotName, publicationName string, columns []model.Column) error {
	cols, _ := json.Marshal(columns)
	_, err := s.db.ExecContext(ctx, `UPDATE cdc_jobs SET slot_name=CASE WHEN ?<>'' THEN ? ELSE slot_name END,
		publication_name=CASE WHEN ?<>'' THEN ? ELSE publication_name END,
		schema_json=CASE WHEN ?<>'[]' THEN ? ELSE schema_json END, updated_at=? WHERE workspace_id=? AND id=?`,
		slotName, slotName, publicationName, publicationName, string(cols), string(cols), model.NowISO(), wsID, id)
	return err
}

func (s *Store) UpdateCDCJobPersisted(ctx context.Context, wsID, id, position string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE cdc_jobs SET persisted_position=?, updated_at=? WHERE workspace_id=? AND id=?`,
		position, model.NowISO(), wsID, id)
	return err
}

func (s *Store) UpdateCDCJobApplied(ctx context.Context, wsID, id, position string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE cdc_jobs SET applied_position=?, updated_at=? WHERE workspace_id=? AND id=?`,
		position, model.NowISO(), wsID, id)
	return err
}

func (s *Store) ResetCDCJobPositions(ctx context.Context, wsID, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var status string
	if err := tx.QueryRowContext(ctx, `SELECT status FROM cdc_jobs WHERE workspace_id=? AND id=?`, wsID, id).Scan(&status); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	if status == "running" {
		return fmt.Errorf("CDC 任务运行中，请先停止再复位位点")
	}
	if _, err := tx.ExecContext(ctx, `UPDATE cdc_jobs SET persisted_position='', applied_position='', published_position='',
		confirmed_batch_id='', confirmed_batch_key='', confirmed_publication_id='', last_error='', status='stopped', updated_at=?
		WHERE workspace_id=? AND id=?`, model.NowISO(), wsID, id); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM cdc_batches WHERE workspace_id=? AND job_id=?`, wsID, id); err != nil {
		return err
	}
	return tx.Commit()
}

const cdcBatchCols = `id, workspace_id, job_id, batch_key, mode, position_start, position_end, staging_path, files_json, row_count,
delete_count, status, publication_id, asset_version_id, snapshot_id, error, created_at, updated_at`

func scanCDCBatch(row interface{ Scan(...any) error }) (model.CDCBatch, error) {
	var b model.CDCBatch
	var files string
	err := row.Scan(&b.ID, &b.WorkspaceID, &b.JobID, &b.BatchKey, &b.Mode, &b.PositionStart, &b.PositionEnd,
		&b.StagingPath, &files, &b.RowCount, &b.DeleteCount, &b.Status, &b.PublicationID, &b.AssetVersionID,
		&b.SnapshotID, &b.Error, &b.CreatedAt, &b.UpdatedAt)
	if err != nil {
		return b, err
	}
	_ = json.Unmarshal([]byte(files), &b.Files)
	if b.Files == nil {
		b.Files = []model.SyncFile{}
	}
	return b, nil
}

func (s *Store) UpsertCDCBatch(ctx context.Context, b model.CDCBatch) (model.CDCBatch, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := model.NowISO()
	if b.ID == "" {
		existing, err := s.GetCDCBatchByKey(ctx, b.JobID, b.BatchKey)
		if err == nil {
			b.ID = existing.ID
			if b.CreatedAt == "" {
				b.CreatedAt = existing.CreatedAt
			}
		} else if errors.Is(err, ErrNotFound) {
			b.ID = NewID("cdcb")
		} else {
			return b, err
		}
	}
	if b.CreatedAt == "" {
		b.CreatedAt = now
	}
	files, _ := json.Marshal(b.Files)
	if b.Files == nil {
		files = []byte("[]")
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO cdc_batches (id, workspace_id, job_id, batch_key, mode, position_start, position_end,
		staging_path, files_json, row_count, delete_count, status, publication_id, asset_version_id, snapshot_id, error, created_at, updated_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
		ON CONFLICT(job_id, batch_key) DO UPDATE SET mode=excluded.mode, position_start=excluded.position_start,
		position_end=excluded.position_end, staging_path=excluded.staging_path, files_json=excluded.files_json,
		row_count=excluded.row_count, delete_count=excluded.delete_count, status=excluded.status,
		publication_id=excluded.publication_id, asset_version_id=excluded.asset_version_id, snapshot_id=excluded.snapshot_id,
		error=excluded.error, updated_at=excluded.updated_at`,
		b.ID, b.WorkspaceID, b.JobID, b.BatchKey, b.Mode, b.PositionStart, b.PositionEnd, b.StagingPath, string(files),
		b.RowCount, b.DeleteCount, b.Status, b.PublicationID, b.AssetVersionID, b.SnapshotID, b.Error, b.CreatedAt, now)
	if err != nil {
		return b, err
	}
	b.UpdatedAt = now
	return b, nil
}

func (s *Store) GetCDCBatchByKey(ctx context.Context, jobID, batchKey string) (model.CDCBatch, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+cdcBatchCols+` FROM cdc_batches WHERE job_id=? AND batch_key=?`, jobID, batchKey)
	b, err := scanCDCBatch(row)
	if errors.Is(err, sql.ErrNoRows) {
		return b, ErrNotFound
	}
	return b, err
}

func (s *Store) ListCDCBatches(ctx context.Context, jobID string, limit int) ([]model.CDCBatch, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+cdcBatchCols+` FROM cdc_batches WHERE job_id=? ORDER BY created_at DESC, id DESC LIMIT ?`, jobID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.CDCBatch{}
	for rows.Next() {
		b, err := scanCDCBatch(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// ConfirmCDCPublication atomically confirms the DuckLake publication, registers
// the new asset version, switches the asset pointer, confirms the CDC batch and
// advances the three CDC positions (persisted/applied/published). Conditional
// updates on the previous position and batch identity prevent out-of-order
// confirmation.
func (s *Store) ConfirmCDCPublication(ctx context.Context, pub model.DuckLakePublication, snapshotID int64) error {
	if len(pub.Entries) != 1 {
		return ErrConflict
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	now := model.NowISO()
	entriesJSON, publishedJSON := publicationJSON(pub)
	res, err := tx.ExecContext(ctx, `UPDATE ducklake_publications SET status='confirmed', snapshot_id=?, entries_json=?, published_version_ids_json=?,
		error='', confirmed_at=?, updated_at=? WHERE id=? AND workspace_id=? AND status='pending'`,
		snapshotID, entriesJSON, publishedJSON, now, now, pub.ID, pub.WorkspaceID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		existing, gerr := scanPublicationTx(ctx, tx, pub.ID)
		if gerr != nil {
			return gerr
		}
		if existing.Status == "confirmed" && existing.SnapshotID == snapshotID {
			return nil
		}
		return ErrConflict
	}
	entry := pub.Entries[0]
	if entry.Origin == "" {
		entry.Origin = "pipeline"
	}
	if entry.EntryKey == "" {
		entry.EntryKey = pub.BatchKey
	}
	if err := applyAssetVersionTx(ctx, tx, pub, entry, snapshotID, now); err != nil {
		return fmt.Errorf("confirm cdc asset/version: %w", err)
	}
	res, err = tx.ExecContext(ctx, `UPDATE cdc_batches SET status='confirmed', error='', asset_version_id=?, row_count=?, snapshot_id=?, updated_at=?
		WHERE workspace_id=? AND job_id=? AND batch_key=? AND status<>'confirmed'`,
		entry.AssetVersionID, entry.RowCount, snapshotID, now, pub.WorkspaceID, pub.JobID, pub.BatchKey)
	if err != nil {
		return fmt.Errorf("confirm cdc batch: %w", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return fmt.Errorf("confirm cdc batch: %w", ErrConflict)
	}
	position := pub.WatermarkEnd
	res, err = tx.ExecContext(ctx, `UPDATE cdc_jobs SET status='running', last_error='', last_run_at=?, updated_at=?,
		current_asset_id=?, current_version_id=?, published_position=?, applied_position=?, persisted_position=?,
		confirmed_batch_id=?, confirmed_batch_key=?, confirmed_publication_id=?
		WHERE workspace_id=? AND id=? AND published_position=? AND confirmed_batch_id=? AND confirmed_batch_key=? AND current_asset_id=?`,
		now, now, entry.AssetID, entry.AssetVersionID, position, position, position,
		func() string {
			var id string
			_ = tx.QueryRowContext(ctx, `SELECT id FROM cdc_batches WHERE job_id=? AND batch_key=?`, pub.JobID, pub.BatchKey).Scan(&id)
			return id
		}(), pub.BatchKey, pub.ID,
		pub.WorkspaceID, pub.JobID, pub.ExpectedPrevWatermark, pub.ExpectedPrevBatchID, pub.ExpectedPrevBatchKey, pub.ExpectedParentAssetID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return fmt.Errorf("confirm cdc job checkpoint: %w", ErrConflict)
	}
	return tx.Commit()
}
