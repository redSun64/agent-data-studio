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

const publicationCols = `id, workspace_id, catalog_id, kind, owner_id, run_key, job_id, batch_key, build_id, model_id, target_asset_id,
schema_name, table_name, definition_hash, input_hash, candidate_hash, expected_parent_version_id, expected_prev_watermark,
expected_prev_batch_id, expected_prev_batch_key, expected_parent_asset_id, watermark_start, watermark_end, logical_period, raw_row_count,
model_row_count, build_duration_ms, mode, primary_key, description, folder, entries_json, published_version_ids_json,
snapshot_id, status, error, created_at, updated_at, confirmed_at`

func scanPublication(row interface{ Scan(...any) error }) (model.DuckLakePublication, error) {
	var p model.DuckLakePublication
	var entries, published string
	err := row.Scan(
		&p.ID, &p.WorkspaceID, &p.CatalogID, &p.Kind, &p.OwnerID, &p.RunKey, &p.JobID, &p.BatchKey, &p.BuildID, &p.ModelID, &p.TargetAssetID,
		&p.Schema, &p.Table, &p.DefinitionHash, &p.InputHash, &p.CandidateHash, &p.ExpectedParentVersionID, &p.ExpectedPrevWatermark,
		&p.ExpectedPrevBatchID, &p.ExpectedPrevBatchKey, &p.ExpectedParentAssetID, &p.WatermarkStart, &p.WatermarkEnd, &p.LogicalPeriod, &p.RawRowCount,
		&p.ModelRowCount, &p.BuildDurationMs, &p.Mode, &p.PrimaryKey, &p.Description, &p.Folder, &entries, &published,
		&p.SnapshotID, &p.Status, &p.Error, &p.CreatedAt, &p.UpdatedAt, &p.ConfirmedAt,
	)
	if err != nil {
		return p, err
	}
	_ = json.Unmarshal([]byte(entries), &p.Entries)
	if p.Entries == nil {
		p.Entries = []model.DuckLakePublicationEntry{}
	}
	_ = json.Unmarshal([]byte(published), &p.PublishedVersionIDs)
	if p.PublishedVersionIDs == nil {
		p.PublishedVersionIDs = map[string]string{}
	}
	return p, nil
}

func publicationJSON(p model.DuckLakePublication) (entries, published string) {
	if p.Entries == nil {
		p.Entries = []model.DuckLakePublicationEntry{}
	}
	if p.PublishedVersionIDs == nil {
		p.PublishedVersionIDs = map[string]string{}
	}
	e, _ := json.Marshal(p.Entries)
	v, _ := json.Marshal(p.PublishedVersionIDs)
	return string(e), string(v)
}

func (s *Store) GetPublication(ctx context.Context, id string) (model.DuckLakePublication, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+publicationCols+` FROM ducklake_publications WHERE id=?`, id)
	p, err := scanPublication(row)
	if errors.Is(err, sql.ErrNoRows) {
		return p, ErrNotFound
	}
	return p, err
}

func (s *Store) FindPublication(ctx context.Context, wsID, kind, ownerID, runKey string) (model.DuckLakePublication, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+publicationCols+` FROM ducklake_publications WHERE workspace_id=? AND kind=? AND owner_id=? AND run_key=?`, wsID, kind, ownerID, runKey)
	p, err := scanPublication(row)
	if errors.Is(err, sql.ErrNoRows) {
		return p, ErrNotFound
	}
	return p, err
}

func (s *Store) CreatePublication(ctx context.Context, p model.DuckLakePublication) (model.DuckLakePublication, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := model.NowISO()
	if p.ID == "" {
		p.ID = NewID("pub")
	}
	if p.Schema == "" {
		p.Schema = "main"
	}
	if p.Status == "" {
		p.Status = "pending"
	}
	if p.OwnerID == "" {
		p.OwnerID = p.JobID
		if p.OwnerID == "" {
			p.OwnerID = p.ModelID
		}
	}
	if p.CreatedAt == "" {
		p.CreatedAt = now
	}
	p.UpdatedAt = now
	entries, published := publicationJSON(p)
	_, err := s.db.ExecContext(ctx, `INSERT INTO ducklake_publications (
		id, workspace_id, catalog_id, kind, owner_id, run_key, job_id, batch_key, build_id, model_id, target_asset_id,
		schema_name, table_name, definition_hash, input_hash, candidate_hash, expected_parent_version_id, expected_prev_watermark,
		expected_prev_batch_id, expected_prev_batch_key, expected_parent_asset_id, watermark_start, watermark_end, logical_period, raw_row_count,
		model_row_count, build_duration_ms, mode, primary_key, description, folder, entries_json, published_version_ids_json,
		snapshot_id, status, error, created_at, updated_at, confirmed_at
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		p.ID, p.WorkspaceID, p.CatalogID, p.Kind, p.OwnerID, p.RunKey, p.JobID, p.BatchKey, p.BuildID, p.ModelID, p.TargetAssetID,
		p.Schema, p.Table, p.DefinitionHash, p.InputHash, p.CandidateHash, p.ExpectedParentVersionID, p.ExpectedPrevWatermark,
		p.ExpectedPrevBatchID, p.ExpectedPrevBatchKey, p.ExpectedParentAssetID, p.WatermarkStart, p.WatermarkEnd, p.LogicalPeriod, p.RawRowCount,
		p.ModelRowCount, p.BuildDurationMs, p.Mode, p.PrimaryKey, p.Description, p.Folder, entries, published,
		p.SnapshotID, p.Status, p.Error, p.CreatedAt, p.UpdatedAt, p.ConfirmedAt)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.DuckLakePublication{}, ErrConflict
		}
		return model.DuckLakePublication{}, err
	}
	return p, nil
}

func (s *Store) UpdatePublicationPending(ctx context.Context, p model.DuckLakePublication) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	entries, published := publicationJSON(p)
	now := model.NowISO()
	res, err := s.db.ExecContext(ctx, `UPDATE ducklake_publications SET
		entries_json=?, published_version_ids_json=?, definition_hash=?, input_hash=?, candidate_hash=?,
		expected_parent_version_id=?, expected_prev_watermark=?, expected_prev_batch_id=?, expected_prev_batch_key=?,
		expected_parent_asset_id=?, watermark_start=?, watermark_end=?, logical_period=?, raw_row_count=?, model_row_count=?,
		build_duration_ms=?, mode=?, primary_key=?, description=?, folder=?, updated_at=?
		WHERE id=? AND workspace_id=? AND status='pending'`,
		entries, published, p.DefinitionHash, p.InputHash, p.CandidateHash,
		p.ExpectedParentVersionID, p.ExpectedPrevWatermark, p.ExpectedPrevBatchID, p.ExpectedPrevBatchKey,
		p.ExpectedParentAssetID, p.WatermarkStart, p.WatermarkEnd, p.LogicalPeriod, p.RawRowCount, p.ModelRowCount,
		p.BuildDurationMs, p.Mode, p.PrimaryKey, p.Description, p.Folder, now, p.ID, p.WorkspaceID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return ErrConflict
	}
	p.UpdatedAt = now
	return nil
}

func (s *Store) MarkPublicationConflict(ctx context.Context, id, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `UPDATE ducklake_publications SET status='conflict', error=?, updated_at=? WHERE id=? AND status='pending'`, reason, model.NowISO(), id)
	return err
}

func (s *Store) ListPendingPublications(ctx context.Context, wsID string) ([]model.DuckLakePublication, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+publicationCols+` FROM ducklake_publications WHERE workspace_id=? AND status='pending' ORDER BY created_at ASC, id ASC`, wsID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.DuckLakePublication{}
	for rows.Next() {
		p, err := scanPublication(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (s *Store) ListPublications(ctx context.Context, wsID string, limit int) ([]model.DuckLakePublication, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+publicationCols+` FROM ducklake_publications WHERE workspace_id=? ORDER BY created_at DESC, id DESC LIMIT ?`, wsID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.DuckLakePublication{}
	for rows.Next() {
		p, err := scanPublication(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (s *Store) GetCatalogState(ctx context.Context, wsID string) (model.DuckLakeCatalogState, error) {
	var st model.DuckLakeCatalogState
	var blocked int
	err := s.db.QueryRowContext(ctx, `SELECT workspace_id, blocked, reason, updated_at FROM ducklake_catalog_state WHERE workspace_id=?`, wsID).Scan(&st.WorkspaceID, &blocked, &st.Reason, &st.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return model.DuckLakeCatalogState{WorkspaceID: wsID}, nil
	}
	st.Blocked = blocked != 0
	return st, err
}

func (s *Store) SetCatalogBlocked(ctx context.Context, wsID string, blocked bool, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := 0
	if blocked {
		b = 1
	} else {
		reason = ""
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO ducklake_catalog_state(workspace_id, blocked, reason, updated_at) VALUES (?,?,?,?)
		ON CONFLICT(workspace_id) DO UPDATE SET blocked=excluded.blocked, reason=excluded.reason, updated_at=excluded.updated_at`,
		wsID, b, reason, model.NowISO())
	if err == nil {
		_, _ = s.db.ExecContext(ctx, `UPDATE workspaces SET ducklake_last_error=?, updated_at=? WHERE id=?`, reason, model.NowISO(), wsID)
	}
	return err
}

func (s *Store) SetWorkspaceDuckLakeCatalog(ctx context.Context, wsID, catalogID string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE workspaces SET ducklake_catalog_id=?, updated_at=? WHERE id=?`, catalogID, model.NowISO(), wsID)
	return err
}

// isOlderPeriodTx reports whether incomingPeriod is strictly older than an asset's
// already-promoted formal logical period (D1: prevents historical/late runs from demoting current pointers).
func isOlderPeriodTx(ctx context.Context, tx *sql.Tx, wsID, assetID, incomingPeriod string) bool {
	if strings.TrimSpace(incomingPeriod) == "" || strings.TrimSpace(assetID) == "" {
		return false
	}
	var currentPeriod string
	if err := tx.QueryRowContext(ctx, `SELECT current_logical_period FROM assets WHERE workspace_id=? AND id=?`, wsID, assetID).Scan(&currentPeriod); err != nil {
		return false
	}
	if strings.TrimSpace(currentPeriod) == "" {
		return false
	}
	return incomingPeriod < currentPeriod
}

// applyAssetVersionTx inserts or switches an asset version for a DuckLake
// publication entry. It fails with ErrConflict if the expected parent pointer
// no longer matches the current Go control-plane pointer (unless the entry is
// a historical period that preserves the existing formal pointer — D1).
func applyAssetVersionTx(ctx context.Context, tx *sql.Tx, pub model.DuckLakePublication, entry model.DuckLakePublicationEntry, snapshotID int64, now string) error {
	versionID := entry.AssetVersionID
	if versionID == "" {
		return ErrConflict
	}
	schema := entry.Schema
	if schema == "" {
		schema = "main"
	}
	columns, _ := json.Marshal(entry.Columns)
	if entry.Columns == nil {
		columns = []byte("[]")
	}
	samples, _ := json.Marshal(entry.SampleRows)
	if entry.SampleRows == nil {
		samples = []byte("[]")
	}
	inputVersions, _ := json.Marshal(entry.InputVersions)
	if entry.InputVersions == nil {
		inputVersions = []byte("{}")
	}
	ref := model.DuckLakeRef{WorkspaceID: pub.WorkspaceID, CatalogID: pub.CatalogID, Schema: schema, Table: entry.Table, SnapshotID: snapshotID}
	refJSON, _ := json.Marshal(ref)
	manifest, _ := json.Marshal(map[string]any{
		"publicationId": pub.ID, "catalogId": pub.CatalogID, "schema": schema, "table": entry.Table,
		"snapshotId": snapshotID, "runKey": pub.RunKey, "buildId": pub.BuildID, "candidateHash": entry.CandidateHash,
		"logicalPeriod": pub.LogicalPeriod, "createdAt": now,
	})
	filesJSON := "[]"
	var manifestJSON string
	if len(entry.Definition) > 0 {
		manifestJSON = string(entry.Definition)
	}
	_ = manifestJSON
	if entry.IsNewAsset {
		_, err := tx.ExecContext(ctx, `INSERT INTO assets (id, workspace_id, name, schema_name, connection_id, storage_engine, dialect, origin, description, folder, current_version_id, current_logical_period, model_id, source_job_id, created_at, updated_at)
			VALUES (?, ?, ?, ?, 'local-duckdb', 'duckdb', 'duckdb', ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			entry.AssetID, pub.WorkspaceID, entry.AssetName, schema, entry.Origin, entry.Description, entry.Folder, versionID, pub.LogicalPeriod, entry.ModelID, pub.JobID, now, now)
		if err != nil {
			if strings.Contains(strings.ToLower(err.Error()), "unique") {
				return ErrConflict
			}
			return err
		}
	} else {
		var current, currentPeriod string
		err := tx.QueryRowContext(ctx, `SELECT current_version_id, current_logical_period FROM assets WHERE workspace_id=? AND id=?`, pub.WorkspaceID, entry.AssetID).Scan(&current, &currentPeriod)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrConflict
		}
		if err != nil {
			return err
		}
		isHistorical := strings.TrimSpace(pub.LogicalPeriod) != "" && strings.TrimSpace(currentPeriod) != "" && pub.LogicalPeriod < currentPeriod
		if !isHistorical {
			if current != entry.ExpectedParentVersion {
				return ErrConflict
			}
			nextPeriod := currentPeriod
			if strings.TrimSpace(pub.LogicalPeriod) != "" && pub.LogicalPeriod >= currentPeriod {
				nextPeriod = pub.LogicalPeriod
			}
			res, err := tx.ExecContext(ctx, `UPDATE assets SET current_version_id=?, current_logical_period=?, model_id=CASE WHEN ?<>'' THEN ? ELSE model_id END, source_job_id=CASE WHEN ?<>'' THEN ? ELSE source_job_id END,
				description=CASE WHEN ?<>'' THEN ? ELSE description END, folder=CASE WHEN ?<>'' THEN ? ELSE folder END, updated_at=?
				WHERE workspace_id=? AND id=? AND current_version_id=?`,
				versionID, nextPeriod, entry.ModelID, entry.ModelID, pub.JobID, pub.JobID,
				entry.Description, entry.Description, entry.Folder, entry.Folder, now,
				pub.WorkspaceID, entry.AssetID, entry.ExpectedParentVersion)
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n != 1 {
				return ErrConflict
			}
		}
		// If isHistorical == true: DO NOT alter assets.current_version_id or current_logical_period;
		// only persist the immutable asset_versions row below so historical pinned reads work!
	}
	versionNum := entry.AssetVersionNumber
	if !entry.IsNewAsset {
		// D1 safety: historical/delayed runs insert immutable rows into asset_versions without moving
		// assets.current_version_id, so existing.CurrentVersion + 1 can collide with an already-inserted
		// historical version number. Allocate monotonically from MAX(version)+1 inside the write tx.
		var maxVer int
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(version), 0) FROM asset_versions WHERE asset_id=?`, entry.AssetID).Scan(&maxVer); err != nil {
			return err
		}
		if versionNum <= maxVer {
			versionNum = maxVer + 1
		}
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO asset_versions (id, asset_id, workspace_id, version, storage_path, row_count, size_bytes, columns_json, sample_rows_json,
		created_at, published_at, files_json, manifest_json, model_id, input_versions_json, storage_kind, definition_json, lake_ref_json)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		versionID, entry.AssetID, pub.WorkspaceID, versionNum, "", entry.RowCount, entry.SizeBytes,
		string(columns), string(samples), now, now, filesJSON, string(manifest), entry.ModelID, string(inputVersions), "ducklake", string(entry.Definition), string(refJSON))
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return ErrConflict
		}
		return err
	}
	return nil
}

// ConfirmSyncPublication atomically registers the raw asset version, switches
// its pointer, confirms the sync batch, advances the source position (with
// previous batch identity and watermark in the predicate) and confirms the
// publication ledger record.
func (s *Store) ConfirmSyncPublication(ctx context.Context, pub model.DuckLakePublication, snapshotID int64) error {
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
	res, err := tx.ExecContext(ctx, `UPDATE ducklake_publications SET status='confirmed', snapshot_id=?, entries_json=?, published_version_ids_json=?, error='', confirmed_at=?, updated_at=?
		WHERE id=? AND workspace_id=? AND status='pending'`,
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
	entry.ModelID = ""
	if entry.Origin == "" {
		entry.Origin = "pipeline"
	}
	if entry.EntryKey == "" {
		entry.EntryKey = pub.BatchKey
	}
	if err := applyAssetVersionTx(ctx, tx, pub, entry, snapshotID, now); err != nil {
		return fmt.Errorf("confirm sync asset/version: %w", err)
	}
	var batchID string
	err = tx.QueryRowContext(ctx, `UPDATE sync_batches SET status='confirmed', error='', asset_version_id=?, row_count=?, ducklake_snapshot_id=?, updated_at=?
    WHERE workspace_id=? AND job_id=? AND run_key=? AND batch_key=? AND status<>'confirmed' RETURNING id`,
		entry.AssetVersionID, entry.RowCount, snapshotID, now, pub.WorkspaceID, pub.JobID, pub.RunKey, pub.BatchKey).Scan(&batchID)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("confirm sync batch: %w", ErrConflict)
	}
	if err != nil {
		return fmt.Errorf("confirm sync batch: %w", err)
	}
	historical := isOlderPeriodTx(ctx, tx, pub.WorkspaceID, entry.AssetID, pub.LogicalPeriod)
	if !historical {
		watermark := pub.WatermarkEnd
		res, err = tx.ExecContext(ctx, `UPDATE sync_jobs SET status='success', last_error='', last_run_at=?, updated_at=?,
			current_asset_id=?, confirmed_watermark=CASE WHEN ?<>'' THEN ? ELSE confirmed_watermark END,
			confirmed_batch_id=?, confirmed_batch_key=?, confirmed_publication_id=?
			WHERE workspace_id=? AND id=? AND confirmed_watermark=? AND confirmed_batch_id=? AND confirmed_batch_key=? AND current_asset_id=?`,
			now, now, entry.AssetID, watermark, watermark, batchID, pub.BatchKey, pub.ID,
			pub.WorkspaceID, pub.JobID, pub.ExpectedPrevWatermark, pub.ExpectedPrevBatchID, pub.ExpectedPrevBatchKey, pub.ExpectedParentAssetID)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return fmt.Errorf("confirm sync job checkpoint: %w", ErrConflict)
		}
	}
	return tx.Commit()
}

func scanPublicationTx(ctx context.Context, tx *sql.Tx, id string) (model.DuckLakePublication, error) {
	row := tx.QueryRowContext(ctx, `SELECT `+publicationCols+` FROM ducklake_publications WHERE id=?`, id)
	p, err := scanPublication(row)
	if errors.Is(err, sql.ErrNoRows) {
		return p, ErrNotFound
	}
	return p, err
}

// ConfirmImportPublication atomically registers an imported file asset version,
// switches its pointer and confirms the publication ledger record.
func (s *Store) ConfirmImportPublication(ctx context.Context, pub model.DuckLakePublication, snapshotID int64) error {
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
	res, err := tx.ExecContext(ctx, `UPDATE ducklake_publications SET status='confirmed', snapshot_id=?, entries_json=?, published_version_ids_json=?, error='', confirmed_at=?, updated_at=?
		WHERE id=? AND workspace_id=? AND status='pending'`,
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
	entry.ModelID = ""
	if entry.Origin == "" {
		entry.Origin = "file"
	}
	if err := applyAssetVersionTx(ctx, tx, pub, entry, snapshotID, now); err != nil {
		return fmt.Errorf("confirm import asset/version: %w", err)
	}
	return tx.Commit()
}

// ConfirmModelPublication atomically registers all model closure asset
// versions, switches every pointer, updates model runtime state and marks the
// model build published together with the publication record.
func (s *Store) ConfirmModelPublication(ctx context.Context, pub model.DuckLakePublication, snapshotID int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	now := model.NowISO()
	entriesJSON, publishedJSON := publicationJSON(pub)
	res, err := tx.ExecContext(ctx, `UPDATE ducklake_publications SET status='confirmed', snapshot_id=?, entries_json=?, published_version_ids_json=?, error='', confirmed_at=?, updated_at=?
		WHERE id=? AND workspace_id=? AND status='pending'`,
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
	for _, entry := range pub.Entries {
		if entry.Origin == "" {
			entry.Origin = "sql_model"
		}
		historical := isOlderPeriodTx(ctx, tx, pub.WorkspaceID, entry.AssetID, pub.LogicalPeriod)
		if err := applyAssetVersionTx(ctx, tx, pub, entry, snapshotID, now); err != nil {
			return err
		}
		// D1: Historical/delayed older period keeps immutable version row & snapshot,
		// without demoting the model's formal latest stats or published asset pointer.
		if !historical {
			dur := pub.BuildDurationMs
			res, err = tx.ExecContext(ctx, `UPDATE models SET status='published', last_build_id=?, last_built_at=?, last_duration_ms=?, row_count=?, error='', published_asset_id=?, updated_at=?
				WHERE workspace_id=? AND id=?`,
				pub.BuildID, now, dur, entry.RowCount, entry.AssetID, now, pub.WorkspaceID, entry.ModelID)
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n != 1 {
				return ErrConflict
			}
		}
	}
	updated := 0
	if pub.BuildID != "" {
		res, err = tx.ExecContext(ctx, `UPDATE model_builds SET status='published', exit_code=0, error='', publication_id=?, published_version_ids_json=?, published_at=?,
			finished_at=CASE WHEN finished_at<>'' THEN finished_at ELSE ? END, duration_ms=CASE WHEN ? > 0 THEN ? ELSE duration_ms END
			WHERE workspace_id=? AND id=?`,
			pub.ID, publishedJSON, now, now, pub.BuildDurationMs, pub.BuildDurationMs, pub.WorkspaceID, pub.BuildID)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return ErrConflict
		}
		updated = 1
	}
	if updated == 0 {
		return ErrConflict
	}
	return tx.Commit()
}
