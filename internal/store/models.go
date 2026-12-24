package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/model"
)

const modelCols = `id, workspace_id, name, description, folder, destination_id, dialect, materialization, sql, params_json, tests_json, upstream_asset_ids_json, trigger_mode, cron_spec, timezone, status, revision, published_asset_id, last_build_id, last_built_at, last_duration_ms, row_count, error, created_at, updated_at`

func scanModel(row interface{ Scan(...any) error }) (model.SqlModel, error) {
	var m model.SqlModel
	var params, tests, upstream string
	err := row.Scan(&m.ID, &m.WorkspaceID, &m.Name, &m.Description, &m.Folder, &m.DestinationID, &m.Dialect, &m.Materialization, &m.SQL,
		&params, &tests, &upstream, &m.TriggerMode, &m.Cron, &m.Timezone, &m.Status, &m.Revision, &m.PublishedAssetID, &m.LastBuildID, &m.LastBuiltAt, &m.LastDurationMs, &m.RowCount, &m.Error, &m.CreatedAt, &m.UpdatedAt)
	if m.TriggerMode == "" {
		m.TriggerMode = "on_upstream"
	}
	if m.Timezone == "" {
		m.Timezone = "UTC"
	}
	if err != nil {
		return m, err
	}
	_ = json.Unmarshal([]byte(params), &m.Params)
	if m.Params == nil {
		m.Params = []model.ModelParam{}
	}
	_ = json.Unmarshal([]byte(tests), &m.Tests)
	if m.Tests == nil {
		m.Tests = []model.ModelTest{}
	}
	_ = json.Unmarshal([]byte(upstream), &m.UpstreamAssetIDs)
	if m.UpstreamAssetIDs == nil {
		m.UpstreamAssetIDs = []string{}
	}
	return m, nil
}

func (s *Store) ListModels(ctx context.Context, wsID string) ([]model.SqlModel, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+modelCols+` FROM models WHERE workspace_id=? ORDER BY created_at ASC`, wsID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.SqlModel{}
	for rows.Next() {
		m, err := scanModel(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *Store) GetModel(ctx context.Context, wsID, id string) (model.SqlModel, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+modelCols+` FROM models WHERE workspace_id=? AND id=?`, wsID, id)
	m, err := scanModel(row)
	if errors.Is(err, sql.ErrNoRows) {
		return m, ErrNotFound
	}
	return m, err
}

func (s *Store) GetModelByName(ctx context.Context, wsID, name string) (model.SqlModel, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+modelCols+` FROM models WHERE workspace_id=? AND lower(name)=lower(?)`, wsID, name)
	m, err := scanModel(row)
	if errors.Is(err, sql.ErrNoRows) {
		return m, ErrNotFound
	}
	return m, err
}

func modelJSON(m model.SqlModel) (params, tests, upstream string) {
	p, _ := json.Marshal(m.Params)
	t, _ := json.Marshal(m.Tests)
	u, _ := json.Marshal(m.UpstreamAssetIDs)
	return string(p), string(t), string(u)
}

func (s *Store) CreateModel(ctx context.Context, m model.SqlModel) (model.SqlModel, error) {
	now := model.NowISO()
	if m.ID == "" {
		m.ID = NewID("model")
	}
	if m.Revision <= 0 {
		m.Revision = 1
	}
	if m.DestinationID == "" {
		m.DestinationID = model.LocalConnectionID
	}
	if m.Dialect == "" {
		m.Dialect = "duckdb"
	}
	if m.Materialization == "" {
		m.Materialization = "table"
	}
	if m.Status == "" {
		m.Status = "draft"
	}
	p, t, u := modelJSON(m)
	if m.Timezone == "" {
		m.Timezone = "UTC"
	}
	if m.TriggerMode == "" {
		m.TriggerMode = "on_upstream"
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO models (id, workspace_id, name, description, folder, destination_id, dialect, materialization, sql, params_json, tests_json, upstream_asset_ids_json, trigger_mode, cron_spec, timezone, status, revision, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		m.ID, m.WorkspaceID, m.Name, m.Description, m.Folder, m.DestinationID, m.Dialect, m.Materialization, m.SQL, p, t, u, m.TriggerMode, m.Cron, m.Timezone, m.Status, m.Revision, now, now)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.SqlModel{}, ErrConflict
		}
		return model.SqlModel{}, err
	}
	m.CreatedAt, m.UpdatedAt = now, now
	return m, nil
}

func (s *Store) UpdateModel(ctx context.Context, m model.SqlModel) (model.SqlModel, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, err := s.GetModel(ctx, m.WorkspaceID, m.ID)
	if err != nil {
		return m, err
	}
	if m.Revision > 0 && existing.Revision != m.Revision-1 && existing.Revision != m.Revision {
		return m, ErrConflict
	}
	if m.Revision <= 0 || m.Revision <= existing.Revision {
		m.Revision = existing.Revision + 1
	}
	if m.DestinationID == "" {
		m.DestinationID = existing.DestinationID
	}
	if m.Materialization == "" {
		m.Materialization = existing.Materialization
	}
	if m.Status == "" {
		m.Status = existing.Status
	}
	p, t, u := modelJSON(m)
	now := model.NowISO()
	if m.TriggerMode == "" {
		m.TriggerMode = existing.TriggerMode
	}
	if m.Cron == "" {
		m.Cron = existing.Cron
	}
	if m.Timezone == "" {
		m.Timezone = existing.Timezone
	}
	_, err = s.db.ExecContext(ctx, `UPDATE models SET name=?, description=?, folder=?, destination_id=?, dialect=?, materialization=?, sql=?, params_json=?, tests_json=?, upstream_asset_ids_json=?, trigger_mode=?, cron_spec=?, timezone=?, status=?, revision=?, updated_at=? WHERE workspace_id=? AND id=?`,
		m.Name, m.Description, m.Folder, m.DestinationID, m.Dialect, m.Materialization, m.SQL, p, t, u, m.TriggerMode, m.Cron, m.Timezone, m.Status, m.Revision, now, m.WorkspaceID, m.ID)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.SqlModel{}, ErrConflict
		}
		return m, err
	}
	m.CreatedAt, m.UpdatedAt = existing.CreatedAt, now
	m.PublishedAssetID = existing.PublishedAssetID
	m.LastBuildID, m.LastBuiltAt, m.LastDurationMs, m.RowCount, m.Error = existing.LastBuildID, existing.LastBuiltAt, existing.LastDurationMs, existing.RowCount, existing.Error
	return m, nil
}

func (s *Store) DeleteModel(ctx context.Context, wsID, id string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM models WHERE workspace_id=? AND id=?`, wsID, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) UpdateModelRuntime(ctx context.Context, wsID, id, status, buildID, builtAt string, durationMs, rowCount int64, errText, publishedAssetID string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE models SET status=?, last_build_id=?, last_built_at=?, last_duration_ms=?, row_count=?, error=?, published_asset_id=CASE WHEN ?<>'' THEN ? ELSE published_asset_id END, updated_at=? WHERE workspace_id=? AND id=?`,
		status, buildID, builtAt, durationMs, rowCount, errText, publishedAssetID, publishedAssetID, model.NowISO(), wsID, id)
	return err
}

const buildCols = `id, workspace_id, model_id, run_key, status, exit_code, started_at, finished_at, duration_ms, log_text, compiled_sql, manifest_json, run_results_json, error, candidate_dir, output_files_json, input_versions_json, published_version_ids_json, published_at, publication_id, created_at`

func scanBuild(row interface{ Scan(...any) error }) (model.ModelBuild, error) {
	var b model.ModelBuild
	var manifest, runResults, outputFiles, inputs, published string
	err := row.Scan(&b.ID, &b.WorkspaceID, &b.ModelID, &b.RunKey, &b.Status, &b.ExitCode, &b.StartedAt, &b.FinishedAt, &b.DurationMs, &b.LogText, &b.CompiledSQL, &manifest, &runResults, &b.Error, &b.CandidateDir, &outputFiles, &inputs, &published, &b.PublishedAt, &b.PublicationID, &b.CreatedAt)
	if err != nil {
		return b, err
	}
	if manifest != "" {
		b.Manifest = json.RawMessage(manifest)
	}
	if runResults != "" {
		b.RunResults = json.RawMessage(runResults)
	}
	_ = json.Unmarshal([]byte(outputFiles), &b.OutputFiles)
	if b.OutputFiles == nil {
		b.OutputFiles = []string{}
	}
	_ = json.Unmarshal([]byte(inputs), &b.InputVersions)
	if b.InputVersions == nil {
		b.InputVersions = map[string]string{}
	}
	_ = json.Unmarshal([]byte(published), &b.PublishedVersionIDs)
	if b.PublishedVersionIDs == nil {
		b.PublishedVersionIDs = map[string]string{}
	}
	return b, nil
}

func (s *Store) GetModelBuild(ctx context.Context, wsID, id string) (model.ModelBuild, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+buildCols+` FROM model_builds WHERE workspace_id=? AND id=?`, wsID, id)
	b, err := scanBuild(row)
	if errors.Is(err, sql.ErrNoRows) {
		return b, ErrNotFound
	}
	return b, err
}

func (s *Store) GetModelBuildByRunKey(ctx context.Context, modelID, runKey string) (model.ModelBuild, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+buildCols+` FROM model_builds WHERE model_id=? AND run_key=?`, modelID, runKey)
	b, err := scanBuild(row)
	if errors.Is(err, sql.ErrNoRows) {
		return b, ErrNotFound
	}
	return b, err
}

func (s *Store) ListModelBuilds(ctx context.Context, wsID, modelID string, limit int) ([]model.ModelBuild, error) {
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	query := `SELECT ` + buildCols + ` FROM model_builds WHERE workspace_id=?`
	args := []any{wsID}
	if modelID != "" {
		query += ` AND model_id=?`
		args = append(args, modelID)
	}
	query += ` ORDER BY started_at DESC, id DESC LIMIT ?`
	args = append(args, limit)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.ModelBuild{}
	for rows.Next() {
		b, err := scanBuild(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

func (s *Store) CreateModelBuild(ctx context.Context, b model.ModelBuild) (model.ModelBuild, error) {
	now := model.NowISO()
	if b.ID == "" {
		b.ID = NewID("build")
	}
	if b.StartedAt == "" {
		b.StartedAt = now
	}
	if b.CreatedAt == "" {
		b.CreatedAt = now
	}
	manifest := string(b.Manifest)
	runResults := string(b.RunResults)
	outputs, _ := json.Marshal(b.OutputFiles)
	inputs, _ := json.Marshal(b.InputVersions)
	published, _ := json.Marshal(b.PublishedVersionIDs)
	_, err := s.db.ExecContext(ctx, `INSERT INTO model_builds (id, workspace_id, model_id, run_key, status, exit_code, started_at, finished_at, duration_ms, log_text, compiled_sql, manifest_json, run_results_json, error, candidate_dir, output_files_json, input_versions_json, published_version_ids_json, published_at, publication_id, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		b.ID, b.WorkspaceID, b.ModelID, b.RunKey, b.Status, b.ExitCode, b.StartedAt, b.FinishedAt, b.DurationMs, b.LogText, b.CompiledSQL, manifest, runResults, b.Error, b.CandidateDir, string(outputs), string(inputs), string(published), b.PublishedAt, b.PublicationID, b.CreatedAt)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.ModelBuild{}, ErrConflict
		}
		return model.ModelBuild{}, err
	}
	return b, nil
}

func (s *Store) UpdateModelBuild(ctx context.Context, b model.ModelBuild) error {
	manifest := string(b.Manifest)
	runResults := string(b.RunResults)
	outputs, _ := json.Marshal(b.OutputFiles)
	inputs, _ := json.Marshal(b.InputVersions)
	published, _ := json.Marshal(b.PublishedVersionIDs)
	_, err := s.db.ExecContext(ctx, `UPDATE model_builds SET status=?, exit_code=?, finished_at=?, duration_ms=?, log_text=?, compiled_sql=?, manifest_json=?, run_results_json=?, error=?, candidate_dir=?, output_files_json=?, input_versions_json=?, published_version_ids_json=?, published_at=?, publication_id=? WHERE id=?`,
		b.Status, b.ExitCode, b.FinishedAt, b.DurationMs, b.LogText, b.CompiledSQL, manifest, runResults, b.Error, b.CandidateDir, string(outputs), string(inputs), string(published), b.PublishedAt, b.PublicationID, b.ID)
	return err
}

func (s *Store) FindAssetByModelID(ctx context.Context, wsID, modelID string) (model.Asset, error) {
	var id string
	err := s.db.QueryRowContext(ctx, `SELECT id FROM assets WHERE workspace_id=? AND model_id=?`, wsID, modelID).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Asset{}, ErrNotFound
	}
	if err != nil {
		return model.Asset{}, err
	}
	return s.GetAsset(ctx, wsID, id)
}
