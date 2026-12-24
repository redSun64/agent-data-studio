package store

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pressly/goose/v3"
	_ "modernc.org/sqlite"

	"github.com/redSun64/agent-data-studio/internal/model"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

var (
	ErrNotFound = errors.New("not found")
	ErrConflict = errors.New("conflict")
)

type Store struct {
	db *sql.DB
	mu sync.Mutex
}

func Open(path string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	dsn := "file:" + filepath.ToSlash(path) + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_pragma=synchronous(NORMAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	// A single connection keeps SQLite writes deterministic and avoids SQLITE_BUSY
	// storms while control-plane queries are short.
	db.SetMaxOpenConns(1)
	goose.SetBaseFS(migrationFS)
	goose.SetLogger(goose.NopLogger())
	if err := goose.SetDialect("sqlite3"); err != nil {
		db.Close()
		return nil, err
	}
	if err := goose.Up(db, "migrations"); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	s := &Store{db: db}
	if err := s.ensureDefaultWorkspace(context.Background()); err != nil {
		db.Close()
		return nil, err
	}
	if err := s.ensureAllWorkspacesDuckLake(context.Background()); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) ensureAllWorkspacesDuckLake(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM workspaces WHERE ducklake_enabled = 0 OR ducklake_catalog_id = ''`)
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err == nil {
			ids = append(ids, id)
		}
	}
	rows.Close()
	for _, id := range ids {
		cid := NewID("dl")
		_, err := s.db.ExecContext(ctx, `UPDATE workspaces SET ducklake_enabled = 1, ducklake_catalog_id = CASE WHEN ducklake_catalog_id = '' THEN ? ELSE ducklake_catalog_id END, updated_at = ? WHERE id = ?`, cid, model.NowISO(), id)
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) Close() error { return s.db.Close() }
func (s *Store) DB() *sql.DB  { return s.db }

func (s *Store) ensureDefaultWorkspace(ctx context.Context) error {
	var n int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM workspaces`).Scan(&n); err != nil {
		return err
	}
	if n > 0 {
		return nil
	}
	now := model.NowISO()
	catalogID := NewID("dl")
	_, err := s.db.ExecContext(ctx, `INSERT INTO workspaces (id, slug, name, description, control_plane, autonomy_policy, asset_folders_json, ducklake_enabled, ducklake_catalog_id, ducklake_last_error, created_at, updated_at) VALUES (?, ?, ?, ?, 'sqlite', 'review_required', ?, 1, ?, '', ?, ?)`,
		"default", "default", "默认工作空间", "Agent Data Studio 本地工作空间", `[]`, catalogID, now, now)
	return err
}

func scanWorkspace(row interface{ Scan(...any) error }) (model.Workspace, error) {
	var w model.Workspace
	var folders string
	var ducklakeEnabled int
	if err := row.Scan(&w.ID, &w.Slug, &w.Name, &w.Description, &w.ControlPlane, &w.AutonomyPolicy, &folders, &ducklakeEnabled, &w.DuckLakeCatalogID, &w.DuckLakeLastError, &w.CreatedAt, &w.UpdatedAt); err != nil {
		return w, err
	}
	w.DuckLakeEnabled = ducklakeEnabled != 0
	_ = json.Unmarshal([]byte(folders), &w.AssetFolders)
	if w.AssetFolders == nil {
		w.AssetFolders = []string{}
	}
	return w, nil
}

const workspaceCols = `id, slug, name, description, control_plane, autonomy_policy, asset_folders_json, ducklake_enabled, ducklake_catalog_id, ducklake_last_error, created_at, updated_at`

func (s *Store) ListWorkspaces(ctx context.Context) ([]model.Workspace, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+workspaceCols+` FROM workspaces ORDER BY created_at ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.Workspace{}
	for rows.Next() {
		w, err := scanWorkspace(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

func (s *Store) GetWorkspace(ctx context.Context, idOrSlug string) (model.Workspace, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+workspaceCols+` FROM workspaces WHERE id = ? OR slug = ? LIMIT 1`, idOrSlug, idOrSlug)
	w, err := scanWorkspace(row)
	if errors.Is(err, sql.ErrNoRows) {
		return w, ErrNotFound
	}
	return w, err
}

func (s *Store) CreateWorkspace(ctx context.Context, w model.Workspace) (model.Workspace, error) {
	now := model.NowISO()
	if w.ID == "" {
		w.ID = NewID("ws")
	}
	if w.ControlPlane == "" {
		w.ControlPlane = "sqlite"
	}
	if w.AutonomyPolicy == "" {
		w.AutonomyPolicy = "review_required"
	}
	if w.AssetFolders == nil {
		w.AssetFolders = []string{}
	}
	folders, _ := json.Marshal(w.AssetFolders)
	if w.DuckLakeEnabled && w.DuckLakeCatalogID == "" {
		w.DuckLakeCatalogID = NewID("dl")
	}
	enabled := 0
	if w.DuckLakeEnabled {
		enabled = 1
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO workspaces (id, slug, name, description, control_plane, autonomy_policy, asset_folders_json, ducklake_enabled, ducklake_catalog_id, ducklake_last_error, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		w.ID, w.Slug, w.Name, w.Description, w.ControlPlane, w.AutonomyPolicy, string(folders), enabled, w.DuckLakeCatalogID, w.DuckLakeLastError, now, now)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.Workspace{}, ErrConflict
		}
		return model.Workspace{}, err
	}
	w.CreatedAt, w.UpdatedAt = now, now
	return w, nil
}

func (s *Store) UpdateWorkspace(ctx context.Context, w model.Workspace) error {
	if w.AssetFolders == nil {
		w.AssetFolders = []string{}
	}
	folders, _ := json.Marshal(w.AssetFolders)
	if w.DuckLakeEnabled && w.DuckLakeCatalogID == "" {
		w.DuckLakeCatalogID = NewID("dl")
	}
	enabled := 0
	if w.DuckLakeEnabled {
		enabled = 1
	}
	_, err := s.db.ExecContext(ctx, `UPDATE workspaces SET name=?, description=?, autonomy_policy=?, asset_folders_json=?, ducklake_enabled=?, ducklake_catalog_id=?, updated_at=? WHERE id=?`,
		w.Name, w.Description, w.AutonomyPolicy, string(folders), enabled, w.DuckLakeCatalogID, model.NowISO(), w.ID)
	return err
}

var idCounter atomic.Uint64

func NewID(prefix string) string {
	return fmt.Sprintf("%s-%d-%d", prefix, time.Now().UnixNano(), idCounter.Add(1))
}

// ---------- assets ----------

const assetCols = `a.id, a.workspace_id, a.model_id, a.source_job_id, a.name, a.schema_name, a.connection_id, a.storage_engine, a.dialect, a.origin, a.description, a.folder, a.current_version_id,
COALESCE(v.version, 0), COALESCE(v.row_count, 0), COALESCE(v.size_bytes, 0), COALESCE(v.columns_json, '[]'), COALESCE(v.sample_rows_json, '[]'), a.created_at, a.updated_at`

func (s *Store) ListAssets(ctx context.Context, wsID string) ([]model.Asset, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+assetCols+` FROM assets a LEFT JOIN asset_versions v ON v.id = a.current_version_id WHERE a.workspace_id = ? ORDER BY a.created_at DESC`, wsID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.Asset{}
	for rows.Next() {
		var a model.Asset
		var cols, samples string
		var size int64
		if err := rows.Scan(&a.ID, &a.WorkspaceID, &a.ModelID, &a.SourceJobID, &a.Name, &a.Schema, &a.ConnectionID, &a.StorageEngine, &a.Dialect, &a.Origin, &a.Description, &a.Folder, &a.CurrentVersionID,
			&a.CurrentVersion, &a.RowCount, &size, &cols, &samples, &a.CreatedAt, &a.UpdatedAt); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(cols), &a.Columns)
		_ = json.Unmarshal([]byte(samples), &a.SampleRows)
		if a.Columns == nil {
			a.Columns = []model.Column{}
		}
		if a.SampleRows == nil {
			a.SampleRows = []model.Row{}
		}
		a.CompressedSizeMb = float64(size) / (1024 * 1024)
		a.StorageEngine, a.Dialect = "duckdb", "duckdb"
		a.FreshnessLabel = "已发布"
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *Store) GetAsset(ctx context.Context, wsID, assetID string) (model.Asset, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+assetCols+` FROM assets a LEFT JOIN asset_versions v ON v.id = a.current_version_id WHERE a.workspace_id = ? AND a.id = ?`, wsID, assetID)
	var a model.Asset
	var cols, samples string
	var size int64
	err := row.Scan(&a.ID, &a.WorkspaceID, &a.ModelID, &a.SourceJobID, &a.Name, &a.Schema, &a.ConnectionID, &a.StorageEngine, &a.Dialect, &a.Origin, &a.Description, &a.Folder, &a.CurrentVersionID,
		&a.CurrentVersion, &a.RowCount, &size, &cols, &samples, &a.CreatedAt, &a.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return a, ErrNotFound
	}
	if err != nil {
		return a, err
	}
	_ = json.Unmarshal([]byte(cols), &a.Columns)
	_ = json.Unmarshal([]byte(samples), &a.SampleRows)
	if a.Columns == nil {
		a.Columns = []model.Column{}
	}
	if a.SampleRows == nil {
		a.SampleRows = []model.Row{}
	}
	a.CompressedSizeMb = float64(size) / (1024 * 1024)
	a.StorageEngine, a.Dialect = "duckdb", "duckdb"
	a.FreshnessLabel = "已发布"
	return a, nil
}

func (s *Store) FindAssetByName(ctx context.Context, wsID, schema, name string) (model.Asset, error) {
	if schema == "" {
		schema = "main"
	}
	var id string
	err := s.db.QueryRowContext(ctx, `SELECT id FROM assets WHERE workspace_id = ? AND schema_name = ? AND lower(name) = lower(?)`, wsID, schema, name).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Asset{}, ErrNotFound
	}
	if err != nil {
		return model.Asset{}, err
	}
	return s.GetAsset(ctx, wsID, id)
}

func lakeRefJSON(v model.AssetVersion) string {
	if v.DuckLake == nil {
		return ""
	}
	if v.DuckLake.WorkspaceID == "" {
		v.DuckLake.WorkspaceID = v.WorkspaceID
	}
	b, _ := json.Marshal(v.DuckLake)
	return string(b)
}

func decodeLakeRef(raw string, wsID string) *model.DuckLakeRef {
	if raw == "" {
		return nil
	}
	var ref model.DuckLakeRef
	if json.Unmarshal([]byte(raw), &ref) != nil {
		return nil
	}
	if ref.WorkspaceID == "" {
		ref.WorkspaceID = wsID
	}
	return &ref
}

func (s *Store) GetAssetVersion(ctx context.Context, versionID string) (model.AssetVersion, error) {
	var v model.AssetVersion
	var cols, samples string
	var files, manifest, inputVersions, definition, lakeRef string
	err := s.db.QueryRowContext(ctx, `SELECT v.id, v.asset_id, v.workspace_id, v.version, v.storage_path, v.row_count, v.size_bytes, v.columns_json, v.sample_rows_json, v.created_at, v.published_at,
		CASE WHEN a.current_version_id = v.id THEN 1 ELSE 0 END, a.name, a.schema_name, v.files_json, v.manifest_json, v.model_id, v.input_versions_json, v.storage_kind, v.definition_json, v.lake_ref_json
		FROM asset_versions v JOIN assets a ON a.id = v.asset_id WHERE v.id = ?`, versionID).Scan(
		&v.ID, &v.AssetID, &v.WorkspaceID, &v.Version, &v.StoragePath, &v.RowCount, &v.SizeBytes, &cols, &samples, &v.CreatedAt, &v.PublishedAt, &v.IsCurrent, &v.AssetName, &v.SchemaName, &files, &manifest, &v.ModelID, &inputVersions, &v.StorageKind, &definition, &lakeRef)
	if errors.Is(err, sql.ErrNoRows) {
		return v, ErrNotFound
	}
	if err != nil {
		return v, err
	}
	_ = json.Unmarshal([]byte(cols), &v.Columns)
	_ = json.Unmarshal([]byte(samples), &v.SampleRows)
	_ = json.Unmarshal([]byte(files), &v.Files)
	_ = json.Unmarshal([]byte(inputVersions), &v.InputVersions)
	if manifest != "" {
		v.Manifest = json.RawMessage(manifest)
	}
	if definition != "" {
		v.Definition = json.RawMessage(definition)
	}
	v.DuckLake = decodeLakeRef(lakeRef, v.WorkspaceID)
	return v, nil
}

func (s *Store) ListAssetVersions(ctx context.Context, wsID, assetID string) ([]model.AssetVersion, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT v.id, v.asset_id, v.workspace_id, v.version, v.storage_path, v.row_count, v.size_bytes, v.columns_json, v.sample_rows_json, v.created_at, v.published_at,
		CASE WHEN a.current_version_id = v.id THEN 1 ELSE 0 END, a.name, a.schema_name, v.files_json, v.manifest_json, v.model_id, v.input_versions_json, v.storage_kind, v.definition_json, v.lake_ref_json
		FROM asset_versions v JOIN assets a ON a.id = v.asset_id WHERE a.workspace_id = ? AND v.asset_id = ? ORDER BY v.version DESC`, wsID, assetID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.AssetVersion{}
	for rows.Next() {
		var v model.AssetVersion
		var cols, samples, files, manifest, inputVersions, definition, lakeRef string
		if err := rows.Scan(&v.ID, &v.AssetID, &v.WorkspaceID, &v.Version, &v.StoragePath, &v.RowCount, &v.SizeBytes, &cols, &samples, &v.CreatedAt, &v.PublishedAt, &v.IsCurrent, &v.AssetName, &v.SchemaName, &files, &manifest, &v.ModelID, &inputVersions, &v.StorageKind, &definition, &lakeRef); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(cols), &v.Columns)
		_ = json.Unmarshal([]byte(samples), &v.SampleRows)
		_ = json.Unmarshal([]byte(files), &v.Files)
		_ = json.Unmarshal([]byte(inputVersions), &v.InputVersions)
		if manifest != "" {
			v.Manifest = json.RawMessage(manifest)
		}
		if definition != "" {
			v.Definition = json.RawMessage(definition)
		}
		v.DuckLake = decodeLakeRef(lakeRef, v.WorkspaceID)
		out = append(out, v)
	}
	return out, rows.Err()
}

// CreateAssetWithVersion atomically registers an asset and its first version.
func (s *Store) CreateAssetWithVersion(ctx context.Context, a model.Asset, v model.AssetVersion) (model.Asset, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := model.NowISO()
	if a.ID == "" {
		a.ID = NewID("asset")
	}
	if v.ID == "" {
		v.ID = NewID("ver")
	}
	if a.Schema == "" {
		a.Schema = "main"
	}
	v.AssetID, v.WorkspaceID, v.Version, v.CreatedAt, v.PublishedAt = a.ID, a.WorkspaceID, 1, now, now
	cols, _ := json.Marshal(v.Columns)
	samples, _ := json.Marshal(v.SampleRows)
	files, _ := json.Marshal(v.Files)
	inputVersions, _ := json.Marshal(v.InputVersions)
	if v.StorageKind == "" {
		v.StorageKind = "local"
	}
	if v.ModelID == "" {
		v.ModelID = a.ModelID
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return a, err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO assets (id, workspace_id, name, schema_name, connection_id, storage_engine, dialect, origin, description, folder, current_version_id, model_id, source_job_id, created_at, updated_at)
		VALUES (?, ?, ?, ?, 'local-duckdb', 'duckdb', 'duckdb', ?, ?, ?, ?, ?, ?, ?, ?)`,
		a.ID, a.WorkspaceID, a.Name, a.Schema, a.Origin, a.Description, a.Folder, v.ID, a.ModelID, a.SourceJobID, now, now)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return a, ErrConflict
		}
		return a, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO asset_versions (id, asset_id, workspace_id, version, storage_path, row_count, size_bytes, columns_json, sample_rows_json, files_json, manifest_json, model_id, input_versions_json, storage_kind, definition_json, lake_ref_json, created_at, published_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		v.ID, v.AssetID, v.WorkspaceID, v.Version, v.StoragePath, v.RowCount, v.SizeBytes, string(cols), string(samples), string(files), string(v.Manifest), v.ModelID, string(inputVersions), v.StorageKind, string(v.Definition), lakeRefJSON(v), now, now)
	if err != nil {
		return a, err
	}
	if err := tx.Commit(); err != nil {
		return a, err
	}
	a.CurrentVersionID, a.CurrentVersion = v.ID, 1
	a.RowCount, a.CompressedSizeMb = v.RowCount, float64(v.SizeBytes)/(1024*1024)
	a.Columns, a.SampleRows = v.Columns, v.SampleRows
	a.CreatedAt, a.UpdatedAt = now, now
	return a, nil
}

// AddAssetVersion atomically appends a new immutable version and switches the
// current pointer for the asset.
func (s *Store) AddAssetVersion(ctx context.Context, assetID string, v model.AssetVersion, description, folder *string) (model.AssetVersion, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := model.NowISO()
	var next int
	if err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(version), 0) + 1 FROM asset_versions WHERE asset_id = ?`, assetID).Scan(&next); err != nil {
		return v, err
	}
	if v.ID == "" {
		v.ID = NewID("ver")
	}
	v.AssetID, v.Version, v.CreatedAt, v.PublishedAt = assetID, next, now, now
	cols, _ := json.Marshal(v.Columns)
	samples, _ := json.Marshal(v.SampleRows)
	files, _ := json.Marshal(v.Files)
	inputVersions, _ := json.Marshal(v.InputVersions)
	if v.StorageKind == "" {
		v.StorageKind = "local"
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return v, err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO asset_versions (id, asset_id, workspace_id, version, storage_path, row_count, size_bytes, columns_json, sample_rows_json, files_json, manifest_json, model_id, input_versions_json, storage_kind, definition_json, lake_ref_json, created_at, published_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		v.ID, v.AssetID, v.WorkspaceID, v.Version, v.StoragePath, v.RowCount, v.SizeBytes, string(cols), string(samples), string(files), string(v.Manifest), v.ModelID, string(inputVersions), v.StorageKind, string(v.Definition), lakeRefJSON(v), now, now)
	if err != nil {
		return v, err
	}
	if description != nil && folder != nil {
		_, err = tx.ExecContext(ctx, `UPDATE assets SET current_version_id=?, description=?, folder=?, updated_at=? WHERE id=?`, v.ID, *description, *folder, now, assetID)
	} else if description != nil {
		_, err = tx.ExecContext(ctx, `UPDATE assets SET current_version_id=?, description=?, updated_at=? WHERE id=?`, v.ID, *description, now, assetID)
	} else if folder != nil {
		_, err = tx.ExecContext(ctx, `UPDATE assets SET current_version_id=?, folder=?, updated_at=? WHERE id=?`, v.ID, *folder, now, assetID)
	} else {
		_, err = tx.ExecContext(ctx, `UPDATE assets SET current_version_id=?, updated_at=? WHERE id=?`, v.ID, now, assetID)
	}
	if err != nil {
		return v, err
	}
	if err := tx.Commit(); err != nil {
		return v, err
	}
	return v, nil
}

func (s *Store) UpdateAssetMeta(ctx context.Context, wsID, assetID, description, folder string) error {
	res, err := s.db.ExecContext(ctx, `UPDATE assets SET description=?, folder=?, updated_at=? WHERE workspace_id=? AND id=?`, description, folder, model.NowISO(), wsID, assetID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}
