-- +goose Up
ALTER TABLE workspaces ADD COLUMN ducklake_enabled INTEGER NOT NULL DEFAULT 0;
ALTER TABLE workspaces ADD COLUMN ducklake_catalog_id TEXT NOT NULL DEFAULT '';
ALTER TABLE workspaces ADD COLUMN ducklake_last_error TEXT NOT NULL DEFAULT '';

ALTER TABLE asset_versions ADD COLUMN lake_ref_json TEXT NOT NULL DEFAULT '';

ALTER TABLE sync_jobs ADD COLUMN confirmed_batch_id TEXT NOT NULL DEFAULT '';
ALTER TABLE sync_jobs ADD COLUMN confirmed_batch_key TEXT NOT NULL DEFAULT '';
ALTER TABLE sync_jobs ADD COLUMN confirmed_publication_id TEXT NOT NULL DEFAULT '';

ALTER TABLE sync_batches ADD COLUMN batch_key TEXT NOT NULL DEFAULT '';
ALTER TABLE sync_batches ADD COLUMN publication_id TEXT NOT NULL DEFAULT '';
ALTER TABLE sync_batches ADD COLUMN definition_hash TEXT NOT NULL DEFAULT '';
ALTER TABLE sync_batches ADD COLUMN input_hash TEXT NOT NULL DEFAULT '';
ALTER TABLE sync_batches ADD COLUMN candidate_hash TEXT NOT NULL DEFAULT '';
ALTER TABLE sync_batches ADD COLUMN ducklake_snapshot_id INTEGER NOT NULL DEFAULT 0;

ALTER TABLE model_builds ADD COLUMN publication_id TEXT NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS ducklake_publications (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    catalog_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    owner_id TEXT NOT NULL DEFAULT '',
    run_key TEXT NOT NULL,
    job_id TEXT NOT NULL DEFAULT '',
    batch_key TEXT NOT NULL DEFAULT '',
    build_id TEXT NOT NULL DEFAULT '',
    model_id TEXT NOT NULL DEFAULT '',
    target_asset_id TEXT NOT NULL DEFAULT '',
    schema_name TEXT NOT NULL DEFAULT 'main',
    table_name TEXT NOT NULL DEFAULT '',
    definition_hash TEXT NOT NULL DEFAULT '',
    input_hash TEXT NOT NULL DEFAULT '',
    candidate_hash TEXT NOT NULL DEFAULT '',
    expected_parent_version_id TEXT NOT NULL DEFAULT '',
    expected_prev_watermark TEXT NOT NULL DEFAULT '',
    expected_prev_batch_id TEXT NOT NULL DEFAULT '',
    expected_prev_batch_key TEXT NOT NULL DEFAULT '',
    expected_parent_asset_id TEXT NOT NULL DEFAULT '',
    watermark_start TEXT NOT NULL DEFAULT '',
    watermark_end TEXT NOT NULL DEFAULT '',
    raw_row_count INTEGER NOT NULL DEFAULT 0,
    model_row_count INTEGER NOT NULL DEFAULT 0,
    build_duration_ms INTEGER NOT NULL DEFAULT 0,
    mode TEXT NOT NULL DEFAULT '',
    primary_key TEXT NOT NULL DEFAULT '',
    description TEXT NOT NULL DEFAULT '',
    folder TEXT NOT NULL DEFAULT '',
    entries_json TEXT NOT NULL DEFAULT '[]',
    published_version_ids_json TEXT NOT NULL DEFAULT '{}',
    snapshot_id INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'pending',
    error TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    confirmed_at TEXT NOT NULL DEFAULT ''
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_ducklake_pub_sync_run
    ON ducklake_publications(workspace_id, job_id, run_key) WHERE kind = 'sync';
CREATE UNIQUE INDEX IF NOT EXISTS idx_ducklake_pub_model_run
    ON ducklake_publications(workspace_id, model_id, run_key) WHERE kind = 'model';
CREATE INDEX IF NOT EXISTS idx_ducklake_pub_ws_status
    ON ducklake_publications(workspace_id, status, created_at);

CREATE TABLE IF NOT EXISTS ducklake_catalog_state (
    workspace_id TEXT PRIMARY KEY,
    blocked INTEGER NOT NULL DEFAULT 0,
    reason TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL
);

-- +goose Down
DROP TABLE IF EXISTS ducklake_catalog_state;
DROP TABLE IF EXISTS ducklake_publications;
ALTER TABLE model_builds DROP COLUMN publication_id;
ALTER TABLE sync_batches DROP COLUMN ducklake_snapshot_id;
ALTER TABLE sync_batches DROP COLUMN candidate_hash;
ALTER TABLE sync_batches DROP COLUMN input_hash;
ALTER TABLE sync_batches DROP COLUMN definition_hash;
ALTER TABLE sync_batches DROP COLUMN publication_id;
ALTER TABLE sync_batches DROP COLUMN batch_key;
ALTER TABLE sync_jobs DROP COLUMN confirmed_publication_id;
ALTER TABLE sync_jobs DROP COLUMN confirmed_batch_key;
ALTER TABLE sync_jobs DROP COLUMN confirmed_batch_id;
ALTER TABLE asset_versions DROP COLUMN lake_ref_json;
ALTER TABLE workspaces DROP COLUMN ducklake_last_error;
ALTER TABLE workspaces DROP COLUMN ducklake_catalog_id;
ALTER TABLE workspaces DROP COLUMN ducklake_enabled;
