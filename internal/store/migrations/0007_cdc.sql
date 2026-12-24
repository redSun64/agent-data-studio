-- +goose Up
CREATE TABLE IF NOT EXISTS cdc_jobs (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    connection_id TEXT NOT NULL,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    source_schema TEXT NOT NULL,
    source_table TEXT NOT NULL,
    target_schema TEXT NOT NULL DEFAULT 'main',
    target_table TEXT NOT NULL,
    primary_keys_json TEXT NOT NULL DEFAULT '[]',
    schema_json TEXT NOT NULL DEFAULT '[]',
    status TEXT NOT NULL DEFAULT 'stopped',
    slot_name TEXT NOT NULL DEFAULT '',
    publication_name TEXT NOT NULL DEFAULT '',
    persisted_position TEXT NOT NULL DEFAULT '',
    applied_position TEXT NOT NULL DEFAULT '',
    published_position TEXT NOT NULL DEFAULT '',
    current_asset_id TEXT NOT NULL DEFAULT '',
    current_version_id TEXT NOT NULL DEFAULT '',
    confirmed_batch_id TEXT NOT NULL DEFAULT '',
    confirmed_batch_key TEXT NOT NULL DEFAULT '',
    confirmed_publication_id TEXT NOT NULL DEFAULT '',
    last_error TEXT NOT NULL DEFAULT '',
    last_run_at TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cdc_jobs_ws ON cdc_jobs(workspace_id, created_at);

CREATE TABLE IF NOT EXISTS cdc_batches (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    job_id TEXT NOT NULL REFERENCES cdc_jobs(id) ON DELETE CASCADE,
    batch_key TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'incremental',
    position_start TEXT NOT NULL DEFAULT '',
    position_end TEXT NOT NULL DEFAULT '',
    staging_path TEXT NOT NULL DEFAULT '',
    files_json TEXT NOT NULL DEFAULT '[]',
    row_count INTEGER NOT NULL DEFAULT 0,
    delete_count INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'staged',
    publication_id TEXT NOT NULL DEFAULT '',
    asset_version_id TEXT NOT NULL DEFAULT '',
    snapshot_id INTEGER NOT NULL DEFAULT 0,
    error TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(job_id, batch_key)
);
CREATE INDEX IF NOT EXISTS idx_cdc_batches_job ON cdc_batches(job_id, created_at);

CREATE UNIQUE INDEX IF NOT EXISTS idx_ducklake_pub_cdc_run
    ON ducklake_publications(workspace_id, job_id, run_key) WHERE kind = 'cdc';

-- +goose Down
DROP INDEX IF EXISTS idx_ducklake_pub_cdc_run;
DROP TABLE IF EXISTS cdc_batches;
DROP TABLE IF EXISTS cdc_jobs;
