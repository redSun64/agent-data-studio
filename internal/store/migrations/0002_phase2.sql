-- +goose Up
ALTER TABLE assets ADD COLUMN model_id TEXT NOT NULL DEFAULT '';
ALTER TABLE assets ADD COLUMN source_job_id TEXT NOT NULL DEFAULT '';
ALTER TABLE asset_versions ADD COLUMN files_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE asset_versions ADD COLUMN manifest_json TEXT NOT NULL DEFAULT '';
ALTER TABLE asset_versions ADD COLUMN model_id TEXT NOT NULL DEFAULT '';
ALTER TABLE asset_versions ADD COLUMN input_versions_json TEXT NOT NULL DEFAULT '{}';
ALTER TABLE asset_versions ADD COLUMN storage_kind TEXT NOT NULL DEFAULT 'local';
ALTER TABLE asset_versions ADD COLUMN definition_json TEXT NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS connections (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    kind TEXT NOT NULL,
    dialect TEXT NOT NULL,
    purpose TEXT NOT NULL,
    host TEXT NOT NULL DEFAULT '',
    port INTEGER NOT NULL DEFAULT 0,
    database TEXT NOT NULL DEFAULT '',
    schema_name TEXT NOT NULL DEFAULT '',
    username TEXT NOT NULL DEFAULT '',
    secret_ref TEXT NOT NULL DEFAULT '',
    ssl_mode TEXT NOT NULL DEFAULT 'prefer',
    query_timeout_sec INTEGER NOT NULL DEFAULT 15,
    pool_size INTEGER NOT NULL DEFAULT 8,
    status TEXT NOT NULL DEFAULT 'standby',
    status_message TEXT NOT NULL DEFAULT '',
    last_checked_at TEXT NOT NULL DEFAULT '',
    tables_json TEXT NOT NULL DEFAULT '[]',
    revision INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE UNIQUE INDEX idx_connections_ws_name ON connections(workspace_id,lower(name));
CREATE UNIQUE INDEX IF NOT EXISTS idx_connections_id_ws ON connections(workspace_id, id);

CREATE TABLE IF NOT EXISTS sync_jobs (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    connection_id TEXT NOT NULL REFERENCES connections(id),
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    source_schema TEXT NOT NULL DEFAULT 'public',
    source_table TEXT NOT NULL,
    target_table TEXT NOT NULL,
    primary_key TEXT NOT NULL,
    cursor_field TEXT NOT NULL DEFAULT '',
    mode TEXT NOT NULL DEFAULT 'incremental',
    storage_mode TEXT NOT NULL DEFAULT 'local',
    s3_endpoint TEXT NOT NULL DEFAULT '',
    s3_bucket TEXT NOT NULL DEFAULT '',
    s3_prefix TEXT NOT NULL DEFAULT '',
    s3_region TEXT NOT NULL DEFAULT '',
    s3_path_style INTEGER NOT NULL DEFAULT 1,
    s3_access_ref TEXT NOT NULL DEFAULT '',
    s3_secret_ref TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'idle',
    last_run_at TEXT NOT NULL DEFAULT '',
    last_error TEXT NOT NULL DEFAULT '',
    confirmed_watermark TEXT NOT NULL DEFAULT '',
    current_asset_id TEXT NOT NULL DEFAULT '',
    revision INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sync_batches (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    job_id TEXT NOT NULL REFERENCES sync_jobs(id) ON DELETE CASCADE,
    run_key TEXT NOT NULL,
    status TEXT NOT NULL,
    staging_path TEXT NOT NULL DEFAULT '',
    storage_mode TEXT NOT NULL DEFAULT 'local',
    files_json TEXT NOT NULL DEFAULT '[]',
    manifest_path TEXT NOT NULL DEFAULT '',
    watermark_start TEXT NOT NULL DEFAULT '',
    watermark_end TEXT NOT NULL DEFAULT '',
    row_count INTEGER NOT NULL DEFAULT 0,
    asset_version_id TEXT NOT NULL DEFAULT '',
    dlt_state_path TEXT NOT NULL DEFAULT '',
    log_text TEXT NOT NULL DEFAULT '',
    error TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(job_id, run_key)
);

CREATE TABLE IF NOT EXISTS models (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    folder TEXT NOT NULL DEFAULT '',
    destination_id TEXT NOT NULL DEFAULT 'local-duckdb',
    dialect TEXT NOT NULL DEFAULT 'duckdb',
    materialization TEXT NOT NULL DEFAULT 'table',
    sql TEXT NOT NULL,
    params_json TEXT NOT NULL DEFAULT '[]',
    tests_json TEXT NOT NULL DEFAULT '[]',
    upstream_asset_ids_json TEXT NOT NULL DEFAULT '[]',
    status TEXT NOT NULL DEFAULT 'draft',
    revision INTEGER NOT NULL DEFAULT 1,
    published_asset_id TEXT NOT NULL DEFAULT '',
    last_build_id TEXT NOT NULL DEFAULT '',
    last_built_at TEXT NOT NULL DEFAULT '',
    last_duration_ms INTEGER NOT NULL DEFAULT 0,
    row_count INTEGER NOT NULL DEFAULT 0,
    error TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE UNIQUE INDEX idx_models_ws_name ON models(workspace_id,lower(name));

CREATE TABLE IF NOT EXISTS model_builds (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    model_id TEXT NOT NULL,
    run_key TEXT NOT NULL,
    status TEXT NOT NULL,
    exit_code INTEGER NOT NULL DEFAULT 0,
    started_at TEXT NOT NULL,
    finished_at TEXT NOT NULL DEFAULT '',
    duration_ms INTEGER NOT NULL DEFAULT 0,
    log_text TEXT NOT NULL DEFAULT '',
    compiled_sql TEXT NOT NULL DEFAULT '',
    manifest_json TEXT NOT NULL DEFAULT '',
    run_results_json TEXT NOT NULL DEFAULT '',
    error TEXT NOT NULL DEFAULT '',
    candidate_dir TEXT NOT NULL DEFAULT '',
    output_files_json TEXT NOT NULL DEFAULT '[]',
    input_versions_json TEXT NOT NULL DEFAULT '{}',
    published_version_ids_json TEXT NOT NULL DEFAULT '{}',
    published_at TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    UNIQUE(model_id, run_key)
);

-- +goose Down
DROP TABLE IF EXISTS model_builds;
DROP TABLE IF EXISTS models;
DROP TABLE IF EXISTS sync_batches;
DROP TABLE IF EXISTS sync_jobs;
DROP TABLE IF EXISTS connections;

ALTER TABLE asset_versions DROP COLUMN definition_json;
ALTER TABLE asset_versions DROP COLUMN storage_kind;
ALTER TABLE asset_versions DROP COLUMN input_versions_json;
ALTER TABLE asset_versions DROP COLUMN model_id;
ALTER TABLE asset_versions DROP COLUMN manifest_json;
ALTER TABLE asset_versions DROP COLUMN files_json;
ALTER TABLE assets DROP COLUMN source_job_id;
ALTER TABLE assets DROP COLUMN model_id;
