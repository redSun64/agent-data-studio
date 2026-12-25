-- +goose Up
-- Lightweight Dagster OSS orchestration metadata (standard SQL, portable to PostgreSQL).

CREATE TABLE IF NOT EXISTS dagster_releases (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    seq INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'candidate', -- candidate | probe_ok | active | superseded | failed | sync_pending
    base_release_id TEXT NOT NULL DEFAULT '',
    snapshot_json TEXT NOT NULL,
    diff_json TEXT NOT NULL DEFAULT '{}',
    actor TEXT NOT NULL DEFAULT '',
    probe_error TEXT NOT NULL DEFAULT '',
    dagster_loaded INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    activated_at TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_dagster_releases_ws_seq
    ON dagster_releases(workspace_id, seq);
CREATE INDEX IF NOT EXISTS idx_dagster_releases_ws_status
    ON dagster_releases(workspace_id, status, seq DESC);

CREATE TABLE IF NOT EXISTS dagster_state (
    workspace_id TEXT PRIMARY KEY REFERENCES workspaces(id) ON DELETE CASCADE,
    active_release_id TEXT NOT NULL DEFAULT '',
    pending_candidate_id TEXT NOT NULL DEFAULT '',
    loaded_release_id TEXT NOT NULL DEFAULT '',
    last_sync_at TEXT NOT NULL DEFAULT '',
    last_sync_error TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dagster_executions (
    exec_key TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    release_id TEXT NOT NULL DEFAULT '',
    task_id TEXT NOT NULL,
    task_name TEXT NOT NULL DEFAULT '',
    task_kind TEXT NOT NULL DEFAULT '',
    task_revision INTEGER NOT NULL DEFAULT 0,
    dagster_run_id TEXT NOT NULL DEFAULT '',
    logical_period TEXT NOT NULL DEFAULT '',
    biz_date TEXT NOT NULL DEFAULT '',
    timezone TEXT NOT NULL DEFAULT 'UTC',
    trigger_kind TEXT NOT NULL DEFAULT 'schedule', -- schedule | manual | retry
    source_exec_key TEXT NOT NULL DEFAULT '',
    attempt INTEGER NOT NULL DEFAULT 1,
    status TEXT NOT NULL DEFAULT 'running', -- running | success | failed
    has_start_state INTEGER NOT NULL DEFAULT 0,
    start_watermark TEXT NOT NULL DEFAULT '',
    start_asset_id TEXT NOT NULL DEFAULT '',
    bound_inputs_json TEXT NOT NULL DEFAULT '{}',
    output_asset_id TEXT NOT NULL DEFAULT '',
    output_version_id TEXT NOT NULL DEFAULT '',
    outputs_json TEXT NOT NULL DEFAULT '[]',
    row_count INTEGER NOT NULL DEFAULT 0,
    no_new_version INTEGER NOT NULL DEFAULT 0,
    batch_id TEXT NOT NULL DEFAULT '',
    error TEXT NOT NULL DEFAULT '',
    log_text TEXT NOT NULL DEFAULT '',
    started_at TEXT NOT NULL DEFAULT '',
    finished_at TEXT NOT NULL DEFAULT '',
    duration_ms INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_dagster_exec_ws_task_period
    ON dagster_executions(workspace_id, task_id, logical_period);
CREATE INDEX IF NOT EXISTS idx_dagster_exec_ws_run
    ON dagster_executions(workspace_id, dagster_run_id);
CREATE INDEX IF NOT EXISTS idx_dagster_exec_ws_asset_ver
    ON dagster_executions(workspace_id, output_asset_id, output_version_id);

CREATE TABLE IF NOT EXISTS dagster_run_links (
    dagster_run_id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    release_id TEXT NOT NULL DEFAULT '',
    task_id TEXT NOT NULL DEFAULT '',
    exec_key TEXT NOT NULL DEFAULT '',
    logical_period TEXT NOT NULL DEFAULT '',
    biz_date TEXT NOT NULL DEFAULT '',
    trigger_kind TEXT NOT NULL DEFAULT 'schedule',
    manual_mode TEXT NOT NULL DEFAULT 'default',
    source_run_id TEXT NOT NULL DEFAULT '',
    request_id TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'queued',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_dagster_run_links_ws_task
    ON dagster_run_links(workspace_id, task_id, created_at DESC);

-- +goose Down
DROP TABLE IF EXISTS dagster_run_links;
DROP TABLE IF EXISTS dagster_executions;
DROP TABLE IF EXISTS dagster_state;
DROP TABLE IF EXISTS dagster_releases;
