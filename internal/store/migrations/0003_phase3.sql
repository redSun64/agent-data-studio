-- +goose Up
ALTER TABLE runs ADD COLUMN workflow_id TEXT NOT NULL DEFAULT '';
ALTER TABLE runs ADD COLUMN workflow_revision INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN idempotency_key TEXT NOT NULL DEFAULT '';
ALTER TABLE runs ADD COLUMN timezone TEXT NOT NULL DEFAULT 'UTC';
ALTER TABLE runs ADD COLUMN definition_version INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN definition_json TEXT NOT NULL DEFAULT '';
ALTER TABLE runs ADD COLUMN input_snapshot_json TEXT NOT NULL DEFAULT '{}';
ALTER TABLE runs ADD COLUMN retry_of TEXT NOT NULL DEFAULT '';
ALTER TABLE runs ADD COLUMN retry_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN cancel_requested INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN current_step_id TEXT NOT NULL DEFAULT '';
CREATE UNIQUE INDEX IF NOT EXISTS idx_runs_idempotency
    ON runs(workspace_id, target_type, target_id, idempotency_key)
    WHERE idempotency_key <> '';
CREATE INDEX IF NOT EXISTS idx_runs_ws_target ON runs(workspace_id, target_type, status);

ALTER TABLE models ADD COLUMN trigger_mode TEXT NOT NULL DEFAULT 'on_upstream';
ALTER TABLE models ADD COLUMN cron_spec TEXT NOT NULL DEFAULT '';
ALTER TABLE models ADD COLUMN timezone TEXT NOT NULL DEFAULT 'UTC';

CREATE TABLE IF NOT EXISTS workflows (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    steps_json TEXT NOT NULL DEFAULT '[]',
    cron_spec TEXT NOT NULL DEFAULT '',
    time_label TEXT NOT NULL DEFAULT '03:00',
    timezone TEXT NOT NULL DEFAULT 'UTC',
    enabled INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'draft',
    revision INTEGER NOT NULL DEFAULT 1,
    created_by TEXT NOT NULL DEFAULT 'human',
    last_run_at TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_workflows_ws_name ON workflows(workspace_id, lower(name));

CREATE TABLE IF NOT EXISTS workflow_versions (
    id TEXT PRIMARY KEY,
    workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    workspace_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    definition_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(workflow_id, version)
);

CREATE TABLE IF NOT EXISTS run_steps (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    workspace_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    ref TEXT NOT NULL DEFAULT '',
    label TEXT NOT NULL DEFAULT '',
    seq INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'pending',
    attempt INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 1,
    started_at TEXT NOT NULL DEFAULT '',
    finished_at TEXT NOT NULL DEFAULT '',
    duration_ms INTEGER NOT NULL DEFAULT 0,
    detail TEXT NOT NULL DEFAULT '',
    error TEXT NOT NULL DEFAULT '',
    output_json TEXT NOT NULL DEFAULT '',
    run_key TEXT NOT NULL DEFAULT '',
    reused INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL,
    UNIQUE(run_id, step_id)
);
CREATE INDEX IF NOT EXISTS idx_run_steps_run ON run_steps(run_id, seq);

CREATE TABLE IF NOT EXISTS run_logs (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    workspace_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    level TEXT NOT NULL DEFAULT 'info',
    step_id TEXT NOT NULL DEFAULT '',
    message TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(run_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_run_logs_run ON run_logs(run_id, seq);

CREATE TABLE IF NOT EXISTS change_requests (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    title TEXT NOT NULL,
    summary TEXT NOT NULL DEFAULT '',
    agent_name TEXT NOT NULL DEFAULT 'agent',
    target_type TEXT NOT NULL,
    target_id TEXT NOT NULL DEFAULT '',
    action TEXT NOT NULL DEFAULT 'update',
    risk TEXT NOT NULL DEFAULT 'low',
    status TEXT NOT NULL DEFAULT 'pending',
    validation_passed INTEGER NOT NULL DEFAULT 0,
    validation_notes_json TEXT NOT NULL DEFAULT '[]',
    dry_run_json TEXT NOT NULL DEFAULT '[]',
    yaml_before TEXT NOT NULL DEFAULT '',
    yaml_after TEXT NOT NULL DEFAULT '',
    base_revision INTEGER NOT NULL DEFAULT 0,
    proposed_json TEXT NOT NULL DEFAULT '',
    result_json TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    reviewed_at TEXT NOT NULL DEFAULT '',
    reviewed_by TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_change_requests_ws ON change_requests(workspace_id, status, created_at DESC);

-- +goose Down
DROP TABLE IF EXISTS change_requests;
DROP TABLE IF EXISTS run_logs;
DROP TABLE IF EXISTS run_steps;
DROP TABLE IF EXISTS workflow_versions;
DROP TABLE IF EXISTS workflows;
DROP INDEX IF EXISTS idx_runs_ws_target;
DROP INDEX IF EXISTS idx_runs_idempotency;
ALTER TABLE runs DROP COLUMN current_step_id;
ALTER TABLE runs DROP COLUMN cancel_requested;
ALTER TABLE runs DROP COLUMN retry_count;
ALTER TABLE runs DROP COLUMN retry_of;
ALTER TABLE runs DROP COLUMN input_snapshot_json;
ALTER TABLE runs DROP COLUMN definition_json;
ALTER TABLE runs DROP COLUMN definition_version;
ALTER TABLE runs DROP COLUMN timezone;
ALTER TABLE runs DROP COLUMN idempotency_key;
ALTER TABLE runs DROP COLUMN workflow_revision;
ALTER TABLE runs DROP COLUMN workflow_id;
ALTER TABLE models DROP COLUMN timezone;
ALTER TABLE models DROP COLUMN cron_spec;
ALTER TABLE models DROP COLUMN trigger_mode;
