-- +goose Up
-- P0-01: durable launch plans and per-group run links so a Studio restart can
-- recover requests whose Dagster runs were persisted before Studio acknowledged them.
ALTER TABLE dagster_manual_requests ADD COLUMN release_id TEXT NOT NULL DEFAULT '';
ALTER TABLE dagster_manual_requests ADD COLUMN plan_json TEXT NOT NULL DEFAULT '{}';

ALTER TABLE dagster_run_links ADD COLUMN launch_key TEXT NOT NULL DEFAULT '';
ALTER TABLE dagster_run_links ADD COLUMN task_ids_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE dagster_run_links ADD COLUMN job_name TEXT NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS idx_dagster_run_links_launch_key ON dagster_run_links(workspace_id, launch_key);

-- P1-05: one row per real Dagster attempt. dagster_executions remains the
-- business execution ledger (one row per exec_key); this table preserves the
-- full run/attempt chain across retries and reexecutions.
CREATE TABLE IF NOT EXISTS dagster_execution_attempts (
    exec_key TEXT NOT NULL,
    dagster_run_id TEXT NOT NULL,
    workspace_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 1,
    status TEXT NOT NULL DEFAULT 'running',
    error TEXT NOT NULL DEFAULT '',
    output_version_id TEXT NOT NULL DEFAULT '',
    row_count INTEGER NOT NULL DEFAULT 0,
    started_at TEXT NOT NULL DEFAULT '',
    finished_at TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (exec_key, dagster_run_id)
);
CREATE INDEX IF NOT EXISTS idx_dagster_attempts_exec_key ON dagster_execution_attempts(exec_key, attempt);

-- +goose Down
DROP TABLE IF EXISTS dagster_execution_attempts;
DROP INDEX IF EXISTS idx_dagster_run_links_launch_key;
ALTER TABLE dagster_run_links DROP COLUMN job_name;
ALTER TABLE dagster_run_links DROP COLUMN task_ids_json;
ALTER TABLE dagster_run_links DROP COLUMN launch_key;
ALTER TABLE dagster_manual_requests DROP COLUMN plan_json;
ALTER TABLE dagster_manual_requests DROP COLUMN release_id;
