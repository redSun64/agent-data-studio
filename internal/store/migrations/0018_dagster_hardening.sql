-- +goose Up
-- D1/D2/D4/D7 hardening for Dagster OSS orchestration (standard SQL, portable to PostgreSQL).

ALTER TABLE assets ADD COLUMN current_logical_period TEXT NOT NULL DEFAULT '';
ALTER TABLE scheduled_tasks ADD COLUMN paused_at TEXT NOT NULL DEFAULT '';
ALTER TABLE scheduled_tasks ADD COLUMN resumed_at TEXT NOT NULL DEFAULT '';
ALTER TABLE dagster_executions ADD COLUMN is_historical INTEGER NOT NULL DEFAULT 0;
ALTER TABLE ducklake_publications ADD COLUMN logical_period TEXT NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS dagster_manual_requests (
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'launching', -- launching | launched | failed
    dagster_run_ids_json TEXT NOT NULL DEFAULT '[]',
    response_json TEXT NOT NULL DEFAULT '{}',
    error TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (workspace_id, idempotency_key)
);

-- +goose Down
DROP TABLE IF EXISTS dagster_manual_requests;
