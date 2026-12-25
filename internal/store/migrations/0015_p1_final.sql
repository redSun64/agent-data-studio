-- +goose Up
-- P1 Final: shadow instance isolation, workflow stable taskId compatibility,
-- and idempotent batch publish receipts.

ALTER TABLE task_instances ADD COLUMN is_shadow INTEGER NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS batch_publish_receipts (
  idempotency_key TEXT PRIMARY KEY,
  workspace_id TEXT NOT NULL,
  response_json TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_task_instances_task_shadow ON task_instances(workspace_id, task_id, is_shadow, status);

-- +goose Down
DROP INDEX IF EXISTS idx_task_instances_task_shadow;
DROP TABLE IF EXISTS batch_publish_receipts;
