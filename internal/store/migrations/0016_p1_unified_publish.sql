-- +goose Up
-- P1 Unified Publish: request fingerprint hash on publish receipts for strict
-- idempotency conflict detection (same key + different workspace/selection/revisions -> 409).

ALTER TABLE batch_publish_receipts ADD COLUMN request_hash TEXT NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS idx_batch_publish_receipts_ws ON batch_publish_receipts(workspace_id, created_at);

-- +goose Down
DROP INDEX IF EXISTS idx_batch_publish_receipts_ws;
