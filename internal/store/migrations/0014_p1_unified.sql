-- +goose Up
-- P1 Unified: strict draft/published separation for scheduled_tasks,
-- persisted expected upstream planned instant on task_instance_deps,
-- and richer audit metadata on workflow_cutovers.

ALTER TABLE scheduled_tasks ADD COLUMN has_unpublished_draft INTEGER NOT NULL DEFAULT 0;
ALTER TABLE scheduled_tasks ADD COLUMN draft_revision INTEGER NOT NULL DEFAULT 0;

ALTER TABLE task_instance_deps ADD COLUMN expected_planned_at_utc TEXT NOT NULL DEFAULT '';

ALTER TABLE workflow_cutovers ADD COLUMN actor TEXT NOT NULL DEFAULT '';
ALTER TABLE workflow_cutovers ADD COLUMN in_flight_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE workflow_cutovers ADD COLUMN kept_shared_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE workflow_cutovers ADD COLUMN acknowledged_diff INTEGER NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_task_instance_deps_upstream ON task_instance_deps(upstream_instance_id);

-- +goose Down
DROP INDEX IF EXISTS idx_task_instance_deps_upstream;
