-- +goose Up
ALTER TABLE scheduled_tasks ADD COLUMN retry_interval_sec INTEGER NOT NULL DEFAULT 30;
ALTER TABLE scheduled_tasks ADD COLUMN empty_policy TEXT NOT NULL DEFAULT 'block';
ALTER TABLE scheduled_tasks ADD COLUMN schedule_revision INTEGER NOT NULL DEFAULT 1;

ALTER TABLE task_instances ADD COLUMN instance_def_json TEXT NOT NULL DEFAULT '';
ALTER TABLE task_instances ADD COLUMN output_asset_id TEXT NOT NULL DEFAULT '';
ALTER TABLE task_instances ADD COLUMN next_retry_at TEXT NOT NULL DEFAULT '';
ALTER TABLE task_instances ADD COLUMN retry_interval_sec INTEGER NOT NULL DEFAULT 30;
ALTER TABLE task_instances ADD COLUMN manual_mode TEXT NOT NULL DEFAULT '';
ALTER TABLE task_instances ADD COLUMN empty_policy TEXT NOT NULL DEFAULT 'block';

-- +goose Down
ALTER TABLE task_instances DROP COLUMN empty_policy;
ALTER TABLE task_instances DROP COLUMN manual_mode;
ALTER TABLE task_instances DROP COLUMN retry_interval_sec;
ALTER TABLE task_instances DROP COLUMN next_retry_at;
ALTER TABLE task_instances DROP COLUMN output_asset_id;
ALTER TABLE task_instances DROP COLUMN instance_def_json;
ALTER TABLE scheduled_tasks DROP COLUMN schedule_revision;
ALTER TABLE scheduled_tasks DROP COLUMN empty_policy;
ALTER TABLE scheduled_tasks DROP COLUMN retry_interval_sec;
