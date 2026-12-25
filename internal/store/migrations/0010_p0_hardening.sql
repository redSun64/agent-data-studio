-- +goose Up
ALTER TABLE workflows ADD COLUMN biz_date_offset_days INTEGER NOT NULL DEFAULT 0;
ALTER TABLE workflows ADD COLUMN published_defs_json TEXT NOT NULL DEFAULT '';
ALTER TABLE sync_jobs ADD COLUMN filter_change_policy TEXT NOT NULL DEFAULT '';
ALTER TABLE sync_batches ADD COLUMN no_new_version INTEGER NOT NULL DEFAULT 0;

-- +goose Down
ALTER TABLE sync_batches DROP COLUMN no_new_version;
ALTER TABLE sync_jobs DROP COLUMN filter_change_policy;
ALTER TABLE workflows DROP COLUMN published_defs_json;
ALTER TABLE workflows DROP COLUMN biz_date_offset_days;
