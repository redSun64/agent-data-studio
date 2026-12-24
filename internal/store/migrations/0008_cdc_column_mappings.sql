-- +goose Up
ALTER TABLE cdc_jobs ADD COLUMN column_mappings_json TEXT NOT NULL DEFAULT '[]';

-- +goose Down
ALTER TABLE cdc_jobs DROP COLUMN column_mappings_json;
