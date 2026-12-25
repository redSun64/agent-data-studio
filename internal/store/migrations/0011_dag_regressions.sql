-- +goose Up
ALTER TABLE workflows ADD COLUMN schedule_revision INTEGER NOT NULL DEFAULT 1;

-- +goose Down
ALTER TABLE workflows DROP COLUMN schedule_revision;
