-- +goose Up
ALTER TABLE sync_jobs ADD COLUMN column_mappings_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE sync_jobs ADD COLUMN where_clause TEXT NOT NULL DEFAULT '';

ALTER TABLE sync_batches ADD COLUMN stage TEXT NOT NULL DEFAULT '';
ALTER TABLE sync_batches ADD COLUMN progress_rows INTEGER NOT NULL DEFAULT 0;
ALTER TABLE sync_batches ADD COLUMN duration_ms INTEGER NOT NULL DEFAULT 0;
ALTER TABLE sync_batches ADD COLUMN started_at TEXT NOT NULL DEFAULT '';
ALTER TABLE sync_batches ADD COLUMN finished_at TEXT NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS saved_queries (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    sql_text TEXT NOT NULL,
    connection_id TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_saved_queries_ws_name
    ON saved_queries(workspace_id, lower(name));

-- +goose Down
DROP TABLE IF EXISTS saved_queries;
ALTER TABLE sync_batches DROP COLUMN finished_at;
ALTER TABLE sync_batches DROP COLUMN started_at;
ALTER TABLE sync_batches DROP COLUMN duration_ms;
ALTER TABLE sync_batches DROP COLUMN progress_rows;
ALTER TABLE sync_batches DROP COLUMN stage;
ALTER TABLE sync_jobs DROP COLUMN where_clause;
ALTER TABLE sync_jobs DROP COLUMN column_mappings_json;
