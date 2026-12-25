-- +goose Up
-- N07: Preserve full history of pause/resume intervals per scheduled task (portable standard SQL).
CREATE TABLE IF NOT EXISTS task_pause_windows (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    task_id TEXT NOT NULL REFERENCES scheduled_tasks(id) ON DELETE CASCADE,
    paused_at TEXT NOT NULL,
    resumed_at TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_task_pause_windows_task ON task_pause_windows(workspace_id, task_id, paused_at);

-- +goose Down
DROP TABLE IF EXISTS task_pause_windows;
