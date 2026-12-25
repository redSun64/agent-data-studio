-- +goose Up
CREATE TABLE IF NOT EXISTS scheduled_tasks (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    kind TEXT NOT NULL, -- sync | model
    ref_id TEXT NOT NULL,
    name TEXT NOT NULL,
    output_id TEXT NOT NULL,
    output_name TEXT NOT NULL,
    cron_spec TEXT NOT NULL DEFAULT '',
    time_label TEXT NOT NULL DEFAULT '03:00',
    timezone TEXT NOT NULL DEFAULT 'Asia/Shanghai',
    biz_date_offset_days INTEGER NOT NULL DEFAULT -1,
    schedule_mode TEXT NOT NULL DEFAULT 'cron', -- cron | manual
    enabled INTEGER NOT NULL DEFAULT 0,
    depends_on_prev INTEGER NOT NULL DEFAULT 0,
    first_planned_at TEXT NOT NULL DEFAULT '',
    max_retries INTEGER NOT NULL DEFAULT 0,
    timeout_sec INTEGER NOT NULL DEFAULT 300,
    max_concurrent INTEGER NOT NULL DEFAULT 1,
    published_revision INTEGER NOT NULL DEFAULT 0,
    published_def_json TEXT NOT NULL DEFAULT '',
    draft_def_json TEXT NOT NULL DEFAULT '',
    published_at TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_scheduled_tasks_ws_output_name
    ON scheduled_tasks(workspace_id, lower(output_name));
CREATE UNIQUE INDEX IF NOT EXISTS idx_scheduled_tasks_ws_output_id
    ON scheduled_tasks(workspace_id, output_id);
CREATE INDEX IF NOT EXISTS idx_scheduled_tasks_ws_ref
    ON scheduled_tasks(workspace_id, kind, ref_id);

CREATE TABLE IF NOT EXISTS task_dependencies (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    task_id TEXT NOT NULL REFERENCES scheduled_tasks(id) ON DELETE CASCADE,
    upstream_output_name TEXT NOT NULL DEFAULT '',
    upstream_task_id TEXT NOT NULL DEFAULT '',
    upstream_asset_id TEXT NOT NULL DEFAULT '',
    dep_type TEXT NOT NULL DEFAULT 'same_cycle', -- same_cycle | read_existing | ready_check
    source TEXT NOT NULL DEFAULT 'manual', -- auto | manual
    ignored INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_task_deps_task ON task_dependencies(task_id);
CREATE INDEX IF NOT EXISTS idx_task_deps_upstream_task ON task_dependencies(upstream_task_id);

CREATE TABLE IF NOT EXISTS task_instances (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    task_id TEXT NOT NULL REFERENCES scheduled_tasks(id) ON DELETE CASCADE,
    task_name TEXT NOT NULL DEFAULT '',
    task_kind TEXT NOT NULL DEFAULT '',
    output_id TEXT NOT NULL DEFAULT '',
    output_name TEXT NOT NULL DEFAULT '',
    target_table TEXT NOT NULL DEFAULT '',
    task_revision INTEGER NOT NULL DEFAULT 0,
    trigger_kind TEXT NOT NULL DEFAULT 'schedule', -- schedule | manual | backfill
    planned_at_utc TEXT NOT NULL,
    biz_date TEXT NOT NULL,
    timezone TEXT NOT NULL DEFAULT 'Asia/Shanghai',
    run_context_json TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'waiting_time', -- waiting_time | waiting_upstream | waiting_resource | running | success | failed | canceled
    wait_reason TEXT NOT NULL DEFAULT '',
    blocking_instance_id TEXT NOT NULL DEFAULT '',
    attempt INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 1,
    has_start_state INTEGER NOT NULL DEFAULT 0,
    start_watermark TEXT NOT NULL DEFAULT '',
    start_asset_id TEXT NOT NULL DEFAULT '',
    output_version_id TEXT NOT NULL DEFAULT '',
    no_new_version INTEGER NOT NULL DEFAULT 0,
    run_id TEXT NOT NULL DEFAULT '',
    batch_id TEXT NOT NULL DEFAULT '',
    idempotency_key TEXT NOT NULL DEFAULT '',
    error TEXT NOT NULL DEFAULT '',
    log_text TEXT NOT NULL DEFAULT '',
    started_at TEXT NOT NULL DEFAULT '',
    finished_at TEXT NOT NULL DEFAULT '',
    duration_ms INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_task_instances_sched_uniq
    ON task_instances(workspace_id, task_id, planned_at_utc, trigger_kind)
    WHERE trigger_kind = 'schedule';
CREATE UNIQUE INDEX IF NOT EXISTS idx_task_instances_idem_uniq
    ON task_instances(workspace_id, idempotency_key)
    WHERE idempotency_key <> '';
CREATE INDEX IF NOT EXISTS idx_task_instances_ws_status
    ON task_instances(workspace_id, status, planned_at_utc);
CREATE INDEX IF NOT EXISTS idx_task_instances_task_biz
    ON task_instances(workspace_id, task_id, biz_date);

CREATE TABLE IF NOT EXISTS task_instance_deps (
    id TEXT PRIMARY KEY,
    instance_id TEXT NOT NULL REFERENCES task_instances(id) ON DELETE CASCADE,
    upstream_instance_id TEXT NOT NULL DEFAULT '',
    upstream_task_id TEXT NOT NULL DEFAULT '',
    upstream_output_name TEXT NOT NULL DEFAULT '',
    upstream_asset_id TEXT NOT NULL DEFAULT '',
    dep_type TEXT NOT NULL DEFAULT 'same_cycle', -- same_cycle | prev_cycle | read_existing | ready_check
    satisfied INTEGER NOT NULL DEFAULT 0,
    bound_version_id TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_task_inst_deps_inst ON task_instance_deps(instance_id);
CREATE INDEX IF NOT EXISTS idx_task_inst_deps_upstream ON task_instance_deps(upstream_instance_id);

CREATE TABLE IF NOT EXISTS scheduler_cursors (
    workspace_id TEXT PRIMARY KEY REFERENCES workspaces(id) ON DELETE CASCADE,
    last_planned_utc TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS workflow_cutovers (
    workflow_id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    mode TEXT NOT NULL DEFAULT 'legacy', -- legacy | shadow | node
    cutover_at TEXT NOT NULL DEFAULT '',
    shadow_diff_json TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL
);

-- +goose Down
DROP TABLE IF EXISTS workflow_cutovers;
DROP TABLE IF EXISTS scheduler_cursors;
DROP TABLE IF EXISTS task_instance_deps;
DROP TABLE IF EXISTS task_instances;
DROP TABLE IF EXISTS task_dependencies;
DROP TABLE IF EXISTS scheduled_tasks;
