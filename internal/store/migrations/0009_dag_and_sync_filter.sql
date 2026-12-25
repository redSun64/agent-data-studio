-- +goose Up
ALTER TABLE sync_jobs ADD COLUMN filter_rule_json TEXT NOT NULL DEFAULT '';
ALTER TABLE sync_jobs ADD COLUMN filter_status TEXT NOT NULL DEFAULT 'none';
ALTER TABLE sync_jobs ADD COLUMN where_clause_legacy TEXT NOT NULL DEFAULT '';

-- Preserve any pre-existing where_clause values as pending confirmation so we
-- never silently execute a filter that was never wired before or drop user input.
UPDATE sync_jobs
SET where_clause_legacy = where_clause,
    filter_status = 'legacy_pending'
WHERE trim(COALESCE(where_clause, '')) <> '';

ALTER TABLE workflows ADD COLUMN draft_json TEXT NOT NULL DEFAULT '';
ALTER TABLE workflows ADD COLUMN draft_revision INTEGER NOT NULL DEFAULT 0;
ALTER TABLE workflows ADD COLUMN published_json TEXT NOT NULL DEFAULT '';
ALTER TABLE workflows ADD COLUMN published_revision INTEGER NOT NULL DEFAULT 0;
ALTER TABLE workflows ADD COLUMN published_at TEXT NOT NULL DEFAULT '';

ALTER TABLE runs ADD COLUMN run_context_json TEXT NOT NULL DEFAULT '{}';
ALTER TABLE runs ADD COLUMN is_trial INTEGER NOT NULL DEFAULT 0;

-- +goose Down
ALTER TABLE runs DROP COLUMN is_trial;
ALTER TABLE runs DROP COLUMN run_context_json;
ALTER TABLE workflows DROP COLUMN published_at;
ALTER TABLE workflows DROP COLUMN published_revision;
ALTER TABLE workflows DROP COLUMN published_json;
ALTER TABLE workflows DROP COLUMN draft_revision;
ALTER TABLE workflows DROP COLUMN draft_json;
ALTER TABLE sync_jobs DROP COLUMN where_clause_legacy;
ALTER TABLE sync_jobs DROP COLUMN filter_status;
ALTER TABLE sync_jobs DROP COLUMN filter_rule_json;
