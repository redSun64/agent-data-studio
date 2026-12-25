package model

import "encoding/json"

// WorkflowStep keeps the canvas coordinates and dependency metadata submitted
// by the UI while persisting all execution semantics on the server.
type WorkflowStep struct {
	ID              string   `json:"id"`
	Kind            string   `json:"kind"` // sync | ready | model | check | query
	Ref             string   `json:"ref"`
	TaskID          string   `json:"taskId,omitempty"` // stable ScheduledTask ID for sync/model members
	Label           string   `json:"label"`
	Parents         []string `json:"parents"`
	X               float64  `json:"x,omitempty"`
	Y               float64  `json:"y,omitempty"`
	Min             int      `json:"min,omitempty"`
	SQL             string   `json:"sql,omitempty"`
	OutputName      string   `json:"outputName,omitempty"`
	AutoParseDeps   *bool    `json:"autoParseDeps,omitempty"`
	AutoParents     []string `json:"autoParents,omitempty"`
	IgnoredAutoDeps []string `json:"ignoredAutoDeps,omitempty"`
	ExternalDeps    []string `json:"externalDeps,omitempty"`
	DependsOnPrev   bool     `json:"dependsOnPrev,omitempty"`
	Retries         int      `json:"retries,omitempty"`
	TimeoutSec      int      `json:"timeoutSec,omitempty"`
}

// Workflow is the durable DAG definition. Cron is the canonical schedule
// expression; Time is kept in sync for the canvas UI.
type Workflow struct {
	ID          string         `json:"id"`
	WorkspaceID string         `json:"workspaceId,omitempty"`
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	Steps       []WorkflowStep `json:"steps"`
	Cron                       string         `json:"cron"`
	Time                       string         `json:"time"`
	Timezone                   string         `json:"timezone"`
	BizDateOffsetDays          int            `json:"bizDateOffsetDays"`
	PublishedCron              string         `json:"publishedCron,omitempty"`
	PublishedTime              string         `json:"publishedTime,omitempty"`
	PublishedTimezone          string         `json:"publishedTimezone,omitempty"`
	PublishedBizDateOffsetDays *int           `json:"publishedBizDateOffsetDays,omitempty"`
	ScheduleRevision           int            `json:"scheduleRevision,omitempty"`
	Enabled                    bool           `json:"enabled"`
	Status      string         `json:"status"`
	Revision            int            `json:"revision"`
	DraftRevision       int            `json:"draftRevision,omitempty"`
	PublishedRevision   int            `json:"publishedRevision,omitempty"`
	PublishedAt         string         `json:"publishedAt,omitempty"`
	HasUnpublishedDraft bool           `json:"hasUnpublishedDraft,omitempty"`
	PublishedModels     []SqlModel     `json:"-"`
	PublishedSyncJobs   []SyncJob      `json:"-"`
	CreatedBy           string         `json:"createdBy,omitempty"`
	LastRunAt   string         `json:"lastRunAt,omitempty"`
	CreatedAt   string         `json:"createdAt,omitempty"`
	UpdatedAt   string         `json:"updatedAt,omitempty"`
}

type RunStep struct {
	ID         string          `json:"id"`
	RunID      string          `json:"runId"`
	WorkspaceID string         `json:"workspaceId,omitempty"`
	StepID     string          `json:"stepId"`
	Kind       string          `json:"kind"`
	Ref        string          `json:"ref"`
	Label      string          `json:"label"`
	Seq        int             `json:"seq"`
	Status     string          `json:"status"` // pending | running | success | failed | waiting | canceled | reused
	Attempt    int             `json:"attempt"`
	MaxAttempts int            `json:"maxAttempts"`
	StartedAt  string          `json:"startedAt,omitempty"`
	FinishedAt string          `json:"finishedAt,omitempty"`
	DurationMs int64           `json:"durationMs"`
	Detail     string          `json:"detail,omitempty"`
	Error      string          `json:"error,omitempty"`
	Output     json.RawMessage `json:"output,omitempty"`
	RunKey     string          `json:"runKey,omitempty"`
	Reused     bool            `json:"reused,omitempty"`
	UpdatedAt  string          `json:"updatedAt,omitempty"`
}

type RunLog struct {
	ID          string `json:"id"`
	RunID       string `json:"runId"`
	WorkspaceID string `json:"workspaceId,omitempty"`
	Seq         int64  `json:"seq"`
	Level       string `json:"level"`
	StepID      string `json:"stepId,omitempty"`
	Message     string `json:"message"`
	CreatedAt   string `json:"createdAt"`
}

type DryRunItem struct {
	Label string `json:"label"`
	Value string `json:"value"`
}

// ChangeRequest is a reviewed proposal produced by Control MCP or YAML apply.
type ChangeRequest struct {
	ID               string          `json:"id"`
	WorkspaceID      string          `json:"workspaceId,omitempty"`
	Title            string          `json:"title"`
	Summary          string          `json:"summary"`
	AgentName        string          `json:"agentName"`
	TargetType       string          `json:"targetType"` // workflow | model | yaml | tool
	TargetID         string          `json:"targetId,omitempty"`
	Action           string          `json:"action"` // create | update | delete
	Risk             string          `json:"risk"`
	Status           string          `json:"status"` // pending | approved | rejected
	ValidationPassed bool            `json:"validationPassed"`
	ValidationNotes  []string        `json:"validationNotes"`
	DryRunReport     []DryRunItem    `json:"dryRunReport"`
	YAMLBefore       string          `json:"yamlBefore"`
	YAMLAfter        string          `json:"yamlAfter"`
	BaseRevision     int             `json:"baseRevision,omitempty"`
	Proposed         json.RawMessage `json:"proposed,omitempty"`
	Result           json.RawMessage `json:"result,omitempty"`
	CreatedAt        string          `json:"createdAt"`
	ReviewedAt       string          `json:"reviewedAt,omitempty"`
	ReviewedBy       string          `json:"reviewedBy,omitempty"`
}

type WorkflowRunRequest struct {
	BizDate         string `json:"bizDate"`
	Timezone        string `json:"timezone,omitempty"`
	PlannedAt       string `json:"plannedAt,omitempty"`
	Trigger         string `json:"trigger"`
	IdempotencyKey  string `json:"idempotencyKey"`
	BackfillBatchID string `json:"backfillBatchId,omitempty"`
	RetryOf         string `json:"retryOf,omitempty"`
	MaxRetries      *int   `json:"maxRetries,omitempty"`
	IsTrial         bool   `json:"isTrial,omitempty"`
}

// InputSnapshot pins the inputs visible to a workflow run at creation time.
type InputSnapshot struct {
	CapturedAt    string            `json:"capturedAt"`
	Timezone      string            `json:"timezone"`
	BizDate       string            `json:"bizDate"`
	WorkflowID    string            `json:"workflowId"`
	WorkflowRev   int               `json:"workflowRevision"`
	AssetVersions map[string]string `json:"assetVersions"`
	Models        []SqlModel        `json:"models"`
	SyncJobs      []SyncJob         `json:"syncJobs,omitempty"`
	Trigger       string            `json:"trigger"`
	RunContext    *RunContext       `json:"runContext,omitempty"`
	IsTrial       bool              `json:"isTrial,omitempty"`
}
