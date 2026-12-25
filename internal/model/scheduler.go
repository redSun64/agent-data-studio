package model

import "encoding/json"

// TaskDraftConfig holds unpublished editable schedule & dependency settings
// for a ScheduledTask so saving a draft NEVER mutates the live published row (F1).
type TaskDraftConfig struct {
	Name              string           `json:"name"`
	OutputName        string           `json:"outputName"`
	Cron              string           `json:"cron"`
	Time              string           `json:"time"`
	Timezone          string           `json:"timezone"`
	BizDateOffsetDays int              `json:"bizDateOffsetDays"`
	ScheduleMode      string           `json:"scheduleMode"` // cron | manual
	DependsOnPrev     bool             `json:"dependsOnPrev"`
	FirstPlannedAt    string           `json:"firstPlannedAt,omitempty"`
	MaxRetries        int              `json:"maxRetries"`
	RetryIntervalSec  int              `json:"retryIntervalSec"`
	TimeoutSec        int              `json:"timeoutSec"`
	MaxConcurrent     int              `json:"maxConcurrent"`
	EmptyPolicy       string           `json:"emptyPolicy"` // block | allow_existing | allow_empty
	// IMPORTANT: no omitempty on Dependencies so an explicit empty array []
	// (removing the last edge) is preserved across draft JSON round-trips (U1).
	Dependencies []TaskDependency `json:"dependencies"`
}

// ScheduledTask represents an independently schedulable sync or model task
// with a stable task ID and workspace-unique output ID/name (B1).
type ScheduledTask struct {
	ID                  string           `json:"id"`
	WorkspaceID         string           `json:"workspaceId"`
	Kind                string           `json:"kind"` // sync | model
	RefID               string           `json:"refId"`
	Name                string           `json:"name"`
	OutputID            string           `json:"outputId"`
	OutputName          string           `json:"outputName"`
	Cron                string           `json:"cron"`
	Time                string           `json:"time"`
	Timezone            string           `json:"timezone"`
	BizDateOffsetDays   int              `json:"bizDateOffsetDays"`
	ScheduleMode        string           `json:"scheduleMode"` // cron | manual
	Enabled             bool             `json:"enabled"`
	DependsOnPrev       bool             `json:"dependsOnPrev"`
	FirstPlannedAt      string           `json:"firstPlannedAt,omitempty"`
	MaxRetries          int              `json:"maxRetries"`
	RetryIntervalSec    int              `json:"retryIntervalSec"`
	TimeoutSec          int              `json:"timeoutSec"`
	MaxConcurrent       int              `json:"maxConcurrent"`
	EmptyPolicy         string           `json:"emptyPolicy"` // block | allow_existing | allow_empty
	ScheduleRevision    int              `json:"scheduleRevision"`
	PublishedRevision   int              `json:"publishedRevision"`
	HasUnpublishedDraft bool             `json:"hasUnpublishedDraft"`
	DraftRevision       int              `json:"draftRevision"`
	PublishedDef        json.RawMessage  `json:"publishedDef,omitempty"`
	DraftDef            json.RawMessage  `json:"draftDef,omitempty"`
	DraftDependencies   []TaskDependency `json:"draftDependencies"`
	PublishedAt         string           `json:"publishedAt,omitempty"`
	Dependencies        []TaskDependency `json:"dependencies,omitempty"`
	CreatedAt           string           `json:"createdAt,omitempty"`
	UpdatedAt           string           `json:"updatedAt,omitempty"`
}

// TaskDependency describes an upstream edge for a ScheduledTask.
type TaskDependency struct {
	ID                 string `json:"id"`
	WorkspaceID        string `json:"workspaceId"`
	TaskID             string `json:"taskId"`
	UpstreamOutputName string `json:"upstreamOutputName"`
	UpstreamTaskID     string `json:"upstreamTaskId,omitempty"`
	UpstreamAssetID    string `json:"upstreamAssetId,omitempty"`
	DepType            string `json:"depType"` // same_cycle | read_existing | ready_check
	Source             string `json:"source"`  // auto | manual
	Ignored            bool   `json:"ignored"`
	CreatedAt          string `json:"createdAt,omitempty"`
}

// TaskInstance is one planned/triggered execution instance of a ScheduledTask (B2).
type TaskInstance struct {
	ID                 string            `json:"id"`
	WorkspaceID        string            `json:"workspaceId"`
	TaskID             string            `json:"taskId"`
	TaskName           string            `json:"taskName"`
	TaskKind           string            `json:"taskKind"`
	OutputID           string            `json:"outputId"`
	OutputName         string            `json:"outputName"`
	TargetTable        string            `json:"targetTable,omitempty"`
	TaskRevision       int               `json:"taskRevision"`
	InstanceDef        json.RawMessage   `json:"instanceDef,omitempty"`
	TriggerKind        string            `json:"triggerKind"` // schedule | manual | backfill
	ManualMode         string            `json:"manualMode,omitempty"` // default | use_existing | with_upstream
	EmptyPolicy        string            `json:"emptyPolicy,omitempty"` // block | allow_existing | allow_empty
	PlannedAtUTC       string            `json:"plannedAtUtc"`
	BizDate            string            `json:"bizDate"`
	Timezone           string            `json:"timezone"`
	RunContext         json.RawMessage   `json:"runContext,omitempty"`
	Status             string            `json:"status"` // waiting_time | waiting_upstream | waiting_resource | running | success | failed | canceled
	WaitReason         string            `json:"waitReason,omitempty"`
	BlockingInstanceID string            `json:"blockingInstanceId,omitempty"`
	Attempt            int               `json:"attempt"`
	MaxAttempts        int               `json:"maxAttempts"`
	RetryIntervalSec   int               `json:"retryIntervalSec,omitempty"`
	NextRetryAt        string            `json:"nextRetryAt,omitempty"`
	HasStartState      bool              `json:"hasStartState,omitempty"`
	StartWatermark     string            `json:"startWatermark,omitempty"`
	StartAssetID       string            `json:"startAssetId,omitempty"`
	OutputAssetID      string            `json:"outputAssetId,omitempty"`
	OutputVersionID    string            `json:"outputVersionId,omitempty"`
	NoNewVersion       bool              `json:"noNewVersion,omitempty"`
	RunID              string            `json:"runId,omitempty"`
	BatchID            string            `json:"batchId,omitempty"`
	IdempotencyKey     string            `json:"idempotencyKey,omitempty"`
	IsShadow           bool              `json:"isShadow,omitempty"`
	Error              string            `json:"error,omitempty"`
	LogText            string            `json:"logText,omitempty"`
	StartedAt          string            `json:"startedAt,omitempty"`
	FinishedAt         string            `json:"finishedAt,omitempty"`
	DurationMs         int64             `json:"durationMs"`
	Dependencies       []TaskInstanceDep `json:"dependencies,omitempty"`
	CreatedAt          string            `json:"createdAt,omitempty"`
	UpdatedAt          string            `json:"updatedAt,omitempty"`
}

// TaskInstanceDep pins the exact upstream instance or existing asset version for a TaskInstance.
type TaskInstanceDep struct {
	ID                 string `json:"id"`
	InstanceID         string `json:"instanceId"`
	UpstreamInstanceID string `json:"upstreamInstanceId,omitempty"`
	UpstreamTaskID     string `json:"upstreamTaskId,omitempty"`
	UpstreamOutputName string `json:"upstreamOutputName"`
	UpstreamAssetID    string `json:"upstreamAssetId,omitempty"`
	DepType              string `json:"depType"` // same_cycle | prev_cycle | read_existing | ready_check
	ExpectedPlannedAtUTC string `json:"expectedPlannedAtUtc,omitempty"`
	Satisfied            bool   `json:"satisfied"`
	BoundVersionID       string `json:"boundVersionId,omitempty"`
	Reason               string `json:"reason,omitempty"`
}

// WorkflowCutover tracks migration from legacy workflow triggering to node scheduling (T20).
type WorkflowCutover struct {
	WorkflowID       string          `json:"workflowId"`
	WorkspaceID      string          `json:"workspaceId"`
	Mode             string          `json:"mode"` // legacy | shadow | node
	Actor            string          `json:"actor,omitempty"`
	AcknowledgedDiff bool            `json:"acknowledgedDiff,omitempty"`
	InFlightJSON     json.RawMessage `json:"inFlight,omitempty"`
	KeptSharedJSON   json.RawMessage `json:"keptShared,omitempty"`
	CutoverAt        string          `json:"cutoverAt,omitempty"`
	ShadowDiff       json.RawMessage `json:"shadowDiff,omitempty"`
	UpdatedAt        string          `json:"updatedAt,omitempty"`
}
