package model

import (
	"encoding/json"
	"time"
)

type Column struct {
	Name       string `json:"name"`
	Type       string `json:"type"`
	Nullable   bool   `json:"nullable"`
	PrimaryKey bool   `json:"primaryKey,omitempty"`
	Comment    string `json:"comment,omitempty"`
}

type Row map[string]any

type Asset struct {
	ID               string   `json:"id"`
	WorkspaceID      string   `json:"workspaceId"`
	ModelID          string   `json:"modelId,omitempty"`
	SourceJobID      string   `json:"pipelineId,omitempty"`
	Name             string   `json:"name"`
	Schema           string   `json:"schema"`
	ConnectionID     string   `json:"connectionId"`
	StorageEngine    string   `json:"storageEngine"`
	Dialect          string   `json:"dialect"`
	Origin           string   `json:"origin"`
	Description      string   `json:"description,omitempty"`
	Folder           string   `json:"folder,omitempty"`
	RowCount         int64    `json:"rowCount"`
	RawSizeMb        float64  `json:"rawSizeMb"`
	CompressedSizeMb float64  `json:"compressedSizeMb"`
	FreshnessLabel   string   `json:"freshnessLabel"`
	HasMetaColumns   bool     `json:"hasMetaColumns"`
	Columns          []Column `json:"columns"`
	SampleRows       []Row    `json:"sampleRows"`
	CurrentVersionID string   `json:"currentVersionId,omitempty"`
	CurrentVersion   int      `json:"currentVersion"`
	CreatedAt        string   `json:"createdAt,omitempty"`
	UpdatedAt        string   `json:"updatedAt,omitempty"`
}

type AssetVersion struct {
	ID            string            `json:"id"`
	AssetID       string            `json:"assetId"`
	WorkspaceID   string            `json:"workspaceId"`
	Version       int               `json:"version"`
	StoragePath   string            `json:"storagePath,omitempty"`
	Files         []string          `json:"files,omitempty"`
	DuckLake      *DuckLakeRef      `json:"ducklake,omitempty"`
	Manifest      json.RawMessage   `json:"manifest,omitempty"`
	ModelID       string            `json:"modelId,omitempty"`
	InputVersions map[string]string `json:"inputVersions,omitempty"`
	StorageKind   string            `json:"storageKind,omitempty"`
	Definition    json.RawMessage   `json:"definition,omitempty"`
	RowCount      int64             `json:"rowCount"`
	SizeBytes     int64             `json:"sizeBytes"`
	Columns       []Column          `json:"columns"`
	SampleRows    []Row             `json:"sampleRows"`
	CreatedAt     string            `json:"createdAt"`
	PublishedAt   string            `json:"publishedAt,omitempty"`
	IsCurrent     bool              `json:"isCurrent"`
	AssetName     string            `json:"assetName,omitempty"`
	SchemaName    string            `json:"schema,omitempty"`
}

type ToolParam struct {
	Name         string `json:"name"`
	Type         string `json:"type"`
	Required     bool   `json:"required"`
	DefaultValue string `json:"defaultValue"`
	Description  string `json:"description"`
}

type Tool struct {
	ID            string          `json:"id"`
	WorkspaceID   string          `json:"workspaceId"`
	Name          string          `json:"name"`
	Description   string          `json:"description"`
	SourceMode    string          `json:"sourceMode"`
	ConnectionID  string          `json:"connectionId"`
	Dialect       string          `json:"dialect"`
	Kind          string          `json:"kind"`
	Content       string          `json:"content"`
	Params        []ToolParam     `json:"params"`
	HasApp        bool            `json:"hasApp"`
	AppURI        string          `json:"appUri,omitempty"`
	OutputConfig  json.RawMessage `json:"outputConfig,omitempty"`
	UIConfig      json.RawMessage `json:"uiConfig,omitempty"`
	ReadOnlyGuard bool            `json:"readOnlyGuard"`
	Status        string          `json:"status"`
	Revision      int             `json:"revision"`
	CallsToday    int             `json:"callsToday"`
	AvgLatencyMs  float64         `json:"avgLatencyMs"`
	CreatedBy     string          `json:"createdBy"`
	CreatedAt     string          `json:"createdAt,omitempty"`
	UpdatedAt     string          `json:"updatedAt,omitempty"`
}

type AssetPin struct {
	AssetID   string       `json:"assetId"`
	Name      string       `json:"name"`
	Schema    string       `json:"schema"`
	Version   int          `json:"version"`
	VersionID string       `json:"versionId"`
	Path      string       `json:"path"`
	Files     []string     `json:"files,omitempty"`
	Columns   []Column     `json:"columns"`
	DuckLake  *DuckLakeRef `json:"ducklake,omitempty"`
}

type ToolVersion struct {
	ID           string          `json:"id"`
	ToolID       string          `json:"toolId"`
	WorkspaceID  string          `json:"workspaceId"`
	Version      int             `json:"version"`
	Name         string          `json:"name"`
	Description  string          `json:"description"`
	SourceMode   string          `json:"sourceMode"`
	ConnectionID string          `json:"connectionId"`
	Dialect      string          `json:"dialect"`
	Kind         string          `json:"kind"`
	Content      string          `json:"content"`
	Params       []ToolParam     `json:"params"`
	OutputConfig json.RawMessage `json:"outputConfig,omitempty"`
	Assets       []AssetPin      `json:"assets"`
	CreatedAt    string          `json:"createdAt"`
	CreatedBy    string          `json:"createdBy"`
}

type EndpointToken struct {
	ID          string `json:"id"`
	WorkspaceID string `json:"-"`
	EndpointID  string `json:"endpointId"`
	Label       string `json:"label"`
	Prefix      string `json:"prefix"`
	CreatedAt   string `json:"createdAt"`
	LastUsedAt  string `json:"lastUsedAt"`
	Revoked     bool   `json:"revoked"`
}

type Endpoint struct {
	ID               string          `json:"id"`
	WorkspaceID      string          `json:"workspaceId"`
	Slug             string          `json:"slug"`
	Name             string          `json:"name"`
	Description      string          `json:"description"`
	AuthMode         string          `json:"authMode"`
	ToolIDs          []string        `json:"toolIds"`
	PrebuiltToolKeys []string        `json:"prebuiltToolKeys"`
	AppIDs           []string        `json:"appIds"`
	Tokens           []EndpointToken `json:"tokens"`
	CallsToday       int             `json:"callsToday"`
	AvgLatencyMs     float64         `json:"avgLatencyMs"`
	PublishedVersion string          `json:"publishedVersion"`
	CreatedAt        string          `json:"createdAt,omitempty"`
	UpdatedAt        string          `json:"updatedAt,omitempty"`
}

type Release struct {
	ID            string          `json:"id"`
	WorkspaceID   string          `json:"workspaceId"`
	Version       string          `json:"version"`
	Summary       string          `json:"summary"`
	Author        string          `json:"author"`
	CreatedAt     string          `json:"createdAt"`
	ToolCount     int             `json:"toolCount"`
	EndpointCount int             `json:"endpointCount"`
	IsCurrent     bool            `json:"isCurrent"`
	Snapshot      json.RawMessage `json:"snapshot,omitempty"`
}

type ReleaseEndpoint struct {
	ID               string   `json:"id"`
	Slug             string   `json:"slug"`
	Name             string   `json:"name"`
	AuthMode         string   `json:"authMode"`
	ToolIDs          []string `json:"toolIds"`
	PrebuiltToolKeys []string `json:"prebuiltToolKeys"`
}

type ReleaseSnapshot struct {
	Version      string            `json:"version"`
	Endpoints    []ReleaseEndpoint `json:"endpoints"`
	ToolVersions map[string]string `json:"toolVersions"` // toolID -> toolVersionID
	CreatedAt    string            `json:"createdAt"`
}

type Run struct {
	ID          string `json:"id"`
	WorkspaceID string `json:"workspaceId"`
	TargetType  string `json:"targetType"`
	TargetID    string `json:"targetId"`
	TargetName  string `json:"targetName"`
	Trigger     string `json:"trigger"`
	BizDate     string `json:"bizDate"`
	Status      string `json:"status"`
	StartedAt   string `json:"startedAt"`
	DurationMs  int64  `json:"durationMs"`
	RowsRead    int64  `json:"rowsRead"`
	RowsWritten int64  `json:"rowsWritten"`
	DlqCount    int    `json:"dlqCount"`
	LogExcerpt  string `json:"logExcerpt"`
	Error       string `json:"error,omitempty"`
	FinishedAt  string `json:"finishedAt,omitempty"`

	// Phase 3 durable execution metadata.
	WorkflowID        string          `json:"workflowId,omitempty"`
	WorkflowRevision  int             `json:"workflowRevision,omitempty"`
	IdempotencyKey    string          `json:"idempotencyKey,omitempty"`
	Timezone          string          `json:"timezone,omitempty"`
	DefinitionVersion int             `json:"definitionVersion,omitempty"`
	Definition        json.RawMessage `json:"definition,omitempty"`
	InputSnapshot     json.RawMessage `json:"inputSnapshot,omitempty"`
	RetryOf           string          `json:"retryOf,omitempty"`
	RetryCount        int             `json:"retryCount,omitempty"`
	CancelRequested   bool            `json:"cancelRequested,omitempty"`
	CurrentStepID     string          `json:"currentStepId,omitempty"`
	RunContext        json.RawMessage `json:"runContext,omitempty"`
	IsTrial           bool            `json:"isTrial,omitempty"`
	Flow              json.RawMessage `json:"flow,omitempty"`
	Results           []StepResult    `json:"results,omitempty"`
}

type StepResult struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Detail string `json:"detail"`
	Ms     int64  `json:"ms"`
}

type AuditEvent struct {
	ID          string `json:"id"`
	WorkspaceID string `json:"workspaceId"`
	Category    string `json:"category"`
	Level       string `json:"level"`
	Actor       string `json:"actor"`
	Action      string `json:"action"`
	Target      string `json:"target"`
	DurationMs  int64  `json:"durationMs,omitempty"`
	Detail      string `json:"detail"`
	Timestamp   string `json:"timestamp"`
}

type APIKey struct {
	ID          string   `json:"id"`
	WorkspaceID string   `json:"workspaceId"`
	Label       string   `json:"label"`
	Prefix      string   `json:"prefix"`
	Scopes      []string `json:"scopes"`
	CreatedAt   string   `json:"createdAt"`
	LastUsedAt  string   `json:"lastUsedAt"`
	Revoked     bool     `json:"revoked"`
}

type Credential struct {
	ID          string `json:"id"`
	WorkspaceID string `json:"workspaceId"`
	Name        string `json:"name"`
	Kind        string `json:"kind"`
	SecretRef   string `json:"secretRef"`
	CreatedAt   string `json:"createdAt"`
}

type Workspace struct {
	ID                string   `json:"id"`
	Slug              string   `json:"slug"`
	Name              string   `json:"name"`
	Description       string   `json:"description"`
	ControlPlane      string   `json:"controlPlane"`
	AutonomyPolicy    string   `json:"autonomyPolicy"`
	AssetFolders      []string `json:"assetFolders,omitempty"`
	DuckLakeEnabled   bool     `json:"ducklakeEnabled"`
	DuckLakeCatalogID string   `json:"ducklakeCatalogId,omitempty"`
	DuckLakeLastError string   `json:"ducklakeLastError,omitempty"`
	CreatedAt         string   `json:"createdAt,omitempty"`
	UpdatedAt         string   `json:"updatedAt,omitempty"`
}

const LocalConnectionID = "local-duckdb"

type TableMeta struct {
	Name             string   `json:"name"`
	Schema           string   `json:"schema"`
	RowCountEstimate int64    `json:"rowCountEstimate"`
	SizeMb           float64  `json:"sizeMb"`
	Comment          string   `json:"comment,omitempty"`
	Columns          []Column `json:"columns"`
	SampleRows       []Row    `json:"sampleRows"`
}

// Connection is an external database connection. Purpose is mutually exclusive:
// "direct" exposes read-only SQL/MCP tools; "sync" feeds dlt ingestion only.
type Connection struct {
	ID               string      `json:"id"`
	WorkspaceID      string      `json:"workspaceId"`
	Name             string      `json:"name"`
	Role             string      `json:"role"`
	Kind             string      `json:"kind"`
	Family           string      `json:"family,omitempty"`
	Dialect          string      `json:"dialect"`
	EndpointLabel    string      `json:"endpointLabel"`
	Host             string      `json:"host,omitempty"`
	Port             int         `json:"port,omitempty"`
	Database         string      `json:"database,omitempty"`
	Schema           string      `json:"schema,omitempty"`
	Username          string      `json:"username,omitempty"`
	SecretRef         string      `json:"secretRef,omitempty"`
	EncryptedPassword string      `json:"-"`
	HasPassword       bool        `json:"hasPassword,omitempty"`
	Purpose           string      `json:"purpose,omitempty"`
	SSLMode          string      `json:"sslMode,omitempty"`
	QueryTimeoutSec  int         `json:"queryTimeoutSec,omitempty"`
	PoolSize         int         `json:"poolSize,omitempty"`
	Status           string      `json:"status"`
	StatusMessage    string      `json:"statusMessage,omitempty"`
	LastCheckedAt    string      `json:"lastCheckedAt"`
	CDCSupported     bool        `json:"cdcSupported"`
	ReadOnly         bool        `json:"readOnly"`
	AllowDirectQuery bool        `json:"allowDirectQuery"`
	AllowSync        bool        `json:"allowSync"`
	Revision         int         `json:"revision"`
	Tables           []TableMeta `json:"tables"`
	CreatedAt        string      `json:"createdAt,omitempty"`
	UpdatedAt        string      `json:"updatedAt,omitempty"`
}

type SyncColumnMapping struct {
	SourceColumn string `json:"sourceColumn"`
	SourceType   string `json:"sourceType,omitempty"`
	TargetColumn string `json:"targetColumn"`
	TargetType   string `json:"targetType,omitempty"`
	Enabled      bool   `json:"enabled"`
	Transform    string `json:"transform,omitempty"` // passthrough | mask_phone | mask_email | sha256 | drop
	Expression   string `json:"expression,omitempty"`
}

type SavedQuery struct {
	ID           string `json:"id"`
	WorkspaceID  string `json:"workspaceId"`
	Name         string `json:"name"`
	SQL          string `json:"sql"`
	ConnectionID string `json:"connectionId,omitempty"`
	CreatedAt    string `json:"createdAt,omitempty"`
	UpdatedAt    string `json:"updatedAt,omitempty"`
}

type SyncJob struct {
	ID                     string              `json:"id"`
	WorkspaceID            string              `json:"workspaceId"`
	ConnectionID           string              `json:"connectionId"`
	Name                   string              `json:"name"`
	Description            string              `json:"description"`
	SourceSchema           string              `json:"sourceSchema"`
	SourceTable            string              `json:"sourceTable"`
	TargetTable            string              `json:"targetTable"`
	PrimaryKey             string              `json:"primaryKey"`
	CursorField            string              `json:"cursorField"`
	Mode                   string              `json:"mode"`
	StorageMode            string              `json:"storageMode"`
	WhereClause            string              `json:"whereClause,omitempty"`
	WhereClauseLegacy      string              `json:"whereClauseLegacy,omitempty"`
	FilterRule             *SyncFilterRule     `json:"filterRule,omitempty"`
	FilterStatus           string              `json:"filterStatus,omitempty"` // none | active | legacy_pending
	FilterChangePolicy     string              `json:"filterChangePolicy,omitempty"` // keep | reset | backfill
	ColumnMappings         []SyncColumnMapping `json:"columnMappings,omitempty"`
	S3Endpoint             string              `json:"s3Endpoint,omitempty"`
	S3Bucket               string              `json:"s3Bucket,omitempty"`
	S3Prefix               string              `json:"s3Prefix,omitempty"`
	S3Region               string              `json:"s3Region,omitempty"`
	S3PathStyle            bool                `json:"s3PathStyle"`
	S3AccessRef            string              `json:"s3AccessRef,omitempty"`
	S3SecretRef            string              `json:"s3SecretRef,omitempty"`
	Status                 string              `json:"status"`
	LastRunAt              string              `json:"lastRunAt"`
	LastError              string              `json:"lastError"`
	ConfirmedWatermark     string              `json:"confirmedWatermark"`
	CurrentAssetID         string              `json:"currentAssetId"`
	ConfirmedBatchID       string              `json:"confirmedBatchId,omitempty"`
	ConfirmedBatchKey      string              `json:"confirmedBatchKey,omitempty"`
	ConfirmedPublicationID string              `json:"confirmedPublicationId,omitempty"`
	RowsSynced24h          int64               `json:"rowsSynced24h"`
	LastDurationMs         int64               `json:"lastDurationMs"`
	FailedBatchCount       int                 `json:"failedBatchCount"`
	Revision               int                 `json:"revision"`
	CreatedAt              string              `json:"createdAt,omitempty"`
	UpdatedAt              string              `json:"updatedAt,omitempty"`
}

type SyncFile struct {
	Path      string `json:"path"`
	Key       string `json:"key,omitempty"`
	SizeBytes int64  `json:"sizeBytes"`
	SHA256    string `json:"sha256,omitempty"`
}

type SyncBatch struct {
	ID                 string     `json:"id"`
	WorkspaceID        string     `json:"workspaceId"`
	JobID              string     `json:"jobId"`
	RunKey             string     `json:"runKey"`
	Status             string     `json:"status"`
	Stage              string     `json:"stage,omitempty"`
	ProgressRows       int64      `json:"progressRows"`
	DurationMs         int64      `json:"durationMs"`
	StartedAt          string     `json:"startedAt,omitempty"`
	FinishedAt         string     `json:"finishedAt,omitempty"`
	StagingPath        string     `json:"stagingPath"`
	StorageMode        string     `json:"storageMode"`
	Files              []SyncFile `json:"files"`
	ManifestPath       string     `json:"manifestPath"`
	WatermarkStart     string     `json:"watermarkStart"`
	WatermarkEnd       string     `json:"watermarkEnd"`
	RowCount           int64      `json:"rowCount"`
	NoNewVersion       bool       `json:"noNewVersion,omitempty"`
	AssetVersionID     string     `json:"assetVersionId,omitempty"`
	DLTStatePath       string     `json:"dltStatePath"`
	LogText            string     `json:"logText"`
	Error              string     `json:"error"`
	BatchKey           string     `json:"batchKey,omitempty"`
	PublicationID      string     `json:"publicationId,omitempty"`
	DefinitionHash     string     `json:"definitionHash,omitempty"`
	InputHash          string     `json:"inputHash,omitempty"`
	CandidateHash      string     `json:"candidateHash,omitempty"`
	DuckLakeSnapshotID int64      `json:"ducklakeSnapshotId,omitempty"`
	CreatedAt          string     `json:"createdAt"`
	UpdatedAt          string     `json:"updatedAt"`
}

type ModelParam struct {
	Name   string `json:"name"`
	Value  string `json:"value"`
	Source string `json:"source"`
}

type ModelTest struct {
	Type   string `json:"type"` // not_null | unique
	Column string `json:"column"`
}

type SqlModel struct {
	ID               string       `json:"id"`
	WorkspaceID      string       `json:"workspaceId"`
	Name             string       `json:"name"`
	Description      string       `json:"description"`
	Folder           string       `json:"folder,omitempty"`
	DestinationID    string       `json:"destinationId"`
	Dialect          string       `json:"dialect"`
	Materialization  string       `json:"materialization"`
	SQL              string       `json:"sql"`
	Params           []ModelParam `json:"params"`
	Tests            []ModelTest  `json:"tests"`
	UpstreamAssetIDs []string     `json:"upstreamAssetIds"`
	TriggerMode      string       `json:"triggerMode,omitempty"`
	Cron             string       `json:"cron,omitempty"`
	Timezone         string       `json:"timezone,omitempty"`
	Status           string       `json:"status"`
	Revision         int          `json:"revision"`
	PublishedAssetID string       `json:"publishedAssetId,omitempty"`
	LastBuildID      string       `json:"lastBuildId,omitempty"`
	LastBuiltAt      string       `json:"lastBuiltAt"`
	LastDurationMs   int64        `json:"lastDurationMs"`
	RowCount         int64        `json:"rowCount"`
	Error            string       `json:"error,omitempty"`
	CreatedAt        string       `json:"createdAt,omitempty"`
	UpdatedAt        string       `json:"updatedAt,omitempty"`
}

type ModelBuild struct {
	ID                  string            `json:"id"`
	PublicationID       string            `json:"publicationId,omitempty"`
	WorkspaceID         string            `json:"workspaceId"`
	ModelID             string            `json:"modelId"`
	RunKey              string            `json:"runKey"`
	Status              string            `json:"status"`
	ExitCode            int               `json:"exitCode"`
	StartedAt           string            `json:"startedAt"`
	FinishedAt          string            `json:"finishedAt,omitempty"`
	DurationMs          int64             `json:"durationMs"`
	LogText             string            `json:"logText"`
	CompiledSQL         string            `json:"compiledSql"`
	Manifest            json.RawMessage   `json:"manifest,omitempty"`
	RunResults          json.RawMessage   `json:"runResults,omitempty"`
	Error               string            `json:"error,omitempty"`
	CandidateDir        string            `json:"candidateDir,omitempty"`
	OutputFiles         []string          `json:"outputFiles"`
	InputVersions       map[string]string `json:"inputVersions"`
	PublishedVersionIDs map[string]string `json:"publishedVersionIds"`
	PublishedAt         string            `json:"publishedAt,omitempty"`
	CreatedAt           string            `json:"createdAt"`
}

func NowISO() string {
	return time.Now().UTC().Format(time.RFC3339)
}
