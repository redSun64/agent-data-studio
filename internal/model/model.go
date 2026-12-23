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
	ID           string   `json:"id"`
	AssetID      string   `json:"assetId"`
	WorkspaceID  string   `json:"workspaceId"`
	Version      int      `json:"version"`
	StoragePath  string   `json:"storagePath,omitempty"`
	RowCount     int64    `json:"rowCount"`
	SizeBytes    int64    `json:"sizeBytes"`
	Columns      []Column `json:"columns"`
	SampleRows   []Row    `json:"sampleRows"`
	CreatedAt    string   `json:"createdAt"`
	PublishedAt  string   `json:"publishedAt,omitempty"`
	IsCurrent    bool     `json:"isCurrent"`
	AssetName    string   `json:"assetName,omitempty"`
	SchemaName   string   `json:"schema,omitempty"`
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
	AssetID  string `json:"assetId"`
	Name     string `json:"name"`
	Schema   string `json:"schema"`
	Version  int    `json:"version"`
	VersionID string `json:"versionId"`
	Path     string `json:"path"`
	Columns  []Column `json:"columns"`
}

type ToolVersion struct {
	ID           string      `json:"id"`
	ToolID       string      `json:"toolId"`
	WorkspaceID  string      `json:"workspaceId"`
	Version      int         `json:"version"`
	Name         string      `json:"name"`
	Description  string      `json:"description"`
	SourceMode   string      `json:"sourceMode"`
	ConnectionID string      `json:"connectionId"`
	Dialect      string      `json:"dialect"`
	Kind         string      `json:"kind"`
	Content      string      `json:"content"`
	Params       []ToolParam `json:"params"`
	OutputConfig json.RawMessage `json:"outputConfig,omitempty"`
	Assets       []AssetPin  `json:"assets"`
	CreatedAt    string      `json:"createdAt"`
	CreatedBy    string      `json:"createdBy"`
}

type EndpointToken struct {
	ID          string `json:"id"`
	WorkspaceID string `json:"-"`
	EndpointID  string `json:"endpointId"`
	Label      string `json:"label"`
	Prefix     string `json:"prefix"`
	CreatedAt  string `json:"createdAt"`
	LastUsedAt string `json:"lastUsedAt"`
	Revoked    bool   `json:"revoked"`
}

type Endpoint struct {
	ID                string          `json:"id"`
	WorkspaceID       string          `json:"workspaceId"`
	Slug              string          `json:"slug"`
	Name              string          `json:"name"`
	Description       string          `json:"description"`
	AuthMode          string          `json:"authMode"`
	ToolIDs           []string        `json:"toolIds"`
	PrebuiltToolKeys  []string        `json:"prebuiltToolKeys"`
	AppIDs            []string        `json:"appIds"`
	Tokens            []EndpointToken `json:"tokens"`
	CallsToday        int             `json:"callsToday"`
	AvgLatencyMs      float64         `json:"avgLatencyMs"`
	PublishedVersion  string          `json:"publishedVersion"`
	CreatedAt         string          `json:"createdAt,omitempty"`
	UpdatedAt         string          `json:"updatedAt,omitempty"`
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
	ID        string   `json:"id"`
	Slug      string   `json:"slug"`
	Name      string   `json:"name"`
	AuthMode  string   `json:"authMode"`
	ToolIDs   []string `json:"toolIds"`
	PrebuiltToolKeys []string `json:"prebuiltToolKeys"`
}

type ReleaseSnapshot struct {
	Version    string            `json:"version"`
	Endpoints  []ReleaseEndpoint `json:"endpoints"`
	ToolVersions map[string]string `json:"toolVersions"` // toolID -> toolVersionID
	CreatedAt  string            `json:"createdAt"`
}

type Run struct {
	ID           string `json:"id"`
	WorkspaceID  string `json:"workspaceId"`
	TargetType   string `json:"targetType"`
	TargetID     string `json:"targetId"`
	TargetName   string `json:"targetName"`
	Trigger      string `json:"trigger"`
	BizDate      string `json:"bizDate"`
	Status       string `json:"status"`
	StartedAt    string `json:"startedAt"`
	DurationMs   int64  `json:"durationMs"`
	RowsRead     int64  `json:"rowsRead"`
	RowsWritten  int64  `json:"rowsWritten"`
	DlqCount     int    `json:"dlqCount"`
	LogExcerpt   string `json:"logExcerpt"`
	Error        string `json:"error,omitempty"`
	FinishedAt   string `json:"finishedAt,omitempty"`
}

type AuditEvent struct {
	ID         string `json:"id"`
	WorkspaceID string `json:"workspaceId"`
	Category   string `json:"category"`
	Level      string `json:"level"`
	Actor      string `json:"actor"`
	Action     string `json:"action"`
	Target     string `json:"target"`
	DurationMs int64  `json:"durationMs,omitempty"`
	Detail     string `json:"detail"`
	Timestamp  string `json:"timestamp"`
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
	ID             string `json:"id"`
	Slug           string `json:"slug"`
	Name           string `json:"name"`
	Description    string `json:"description"`
	ControlPlane   string `json:"controlPlane"`
	AutonomyPolicy string `json:"autonomyPolicy"`
	AssetFolders   []string `json:"assetFolders,omitempty"`
	CreatedAt      string `json:"createdAt,omitempty"`
	UpdatedAt      string `json:"updatedAt,omitempty"`
}

const LocalConnectionID = "local-duckdb"

func NowISO() string {
	return time.Now().UTC().Format(time.RFC3339)
}
