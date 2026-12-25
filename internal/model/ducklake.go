package model

import "encoding/json"

// DuckLakeRef is the immutable storage reference for a published asset
// version stored in a DuckLake catalog. WorkspaceID and CatalogID identify the
// catalog while Schema/Table/SnapshotID pin the exact table snapshot.
type DuckLakeRef struct {
	WorkspaceID string `json:"workspaceId,omitempty"`
	CatalogID   string `json:"catalogId"`
	Schema      string `json:"schema"`
	Table       string `json:"table"`
	SnapshotID  int64  `json:"snapshotId"`
}

// DuckLakePublicationEntry describes one table write and its ledger row in a
// single DuckLake publication transaction.
type DuckLakePublicationEntry struct {
	EntryKey              string            `json:"entryKey"`
	Kind                  string            `json:"kind"` // sync | model
	Schema                string            `json:"schema"`
	Table                 string            `json:"table"`
	AssetID               string            `json:"assetId"`
	AssetVersionID        string            `json:"assetVersionId"`
	AssetVersionNumber    int               `json:"assetVersionNumber"`
	AssetName             string            `json:"assetName"`
	ModelID               string            `json:"modelId,omitempty"`
	ModelName             string            `json:"modelName,omitempty"`
	Origin                string            `json:"origin"`
	Description           string            `json:"description,omitempty"`
	Folder                string            `json:"folder,omitempty"`
	IsNewAsset            bool              `json:"isNewAsset"`
	ExpectedParentVersion string            `json:"expectedParentVersionId,omitempty"`
	CandidatePath         string            `json:"candidatePath"`
	CandidateFiles        []string          `json:"candidateFiles,omitempty"`
	CandidateHash         string            `json:"candidateHash"`
	DefinitionHash        string            `json:"definitionHash,omitempty"`
	InputHash             string            `json:"inputHash,omitempty"`
	PayloadHash           string            `json:"payloadHash"`
	Columns               []Column          `json:"columns,omitempty"`
	SampleRows            []Row             `json:"sampleRows,omitempty"`
	RowCount              int64             `json:"rowCount"`
	SizeBytes             int64             `json:"sizeBytes"`
	Definition            json.RawMessage   `json:"definition,omitempty"`
	InputVersions         map[string]string `json:"inputVersions,omitempty"`
	// Ledger columns copied into DuckLake publish_ledger for reconciliation.
	JobID          string   `json:"jobId,omitempty"`
	PrimaryKeys    []string `json:"primaryKeys,omitempty"`
	RunKey         string   `json:"runKey,omitempty"`
	BatchKey       string   `json:"batchKey,omitempty"`
	WatermarkStart string   `json:"watermarkStart,omitempty"`
	WatermarkEnd   string   `json:"watermarkEnd,omitempty"`
	RawRowCount    int64    `json:"rawRowCount,omitempty"`
	ModelRowCount  int64    `json:"modelRowCount,omitempty"`
	PublishedAt    string   `json:"publishedAt,omitempty"`
}

// DuckLakePublication is the durable Go-side record created before a DuckLake
// transaction is attempted. It carries everything needed to retry or confirm
// the publication after a crash.
type DuckLakePublication struct {
	ID                      string                     `json:"id"`
	WorkspaceID             string                     `json:"workspaceId"`
	CatalogID               string                     `json:"catalogId"`
	Kind                    string                     `json:"kind"` // sync | model
	OwnerID                 string                     `json:"ownerId"`
	RunKey                  string                     `json:"runKey"`
	JobID                   string                     `json:"jobId,omitempty"`
	BatchKey                string                     `json:"batchKey,omitempty"`
	BuildID                 string                     `json:"buildId,omitempty"`
	ModelID                 string                     `json:"modelId,omitempty"`
	TargetAssetID           string                     `json:"targetAssetId,omitempty"`
	Schema                  string                     `json:"schema"`
	Table                   string                     `json:"table,omitempty"`
	DefinitionHash          string                     `json:"definitionHash,omitempty"`
	InputHash               string                     `json:"inputHash,omitempty"`
	CandidateHash           string                     `json:"candidateHash,omitempty"`
	ExpectedParentVersionID string                     `json:"expectedParentVersionId,omitempty"`
	ExpectedPrevWatermark   string                     `json:"expectedPrevWatermark,omitempty"`
	ExpectedPrevBatchID     string                     `json:"expectedPrevBatchId,omitempty"`
	ExpectedPrevBatchKey    string                     `json:"expectedPrevBatchKey,omitempty"`
	ExpectedParentAssetID   string                     `json:"expectedParentAssetId,omitempty"`
	WatermarkStart          string                     `json:"watermarkStart,omitempty"`
	WatermarkEnd            string                     `json:"watermarkEnd,omitempty"`
	RawRowCount             int64                      `json:"rawRowCount,omitempty"`
	ModelRowCount           int64                      `json:"modelRowCount,omitempty"`
	BuildDurationMs         int64                      `json:"buildDurationMs,omitempty"`
	Mode                    string                     `json:"mode,omitempty"`
	PrimaryKey              string                     `json:"primaryKey,omitempty"`
	PrimaryKeys             []string                   `json:"primaryKeys,omitempty"`
	LogicalPeriod           string                     `json:"logicalPeriod,omitempty"`
	Description             string                     `json:"description,omitempty"`
	Folder                  string                     `json:"folder,omitempty"`
	Entries                 []DuckLakePublicationEntry `json:"entries"`
	PublishedVersionIDs     map[string]string          `json:"publishedVersionIds,omitempty"`
	SnapshotID              int64                      `json:"snapshotId,omitempty"`
	Status                  string                     `json:"status"`
	Error                   string                     `json:"error,omitempty"`
	CreatedAt               string                     `json:"createdAt"`
	UpdatedAt               string                     `json:"updatedAt"`
	ConfirmedAt             string                     `json:"confirmedAt,omitempty"`
}

type DuckLakeCatalogState struct {
	WorkspaceID string `json:"workspaceId"`
	Blocked     bool   `json:"blocked"`
	Reason      string `json:"reason,omitempty"`
	UpdatedAt   string `json:"updatedAt,omitempty"`
}
