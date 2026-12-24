package model

// CDCJob is a production change-data-capture stream that mirrors one source
// table into a DuckLake asset table. Positions are opaque source-specific
// strings (MySQL binlog file:pos JSON or PostgreSQL LSN JSON).
type CDCJob struct {
	ID                     string              `json:"id"`
	WorkspaceID            string              `json:"workspaceId"`
	ConnectionID           string              `json:"connectionId"`
	Name                   string              `json:"name"`
	Description            string              `json:"description,omitempty"`
	SourceSchema           string              `json:"sourceSchema"`
	SourceTable            string              `json:"sourceTable"`
	TargetSchema           string              `json:"targetSchema"`
	TargetTable            string              `json:"targetTable"`
	PrimaryKeys            []string            `json:"primaryKeys"`
	Columns                []Column            `json:"columns,omitempty"`
	ColumnMappings         []SyncColumnMapping `json:"columnMappings,omitempty"`
	Status                 string              `json:"status"`
	SlotName               string              `json:"slotName,omitempty"`
	PublicationName        string              `json:"publicationName,omitempty"`
	PersistedPosition      string              `json:"persistedPosition"`
	AppliedPosition        string              `json:"appliedPosition"`
	PublishedPosition      string              `json:"publishedPosition"`
	CurrentAssetID         string              `json:"currentAssetId"`
	CurrentVersionID       string              `json:"currentVersionId"`
	ConfirmedBatchID       string              `json:"confirmedBatchId"`
	ConfirmedBatchKey      string              `json:"confirmedBatchKey"`
	ConfirmedPublicationID string              `json:"confirmedPublicationId"`
	LastError              string              `json:"lastError"`
	LastRunAt              string              `json:"lastRunAt"`
	CreatedAt              string              `json:"createdAt,omitempty"`
	UpdatedAt              string              `json:"updatedAt,omitempty"`
}

// CDCBatch is one durable micro-batch of a CDC stream. The staged Parquet file
// contains the folded final state of every affected primary key plus a
// __cdc_deleted marker column.
type CDCBatch struct {
	ID             string     `json:"id"`
	WorkspaceID    string     `json:"workspaceId"`
	JobID          string     `json:"jobId"`
	BatchKey       string     `json:"batchKey"`
	Mode           string     `json:"mode"` // snapshot | incremental
	PositionStart  string     `json:"positionStart"`
	PositionEnd    string     `json:"positionEnd"`
	StagingPath    string     `json:"stagingPath"`
	Files          []SyncFile `json:"files"`
	RowCount       int64      `json:"rowCount"`
	DeleteCount    int64      `json:"deleteCount"`
	Status         string     `json:"status"`
	PublicationID  string     `json:"publicationId,omitempty"`
	AssetVersionID string     `json:"assetVersionId,omitempty"`
	SnapshotID     int64      `json:"snapshotId,omitempty"`
	Error          string     `json:"error,omitempty"`
	CreatedAt      string     `json:"createdAt,omitempty"`
	UpdatedAt      string     `json:"updatedAt,omitempty"`
}
