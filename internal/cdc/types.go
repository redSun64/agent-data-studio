package cdc

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"
)

const (
	OpInsert = "I"
	OpUpdate = "U"
	OpDelete = "D"
	OpMove   = "M"
)

type ColumnSpec struct {
	Name string `json:"name"`
	Type string `json:"type"` // BIGINT, VARCHAR, DOUBLE, BOOLEAN, TIMESTAMP
}

type TableSpec struct {
	Key       string       `json:"key"`
	Partition string       `json:"partition"`
	Columns   []ColumnSpec `json:"columns"` // includes partition column
}

type Event struct {
	Stream      string         `json:"stream"`
	Seq         int64          `json:"seq"`
	TxID        int64          `json:"txId,omitempty"`
	TxSeq       int            `json:"txSeq,omitempty"`
	Op          string         `json:"op"`
	PK          int64          `json:"pk"`
	OldPK       *int64         `json:"oldPk,omitempty"`
	Set         map[string]any `json:"set,omitempty"`
	Null        []string       `json:"null,omitempty"`
	EnqueueNano int64          `json:"enq,omitempty"`
	Phase       int            `json:"phase,omitempty"`
}

type Batch struct {
	BatchKey  string    `json:"batchKey"`
	Stream    string    `json:"stream"`
	StartSeq  int64     `json:"startSeq"`
	EndSeq    int64     `json:"endSeq"`
	Events    []Event   `json:"events"`
	CreatedAt time.Time `json:"createdAt"`
}

func MakeBatchKey(stream string, startSeq, endSeq int64, defVersion string) string {
	h := sha256.Sum256([]byte(fmt.Sprintf("%s|%d|%d|%s", stream, startSeq, endSeq, defVersion)))
	return hex.EncodeToString(h[:12])
}

type Config struct {
	Dir                         string
	Spec                        TableSpec
	Stream                      string
	DefinitionVersion           string
	PublishInterval             time.Duration
	KeepVersions                int // current + previous retained; <=0 keeps all
	CompactDeltaFiles           int
	CompactDeltaBytesRatio      float64
	WALSegmentMaxBytes          int64
	Threads                     int
	FullPublish                 bool
	CompactPartitionsPerPublish int
	CrashHook                   func(point string)
}

type Position struct {
	Stream         string `json:"stream"`
	PersistedSeq   int64  `json:"persistedSeq"`
	AppliedSeq     int64  `json:"appliedSeq"`
	PublishedSeq   int64  `json:"publishedSeq"`
	CurrentVersion int    `json:"currentVersion"`
}

type PartitionFile struct {
	Region    string   `json:"region"`
	Path      string   `json:"path,omitempty"`   // legacy single-base-file form, relative to engine dir
	Files     []string `json:"files,omitempty"`  // immutable base files, relative to engine dir
	Deltas    []string `json:"deltas,omitempty"` // incremental delta files (including tombstones), relative to engine dir
	Rows      int64    `json:"rows"`
	SizeBytes int64    `json:"sizeBytes"`
	Rewritten bool     `json:"rewritten"`
}

func (p PartitionFile) BasePaths() []string {
	if len(p.Files) > 0 {
		return p.Files
	}
	if p.Path != "" {
		return []string{p.Path}
	}
	return nil
}

func (p PartitionFile) DeltaPaths() []string { return p.Deltas }

func (p PartitionFile) RelPaths() []string {
	out := append([]string{}, p.BasePaths()...)
	out = append(out, p.Deltas...)
	return out
}

type Manifest struct {
	Version      int             `json:"version"`
	AppliedSeq   int64           `json:"appliedSeq"`
	PublishedSeq int64           `json:"publishedSeq"`
	Key          string          `json:"key,omitempty"`
	Partition    string          `json:"partition,omitempty"`
	CreatedAt    string          `json:"createdAt"`
	Partitions   []PartitionFile `json:"partitions"`
}

func (m *Manifest) baseOrDelta(dir string, delta bool) []string {
	out := make([]string, 0, len(m.Partitions))
	for _, p := range m.Partitions {
		var rels []string
		if delta {
			rels = p.DeltaPaths()
		} else {
			rels = p.BasePaths()
		}
		for _, rel := range rels {
			out = append(out, dir+"/"+rel)
		}
	}
	return out
}

func (m *Manifest) BasePaths(dir string) []string  { return m.baseOrDelta(dir, false) }
func (m *Manifest) DeltaPaths(dir string) []string { return m.baseOrDelta(dir, true) }

func (m *Manifest) Paths(dir string) []string {
	out := m.BasePaths(dir)
	out = append(out, m.DeltaPaths(dir)...)
	return out
}

func (m *Manifest) FindPartition(region string) (PartitionFile, bool) {
	for _, p := range m.Partitions {
		if p.Region == region {
			return p, true
		}
	}
	return PartitionFile{}, false
}

// Row is a typed row in the state table (excluding metadata columns).
type Row map[string]any
