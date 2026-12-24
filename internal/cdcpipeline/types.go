package cdcpipeline

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/model"
)

const (
	OpInsert         = "I"
	OpUpdate         = "U"
	OpDelete         = "D"
	CDCDeletedColumn = "__cdc_deleted"
)

// Event is one row-level source change expressed in generic table columns.
type Event struct {
	Op  string         `json:"op"`
	PK  map[string]any `json:"pk,omitempty"`
	Row map[string]any `json:"row,omitempty"`
}

// WALBatch is the durable unit written to the per-job WAL before it is applied
// to DuckLake. Incremental batches carry events; snapshot batches reference
// already staged Parquet files.
type WALBatch struct {
	BatchKey      string         `json:"batchKey"`
	Mode          string         `json:"mode"` // snapshot | incremental
	PositionStart string         `json:"positionStart"`
	PositionEnd   string         `json:"positionEnd"`
	Columns       []model.Column `json:"columns"`
	Events        []Event        `json:"events,omitempty"`
	Files         []string       `json:"files,omitempty"`
	StagingDir    string         `json:"stagingDir,omitempty"`
	RowCount      int64          `json:"rowCount"`
	DeleteCount   int64          `json:"deleteCount"`
	CreatedAt     string         `json:"createdAt"`
}

// MakeBatchKey builds a stable key from the job, mode, position range and
// content hash so a retried batch reuses the same publication identity.
func MakeBatchKey(jobID, mode, startPos, endPos string, payload []byte) string {
	h := sha256.Sum256([]byte(fmt.Sprintf("%s|%s|%s|%s", jobID, mode, startPos, endPos)))
	p := sha256.Sum256(payload)
	h2 := sha256.Sum256(append(h[:], p[:]...))
	return "cdc_" + hex.EncodeToString(h2[:12])
}

// PKKey produces a canonical key for a row/event primary key.
func PKKey(pk map[string]any, columns []string) string {
	parts := make([]string, len(columns))
	for i, c := range columns {
		v, ok := lookupFold(pk, c)
		if !ok {
			v = nil
		}
		parts[i] = fmt.Sprintf("%T:%v", v, v)
	}
	return strings.Join(parts, "\x1f")
}

func lookupFold(m map[string]any, name string) (any, bool) {
	if v, ok := m[name]; ok {
		return v, true
	}
	for k, v := range m {
		if strings.EqualFold(k, name) {
			return v, true
		}
	}
	return nil, false
}

func cloneRow(r model.Row) model.Row {
	out := make(model.Row, len(r)+1)
	for k, v := range r {
		out[k] = v
	}
	return out
}

// FoldEvents collapses all events in a batch to the final state per primary
// key, preserving first-seen key order. Deleted keys become tombstone rows
// carrying the primary key values plus __cdc_deleted=true.
func FoldEvents(events []Event, columns []model.Column, primaryKeys []string) ([]model.Row, int64, int64, error) {
	if len(primaryKeys) == 0 {
		return nil, 0, 0, fmt.Errorf("CDC 主键为空")
	}
	order := make([]string, 0)
	state := make(map[string]model.Row)
	deleted := make(map[string]bool)
	for i, ev := range events {
		op := strings.ToUpper(ev.Op)
		if op != OpInsert && op != OpUpdate && op != OpDelete {
			return nil, 0, 0, fmt.Errorf("未知 CDC 操作 %q", ev.Op)
		}
		pk := map[string]any{}
		for _, pkCol := range primaryKeys {
			if v, ok := ev.PK[pkCol]; ok {
				pk[pkCol] = v
				continue
			}
			if v, ok := lookupFold(ev.Row, pkCol); ok {
				pk[pkCol] = v
				continue
			}
			return nil, 0, 0, fmt.Errorf("第 %d 条事件缺少主键列 %s", i, pkCol)
		}
		for _, pkCol := range primaryKeys {
			if pk[pkCol] == nil {
				return nil, 0, 0, fmt.Errorf("第 %d 条事件主键列 %s 为 NULL", i, pkCol)
			}
		}
		key := PKKey(pk, primaryKeys)
		if _, seen := state[key]; !seen {
			order = append(order, key)
		}
		if op == OpDelete {
			row := model.Row{CDCDeletedColumn: true}
			for _, pkCol := range primaryKeys {
				row[pkCol] = pk[pkCol]
			}
			for _, c := range columns {
				if _, ok := row[c.Name]; !ok {
					row[c.Name] = nil
				}
			}
			state[key] = row
			deleted[key] = true
			continue
		}
		row := cloneRow(ev.Row)
		for _, pkCol := range primaryKeys {
			if _, ok := lookupFold(row, pkCol); !ok {
				row[pkCol] = pk[pkCol]
			}
		}
		for _, c := range columns {
			if _, ok := lookupFold(row, c.Name); !ok {
				row[c.Name] = nil
			}
		}
		row[CDCDeletedColumn] = false
		state[key] = row
		deleted[key] = false
	}
	rows := make([]model.Row, 0, len(order))
	var liveCount, delCount int64
	for _, key := range order {
		rows = append(rows, state[key])
		if deleted[key] {
			delCount++
		} else {
			liveCount++
		}
	}
	return rows, liveCount, delCount, nil
}

// StageColumns appends the __cdc_deleted marker column to a source schema.
func StageColumns(columns []model.Column) []model.Column {
	out := make([]model.Column, 0, len(columns)+1)
	has := false
	for _, c := range columns {
		if c.Name == CDCDeletedColumn {
			has = true
		}
		out = append(out, c)
	}
	if !has {
		out = append(out, model.Column{Name: CDCDeletedColumn, Type: "BOOLEAN"})
	}
	return out
}

// PrimaryKeyList returns a canonical sorted copy for payload hashing.
func PrimaryKeyList(pks []string) []string {
	out := append([]string{}, pks...)
	sort.Strings(out)
	return out
}

func jsonBytes(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}
