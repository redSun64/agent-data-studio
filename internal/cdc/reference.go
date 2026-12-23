package cdc

import (
	"context"
	"fmt"
	"strconv"
	"strings"
)

// Reference is an independent, compact in-memory state machine used to
// reconcile the DuckDB CDC result. It intentionally does not reuse the SQL
// merge or event folding code paths.
type Reference struct {
	initial int64
	part    int
	lastSeq []int64
	deleted []bool
	amount  []int64
	status  []uint8
	note    []int64 // 0=null, >0 "n-<v>", <0 "u-<abs>"
	region  []int8  // -1=null, otherwise partition index p<idx>
	newRows map[int64]*refRow
}

type refRow struct {
	lastSeq int64
	deleted bool
	amount  int64
	status  uint8
	note    int64
	region  int8
}

func statusCode(s string) uint8 {
	switch s {
	case "paid":
		return 1
	case "canceled":
		return 2
	case "refunded":
		return 3
	default:
		return 0
	}
}

func statusString(c uint8) string {
	switch c {
	case 1:
		return "paid"
	case 2:
		return "canceled"
	case 3:
		return "refunded"
	default:
		return ""
	}
}

func parseRegion(s string) int8 {
	if strings.HasPrefix(s, "p") {
		if n, err := strconv.Atoi(s[1:]); err == nil && n >= 0 && n < 128 {
			return int8(n)
		}
	}
	return -1
}

func parseNote(s string) int64 {
	if strings.HasPrefix(s, "n-") {
		if n, err := strconv.ParseInt(s[2:], 10, 64); err == nil {
			return n
		}
	}
	if strings.HasPrefix(s, "u-") {
		if n, err := strconv.ParseInt(s[2:], 10, 64); err == nil {
			return -n
		}
	}
	return 0
}

func noteString(code int64) any {
	if code == 0 {
		return nil
	}
	if code > 0 {
		return fmt.Sprintf("n-%d", code)
	}
	return fmt.Sprintf("u-%d", -code)
}

func NewReference(initial int64, partitions int) *Reference {
	r := &Reference{
		initial: initial, part: partitions, newRows: map[int64]*refRow{},
		lastSeq: make([]int64, initial+1),
		deleted: make([]bool, initial+1),
		amount:  make([]int64, initial+1),
		status:  make([]uint8, initial+1),
		note:    make([]int64, initial+1),
		region:  make([]int8, initial+1),
	}
	for i := int64(1); i <= initial; i++ {
		row := InitialRow(i, partitions)
		r.amount[i] = toInt64(row["amount"])
		r.status[i] = statusCode(fmt.Sprint(row["status"]))
		r.note[i] = toInt64(row["note"].(string)[2:])
		r.region[i] = parseRegion(fmt.Sprint(row["region"]))
	}
	return r
}

func toInt64(v any) int64 {
	switch x := v.(type) {
	case int:
		return int64(x)
	case int64:
		return x
	case float64:
		return int64(x)
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	}
	return 0
}

func (r *Reference) getRow(id int64) (*refRow, bool) {
	if id >= 1 && id <= r.initial {
		return &refRow{
			lastSeq: r.lastSeq[id],
			deleted: r.deleted[id],
			amount:  r.amount[id],
			status:  r.status[id],
			note:    r.note[id],
			region:  r.region[id],
		}, true
	}
	row, ok := r.newRows[id]
	return row, ok
}

func (r *Reference) setRow(id int64, row refRow) {
	if id >= 1 && id <= r.initial {
		r.lastSeq[id] = row.lastSeq
		r.deleted[id] = row.deleted
		r.amount[id] = row.amount
		r.status[id] = row.status
		r.note[id] = row.note
		r.region[id] = row.region
		return
	}
	cp := row
	r.newRows[id] = &cp
}

func (r *Reference) lastSeqOf(id int64) int64 {
	if id >= 1 && id <= r.initial {
		return r.lastSeq[id]
	}
	if row, ok := r.newRows[id]; ok {
		return row.lastSeq
	}
	return 0
}

func (r *Reference) applyFields(row *refRow, ev Event) {
	for k, v := range ev.Set {
		switch k {
		case "amount":
			row.amount = toInt64(v)
		case "status":
			row.status = statusCode(fmt.Sprint(v))
		case "note":
			row.note = parseNote(fmt.Sprint(v))
		case "region":
			row.region = parseRegion(fmt.Sprint(v))
		}
	}
	for _, k := range ev.Null {
		switch k {
		case "amount":
			row.amount = 0
		case "status":
			row.status = 0
		case "note":
			row.note = 0
		case "region":
			row.region = -1
		}
	}
}

func (r *Reference) upsert(ev Event, full bool) {
	id := ev.PK
	if id <= 0 {
		return
	}
	if ev.Seq <= r.lastSeqOf(id) {
		return
	}
	existing, ok := r.getRow(id)
	var row refRow
	if full || !ok {
		row = refRow{region: -1}
	} else {
		row = *existing
	}
	row.lastSeq = ev.Seq
	row.deleted = false
	r.applyFields(&row, ev)
	r.setRow(id, row)
}

func (r *Reference) delete(id int64, seq int64) {
	if id <= 0 || seq <= r.lastSeqOf(id) {
		return
	}
	existing, ok := r.getRow(id)
	var row refRow
	if ok {
		row = *existing
	} else {
		row = refRow{region: -1}
	}
	row.lastSeq = seq
	row.deleted = true
	r.setRow(id, row)
}

func (r *Reference) Apply(ev Event) {
	switch ev.Op {
	case OpInsert:
		r.upsert(ev, true)
	case OpUpdate:
		r.upsert(ev, false)
	case OpDelete:
		r.delete(ev.PK, ev.Seq)
	case OpMove:
		if ev.OldPK != nil && *ev.OldPK != ev.PK {
			r.delete(*ev.OldPK, ev.Seq)
		}
		r.upsert(ev, false)
	default:
		r.upsert(ev, false)
	}
}

func (r *Reference) ExpectedPresents() int64 {
	return r.initial + int64(len(r.newRows))
}

// Reconcile verifies every state row (including tombstones) against the
// independent reference and ensures no expected row is missing.
func (r *Reference) Reconcile(state *StateDB) error {
	seenInitial := int64(0)
	seenNew := int64(0)
	rowIndex := int64(0)
	seen := make([]uint64, (r.initial+63)/64)
	seenExtra := make(map[int64]struct{}, len(r.newRows))
	err := state.ScanState(context.Background(), func(id int64, deleted bool, lastSeq int64, values map[string]any) error {
		rowIndex++
		ref, ok := r.getRow(id)
		if !ok {
			return fmt.Errorf("state contains unexpected key %d", id)
		}
		if ref.deleted != deleted {
			return fmt.Errorf("key %d deleted mismatch: state=%v ref=%v", id, deleted, ref.deleted)
		}
		if ref.lastSeq != lastSeq {
			return fmt.Errorf("key %d last_seq mismatch: state=%d ref=%d", id, lastSeq, ref.lastSeq)
		}
		if !deleted {
			if ref.region < 0 {
				if values["region"] != nil {
					return fmt.Errorf("key %d region expected null got %v", id, values["region"])
				}
			} else {
				want := fmt.Sprintf("p%d", int(ref.region))
				if got := fmt.Sprint(values["region"]); got != want {
					return fmt.Errorf("key %d region mismatch: state=%v ref=%v", id, got, want)
				}
			}
			if gotAmount, ok := values["amount"].(int64); !ok || gotAmount != ref.amount {
				return fmt.Errorf("key %d amount mismatch: state=%v ref=%d", id, values["amount"], ref.amount)
			}
			if gotStatus := fmt.Sprint(values["status"]); ref.status == 0 || gotStatus != statusString(ref.status) {
				return fmt.Errorf("key %d status mismatch: state=%v ref=%s", id, values["status"], statusString(ref.status))
			}
			wantNote := noteString(ref.note)
			if wantNote == nil {
				if values["note"] != nil {
					return fmt.Errorf("key %d note expected null got %v", id, values["note"])
				}
			} else if fmt.Sprint(values["note"]) != wantNote {
				return fmt.Errorf("key %d note mismatch: state=%v ref=%v", id, values["note"], wantNote)
			}
		}
		if id >= 1 && id <= r.initial {
			slot, mask := (id-1)/64, uint64(1)<<uint((id-1)%64)
			if seen[slot]&mask != 0 {
				return fmt.Errorf("duplicate initial key %d", id)
			}
			seen[slot] |= mask
			seenInitial++
		} else {
			if _, exists := seenExtra[id]; exists {
				return fmt.Errorf("duplicate new key %d", id)
			}
			seenExtra[id] = struct{}{}
			seenNew++
		}
		return nil
	})
	if err != nil {
		return err
	}
	if seenInitial != r.initial {
		return fmt.Errorf("missing initial keys: state has %d of %d", seenInitial, r.initial)
	}
	if seenNew != int64(len(r.newRows)) {
		return fmt.Errorf("missing new keys: state has %d of %d", seenNew, len(r.newRows))
	}
	return nil
}
