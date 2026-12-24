package cdcpipeline

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// WAL is the durable per-stream change log. Each batch is stored as an
// immutable, checksummed frame file named by a monotonically increasing
// sequence number. A batch is only acknowledged to the source after its frame
// has been fsynced; confirmed batches are pruned in order.
type WAL struct {
	dir string
	mu  sync.Mutex
	seq int64
}

type WALRecord struct {
	Seq   int64
	Batch WALBatch
}

func OpenWAL(dir string) (*WAL, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	w := &WAL{dir: dir}
	recs, err := w.ReadAll()
	if err != nil {
		return nil, err
	}
	if len(recs) > 0 {
		w.seq = recs[len(recs)-1].Seq
	}
	return w, nil
}

func (w *WAL) Dir() string { return w.dir }

func encodeFrame(payload []byte) []byte {
	frame := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(frame[4:8], crc32.ChecksumIEEE(payload))
	copy(frame[8:], payload)
	return frame
}

func decodeFrame(raw []byte) ([]byte, error) {
	if len(raw) < 8 {
		return nil, io.ErrUnexpectedEOF
	}
	n := binary.BigEndian.Uint32(raw[0:4])
	crc := binary.BigEndian.Uint32(raw[4:8])
	if int(n) != len(raw)-8 {
		return nil, io.ErrUnexpectedEOF
	}
	payload := raw[8:]
	if crc32.ChecksumIEEE(payload) != crc {
		return nil, fmt.Errorf("WAL 帧校验失败")
	}
	return payload, nil
}

func (w *WAL) seqPath(seq int64) string {
	return filepath.Join(w.dir, fmt.Sprintf("%012d.wal", seq))
}

func (w *WAL) Append(b *WALBatch) (int64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := os.MkdirAll(w.dir, 0o755); err != nil {
		return 0, err
	}
	payload, err := json.Marshal(b)
	if err != nil {
		return 0, err
	}
	w.seq++
	path := w.seqPath(w.seq)
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		w.seq--
		return 0, err
	}
	if _, err := f.Write(encodeFrame(payload)); err != nil {
		f.Close()
		_ = os.Remove(tmp)
		w.seq--
		return 0, err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		_ = os.Remove(tmp)
		w.seq--
		return 0, err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		w.seq--
		return 0, err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		w.seq--
		return 0, err
	}
	syncDir(w.dir)
	return w.seq, nil
}

func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
}

var ErrWALCorrupt = errors.New("WAL 损坏")

// ReadAll reads frames in sequence order. A trailing partially written frame
// in the highest sequence file is discarded (crash during append); corruption
// in any earlier frame is reported as an error.
func (w *WAL) ReadAll() ([]WALRecord, error) {
	entries, err := os.ReadDir(w.dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	type item struct {
		seq  int64
		name string
	}
	items := make([]item, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".wal") {
			continue
		}
		base := strings.TrimSuffix(e.Name(), ".wal")
		seq, err := strconv.ParseInt(base, 10, 64)
		if err != nil {
			continue
		}
		items = append(items, item{seq: seq, name: e.Name()})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].seq < items[j].seq })
	out := make([]WALRecord, 0, len(items))
	for i, it := range items {
		path := filepath.Join(w.dir, it.name)
		raw, rerr := os.ReadFile(path)
		if rerr != nil {
			return nil, fmt.Errorf("%w: %s: %v", ErrWALCorrupt, it.name, rerr)
		}
		payload, derr := decodeFrame(raw)
		if derr != nil {
			if i == len(items)-1 {
				// Incomplete trailing frame from a crash before fsync/rename:
				// discard it so the source can replay from the last durable pos.
				_ = os.Remove(path)
				break
			}
			return nil, fmt.Errorf("%w: %s: %v", ErrWALCorrupt, it.name, derr)
		}
		var b WALBatch
		if err := json.Unmarshal(payload, &b); err != nil {
			return nil, fmt.Errorf("%w: %s: %v", ErrWALCorrupt, it.name, err)
		}
		out = append(out, WALRecord{Seq: it.seq, Batch: b})
	}
	return out, nil
}

// PruneUpTo deletes durable frames with sequence <= seq after they have been
// confirmed by the control plane.
func (w *WAL) PruneUpTo(seq int64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	entries, err := os.ReadDir(w.dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".wal") {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimSuffix(e.Name(), ".wal"), 10, 64)
		if err != nil || n > seq {
			continue
		}
		if err := os.Remove(filepath.Join(w.dir, e.Name())); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}
