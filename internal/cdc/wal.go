package cdc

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

const (
	walSegmentMaxBytes = 32 << 20
	frameHeaderBytes   = 8
)

type WAL struct {
	mu              sync.Mutex
	dir             string
	file            *os.File
	segment         int
	size            int64
	maxSegmentBytes int64
}

func OpenWAL(dir string, maxSegmentBytes int64) (*WAL, error) {
	if maxSegmentBytes <= 0 {
		maxSegmentBytes = walSegmentMaxBytes
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	segments, err := listSegments(dir)
	if err != nil {
		return nil, err
	}
	seg := 1
	if len(segments) > 0 {
		seg = segments[len(segments)-1].index
	}
	path := filepath.Join(dir, segmentName(seg))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	st, nilStat := f.Stat()
	w := &WAL{dir: dir, file: f, segment: seg, maxSegmentBytes: maxSegmentBytes}
	if nilStat == nil {
		w.size = st.Size()
	}
	return w, nil
}

func segmentName(i int) string { return fmt.Sprintf("%06d.wal", i) }

type segmentInfo struct {
	index int
	path  string
}

func listSegments(dir string) ([]segmentInfo, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var out []segmentInfo
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".wal") {
			continue
		}
		n, err := strconv.Atoi(strings.TrimSuffix(e.Name(), ".wal"))
		if err != nil {
			continue
		}
		out = append(out, segmentInfo{index: n, path: filepath.Join(dir, e.Name())})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].index < out[j].index })
	return out, nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file != nil {
		err := w.file.Close()
		w.file = nil
		return err
	}
	return nil
}

// Append writes one batch frame, makes it durable with fsync and rotates the
// segment when it exceeds the configured cap.
func (w *WAL) Append(b *Batch) (int64, error) {
	payload, err := json.Marshal(b)
	if err != nil {
		return 0, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return 0, errors.New("wal closed")
	}
	if w.size > 0 && w.size+int64(len(payload))+frameHeaderBytes > w.maxSegmentBytes {
		if err := w.rotateLocked(); err != nil {
			return 0, err
		}
	}
	var header [frameHeaderBytes]byte
	binary.LittleEndian.PutUint32(header[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(header[4:8], crc32.ChecksumIEEE(payload))
	off := w.size
	if _, err := w.file.Write(header[:]); err != nil {
		return 0, err
	}
	if _, err := w.file.Write(payload); err != nil {
		return 0, err
	}
	if err := w.file.Sync(); err != nil {
		return 0, err
	}
	w.size += int64(frameHeaderBytes + len(payload))
	return off, nil
}

// SealWAL lets a paused producer release a full active segment once published.
func (e *Engine) SealWAL() error {
	w := e.wal
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.size == 0 {
		return nil
	}
	return w.rotateLocked()
}

func (w *WAL) CurrentSegment() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.segment
}

func (w *WAL) rotateLocked() error {
	if w.file != nil {
		if err := w.file.Sync(); err != nil {
			return err
		}
		if err := w.file.Close(); err != nil {
			return err
		}
	}
	w.segment++
	w.size = 0
	f, err := os.OpenFile(filepath.Join(w.dir, segmentName(w.segment)), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	w.file = f
	return nil
}

type WALReadReport struct {
	Batches         int      `json:"batches"`
	Events          int      `json:"events"`
	Segments        int      `json:"segments"`
	TruncatedBytes  int64    `json:"truncatedBytes"`
	MaxEndSeq       int64    `json:"maxEndSeq"`
	CorruptSegments []string `json:"corruptSegments,omitempty"`
}

// ReadWAL repairs only incomplete final writes. A complete corrupt frame or missing segment must halt replay.
func ReadWAL(dir string) ([]Batch, WALReadReport, error) {
	rep := WALReadReport{}
	segments, err := listSegments(dir)
	if err != nil {
		return nil, rep, err
	}
	rep.Segments = len(segments)
	var batches []Batch
	for si, seg := range segments {
		if si > 0 && segments[si-1].index+1 != seg.index {
			return nil, rep, fmt.Errorf("missing WAL segment before %s", filepath.Base(seg.path))
		}
		f, err := os.OpenFile(seg.path, os.O_RDWR, 0o644)
		if err != nil {
			return nil, rep, err
		}
		st, err := f.Stat()
		if err != nil {
			f.Close()
			return nil, rep, err
		}
		fileSize := st.Size()
		var offset int64
		lastGood := int64(0)
		truncated := false
		for {
			if offset == fileSize {
				break
			}
			var header [frameHeaderBytes]byte
			if _, err := f.ReadAt(header[:], offset); err != nil {
				if err != io.EOF {
					f.Close()
					return nil, rep, err
				}
				truncated = true
				break
			}
			length := int64(binary.LittleEndian.Uint32(header[0:4]))
			wantCRC := binary.LittleEndian.Uint32(header[4:8])
			if length <= 0 || length > 256<<20 {
				f.Close()
				return nil, rep, fmt.Errorf("invalid WAL length at %s:%d", seg.path, offset)
			}
			if offset+frameHeaderBytes+length > fileSize {
				truncated = true
				break
			}
			payload := make([]byte, length)
			if _, err := f.ReadAt(payload, offset+frameHeaderBytes); err != nil {
				f.Close()
				return nil, rep, fmt.Errorf("corrupt WAL frame at %s:%d", seg.path, offset)
			}
			if crc32.ChecksumIEEE(payload) != wantCRC {
				f.Close()
				return nil, rep, fmt.Errorf("corrupt WAL frame at %s:%d", seg.path, offset)
			}
			var b Batch
			if err := json.Unmarshal(payload, &b); err != nil {
				f.Close()
				return nil, rep, fmt.Errorf("corrupt WAL frame at %s:%d", seg.path, offset)
			}
			batches = append(batches, b)
			rep.Batches++
			rep.Events += len(b.Events)
			if b.EndSeq > rep.MaxEndSeq {
				rep.MaxEndSeq = b.EndSeq
			}
			offset += frameHeaderBytes + length
			lastGood = offset
		}
		if truncated {
			rep.TruncatedBytes += fileSize - lastGood
			rep.CorruptSegments = append(rep.CorruptSegments, filepath.Base(seg.path))
			if si == len(segments)-1 {
				if err := f.Truncate(lastGood); err != nil {
					f.Close()
					return nil, rep, err
				}
				_ = f.Sync()
			} else {
				f.Close()
				return nil, rep, fmt.Errorf("WAL segment %s corrupted before last segment; refusing to skip gap", filepath.Base(seg.path))
			}
		}
		f.Close()
	}
	return batches, rep, nil
}

// WALTailer incrementally follows appended frames across segment rotations
// without re-reading the whole log. It treats an incomplete tail frame as
// "not yet available" while the writer is mid-append.
type WALTailer struct {
	dir     string
	seg     int
	offset  int64
	file    *os.File
	fileSeg int
}

func NewWALTailer(dir string) *WALTailer { return &WALTailer{dir: dir} }

func (t *WALTailer) Close() {
	if t.file != nil {
		_ = t.file.Close()
		t.file = nil
	}
}

func (t *WALTailer) advance() bool {
	segs, err := listSegments(t.dir)
	if err != nil {
		return false
	}
	for _, s := range segs {
		if s.index > t.fileSeg {
			if t.file != nil {
				_ = t.file.Close()
				t.file = nil
			}
			t.seg = s.index
			t.offset = 0
			return true
		}
	}
	return false
}

// Next returns the next complete frame, or (nil,false,nil) when caught up.
func (t *WALTailer) Next() (*Batch, bool, error) {
	for {
		if t.file == nil {
			segs, err := listSegments(t.dir)
			if err != nil {
				return nil, false, err
			}
			var pick *segmentInfo
			for i := range segs {
				if segs[i].index >= t.seg {
					pick = &segs[i]
					break
				}
			}
			if pick == nil {
				return nil, false, nil
			}
			if pick.index > t.seg {
				t.seg = pick.index
				t.offset = 0
			}
			f, err := os.Open(pick.path)
			if err != nil {
				if os.IsNotExist(err) {
					return nil, false, nil
				}
				return nil, false, err
			}
			t.file = f
			t.fileSeg = pick.index
		}
		st, err := t.file.Stat()
		if err != nil {
			return nil, false, err
		}
		size := st.Size()
		if t.offset == size {
			if t.advance() {
				continue
			}
			return nil, false, nil
		}
		if t.offset+frameHeaderBytes > size {
			if t.advance() {
				continue
			}
			return nil, false, nil
		}
		var header [frameHeaderBytes]byte
		if _, err := t.file.ReadAt(header[:], t.offset); err != nil {
			return nil, false, nil
		}
		length := int64(binary.LittleEndian.Uint32(header[0:4]))
		wantCRC := binary.LittleEndian.Uint32(header[4:8])
		if length <= 0 || length > 256<<20 {
			return nil, false, fmt.Errorf("invalid WAL frame length %d at seg %d offset %d", length, t.fileSeg, t.offset)
		}
		if t.offset+frameHeaderBytes+length > size {
			return nil, false, nil
		}
		payload := make([]byte, length)
		if _, err := t.file.ReadAt(payload, t.offset+frameHeaderBytes); err != nil {
			return nil, false, nil
		}
		if crc32.ChecksumIEEE(payload) != wantCRC {
			return nil, false, fmt.Errorf("WAL CRC mismatch at seg %d offset %d", t.fileSeg, t.offset)
		}
		var b Batch
		if err := json.Unmarshal(payload, &b); err != nil {
			return nil, false, fmt.Errorf("WAL decode: %w", err)
		}
		t.offset += frameHeaderBytes + length
		return &b, true, nil
	}
}

// WALBytes returns total bytes of all WAL segments.
func WALBytes(dir string) int64 {
	segs, err := listSegments(dir)
	if err != nil {
		return 0
	}
	var total int64
	for _, s := range segs {
		if st, err := os.Stat(s.path); err == nil {
			total += st.Size()
		}
	}
	return total
}

// PruneWAL removes closed segments whose every batch end sequence is at or
// below publishedSeq. The active segment is never removed.
func PruneWAL(dir string, activeSegment int, publishedSeq int64) (int64, error) {
	segs, err := listSegments(dir)
	if err != nil {
		return 0, err
	}
	var removed int64
	for _, seg := range segs {
		if seg.index >= activeSegment {
			continue
		}
		f, err := os.Open(seg.path)
		if err != nil {
			continue
		}
		maxSeq := int64(0)
		valid := true
		offset := int64(0)
		st, err := f.Stat()
		if err != nil {
			f.Close()
			return removed, err
		}
		for {
			if offset+frameHeaderBytes > st.Size() {
				break
			}
			var hdr [frameHeaderBytes]byte
			if _, err := f.ReadAt(hdr[:], offset); err != nil {
				valid = false
				break
			}
			ln := int64(binary.LittleEndian.Uint32(hdr[0:4]))
			if ln <= 0 || offset+frameHeaderBytes+ln > st.Size() {
				valid = false
				break
			}
			payload := make([]byte, ln)
			if _, err := f.ReadAt(payload, offset+frameHeaderBytes); err != nil {
				valid = false
				break
			}
			var b Batch
			if err := json.Unmarshal(payload, &b); err != nil {
				valid = false
				break
			}
			if b.EndSeq > maxSeq {
				maxSeq = b.EndSeq
			}
			offset += frameHeaderBytes + ln
		}
		_ = f.Close()
		if !valid || maxSeq == 0 || maxSeq > publishedSeq {
			continue
		}
		if info, err := os.Stat(seg.path); err == nil {
			removed += info.Size()
		}
		_ = os.Remove(seg.path)
	}
	return removed, nil
}

// ValidateFrame is used by tests to inspect file structure indirectly.
func frameSize(f *os.File) (int64, error) {
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if st.Size() == 0 {
		return 0, io.EOF
	}
	return st.Size(), nil
}
