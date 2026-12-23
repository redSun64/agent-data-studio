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
	mu       sync.Mutex
	dir      string
	file     *os.File
	segment  int
	size     int64
}

func OpenWAL(dir string) (*WAL, error) {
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
	w := &WAL{dir: dir, file: f, segment: seg}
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
	if w.size > 0 && w.size+int64(len(payload))+frameHeaderBytes > walSegmentMaxBytes {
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
	Batches         int   `json:"batches"`
	Events          int   `json:"events"`
	Segments        int   `json:"segments"`
	TruncatedBytes  int64 `json:"truncatedBytes"`
	MaxEndSeq       int64 `json:"maxEndSeq"`
	CorruptSegments []string `json:"corruptSegments,omitempty"`
}

// ReadWAL replays every complete frame, validating CRC32. An incomplete or
// corrupt tail of the last segment is truncated (keeping the prefix) and
// reported; corruption before the last segment refuses to skip a gap.
func ReadWAL(dir string) ([]Batch, WALReadReport, error) {
	rep := WALReadReport{}
	segments, err := listSegments(dir)
	if err != nil {
		return nil, rep, err
	}
	rep.Segments = len(segments)
	var batches []Batch
	for si, seg := range segments {
		f, err := os.OpenFile(seg.path, os.O_RDWR, 0o644)
		if err != nil {
			return nil, rep, err
		}
		st, _ := f.Stat()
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
				truncated = true
				break
			}
			length := int64(binary.LittleEndian.Uint32(header[0:4]))
			wantCRC := binary.LittleEndian.Uint32(header[4:8])
			if length <= 0 || length > 256<<20 || offset+frameHeaderBytes+length > fileSize {
				truncated = true
				break
			}
			payload := make([]byte, length)
			if _, err := f.ReadAt(payload, offset+frameHeaderBytes); err != nil {
				truncated = true
				break
			}
			if crc32.ChecksumIEEE(payload) != wantCRC {
				truncated = true
				break
			}
			var b Batch
			if err := json.Unmarshal(payload, &b); err != nil {
				truncated = true
				break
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
