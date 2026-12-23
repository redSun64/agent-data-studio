package cdc

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

type Engine struct {
	cfg        Config
	wal        *WAL
	meta       *Meta
	state      *StateDB
	mu         sync.Mutex
	leases     map[int]int
	initialWAL WALReadReport
}

type RecoveryReport struct {
	WAL             WALReadReport `json:"wal"`
	ReplayedBatches int           `json:"replayedBatches"`
	AlreadyApplied  int           `json:"alreadyApplied"`
	Published       bool          `json:"published"`
	Version         int           `json:"version"`
	Position        Position      `json:"position"`
}

func enginePaths(dir string) (wal, meta, state, published string) {
	return filepath.Join(dir, "wal"), filepath.Join(dir, "meta.db"), filepath.Join(dir, "state.duckdb"), filepath.Join(dir, "published")
}

func NewEngine(ctx context.Context, cfg Config) (*Engine, error) {
	if cfg.Dir == "" {
		return nil, errors.New("cdc config requires Dir")
	}
	if cfg.Stream == "" {
		cfg.Stream = "default"
	}
	if cfg.DefinitionVersion == "" {
		cfg.DefinitionVersion = "v1"
	}
	if cfg.PublishInterval <= 0 {
		cfg.PublishInterval = 10 * time.Second
	}
	if cfg.CompactDeltaFiles <= 0 {
		cfg.CompactDeltaFiles = 8 // publishes/delta files per partition before compaction
	}
	if cfg.CompactDeltaBytesRatio <= 0 {
		cfg.CompactDeltaBytesRatio = 0.1
	}
	if cfg.WALSegmentMaxBytes <= 0 {
		cfg.WALSegmentMaxBytes = 32 << 20
	}
	if cfg.Threads <= 0 {
		cfg.Threads = 2
	}
	if cfg.CompactPartitionsPerPublish <= 0 {
		cfg.CompactPartitionsPerPublish = 1
	}
	if err := ValidateSpec(cfg.Spec); err != nil {
		return nil, err
	}
	walDir, metaPath, statePath, pubDir := enginePaths(cfg.Dir)
	for _, d := range []string{cfg.Dir, walDir, pubDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return nil, err
		}
	}
	// Validate/truncate incomplete WAL tail before opening the append handle.
	_, initialWAL, err := ReadWAL(walDir)
	if err != nil {
		return nil, err
	}
	w, err := OpenWAL(walDir, cfg.WALSegmentMaxBytes)
	if err != nil {
		return nil, err
	}
	m, err := OpenMeta(metaPath)
	if err != nil {
		w.Close()
		return nil, err
	}
	s, err := OpenStateDB(ctx, statePath, cfg.Spec, cfg.Threads)
	if err != nil {
		w.Close()
		m.Close()
		return nil, err
	}
	return &Engine{cfg: cfg, wal: w, meta: m, state: s, leases: map[int]int{}, initialWAL: initialWAL}, nil
}

func (e *Engine) Close() error {
	var first error
	if e.wal != nil {
		if err := e.wal.Close(); err != nil && first == nil {
			first = err
		}
	}
	if e.meta != nil {
		if err := e.meta.Close(); err != nil && first == nil {
			first = err
		}
	}
	if e.state != nil {
		if err := e.state.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (e *Engine) State() *StateDB { return e.state }
func (e *Engine) Meta() *Meta     { return e.meta }
func (e *Engine) Config() Config  { return e.cfg }

// SetCrashHook installs a test/benchmark hook invoked at durability boundaries.
func (e *Engine) SetCrashHook(fn func(string)) { e.cfg.CrashHook = fn }

func (e *Engine) crash(point string) {
	if e.cfg.CrashHook != nil {
		e.cfg.CrashHook(point)
	}
}

// Initialize loads a consistent initial snapshot and publishes version 1.
func (e *Engine) Initialize(ctx context.Context, n int64, rowFn func(i int64) Row) error {
	cur, err := e.meta.CurrentVersion(ctx)
	if err != nil {
		return err
	}
	if cur > 0 {
		return errors.New("cdc engine already initialized")
	}
	if err := e.state.Reset(ctx); err != nil {
		return err
	}
	if err := e.meta.EnsurePosition(ctx, e.cfg.Stream); err != nil {
		return err
	}
	if n > 0 {
		if err := e.state.BulkLoad(ctx, n, rowFn); err != nil {
			return err
		}
	}
	// Remove stale published directory if any (fresh initialization).
	pubDir := filepath.Join(e.cfg.Dir, "published")
	_ = os.RemoveAll(pubDir)
	if err := os.MkdirAll(pubDir, 0o755); err != nil {
		return err
	}
	_, _, _, err = e.publishWithAppliedInternal(ctx, 0, true)
	return err
}

func partitionFileName(region string) string {
	h := sha1.Sum([]byte(region))
	return "part-" + hex.EncodeToString(h[:6]) + ".parquet"
}

// NormalizeBatch applies defaults and derives key/sequence bounds.
func (e *Engine) NormalizeBatch(b *Batch) {
	if b.Stream == "" {
		b.Stream = e.cfg.Stream
	}
	if b.BatchKey == "" {
		b.BatchKey = MakeBatchKey(b.Stream, b.StartSeq, b.EndSeq, e.cfg.DefinitionVersion)
	}
	if b.StartSeq == 0 || b.EndSeq == 0 {
		minSeq, maxSeq := b.Events[0].Seq, b.Events[0].Seq
		for _, ev := range b.Events[1:] {
			if ev.Seq < minSeq {
				minSeq = ev.Seq
			}
			if ev.Seq > maxSeq {
				maxSeq = ev.Seq
			}
		}
		b.StartSeq, b.EndSeq = minSeq, maxSeq
	}
	if b.CreatedAt.IsZero() {
		b.CreatedAt = time.Now().UTC()
	}
}

// PersistBatch appends the batch to the durable WAL and advances the persisted
// position. It does not block on DuckDB merge or publication.
func (e *Engine) PersistBatch(ctx context.Context, b *Batch) error {
	if b == nil || len(b.Events) == 0 {
		return nil
	}
	e.NormalizeBatch(b)
	if _, err := e.wal.Append(b); err != nil {
		return fmt.Errorf("wal append: %w", err)
	}
	e.crash("after_log_persisted")
	if err := e.meta.AdvancePersisted(ctx, b.Stream, b.EndSeq); err != nil {
		return err
	}
	return nil
}

// ApplyPersistedBatch applies an already persisted batch to DuckDB and
// advances the applied position. Duplicate batch keys are idempotent.
func (e *Engine) ApplyPersistedBatch(ctx context.Context, b *Batch) (affected []string, applied bool, err error) {
	if b == nil || len(b.Events) == 0 {
		return nil, false, nil
	}
	e.NormalizeBatch(b)
	affected, already, err := e.state.ApplyBatch(ctx, b)
	if err != nil {
		return nil, false, err
	}
	if err := e.meta.AdvanceApplied(ctx, b.Stream, b.EndSeq); err != nil {
		return nil, false, err
	}
	if already {
		return nil, false, nil
	}
	e.crash("after_merge_committed")
	return affected, true, nil
}

// ProcessBatch persists and applies a batch in one call (unit tests, crash
// scenarios and simple callers). The benchmark uses the decoupled methods.
func (e *Engine) ProcessBatch(ctx context.Context, b *Batch) (applied bool, affected []string, err error) {
	if b == nil || len(b.Events) == 0 {
		return false, nil, nil
	}
	if err := e.PersistBatch(ctx, b); err != nil {
		return false, nil, err
	}
	affected, applied, err = e.ApplyPersistedBatch(ctx, b)
	return applied, affected, err
}

// WALBytes returns the current total WAL disk footprint.
func (e *Engine) WALBytes() int64 {
	walDir, _, _, _ := enginePaths(e.cfg.Dir)
	return WALBytes(walDir)
}

// PruneWAL removes closed WAL segments whose batches are fully published.
func (e *Engine) PruneWAL(publishedSeq int64) (int64, error) {
	walDir, _, _, _ := enginePaths(e.cfg.Dir)
	return PruneWAL(walDir, e.wal.CurrentSegment(), publishedSeq)
}

// NewTailer returns an incremental WAL reader for the apply worker.
func (e *Engine) NewTailer() *WALTailer {
	walDir, _, _, _ := enginePaths(e.cfg.Dir)
	return NewWALTailer(walDir)
}

// Publish is a convenience wrapper that publishes new batches when ready.
func (e *Engine) Publish(ctx context.Context) (Manifest, bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	applied, err := e.state.AppliedSeq(ctx, e.cfg.Stream)
	if err != nil {
		return Manifest{}, false, err
	}
	cur, err := e.meta.CurrentVersion(ctx)
	if err != nil {
		return Manifest{}, false, err
	}
	if cur > 0 {
		rec, err := e.meta.GetVersion(ctx, cur)
		if err == nil && rec.AppliedSeq >= applied {
			m, err := e.readManifest(rec.ManifestPath)
			if err == nil {
				return m, false, nil
			}
		}
	}
	return e.publishWithApplied(ctx, applied)
}

func (e *Engine) publishWithApplied(ctx context.Context, applied int64) (Manifest, bool, error) {
	m, changed, _, err := e.publishWithAppliedInternal(ctx, applied, false)
	return m, changed, err
}

type compactCandidate struct {
	region     string
	deltas     int
	deltaBytes int64
}

// shouldCompactGlobal decides whether to rewrite all partition bases. A
// partition-level partial compaction is unsafe with cross-partition moves
// because stale rows in non-compacted bases are only masked by retained deltas.
func (e *Engine) shouldCompactGlobal(prev *Manifest) bool {
	if prev == nil || e.cfg.FullPublish {
		return true
	}
	for _, p := range prev.Partitions {
		if len(p.Deltas) == 0 {
			continue
		}
		if len(p.Deltas) >= e.cfg.CompactDeltaFiles {
			return true
		}
		var deltaBytes, baseBytes int64
		for _, rel := range p.DeltaPaths() {
			if st, err := os.Stat(filepath.Join(e.cfg.Dir, rel)); err == nil {
				deltaBytes += st.Size()
			}
		}
		for _, rel := range p.BasePaths() {
			if st, err := os.Stat(filepath.Join(e.cfg.Dir, rel)); err == nil {
				baseBytes += st.Size()
			}
		}
		if baseBytes > 0 && float64(deltaBytes) >= float64(baseBytes)*e.cfg.CompactDeltaBytesRatio {
			return true
		}
	}
	return false
}

func (e *Engine) linkPrevPartition(pp PartitionFile, versionRelDir, verDir string) (PartitionFile, error) {
	base := strings.TrimSuffix(partitionFileName(pp.Region), ".parquet")
	hiveDir := "region=p0"
	if pp.Region != "" {
		hiveDir = "region=" + pp.Region
	} else {
		hiveDir = "region=__HIVE_DEFAULT_PARTITION__"
	}
	linkList := func(oldRels []string, prefix string) ([]string, error) {
		out := make([]string, 0, len(oldRels))
		for i, oldRel := range oldRels {
			oldAbs := filepath.Join(e.cfg.Dir, oldRel)
			// Preserve DuckDB hive partitioning in the linked file path so
			// read_parquet can infer the region column without storing it twice.
			if d := filepath.Base(filepath.Dir(oldRel)); strings.HasPrefix(d, "region=") {
				hiveDir = d
			}
			newRel := filepath.ToSlash(filepath.Join(versionRelDir, prefix, hiveDir, fmt.Sprintf("%s-%d.parquet", base, i)))
			newAbs := filepath.Join(e.cfg.Dir, filepath.FromSlash(newRel))
			if err := os.MkdirAll(filepath.Dir(newAbs), 0o755); err != nil {
				return nil, err
			}
			if err := linkOrCopy(oldAbs, newAbs); err != nil {
				return nil, err
			}
			out = append(out, newRel)
		}
		return out, nil
	}
	baseFiles, err := linkList(pp.BasePaths(), "base")
	if err != nil {
		return PartitionFile{}, err
	}
	deltaFiles, err := linkList(pp.DeltaPaths(), "prevdelta")
	if err != nil {
		return PartitionFile{}, err
	}
	return PartitionFile{Region: pp.Region, Files: baseFiles, Deltas: deltaFiles, Rows: pp.Rows, SizeBytes: pp.SizeBytes, Rewritten: false}, nil
}

func (e *Engine) publishWithAppliedInternal(ctx context.Context, applied int64, forceAll bool) (Manifest, bool, []string, error) {
	curVersion, err := e.meta.CurrentVersion(ctx)
	if err != nil {
		return Manifest{}, false, nil, err
	}
	var prev *Manifest
	var prevRec VersionRecord
	if curVersion > 0 {
		prevRec, err = e.meta.GetVersion(ctx, curVersion)
		if err != nil {
			return Manifest{}, false, nil, err
		}
		pm, err := e.readManifest(prevRec.ManifestPath)
		if err != nil {
			return Manifest{}, false, nil, fmt.Errorf("read current manifest: %w", err)
		}
		prev = &pm
		if !forceAll && pm.AppliedSeq >= applied {
			return pm, false, nil, nil
		}
	}

	newVersion := curVersion + 1
	verRel := fmt.Sprintf("published/v%06d", newVersion)
	verDir := filepath.Join(e.cfg.Dir, filepath.FromSlash(verRel))
	// An orphan version directory can remain after a crash before the SQLite
	// pointer switch; rebuild it from scratch.
	_ = os.RemoveAll(verDir)
	if err := os.MkdirAll(verDir, 0o755); err != nil {
		return Manifest{}, false, nil, err
	}
	compactAll := forceAll || prev == nil || e.shouldCompactGlobal(prev)
	var parts []PartitionFile
	var affected []string
	if compactAll {
		var partsRegions []string
		partsRegions, err = e.state.DistinctPartitions(ctx, false)
		if err != nil {
			return Manifest{}, false, nil, err
		}
		affected = partsRegions
		if len(affected) == 0 {
			affected = []string{""}
		}
		exported, err := e.state.ExportPartitioned(ctx, filepath.Join(verDir, "export"), affected, true)
		if err != nil {
			return Manifest{}, false, nil, err
		}
		sort.Strings(affected)
		parts = make([]PartitionFile, 0, len(affected))
		for _, region := range affected {
			ep := exported[region]
			files := make([]string, 0, len(ep.Files))
			for _, rel := range ep.Files {
				files = append(files, filepath.ToSlash(filepath.Join(verRel, "export", rel)))
			}
			parts = append(parts, PartitionFile{Region: region, Files: files, Rows: ep.Rows, SizeBytes: ep.SizeBytes, Rewritten: true})
		}
	} else {
		// Link previous base/delta files into the new version directory, then
		// append only rows changed after prev.AppliedSeq as compact delta files.
		parts = make([]PartitionFile, 0, len(prev.Partitions))
		partIdx := map[string]int{}
		for _, pp := range prev.Partitions {
			linked, err := e.linkPrevPartition(pp, verRel, verDir)
			if err != nil {
				return Manifest{}, false, nil, fmt.Errorf("link partition %q: %w", pp.Region, err)
			}
			partIdx[linked.Region] = len(parts)
			parts = append(parts, linked)
		}
		deltaDir := filepath.Join(verDir, "delta-export")
		exported, err := e.state.ExportDeltaPartitioned(ctx, deltaDir, prev.AppliedSeq)
		if err != nil {
			return Manifest{}, false, nil, err
		}
		for region, ep := range exported {
			idx, ok := partIdx[region]
			if !ok {
				idx = len(parts)
				partIdx[region] = idx
				parts = append(parts, PartitionFile{Region: region})
			}
			p := &parts[idx]
			for _, rel := range ep.Files {
				p.Deltas = append(p.Deltas, filepath.ToSlash(filepath.Join(verRel, "delta-export", rel)))
			}
			p.SizeBytes += ep.SizeBytes
			p.Rewritten = true
			if len(p.Files) == 0 {
				p.Rows = ep.Rows
			}
			affected = append(affected, region)
		}
		sort.Strings(affected)
		sort.Slice(parts, func(i, j int) bool { return parts[i].Region < parts[j].Region })
	}
	manifest := Manifest{
		Version: newVersion, AppliedSeq: applied, PublishedSeq: applied,
		Key: e.cfg.Spec.Key, Partition: e.cfg.Spec.Partition,
		CreatedAt: time.Now().UTC().Format(time.RFC3339Nano), Partitions: parts,
	}
	if err := verifyManifest(e.cfg.Dir, &manifest); err != nil {
		return Manifest{}, false, nil, err
	}
	manifestPath := filepath.Join("published", fmt.Sprintf("v%06d", newVersion), "manifest.json")
	manifestAbs := filepath.Join(e.cfg.Dir, manifestPath)
	if err := writeJSONAtomic(manifestAbs, &manifest); err != nil {
		return Manifest{}, false, nil, err
	}
	// Re-verify after atomic rename (ensures manifest is parseable and files
	// match their recorded sizes before switching the pointer).
	if _, err := e.readManifest(manifestPath); err != nil {
		return Manifest{}, false, nil, fmt.Errorf("verify manifest: %w", err)
	}
	rec := VersionRecord{Version: newVersion, ManifestPath: manifestPath, AppliedSeq: applied, PublishedSeq: applied, CreatedAt: manifest.CreatedAt}
	if err := e.meta.SwitchVersion(ctx, e.cfg.Stream, rec); err != nil {
		return Manifest{}, false, nil, err
	}
	e.crash("after_version_switched")
	_ = e.state.SetPublishedSeq(ctx, e.cfg.Stream, applied)
	e.gcVersionsLocked(ctx, newVersion)
	return manifest, true, affected, nil
}

func linkOrCopy(src, dst string) error {
	if err := os.Link(src, dst); err == nil {
		return nil
	}
	data, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	tmp := dst + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, dst)
}

func writeJSONAtomic(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func (e *Engine) readManifest(relPath string) (Manifest, error) {
	var m Manifest
	abs := filepath.Join(e.cfg.Dir, relPath)
	b, err := os.ReadFile(abs)
	if err != nil {
		return m, err
	}
	if err := json.Unmarshal(b, &m); err != nil {
		return m, err
	}
	if err := verifyManifest(e.cfg.Dir, &m); err != nil {
		return m, err
	}
	return m, nil
}

func verifyManifest(dir string, m *Manifest) error {
	if m.Version <= 0 {
		return fmt.Errorf("invalid manifest version")
	}
	for _, p := range m.Partitions {
		rels := p.RelPaths()
		var sum int64
		for _, rel := range rels {
			st, err := os.Stat(filepath.Join(dir, rel))
			if err != nil {
				return fmt.Errorf("manifest file missing %s: %w", rel, err)
			}
			sum += st.Size()
		}
		if sum != p.SizeBytes {
			return fmt.Errorf("manifest size mismatch for partition %s: got %d want %d", p.Region, sum, p.SizeBytes)
		}
	}
	return nil
}

func (e *Engine) gcVersionsLocked(ctx context.Context, current int) {
	if e.cfg.KeepVersions <= 0 {
		return
	}
	versions, err := e.meta.ListVersions(ctx)
	if err != nil {
		return
	}
	keepFrom := len(versions) - e.cfg.KeepVersions
	if keepFrom <= 0 {
		return
	}
	for _, v := range versions[:keepFrom] {
		if v.Version == current {
			continue
		}
		if e.leases[v.Version] > 0 {
			continue
		}
		dir := filepath.Join(e.cfg.Dir, "published", fmt.Sprintf("v%06d", v.Version))
		if err := os.RemoveAll(dir); err != nil {
			continue
		}
		_ = e.meta.DeleteVersion(ctx, v.Version)
	}
}

// AcquireCurrent returns the current published manifest and increments a
// reader lease so GC cannot delete files in use.
func (e *Engine) AcquireCurrent(ctx context.Context) (*Manifest, func(), error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	ver, err := e.meta.CurrentVersion(ctx)
	if err != nil {
		return nil, nil, err
	}
	if ver == 0 {
		return nil, nil, errors.New("no published cdc version")
	}
	return e.acquireVersionLocked(ctx, ver)
}

func (e *Engine) AcquireVersion(ctx context.Context, version int) (*Manifest, func(), error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.acquireVersionLocked(ctx, version)
}

func (e *Engine) acquireVersionLocked(ctx context.Context, version int) (*Manifest, func(), error) {
	rec, err := e.meta.GetVersion(ctx, version)
	if err != nil {
		return nil, nil, err
	}
	m, err := e.readManifest(rec.ManifestPath)
	if err != nil {
		return nil, nil, err
	}
	e.leases[version]++
	released := false
	release := func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		if released {
			return
		}
		released = true
		e.leases[version]--
		if e.leases[version] <= 0 {
			delete(e.leases, version)
		}
	}
	return &m, release, nil
}

func (e *Engine) CurrentVersion(ctx context.Context) (int, error) {
	return e.meta.CurrentVersion(ctx)
}

func (e *Engine) Position(ctx context.Context) (Position, error) {
	p, err := e.meta.GetPosition(ctx, e.cfg.Stream)
	if err != nil {
		return p, err
	}
	applied, err := e.state.AppliedSeq(ctx, e.cfg.Stream)
	if err == nil && applied > p.AppliedSeq {
		p.AppliedSeq = applied
	}
	if cur, err := e.meta.CurrentVersion(ctx); err == nil {
		p.CurrentVersion = cur
		if cur > 0 {
			if rec, err := e.meta.GetVersion(ctx, cur); err == nil {
				if rec.AppliedSeq > p.PublishedSeq {
					p.PublishedSeq = rec.AppliedSeq
				}
			}
		}
	}
	return p, nil
}

// Recover validates the WAL tail, replays every complete unapplied batch,
// advances positions monotonically and publishes any committed-but-unpublished
// state.
func (e *Engine) Recover(ctx context.Context) (RecoveryReport, error) {
	walDir, _, _, _ := enginePaths(e.cfg.Dir)
	batches, rep, err := ReadWAL(walDir)
	if err != nil {
		return RecoveryReport{}, err
	}
	if e.initialWAL.TruncatedBytes > rep.TruncatedBytes {
		rep.TruncatedBytes = e.initialWAL.TruncatedBytes
		if len(rep.CorruptSegments) == 0 {
			rep.CorruptSegments = e.initialWAL.CorruptSegments
		}
	}
	rr := RecoveryReport{WAL: rep}
	posBefore, err := e.meta.GetPosition(ctx, e.cfg.Stream)
	if err != nil {
		return rr, err
	}
	committed, err := e.state.AppliedSeq(ctx, e.cfg.Stream)
	if err != nil {
		return rr, err
	}
	// Published WAL prefixes can be pruned. Every unapplied durable batch must still exist.
	covered := committed
	for _, b := range batches {
		if b.Stream != "" && b.Stream != e.cfg.Stream {
			return rr, fmt.Errorf("wrong WAL stream %q", b.Stream)
		}
		if b.StartSeq > covered+1 {
			return rr, fmt.Errorf("missing WAL events after %d", covered)
		}
		covered = max(covered, b.EndSeq)
	}
	if covered < posBefore.PersistedSeq {
		return rr, fmt.Errorf("WAL ends at %d before persisted position %d", covered, posBefore.PersistedSeq)
	}
	if rep.MaxEndSeq > 0 {
		if err := e.meta.AdvancePersisted(ctx, e.cfg.Stream, rep.MaxEndSeq); err != nil {
			return rr, err
		}
	}
	for i := range batches {
		b := batches[i]
		if b.Stream == "" {
			b.Stream = e.cfg.Stream
		}
		if b.Stream != e.cfg.Stream {
			continue
		}
		_, already, err := e.state.ApplyBatch(ctx, &b)
		if err != nil {
			return rr, fmt.Errorf("replay batch %s: %w", b.BatchKey, err)
		}
		if already {
			rr.AlreadyApplied++
		} else {
			rr.ReplayedBatches++
		}
		if err := e.meta.AdvanceApplied(ctx, b.Stream, b.EndSeq); err != nil {
			return rr, err
		}
		if b.EndSeq > rr.WAL.MaxEndSeq {
			rr.WAL.MaxEndSeq = b.EndSeq
		}
	}
	applied, err := e.state.AppliedSeq(ctx, e.cfg.Stream)
	if err != nil {
		return rr, err
	}
	if err := e.meta.AdvanceApplied(ctx, e.cfg.Stream, applied); err != nil {
		return rr, err
	}
	e.mu.Lock()
	m, changed, _, err := e.publishWithAppliedInternal(ctx, applied, false)
	e.mu.Unlock()
	if err != nil {
		return rr, err
	}
	rr.Published = changed
	rr.Version = m.Version
	_ = e.state.SetPublishedSeq(ctx, e.cfg.Stream, m.AppliedSeq)
	pos, _ := e.Position(ctx)
	rr.Position = pos
	return rr, nil
}

// WALSegmentCount counts retained segments after pruning.
func (e *Engine) WALSegmentCount() int {
	segs, err := listSegments(filepath.Join(e.cfg.Dir, "wal"))
	if err != nil {
		return 0
	}
	return len(segs)
}

// ensure strings import is used if future helpers added
var _ = strings.TrimSpace
