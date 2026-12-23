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
	cfg   Config
	wal   *WAL
	meta  *Meta
	state *StateDB
	mu    sync.Mutex
	leases map[int]int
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
	w, err := OpenWAL(walDir)
	if err != nil {
		return nil, err
	}
	m, err := OpenMeta(metaPath)
	if err != nil {
		w.Close()
		return nil, err
	}
	s, err := OpenStateDB(ctx, statePath, cfg.Spec)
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

// ProcessBatch persists a batch to WAL, applies it to DuckDB, advances the
// persisted/applied positions and returns affected partitions.
func (e *Engine) ProcessBatch(ctx context.Context, b *Batch) (applied bool, affected []string, err error) {
	if b == nil || len(b.Events) == 0 {
		return false, nil, nil
	}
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
	if _, err := e.wal.Append(b); err != nil {
		return false, nil, fmt.Errorf("wal append: %w", err)
	}
	e.crash("after_log_persisted")
	if err := e.meta.AdvancePersisted(ctx, b.Stream, b.EndSeq); err != nil {
		return false, nil, err
	}
	affected, already, err := e.state.ApplyBatch(ctx, b)
	if err != nil {
		return false, nil, err
	}
	if err := e.meta.AdvanceApplied(ctx, b.Stream, b.EndSeq); err != nil {
		return false, nil, err
	}
	if already {
		return false, nil, nil
	}
	e.crash("after_merge_committed")
	return true, affected, nil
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

	var affected []string
	if forceAll || prev == nil {
		parts, err := e.state.DistinctPartitions(ctx, false)
		if err != nil {
			return Manifest{}, false, nil, err
		}
		affected = parts
		if len(affected) == 0 {
			// Keep one schema-bearing empty partition so readers can always open a Parquet file.
			affected = []string{""}
		}
	} else {
		affected, err = e.state.PendingAffected(ctx, prev.AppliedSeq)
		if err != nil {
			return Manifest{}, false, nil, err
		}
	}
	affectedSet := map[string]bool{}
	for _, r := range affected {
		affectedSet[r] = true
	}
	newVersion := curVersion + 1
	verDir := filepath.Join(e.cfg.Dir, "published", fmt.Sprintf("v%06d", newVersion))
	if err := os.MkdirAll(verDir, 0o755); err != nil {
		return Manifest{}, false, nil, err
	}
	exported := map[string]ExportedPartition{}
	if len(affected) > 0 {
		var exportErr error
		exported, exportErr = e.state.ExportPartitioned(ctx, filepath.Join(verDir, "export"), affected, forceAll || prev == nil)
		if exportErr != nil {
			return Manifest{}, false, nil, exportErr
		}
	}

	// Build partition list from previous manifest + newly affected partitions.
	regionSet := map[string]bool{}
	if prev != nil {
		for _, p := range prev.Partitions {
			regionSet[p.Region] = true
		}
	}
	for _, r := range affected {
		regionSet[r] = true
	}
	regions := make([]string, 0, len(regionSet))
	for r := range regionSet {
		regions = append(regions, r)
	}
	sort.Strings(regions)

	versionRelDir := fmt.Sprintf("published/v%06d", newVersion)
	parts := make([]PartitionFile, 0, len(regions))
	for _, region := range regions {
		if affectedSet[region] && len(affected) > 0 {
			ep := exported[region]
			files := make([]string, 0, len(ep.Files))
			for _, rel := range ep.Files {
				files = append(files, filepath.ToSlash(filepath.Join(versionRelDir, "export", rel)))
			}
			parts = append(parts, PartitionFile{Region: region, Files: files, Rows: ep.Rows, SizeBytes: ep.SizeBytes, Rewritten: true})
		} else if prev != nil {
			pp, ok := prev.Partition(region)
			if !ok {
				continue
			}
			oldFiles := pp.RelPaths()
			newFiles := make([]string, 0, len(oldFiles))
			base := strings.TrimSuffix(partitionFileName(region), ".parquet")
			for i, oldRel := range oldFiles {
				oldAbs := filepath.Join(e.cfg.Dir, oldRel)
				newRel := filepath.ToSlash(filepath.Join(versionRelDir, fmt.Sprintf("%s-%d.parquet", base, i)))
				newAbs := filepath.Join(e.cfg.Dir, newRel)
				if err := linkOrCopy(oldAbs, newAbs); err != nil {
					return Manifest{}, false, nil, fmt.Errorf("link partition %q: %w", region, err)
				}
				newFiles = append(newFiles, newRel)
			}
			parts = append(parts, PartitionFile{Region: region, Files: newFiles, Rows: pp.Rows, SizeBytes: pp.SizeBytes, Rewritten: false})
		}
	}
	manifest := Manifest{
		Version: newVersion, AppliedSeq: applied, PublishedSeq: applied,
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
		if len(rels) == 0 {
			continue
		}
		var sum int64
		for _, rel := range rels {
			st, err := os.Stat(filepath.Join(dir, rel))
			if err != nil {
				return fmt.Errorf("manifest file missing %s: %w", rel, err)
			}
			sum += st.Size()
		}
		if len(rels) == 1 && len(p.Files) == 0 {
			sum = mustStatSize(filepath.Join(dir, rels[0]))
		}
		if sum != p.SizeBytes {
			return fmt.Errorf("manifest size mismatch for partition %s: got %d want %d", p.Region, sum, p.SizeBytes)
		}
	}
	return nil
}

func mustStatSize(path string) int64 {
	st, err := os.Stat(path)
	if err != nil {
		return -1
	}
	return st.Size()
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

// DeleteWALSegmentsOlderThan is reserved for future retention; phase 1 keeps
// WAL segments for recovery evidence and documents compaction as follow-up.
func (e *Engine) WALSegmentCount() int {
	_, _, _, _ = enginePaths(e.cfg.Dir)
	segs, err := listSegments(filepath.Join(e.cfg.Dir, "wal"))
	if err != nil {
		return 0
	}
	return len(segs)
}

// ensure strings import is used if future helpers added
var _ = strings.TrimSpace
