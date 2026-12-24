package cdcpipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/redSun64/agent-data-studio/internal/ducklake"
	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/store"
)

// Manager owns the long-running CDC stream workers. Each stream runs in its
// own goroutine, persists batches to a per-stream WAL before applying them to
// DuckLake, and recovers pending WAL batches on start.
type Manager struct {
	Store    *store.Store
	Engine   *engine.Engine
	DuckLake *ducklake.Manager
	DataDir  string

	mu      sync.Mutex
	workers map[string]*workerHandle
	wsLocks sync.Map // workspaceID -> *sync.Mutex
}

type workerHandle struct {
	cancel context.CancelFunc
	done   chan struct{}
}

func NewManager(st *store.Store, eng *engine.Engine, dl *ducklake.Manager, dataDir string) *Manager {
	return &Manager{Store: st, Engine: eng, DuckLake: dl, DataDir: dataDir, workers: map[string]*workerHandle{}}
}

func (m *Manager) StartAll(ctx context.Context) {
	jobs, err := m.Store.ListAllCDCJobs(ctx)
	if err != nil {
		slog.Warn("list cdc jobs", "err", err)
		return
	}
	for _, j := range jobs {
		if j.Status == "running" {
			if err := m.StartJob(ctx, j.WorkspaceID, j.ID); err != nil {
				slog.Warn("start cdc job", "job", j.ID, "err", err)
			}
		}
	}
}

func (m *Manager) Close() {
	m.mu.Lock()
	handles := make([]*workerHandle, 0, len(m.workers))
	for _, h := range m.workers {
		handles = append(handles, h)
	}
	m.workers = map[string]*workerHandle{}
	m.mu.Unlock()
	for _, h := range handles {
		h.cancel()
		<-h.done
	}
}

func (m *Manager) StartJob(ctx context.Context, wsID, jobID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.workers[jobID]; ok {
		return nil
	}
	job, err := m.Store.GetCDCJob(ctx, wsID, jobID)
	if err != nil {
		return err
	}
	ws, err := m.Store.GetWorkspace(ctx, wsID)
	if err != nil {
		return err
	}
	if !ws.DuckLakeEnabled {
		return fmt.Errorf("CDC 需要工作空间启用 DuckLake")
	}
	conn, err := m.Store.GetConnection(ctx, wsID, job.ConnectionID)
	if err != nil {
		return fmt.Errorf("CDC 任务引用的连接不存在")
	}
	if conn.Purpose != "sync" || !conn.AllowSync || conn.AllowDirectQuery {
		return fmt.Errorf("连接 %s 不是同步入仓用途，不能用于 CDC 采集", conn.Name)
	}
	if err := m.Store.UpdateCDCJobStatus(ctx, wsID, jobID, "running", ""); err != nil {
		return err
	}
	runCtx, cancel := context.WithCancel(context.Background())
	h := &workerHandle{cancel: cancel, done: make(chan struct{})}
	m.workers[jobID] = h
	go func() {
		defer close(h.done)
		defer func() {
			m.mu.Lock()
			if cur, ok := m.workers[jobID]; ok && cur == h {
				delete(m.workers, jobID)
			}
			m.mu.Unlock()
		}()
		m.runWorker(runCtx, wsID, jobID)
	}()
	return nil
}

func (m *Manager) StopJob(ctx context.Context, wsID, jobID string) error {
	m.mu.Lock()
	h := m.workers[jobID]
	if h != nil {
		h.cancel()
	}
	m.mu.Unlock()
	if h != nil {
		<-h.done
	}
	return m.Store.UpdateCDCJobStatus(ctx, wsID, jobID, "stopped", "")
}

func (m *Manager) ResetJob(ctx context.Context, wsID, jobID string) error {
	if err := m.StopJob(ctx, wsID, jobID); err != nil {
		return err
	}
	pending, err := m.Store.ListPendingPublications(ctx, wsID)
	if err != nil {
		return err
	}
	for _, p := range pending {
		if p.JobID == jobID {
			return fmt.Errorf("存在待确认的 CDC 发布 %s，请先执行 DuckLake 恢复", p.ID)
		}
	}
	if err := m.Store.ResetCDCJobPositions(ctx, wsID, jobID); err != nil {
		return err
	}
	jobDir := m.jobDir(wsID, jobID)
	_ = os.RemoveAll(filepath.Join(jobDir, "wal"))
	_ = os.RemoveAll(filepath.Join(jobDir, "staging"))
	return nil
}

func (m *Manager) jobDir(wsID, jobID string) string {
	return filepath.Join(m.DataDir, "workspaces", wsID, "cdc", jobID)
}

func (m *Manager) runWorker(ctx context.Context, wsID, jobID string) {
	job, err := m.Store.GetCDCJob(ctx, wsID, jobID)
	if err != nil {
		return
	}
	ws, err := m.Store.GetWorkspace(ctx, wsID)
	if err != nil {
		m.failJob(ctx, wsID, jobID, err)
		return
	}
	conn, err := m.Store.GetConnection(ctx, wsID, job.ConnectionID)
	if err != nil {
		m.failJob(ctx, wsID, jobID, err)
		return
	}
	connector, err := NewConnector(m.DataDir, conn, job)
	if err != nil {
		m.failJob(ctx, wsID, jobID, err)
		return
	}
	defer connector.Close()

	// Reload schema at start so arbitrary user tables always map to their
	// current columns and primary key.
	cols, sourcePKs, err := connector.LoadSchema(ctx)
	if err != nil {
		m.failJob(ctx, wsID, jobID, err)
		return
	}
	pks := job.PrimaryKeys
	if len(pks) == 0 {
		pks = sourcePKs
	}
	if len(pks) == 0 {
		m.failJob(ctx, wsID, jobID, fmt.Errorf("源表 %s.%s 没有主键，暂不支持无主键表的 CDC", job.SourceSchema, job.SourceTable))
		return
	}
	plan, err := BuildMappingPlan(cols, pks, job.ColumnMappings)
	if err != nil {
		m.failJob(ctx, wsID, jobID, err)
		return
	}
	slotName, pubName := "", ""
	if model.FamilyOfConnection(conn) == model.FamilyPostgreSQL {
		slotName = cdcSlotName(job.ID)
		pubName = cdcPublicationName(job.ID)
	}
	_ = m.Store.UpdateCDCJobMeta(ctx, wsID, jobID, slotName, pubName, cols)
	job.Columns = cols
	if len(job.PrimaryKeys) == 0 {
		job.PrimaryKeys = pks
	}
	job.SlotName = slotName
	job.PublicationName = pubName

	jobDir := m.jobDir(wsID, jobID)
	wal, err := OpenWAL(filepath.Join(jobDir, "wal"))
	if err != nil {
		m.failJob(ctx, wsID, jobID, err)
		return
	}

	// Recover durable WAL batches in order before reading new source events.
	records, err := wal.ReadAll()
	if err != nil {
		m.failJob(ctx, wsID, jobID, err)
		return
	}
	for _, rec := range records {
		b, gerr := m.Store.GetCDCBatchByKey(ctx, jobID, rec.Batch.BatchKey)
		if gerr == nil && b.Status == "confirmed" {
			_ = wal.PruneUpTo(rec.Seq)
			continue
		}
		if err := m.applyWALBatch(ctx, ws, &job, wal, rec.Seq, &rec.Batch, plan); err != nil {
			m.failJob(ctx, wsID, jobID, err)
			return
		}
		job, _ = m.Store.GetCDCJob(ctx, wsID, jobID)
		_ = wal.PruneUpTo(rec.Seq)
	}

	// Initial consistent snapshot.
	if job.PublishedPosition == "" {
		if err := m.runSnapshot(ctx, ws, &job, connector, wal, plan, cols, pks); err != nil {
			m.failJob(ctx, wsID, jobID, err)
			return
		}
		job, _ = m.Store.GetCDCJob(ctx, wsID, jobID)
	}

	pos := job.PublishedPosition
	for {
		if ctx.Err() != nil {
			return
		}
		emit := func(events []Event, endPos string) error {
			if len(events) == 0 {
				return nil
			}
			batch, err := m.prepareIncrementalBatch(&job, plan, job.PublishedPosition, endPos, events)
			if err != nil {
				return err
			}
			seq, err := wal.Append(batch)
			if err != nil {
				return err
			}
			_ = m.Store.UpdateCDCJobPersisted(ctx, ws.ID, job.ID, batch.PositionEnd)
			if err := m.applyWALBatch(ctx, ws, &job, wal, seq, batch, plan); err != nil {
				return err
			}
			reloaded, gerr := m.Store.GetCDCJob(ctx, ws.ID, job.ID)
			if gerr == nil {
				job = reloaded
				pos = job.PublishedPosition
			}
			_ = wal.PruneUpTo(seq)
			return nil
		}
		err := connector.Stream(ctx, pos, emit)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			m.failJob(ctx, wsID, jobID, err)
			return
		}
		// A clean return from Stream (source sent STOP) reconnects from the
		// last published position after a short delay.
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (m *Manager) failJob(ctx context.Context, wsID, jobID string, err error) {
	if err == nil {
		return
	}
	slog.Warn("cdc worker failed", "job", jobID, "err", err)
	_ = m.Store.UpdateCDCJobStatus(context.Background(), wsID, jobID, "error", err.Error())
}

func (m *Manager) runSnapshot(ctx context.Context, ws model.Workspace, job *model.CDCJob, connector Connector, wal *WAL, plan MappingPlan, cols []model.Column, pks []string) error {
	nonce := store.NewID("snap")
	batchDir := filepath.Join(m.jobDir(ws.ID, job.ID), "staging", nonce)
	if err := os.MkdirAll(batchDir, 0o755); err != nil {
		return err
	}
	var files []string
	var totalRows int64
	var stagingErr error
	startPos, err := connector.Snapshot(ctx, cols, func(rows []model.Row) error {
		if len(rows) == 0 {
			return nil
		}
		path := filepath.Join(batchDir, fmt.Sprintf("part-%06d.parquet", len(files)))
		mapped := make([]model.Row, 0, len(rows))
		for _, r := range rows {
			mr := plan.MapRow(r)
			mr[CDCDeletedColumn] = false
			mapped = append(mapped, mr)
		}
		if _, werr := m.Engine.WriteParquet(ctx, path, "cdc_snapshot", StageColumns(plan.Columns), mapped); werr != nil {
			stagingErr = werr
			return werr
		}
		files = append(files, path)
		totalRows += int64(len(mapped))
		return nil
	})
	if err != nil {
		return err
	}
	if stagingErr != nil {
		return stagingErr
	}
	if len(files) == 0 {
		// Empty source table still needs a valid snapshot Parquet with schema.
		path := filepath.Join(batchDir, "part-000000.parquet")
		if _, werr := m.Engine.WriteParquet(ctx, path, "cdc_snapshot", StageColumns(plan.Columns), []model.Row{}); werr != nil {
			return werr
		}
		files = append(files, path)
	}
	hash := hashFiles(files)
	batchKey := MakeBatchKey(job.ID, "snapshot", nonce, startPos, []byte(hash))
	batch := &WALBatch{
		BatchKey: batchKey, Mode: "snapshot", PositionStart: "", PositionEnd: startPos,
		Columns: plan.Columns, Files: files, StagingDir: batchDir, RowCount: totalRows, DeleteCount: 0, CreatedAt: model.NowISO(),
	}
	seq, err := wal.Append(batch)
	if err != nil {
		return err
	}
	_ = m.Store.UpdateCDCJobPersisted(ctx, ws.ID, job.ID, startPos)
	return m.applyWALBatch(ctx, ws, job, wal, seq, batch, plan)
}

func (m *Manager) prepareIncrementalBatch(job *model.CDCJob, plan MappingPlan, startPos, endPos string, events []Event) (*WALBatch, error) {
	mapped := make([]Event, 0, len(events))
	for _, ev := range events {
		mev, err := plan.MapEvent(ev)
		if err != nil {
			return nil, err
		}
		mapped = append(mapped, mev)
	}
	payload, _ := json.Marshal(mapped)
	batchKey := MakeBatchKey(job.ID, "incremental", startPos, endPos, payload)
	// Fold once here to compute counts and fail early on invalid events.
	rows, live, deletes, err := FoldEvents(mapped, plan.Columns, plan.TargetPKs)
	if err != nil {
		return nil, err
	}
	_, _, _, _ = rows, live, deletes, err
	return &WALBatch{
		BatchKey: batchKey, Mode: "incremental", PositionStart: startPos, PositionEnd: endPos,
		Columns: plan.Columns, Events: mapped, RowCount: live, DeleteCount: deletes, CreatedAt: model.NowISO(),
	}, nil
}

func (m *Manager) applyWALBatch(ctx context.Context, ws model.Workspace, job *model.CDCJob, wal *WAL, seq int64, batch *WALBatch, plan MappingPlan) error {
	freshJob, err := m.Store.GetCDCJob(ctx, ws.ID, job.ID)
	if err != nil {
		return err
	}
	job = &freshJob
	existingBatch, berr := m.Store.GetCDCBatchByKey(ctx, job.ID, batch.BatchKey)
	if berr == nil && existingBatch.Status == "confirmed" {
		return nil
	}
	batchDir := filepath.Join(m.jobDir(ws.ID, job.ID), "staging", batch.BatchKey)
	if batch.StagingDir != "" {
		batchDir = batch.StagingDir
	}
	if err := os.MkdirAll(batchDir, 0o755); err != nil {
		return err
	}
	files := batch.Files
	liveCount := batch.RowCount
	deleteCount := batch.DeleteCount
	if batch.Mode == "incremental" {
		rows, live, deletes, ferr := FoldEvents(batch.Events, plan.Columns, plan.TargetPKs)
		if ferr != nil {
			return ferr
		}
		liveCount, deleteCount = live, deletes
		path := filepath.Join(batchDir, "batch.parquet")
		if len(rows) > 0 {
			if _, werr := m.Engine.WriteParquet(ctx, path, "cdc_batch", StageColumns(plan.Columns), rows); werr != nil {
				return werr
			}
			files = []string{path}
		} else {
			files = nil
		}
	}
	if len(files) == 0 {
		return fmt.Errorf("CDC 批次 %s 没有可发布的候选文件", batch.BatchKey)
	}
	inputHash := hashFiles(files)
	defBytes, _ := json.Marshal(map[string]any{
		"jobId": job.ID, "connectionId": job.ConnectionID, "sourceSchema": job.SourceSchema, "sourceTable": job.SourceTable,
		"targetTable": job.TargetTable, "primaryKeys": job.PrimaryKeys, "targetPrimaryKeys": plan.TargetPKs,
		"columnMappings": job.ColumnMappings, "mode": "cdc",
	})
	defHash := sha256Hex(defBytes)
	candidateHash := sha256Hex([]byte(strings.Join([]string{job.ID, batch.BatchKey, batch.Mode, batch.PositionStart, batch.PositionEnd, defHash, inputHash}, "|")))

	totalSize := int64(0)
	for _, f := range files {
		if st, err := os.Stat(f); err == nil {
			totalSize += st.Size()
		}
	}
	assetID, versionNo, expectedParentVersion := store.NewID("asset"), 1, ""
	existingAsset, findErr := m.Store.FindAssetByName(ctx, ws.ID, job.TargetSchema, job.TargetTable)
	exists := findErr == nil
	if findErr != nil && !errors.Is(findErr, store.ErrNotFound) {
		return findErr
	}
	if exists {
		if existingAsset.Origin != "pipeline" && existingAsset.Origin != "file" {
			return fmt.Errorf("目标表 %s 已被 %s 来源占用，请更换目标表名", job.TargetTable, existingAsset.Origin)
		}
		if existingAsset.SourceJobID != "" && existingAsset.SourceJobID != job.ID {
			// Allow taking over a table only if it has no CDC owner yet.
			if existingAsset.Origin == "pipeline" {
				return fmt.Errorf("目标表 %s 已被其他任务占用，请更换目标表名", job.TargetTable)
			}
		}
		prev, verr := m.Store.GetAssetVersion(ctx, existingAsset.CurrentVersionID)
		if verr != nil {
			return verr
		}
		if prev.DuckLake == nil {
			return fmt.Errorf("已有 Parquet 资产 %s 需要单独迁移到 DuckLake 后才能用于 CDC", job.TargetTable)
		}
		assetID = existingAsset.ID
		versionNo = existingAsset.CurrentVersion + 1
		expectedParentVersion = existingAsset.CurrentVersionID
	}
	versionID := store.NewID("ver")
	batchRow, uerr := m.Store.UpsertCDCBatch(ctx, model.CDCBatch{
		WorkspaceID: ws.ID, JobID: job.ID, BatchKey: batch.BatchKey, Mode: batch.Mode,
		PositionStart: batch.PositionStart, PositionEnd: batch.PositionEnd,
		StagingPath: batchDir, Files: filesToSyncFiles(files), RowCount: liveCount, DeleteCount: deleteCount,
		Status: "staged", AssetVersionID: versionID,
	})
	if uerr != nil {
		return uerr
	}
	return m.publishBatchLocked(ctx, ws, job, wal, seq, batch, batchRow, files, liveCount, deleteCount, inputHash, defHash, candidateHash, totalSize, assetID, versionNo, expectedParentVersion, exists, versionID, plan.TargetPKs)
}

func (m *Manager) lockWorkspace(wsID string) func() {
	v, _ := m.wsLocks.LoadOrStore(wsID, &sync.Mutex{})
	mu := v.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

// publishBatchLocked serializes publication creation/confirmation across all
// CDC streams of a workspace so two streams never leave competing pending
// publications in the same DuckLake catalog.
func (m *Manager) publishBatchLocked(ctx context.Context, ws model.Workspace, job *model.CDCJob, wal *WAL, seq int64, batch *WALBatch, batchRow model.CDCBatch, files []string, liveCount, deleteCount int64, inputHash, defHash, candidateHash string, totalSize int64, assetID string, versionNo int, expectedParentVersion string, exists bool, versionID string, targetPKs []string) error {
	unlock := m.lockWorkspace(ws.ID)
	defer unlock()
	entryKey := batch.BatchKey
	effPK := ""
	if len(targetPKs) > 0 {
		effPK = targetPKs[0]
	}
	payloadHash := sha256Hex([]byte(strings.Join([]string{
		entryKey, "cdc", job.TargetSchema, job.TargetTable, assetID, versionID, candidateHash, defHash, inputHash,
		job.ID, batch.BatchKey, batch.PositionStart, batch.PositionEnd, effPK, batch.Mode,
	}, "|")))
	now := model.NowISO()
	description := fmt.Sprintf("CDC 实时同步自 %s.%s", job.SourceSchema, job.SourceTable)
	entry := model.DuckLakePublicationEntry{
		EntryKey: entryKey, Kind: "cdc", Schema: job.TargetSchema, Table: job.TargetTable,
		AssetID: assetID, AssetVersionID: versionID, AssetVersionNumber: versionNo,
		AssetName: job.TargetTable, Origin: "pipeline", Description: description, Folder: "ODS / 贴源层",
		IsNewAsset: !exists, ExpectedParentVersion: expectedParentVersion,
		CandidateFiles: files, CandidateHash: candidateHash, DefinitionHash: defHash, InputHash: inputHash,
		PayloadHash: payloadHash, RowCount: liveCount, SizeBytes: totalSize,
		JobID: job.ID, PrimaryKeys: targetPKs, RunKey: batch.BatchKey, BatchKey: batch.BatchKey,
		WatermarkStart: batch.PositionStart, WatermarkEnd: batch.PositionEnd,
		RawRowCount: liveCount + deleteCount, PublishedAt: now,
	}
	pub, ferr := m.Store.FindPublication(ctx, ws.ID, "cdc", job.ID, batch.BatchKey)
	if ferr != nil && !errors.Is(ferr, store.ErrNotFound) {
		return ferr
	}
	if errors.Is(ferr, store.ErrNotFound) {
		pub = model.DuckLakePublication{
			ID: store.NewID("pub"), WorkspaceID: ws.ID, CatalogID: m.DuckLake.CatalogID(ws),
			Kind: "cdc", OwnerID: job.ID, RunKey: batch.BatchKey, JobID: job.ID, BatchKey: batch.BatchKey,
			TargetAssetID: assetID, Schema: job.TargetSchema, Table: job.TargetTable,
			DefinitionHash: defHash, InputHash: inputHash, CandidateHash: candidateHash,
			ExpectedParentVersionID: expectedParentVersion,
			ExpectedPrevWatermark:   job.PublishedPosition, ExpectedPrevBatchID: job.ConfirmedBatchID,
			ExpectedPrevBatchKey: job.ConfirmedBatchKey, ExpectedParentAssetID: job.CurrentAssetID,
			WatermarkStart: batch.PositionStart, WatermarkEnd: batch.PositionEnd,
			RawRowCount: liveCount + deleteCount, Mode: batch.Mode, PrimaryKey: effPK, PrimaryKeys: targetPKs,
			Description: description, Folder: "ODS / 贴源层", Entries: []model.DuckLakePublicationEntry{entry},
			Status: "pending",
		}
		created, cerr := m.Store.CreatePublication(ctx, pub)
		if cerr != nil {
			if errors.Is(cerr, store.ErrConflict) {
				return fmt.Errorf("同一 CDC 批次的发布记录已存在，请重试恢复")
			}
			return cerr
		}
		pub = created
	} else if pub.Status == "confirmed" {
		_ = wal.PruneUpTo(seq)
		return nil
	}
	batchRow.PublicationID = pub.ID
	batchRow.Status = "publishing"
	if _, uerr := m.Store.UpsertCDCBatch(ctx, batchRow); uerr != nil {
		return uerr
	}
	if _, perr := m.DuckLake.PublishCDCPublication(ctx, ws, pub, ""); perr != nil {
		return perr
	}
	_ = m.Store.UpdateCDCJobApplied(ctx, ws.ID, job.ID, batch.PositionEnd)
	_ = os.RemoveAll(batchRow.StagingPath)
	return nil
}

func filesToSyncFiles(files []string) []model.SyncFile {
	out := make([]model.SyncFile, 0, len(files))
	for _, f := range files {
		st, _ := os.Stat(f)
		sf := model.SyncFile{Path: f}
		if st != nil {
			sf.SizeBytes = st.Size()
		}
		sf.SHA256 = fileHash(f)
		out = append(out, sf)
	}
	return out
}

func fileHash(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return sha256Hex(b)
}

func hashFiles(files []string) string {
	lines := make([]string, 0, len(files))
	for _, f := range files {
		lines = append(lines, filepath.Base(f)+":"+fileHash(f))
	}
	sort.Strings(lines)
	return sha256Hex([]byte(strings.Join(lines, "|")))
}

func sha256Hex(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
