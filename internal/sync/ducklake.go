package sync

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/store"
)

func sha256String(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func hashStagedInputs(stagingPath string, files []model.SyncFile) (string, int64, error) {
	lines := make([]string, 0, len(files))
	var total int64
	for i := range files {
		f := &files[i]
		sum, err := fileSHA256(f.Path)
		if err != nil {
			return "", 0, err
		}
		f.SHA256 = sum
		if st, err := os.Stat(f.Path); err == nil {
			f.SizeBytes = st.Size()
			total += st.Size()
		}
		rel := filepath.Base(f.Path)
		if stagingPath != "" {
			if r, err := filepath.Rel(stagingPath, f.Path); err == nil && !strings.HasPrefix(r, "..") {
				rel = filepath.ToSlash(r)
			}
		}
		lines = append(lines, rel+":"+sum)
	}
	sort.Strings(lines)
	return sha256String(strings.Join(lines, "|")), total, nil
}

func syncDefinitionHash(job model.SyncJob) string {
	b, _ := json.Marshal(map[string]any{
		"jobId": job.ID, "connectionId": job.ConnectionID, "sourceSchema": job.SourceSchema,
		"sourceTable": job.SourceTable, "targetTable": job.TargetTable, "primaryKey": job.PrimaryKey,
		"cursorField": job.CursorField, "mode": job.Mode, "storageMode": job.StorageMode,
		"columnMappings": job.ColumnMappings, "filterStatus": job.FilterStatus, "filterRule": job.FilterRule,
	})
	return sha256String(string(b))
}

func (r *Runner) checkDuckLakeWritable(ctx context.Context, ws model.Workspace, allowedPubID string) error {
	if r.DuckLake == nil {
		return fmt.Errorf("当前工作空间已启用 DuckLake，但未配置受控执行器")
	}
	if err := r.DuckLake.RecoverWorkspace(ctx, ws.ID); err != nil {
		return err
	}
	state, err := r.Store.GetCatalogState(ctx, ws.ID)
	if err != nil {
		return err
	}
	if state.Blocked {
		return fmt.Errorf("DuckLake catalog 已停止推进: %s", state.Reason)
	}
	pending, err := r.Store.ListPendingPublications(ctx, ws.ID)
	if err != nil {
		return err
	}
	for _, p := range pending {
		if p.ID != allowedPubID {
			return fmt.Errorf("存在待确认发布 %s（runKey=%s），请先恢复该批次", p.ID, p.RunKey)
		}
	}
	return nil
}

func (r *Runner) publishStagedDuckLake(ctx context.Context, ws model.Workspace, job model.SyncJob, conn model.Connection, batch model.SyncBatch, runKey, jobRoot string, reused bool) (RunOutcome, error) {
	if r.DuckLake == nil {
		return RunOutcome{}, fmt.Errorf("当前工作空间已启用 DuckLake，但未配置受控执行器")
	}
	if batch.Status == "confirmed" && batch.AssetVersionID != "" {
		asset, aerr := r.Store.FindAssetByName(ctx, ws.ID, "main", job.TargetTable)
		version, verr := r.Store.GetAssetVersion(ctx, batch.AssetVersionID)
		if aerr == nil && verr == nil {
			return RunOutcome{Job: job, Batch: batch, Asset: &asset, Version: &version, Reused: true}, nil
		}
	}
	if existingPub, ferr := r.Store.FindPublication(ctx, ws.ID, "sync", job.ID, runKey); ferr == nil && existingPub.Status == "pending" {
		if rerr := r.DuckLake.RecoverWorkspace(ctx, ws.ID); rerr != nil {
			return RunOutcome{Job: job, Batch: batch}, rerr
		}
		if reloaded, gerr := r.Store.GetPublication(ctx, existingPub.ID); gerr == nil && reloaded.Status == "confirmed" {
			b2, _ := r.Store.GetSyncBatchByRunKey(ctx, job.ID, runKey)
			j2, _ := r.Store.GetSyncJob(ctx, ws.ID, job.ID)
			asset, aerr := r.Store.FindAssetByName(ctx, ws.ID, "main", j2.TargetTable)
			version, verr := r.Store.GetAssetVersion(ctx, b2.AssetVersionID)
			if aerr == nil && verr == nil {
				return RunOutcome{Job: j2, Batch: b2, Asset: &asset, Version: &version, Reused: true}, nil
			}
			return RunOutcome{Job: j2, Batch: b2}, fmt.Errorf("已确认的发布缺少资产版本")
		}
	}
	if len(batch.Files) == 0 {
		if files, err := listLocalStaged(jobRoot, runKey); err == nil && len(files) > 0 {
			for _, f := range files {
				st, _ := os.Stat(f)
				batch.Files = append(batch.Files, model.SyncFile{Path: f, SizeBytes: st.Size()})
			}
		}
	}
	if len(batch.Files) == 0 {
		return r.finishFailed(ctx, job, batch, "failed", "暂存批次缺少文件清单，请重新运行同步", batch.LogText, jobRoot)
	}
	localFiles := make([]string, 0, len(batch.Files))
	for _, f := range batch.Files {
		st, err := os.Stat(f.Path)
		if err != nil || st.IsDir() {
			return r.finishFailed(ctx, job, batch, "failed", "暂存文件不存在（可能已被清理）: "+filepath.Base(f.Path), batch.LogText, jobRoot)
		}
		localFiles = append(localFiles, f.Path)
	}
	inputHash, totalSize, err := hashStagedInputs(batch.StagingPath, batch.Files)
	if err != nil {
		return r.finishFailed(ctx, job, batch, "failed", "校验暂存文件失败: "+err.Error(), batch.LogText, jobRoot)
	}
	defHash := syncDefinitionHash(job)
	candidateHash := sha256String(strings.Join([]string{
		job.ID, runKey, batch.WatermarkStart, batch.WatermarkEnd, job.PrimaryKey, job.Mode, defHash, inputHash,
	}, "|"))
	batchKey := "bk_" + sha256String(strings.Join([]string{
		job.ID, runKey, batch.WatermarkStart, batch.WatermarkEnd, job.PrimaryKey, job.Mode, defHash, inputHash,
	}, "|"))[:24]

	// Inspect counts/checkpoint for existing publication (idempotent retry).
	pub, ferr := r.Store.FindPublication(ctx, ws.ID, "sync", job.ID, runKey)
	if ferr == nil {
		switch pub.Status {
		case "conflict":
			return RunOutcome{Job: job, Batch: batch}, fmt.Errorf("该 runKey 的 DuckLake 发布已冲突并停止: %s", pub.Error)
		case "confirmed":
			batch, _ = r.Store.GetSyncBatchByRunKey(ctx, job.ID, runKey)
			job, _ = r.Store.GetSyncJob(ctx, ws.ID, job.ID)
			asset, aerr := r.Store.FindAssetByName(ctx, ws.ID, "main", job.TargetTable)
			version, verr := r.Store.GetAssetVersion(ctx, batch.AssetVersionID)
			if aerr == nil && verr == nil {
				return RunOutcome{Job: job, Batch: batch, Asset: &asset, Version: &version, Reused: true}, nil
			}
			return RunOutcome{Job: job, Batch: batch}, fmt.Errorf("发布已确认但读取资产版本失败")
		case "pending":
			if afterPub, gerr := r.Store.GetPublication(ctx, pub.ID); gerr == nil {
				pub = afterPub
			}
			if pub.Status == "confirmed" {
				batch, _ = r.Store.GetSyncBatchByRunKey(ctx, job.ID, runKey)
				job, _ = r.Store.GetSyncJob(ctx, ws.ID, job.ID)
				asset, aerr := r.Store.FindAssetByName(ctx, ws.ID, "main", job.TargetTable)
				version, verr := r.Store.GetAssetVersion(ctx, batch.AssetVersionID)
				if aerr == nil && verr == nil {
					return RunOutcome{Job: job, Batch: batch, Asset: &asset, Version: &version, Reused: true}, nil
				}
				return RunOutcome{Job: job, Batch: batch}, fmt.Errorf("发布已确认但读取资产版本失败")
			}
			if pub.Status == "pending" && (pub.InputHash != inputHash || pub.CandidateHash != candidateHash) {
				err := fmt.Errorf("同一 runKey 的暂存输入或候选内容已变化，拒绝重复发布（input/candidate hash 冲突）")
				_ = r.DuckLake.RecordConflict(ctx, ws.ID, pub, err)
				return RunOutcome{Job: job, Batch: batch}, err
			}
		}
	} else if !errors.Is(ferr, store.ErrNotFound) {
		return RunOutcome{}, ferr
	}

	if pub.ID == "" {
		if err := r.checkDuckLakeWritable(ctx, ws, ""); err != nil {
			return RunOutcome{Job: job, Batch: batch}, err
		}
		nulls, dups, pkErr := r.Engine.CheckPrimaryKey(ctx, localFiles, job.PrimaryKey)
		if pkErr != nil {
			return r.finishFailed(ctx, job, batch, "failed", "校验主键字段失败: "+pkErr.Error(), batch.LogText, jobRoot)
		}
		if nulls > 0 || dups > 0 {
			msg := fmt.Sprintf("同步批次主键校验失败：字段 %s 存在 %d 行空值、%d 行重复值", job.PrimaryKey, nulls, dups)
			return r.finishFailed(ctx, job, batch, "failed", msg, batch.LogText, jobRoot)
		}

		existing, findErr := r.Store.FindAssetByName(ctx, ws.ID, "main", job.TargetTable)
		exists := findErr == nil
		if findErr != nil && !errors.Is(findErr, store.ErrNotFound) {
			return RunOutcome{}, findErr
		}
		if exists && existing.Origin != "pipeline" && existing.Origin != "file" {
			return r.finishFailed(ctx, job, batch, "failed", fmt.Sprintf("目标表 %s 已被 %s 来源占用，请更换目标表名", job.TargetTable, existing.Origin), batch.LogText, jobRoot)
		}
		assetID, versionNo, expectedParentVersion := store.NewID("asset"), 1, ""
		if exists {
			if existing.SourceJobID != job.ID {
				return r.finishFailed(ctx, job, batch, "failed", "目标表已被其他来源占用，请选择新的 DuckLake 目标表", batch.LogText, jobRoot)
			}
			previous, err := r.Store.GetAssetVersion(ctx, existing.CurrentVersionID)
			if err != nil {
				return RunOutcome{}, err
			}
			if previous.DuckLake == nil {
				return r.finishFailed(ctx, job, batch, "failed", "已有 Parquet 资产需要单独迁移，请为试点选择新的目标表", batch.LogText, jobRoot)
			}
			assetID = existing.ID
			versionNo = existing.CurrentVersion + 1
			expectedParentVersion = existing.CurrentVersionID
		}
		versionID := store.NewID("ver")
		freshJob, err := r.Store.GetSyncJob(ctx, ws.ID, job.ID)
		if err != nil {
			return RunOutcome{}, err
		}
		description := fmt.Sprintf("同步入仓自 %s.%s", job.SourceSchema, job.SourceTable)
		folder := "ODS / 贴源层"
		entryKey := batchKey
		effPK := effectivePrimaryKey(job)
		payloadHash := sha256String(strings.Join([]string{
			entryKey, "sync", "main", job.TargetTable, assetID, versionID, candidateHash, defHash, inputHash,
			job.ID, runKey, batchKey, batch.WatermarkStart, batch.WatermarkEnd, effPK, job.Mode,
		}, "|"))
		now := model.NowISO()
		entry := model.DuckLakePublicationEntry{
			EntryKey: entryKey, Kind: "sync", Schema: "main", Table: job.TargetTable,
			AssetID: assetID, AssetVersionID: versionID, AssetVersionNumber: versionNo,
			AssetName: job.TargetTable, Origin: "pipeline", Description: description, Folder: folder,
			IsNewAsset: !exists, ExpectedParentVersion: expectedParentVersion,
			CandidateFiles: localFiles, CandidateHash: candidateHash, DefinitionHash: defHash, InputHash: inputHash,
			PayloadHash: payloadHash, RowCount: batch.RowCount, SizeBytes: totalSize,
			JobID: job.ID, RunKey: runKey, BatchKey: batchKey,
			WatermarkStart: batch.WatermarkStart, WatermarkEnd: batch.WatermarkEnd,
			RawRowCount: batch.RowCount, PublishedAt: now,
		}
		pub = model.DuckLakePublication{
			ID: store.NewID("pub"), WorkspaceID: ws.ID, CatalogID: r.DuckLake.CatalogID(ws),
			Kind: "sync", OwnerID: job.ID, RunKey: runKey, JobID: job.ID, BatchKey: batchKey,
			TargetAssetID: assetID, Schema: "main", Table: job.TargetTable,
			DefinitionHash: defHash, InputHash: inputHash, CandidateHash: candidateHash,
			ExpectedParentVersionID: expectedParentVersion,
			ExpectedPrevWatermark:   freshJob.ConfirmedWatermark, ExpectedPrevBatchID: freshJob.ConfirmedBatchID,
			ExpectedPrevBatchKey: freshJob.ConfirmedBatchKey, ExpectedParentAssetID: freshJob.CurrentAssetID,
			WatermarkStart: batch.WatermarkStart, WatermarkEnd: batch.WatermarkEnd,
			RawRowCount: batch.RowCount, Mode: job.Mode, PrimaryKey: effPK, LogicalPeriod: r.LogicalPeriod,
			Description: description, Folder: folder, Entries: []model.DuckLakePublicationEntry{entry},
			Status: "pending",
		}
		batch.BatchKey, batch.PublicationID = batchKey, pub.ID
		batch.DefinitionHash, batch.InputHash, batch.CandidateHash = defHash, inputHash, candidateHash
		batch.Status = "publishing"
		batch.Error = ""
		if batch, err = r.Store.UpsertSyncBatch(ctx, batch); err != nil {
			return RunOutcome{}, err
		}
		created, err := r.Store.CreatePublication(ctx, pub)
		if err != nil {
			if errors.Is(err, store.ErrConflict) {
				return RunOutcome{Job: job, Batch: batch}, fmt.Errorf("同 runKey 的发布记录已存在，请重试以复用或核对")
			}
			return RunOutcome{}, err
		}
		pub = created
	} else {
		// Resume the same pending publication ID.
		batch.BatchKey, batch.PublicationID = pub.BatchKey, pub.ID
		batch.DefinitionHash, batch.InputHash, batch.CandidateHash = pub.DefinitionHash, pub.InputHash, pub.CandidateHash
		batch.Status = "publishing"
		batch.Error = ""
		if batch, err = r.Store.UpsertSyncBatch(ctx, batch); err != nil {
			return RunOutcome{}, err
		}
	}
	_ = reused
	if r.BeforeCommitHook != nil {
		r.BeforeCommitHook("sync_writing")
	}
	confirmed, err := r.DuckLake.PublishSyncPublication(ctx, ws, pub, r.TestCrashPoint)
	if err != nil {
		if b, lerr := r.Store.GetSyncBatchByRunKey(ctx, job.ID, runKey); lerr == nil {
			batch = b
		}
		if j, jerr := r.Store.GetSyncJob(ctx, ws.ID, job.ID); jerr == nil {
			job = j
		}
		return RunOutcome{Job: job, Batch: batch}, err
	}
	if ctx.Err() != nil {
		return r.finishFailed(context.Background(), job, batch, "canceled", "同步任务已被用户中止", batch.LogText, jobRoot)
	}
	batch, err = r.Store.GetSyncBatchByRunKey(ctx, job.ID, runKey)
	if err != nil {
		return RunOutcome{}, err
	}
	job, err = r.Store.GetSyncJob(ctx, ws.ID, job.ID)
	if err != nil {
		return RunOutcome{}, err
	}
	asset, err := r.Store.FindAssetByName(ctx, ws.ID, "main", job.TargetTable)
	if err != nil {
		return RunOutcome{}, err
	}
	versionID := batch.AssetVersionID
	if len(confirmed.Entries) > 0 && confirmed.Entries[0].AssetVersionID != "" {
		versionID = confirmed.Entries[0].AssetVersionID
	}
	version, err := r.Store.GetAssetVersion(ctx, versionID)
	if err != nil {
		return RunOutcome{}, err
	}
	batch.Stage = "confirmed"
	batch.ProgressRows = batch.RowCount
	batch.FinishedAt = model.NowISO()
	if saved, uerr := r.Store.UpsertSyncBatch(ctx, batch); uerr == nil {
		batch = saved
	}
	if r.OnProgress != nil {
		r.OnProgress(ws.ID, map[string]any{
			"jobId": job.ID, "runKey": runKey, "stage": "confirmed", "status": "confirmed",
			"rows": batch.RowCount, "durationMs": batch.DurationMs, "message": fmt.Sprintf("同步完成，共 %d 行", batch.RowCount),
		})
	}
	// Clean up staged Parquet files after DuckLake commit + control-plane
	// confirmation succeed (keep staging-manifest.json for audit/debug).
	cleanupStagedParquet(filepath.Join(jobRoot, "staging", runKey))
	return RunOutcome{Job: job, Batch: batch, Asset: &asset, Version: &version, Reused: reused}, nil
}

func cleanupStagedParquet(dir string) {
	if dir == "" {
		return
	}
	_ = filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if !d.IsDir() && strings.HasSuffix(strings.ToLower(d.Name()), ".parquet") {
			_ = os.Remove(path)
		}
		return nil
	})
}

func listLocalStaged(jobRoot, runKey string) ([]string, error) {
	dir := filepath.Join(jobRoot, "staging", runKey)
	return ListParquetDir(dir)
}

func ListParquetDir(dir string) ([]string, error) {
	var files []string
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(strings.ToLower(d.Name()), ".parquet") {
			files = append(files, path)
		}
		return nil
	})
	sort.Strings(files)
	return files, err
}
