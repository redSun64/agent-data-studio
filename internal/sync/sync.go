package sync

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/redSun64/agent-data-studio/internal/direct"
	"github.com/redSun64/agent-data-studio/internal/ducklake"
	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/policy"
	"github.com/redSun64/agent-data-studio/internal/runner"
	"github.com/redSun64/agent-data-studio/internal/storage"
	"github.com/redSun64/agent-data-studio/internal/store"
	"github.com/redSun64/agent-data-studio/internal/syncfilter"
)

//go:embed dlt_runner.py
var dltRunnerScript string

type Runner struct {
	Snapshot        *model.SyncJob
	PinRuntimeState bool // True only for retries (pinned start watermark/asset) or isolated backfill copies.
	RunContext      *model.RunContext
	LogicalPeriod    string
	BeforeCommitHook func(stage string)
	SecretDir       string
	Store          *store.Store
	Engine         *engine.Engine
	DataDir        string
	DuckLake       *ducklake.Manager
	TestCrashPoint string
	OnProgress     func(wsID string, ev map[string]any)
}

func (r *Runner) emitProgress(wsID, jobID, runKey, stage, status string, rows int64, started time.Time, msg string) {
	if r.OnProgress == nil {
		return
	}
	ev := map[string]any{
		"jobId": jobID, "runKey": runKey, "stage": stage, "status": status,
		"rows": rows, "durationMs": time.Since(started).Milliseconds(), "message": msg,
	}
	r.OnProgress(wsID, ev)
}

func effectivePrimaryKey(job model.SyncJob) string {
	for _, m := range job.ColumnMappings {
		if m.Enabled && m.Transform != "drop" && strings.EqualFold(m.SourceColumn, job.PrimaryKey) && m.TargetColumn != "" {
			return m.TargetColumn
		}
	}
	return job.PrimaryKey
}

func effectiveCursorField(job model.SyncJob) string {
	for _, m := range job.ColumnMappings {
		if m.Enabled && m.Transform != "drop" && strings.EqualFold(m.SourceColumn, job.CursorField) && m.TargetColumn != "" {
			return m.TargetColumn
		}
	}
	return job.CursorField
}

type RunRequest struct {
	RunKey         string `json:"runKey"`
	BizDate        string `json:"bizDate,omitempty"`
	Timezone       string `json:"timezone,omitempty"`
	TestCrashPoint string `json:"testCrashPoint,omitempty"`
}

type RunOutcome struct {
	Job          model.SyncJob       `json:"job"`
	Batch        model.SyncBatch     `json:"batch"`
	Asset        *model.Asset        `json:"asset,omitempty"`
	Version      *model.AssetVersion `json:"version,omitempty"`
	Reused       bool                `json:"reused"`
	NoNewVersion bool                `json:"noNewVersion,omitempty"`
}

type Manifest struct {
	AssetID      string         `json:"assetId"`
	Version      int            `json:"version"`
	JobID        string         `json:"jobId"`
	RunKey       string         `json:"runKey"`
	SourceTable  string         `json:"sourceTable"`
	StorageMode  string         `json:"storageMode"`
	StorageKind  string         `json:"storageKind"`
	Endpoint     string         `json:"endpoint,omitempty"`
	Bucket       string         `json:"bucket,omitempty"`
	Prefix       string         `json:"prefix,omitempty"`
	Files        []ManifestFile `json:"files"`
	BatchFiles   []ManifestFile `json:"batchFiles,omitempty"`
	PrimaryKey   string         `json:"primaryKey,omitempty"`
	RowCount     int64          `json:"rowCount"`
	Watermark    string         `json:"watermark,omitempty"`
	WatermarkAt  string         `json:"watermarkAt,omitempty"`
	LoadIDs      []string       `json:"loadIds,omitempty"`
	DLTStatePath string         `json:"dltStatePath,omitempty"`
	CreatedAt    string         `json:"createdAt"`
}

type ManifestFile struct {
	Key       string `json:"key,omitempty"`
	Path      string `json:"path,omitempty"`
	LocalPath string `json:"localPath,omitempty"`
	SizeBytes int64  `json:"sizeBytes"`
	SHA256    string `json:"sha256"`
}

func sanitizeName(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "sync"
	}
	return b.String()
}

func (r *Runner) resolveS3(ctx context.Context, job model.SyncJob) (*storage.S3Store, error) {
	if job.StorageMode != "s3" {
		return nil, nil
	}
	access, err := direct.ResolveSecret(job.S3AccessRef, r.secrets(), "")
	if err != nil {
		return nil, err
	}
	secret, err := direct.ResolveSecret(job.S3SecretRef, r.secrets(), "")
	if err != nil {
		return nil, err
	}
	return storage.NewS3(ctx, storage.S3Config{
		Endpoint: job.S3Endpoint, Region: job.S3Region, Bucket: job.S3Bucket,
		PathStyle: job.S3PathStyle, AccessKey: access, SecretKey: secret,
	})
}

func chooseRunKey(store_ *store.Store, ctx context.Context, job model.SyncJob, requested string) (string, model.SyncBatch, bool, error) {
	if strings.TrimSpace(requested) != "" {
		if !safeRunKey(requested) {
			return "", model.SyncBatch{}, false, fmt.Errorf("runKey 仅支持字母、数字、下划线、短横线，长度不超过 96")
		}
		b, err := store_.GetSyncBatchByRunKey(ctx, job.ID, requested)
		if errors.Is(err, store.ErrNotFound) {
			return requested, model.SyncBatch{}, false, nil
		}
		if err != nil {
			return "", model.SyncBatch{}, false, err
		}
		reuse := len(b.Files) > 0
		return requested, b, reuse, nil
	}
	latest, err := store_.GetLatestSyncBatch(ctx, job.ID)
	if err == nil && latest.Status != "confirmed" && len(latest.Files) > 0 {
		return latest.RunKey, latest, true, nil
	}
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return "", model.SyncBatch{}, false, err
	}
	key := fmt.Sprintf("rk-%s-%d", time.Now().UTC().Format("20060102T150405"), time.Now().UnixNano()%1000000)
	return key, model.SyncBatch{}, false, nil
}

func safeRunKey(s string) bool {
	if len(s) == 0 || len(s) > 96 {
		return false
	}
	for _, r := range s {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-') {
			return false
		}
	}
	return true
}

// Run executes (or reuses) one sync batch for a job and publishes the raw asset
// version only after all files and manifest are durably staged.
func (r *Runner) Run(ctx context.Context, wsID, jobID, requestedRunKey string) (RunOutcome, error) {
	job, err := r.Store.GetSyncJob(ctx, wsID, jobID)
	if err != nil {
		return RunOutcome{}, err
	}
	if r.Snapshot != nil {
		liveWatermark := job.ConfirmedWatermark
		liveAssetID := job.CurrentAssetID
		liveBatchID := job.ConfirmedBatchID
		liveBatchKey := job.ConfirmedBatchKey
		livePubID := job.ConfirmedPublicationID
		job = *r.Snapshot
		// T11/A2: Published definition snapshots NEVER override live watermark or
		// currentAssetId unless caller explicitly pinned runtime state (retry/backfill).
		if !r.PinRuntimeState {
			job.ConfirmedWatermark = liveWatermark
			job.CurrentAssetID = liveAssetID
			job.ConfirmedBatchID = liveBatchID
			job.ConfirmedBatchKey = liveBatchKey
			job.ConfirmedPublicationID = livePubID
		}
	}
	ws, err := r.Store.GetWorkspace(ctx, wsID)
	if err != nil {
		return RunOutcome{}, err
	}
	if ws.DuckLakeEnabled && job.StorageMode != "local" {
		return RunOutcome{}, fmt.Errorf("DuckLake 当前仅支持本地 Parquet 存储，请切换为本地 Parquet 或先关闭 DuckLake")
	}
	conn, err := r.Store.GetConnection(ctx, wsID, job.ConnectionID)
	if err != nil {
		return RunOutcome{}, fmt.Errorf("同步任务引用的连接不存在")
	}
	if conn.Purpose != "sync" || !conn.AllowSync || conn.AllowDirectQuery {
		return RunOutcome{}, fmt.Errorf("连接 %s 不是同步入仓用途，禁止用于同步任务", conn.Name)
	}
	if !model.IsSupportedKind(conn.Kind) {
		return RunOutcome{}, fmt.Errorf("当前同步仅支持 PostgreSQL/Kingbase、MySQL/MariaDB/OceanBase 与 SQL Server 源，收到 %s", conn.Kind)
	}
	runKey, batch, reuse, err := chooseRunKey(r.Store, ctx, job, requestedRunKey)
	if err != nil {
		return RunOutcome{}, err
	}
	if ws.DuckLakeEnabled && !reuse {
		if err := r.checkDuckLakeWritable(ctx, ws, ""); err != nil {
			return RunOutcome{}, err
		}
	}
	started := time.Now()
	jobRoot := filepath.Join(r.DataDir, "workspaces", wsID, "sync", job.ID)
	if err := os.MkdirAll(jobRoot, 0o755); err != nil {
		return RunOutcome{}, err
	}
	if reuse && batch.Status == "confirmed" {
		return r.publishStaged(ctx, job, conn, batch, runKey, jobRoot, true)
	}
	if err := r.Store.UpdateSyncJobRuntime(ctx, wsID, job.ID, "running", model.NowISO(), "", "", ""); err != nil {
		return RunOutcome{}, err
	}
	batch.JobID, batch.WorkspaceID = job.ID, wsID
	batch.RunKey = runKey
	if batch.Status == "" {
		batch.Status = "running"
	}
	batch.Stage = "preflight"
	batch.StartedAt = model.NowISO()
	batch.FinishedAt = ""
	batch.ProgressRows = 0
	batch.DurationMs = 0
	batch.StorageMode = job.StorageMode
	if saved, uerr := r.Store.UpsertSyncBatch(ctx, batch); uerr == nil {
		batch = saved
	}
	r.emitProgress(wsID, job.ID, runKey, "preflight", "running", 0, started, "正在校验源连接与凭据…")

	if reuse {
		return r.publishStaged(ctx, job, conn, batch, runKey, jobRoot, true)
	}

	// Stage a fresh batch. A retry with the same run key reuses committed
	// staging files; otherwise remove any partial staging output first.
	localStagingDir := filepath.Join(jobRoot, "staging", runKey)
	s3Prefix := ""
	if job.StorageMode == "local" {
		_ = os.RemoveAll(localStagingDir)
		if err := os.MkdirAll(localStagingDir, 0o755); err != nil {
			return RunOutcome{}, err
		}
	} else {
		s3Prefix = strings.Trim(strings.TrimSpace(job.S3Prefix), "/")
		rel := pathJoin(s3Prefix, "staging", sanitizeName(job.ID), sanitizeName(runKey))
		s3Prefix = rel
		_ = os.RemoveAll(localStagingDir)
		if err := os.MkdirAll(localStagingDir, 0o755); err != nil {
			return RunOutcome{}, err
		}
		if s3clean, err := r.resolveS3(ctx, job); err == nil {
			_ = s3clean.DeletePrefix(ctx, s3Prefix)
		}
	}

	password, err := direct.ResolveConnectionPassword(conn, r.secrets(), "")
	if err != nil {
		r.failBatch(ctx, job, batch, "failed", err.Error(), "")
		return RunOutcome{}, err
	}
	family := model.FamilyOfConnection(conn)
	if family == model.FamilySQLServer && strings.EqualFold(conn.SSLMode, "verify-full") {
		err := fmt.Errorf("SQL Server dlt 同步当前仅支持 disable/prefer/require TLS，暂不支持 verify-full 证书校验；请改用 TLS require 或使用直连验证")
		r.failBatch(ctx, job, batch, "failed", err.Error(), "")
		return RunOutcome{}, err
	}
	if _, preErr := direct.TestConnection(ctx, conn, "", r.secrets(), false); preErr != nil {
		r.emitProgress(wsID, job.ID, runKey, "failed", "failed", 0, started, "源连接预检失败: "+preErr.Error())
		r.failBatch(ctx, job, batch, "failed", "源连接预检失败: "+preErr.Error(), "")
		return RunOutcome{}, preErr
	}
	batch.Stage = "extracting"
	_ = r.Store.UpdateSyncBatchProgress(ctx, batch.ID, "extracting", 0, time.Since(started).Milliseconds())
	r.emitProgress(wsID, job.ID, runKey, "extracting", "running", 0, started, "源连接就绪，开始通过 dlt 抽取数据…")
	bucketURL := "file://" + filepath.ToSlash(localStagingDir)
	env := map[string]string{"ADS_SOURCE_PASSWORD": password, "PYTHONUNBUFFERED": "1"}
	if job.StorageMode == "s3" {
		if job.S3Bucket == "" {
			err := fmt.Errorf("S3 存储需要填写桶名")
			r.failBatch(ctx, job, batch, "failed", err.Error(), "")
			return RunOutcome{}, err
		}
		access, err := direct.ResolveSecret(job.S3AccessRef, r.secrets(), "")
		if err != nil {
			r.failBatch(ctx, job, batch, "failed", err.Error(), "")
			return RunOutcome{}, err
		}
		secret, err := direct.ResolveSecret(job.S3SecretRef, r.secrets(), "")
		if err != nil {
			r.failBatch(ctx, job, batch, "failed", err.Error(), "")
			return RunOutcome{}, err
		}
		bucketURL = "s3://" + job.S3Bucket
		if s3Prefix != "" {
			bucketURL += "/" + s3Prefix
		}
		env["AWS_ACCESS_KEY_ID"] = access
		env["AWS_SECRET_ACCESS_KEY"] = secret
		if job.S3Region != "" {
			env["AWS_DEFAULT_REGION"] = job.S3Region
			env["AWS_REGION"] = job.S3Region
		}
		if job.S3Endpoint != "" {
			env["AWS_ENDPOINT_URL"] = job.S3Endpoint
			env["AWS_ENDPOINT_URL_S3"] = job.S3Endpoint
		}
	}

	pipelineName := "ads_" + sanitizeName(job.ID)
	pipelinesDir := filepath.Join(jobRoot, "pipelines")
	scriptDir, err := os.MkdirTemp("", "ads-dlt-*")
	if err != nil {
		return RunOutcome{}, err
	}
	defer os.RemoveAll(scriptDir)
	scriptPath := filepath.Join(scriptDir, "dlt_runner.py")
	if err := os.WriteFile(scriptPath, []byte(dltRunnerScript), 0o700); err != nil {
		return RunOutcome{}, err
	}
	// Compile active structured filter rule using the immutable RunContext.
	// Parse/compile errors MUST fail loudly — never degrade to a full table scan.
	var compiledFilter *model.CompiledSyncFilter
	if job.FilterStatus == "active" && job.FilterRule != nil {
		var rc model.RunContext
		if r.RunContext != nil {
			rc = *r.RunContext
		} else {
			var rcErr error
			rc, rcErr = syncfilter.BuildRunContext(time.Now().UTC(), "Asia/Shanghai", "", 0)
			if rcErr != nil {
				r.failBatch(ctx, job, batch, "failed", "构建运行上下文失败: "+rcErr.Error(), "")
				return RunOutcome{}, rcErr
			}
		}
		var cols []model.Column
		for _, t := range conn.Tables {
			if strings.EqualFold(t.Schema, job.SourceSchema) && strings.EqualFold(t.Name, job.SourceTable) {
				cols = t.Columns
				break
			}
		}
		var fErr error
		compiledFilter, fErr = syncfilter.Compile(job.FilterRule, cols, family, rc)
		if fErr != nil {
			err := fmt.Errorf("同步过滤条件编译失败（已阻止退化为全表扫描）: %w", fErr)
			r.failBatch(ctx, job, batch, "failed", err.Error(), "")
			return RunOutcome{}, err
		}
	}

	cfg := map[string]any{
		"host": conn.Host, "port": conn.Port, "database": conn.Database, "username": conn.Username,
		"family": family, "dialect": conn.Dialect, "ssl_mode": conn.SSLMode, "query_timeout": conn.QueryTimeoutSec,
		"source_schema": job.SourceSchema, "source_table": job.SourceTable,
		"primary_key": job.PrimaryKey, "cursor_field": job.CursorField, "mode": job.Mode,
		"watermark":       job.ConfirmedWatermark,
		"pipeline_name":   pipelineName, "pipelines_dir": pipelinesDir,
		"bucket_url":      bucketURL, "dataset_name": "data",
		"resource_name":   job.TargetTable,
		"column_mappings": job.ColumnMappings,
	}
	if compiledFilter != nil && compiledFilter.SQL != "" {
		cfg["filter_sql"] = compiledFilter.SQL
		cfg["filter_params"] = compiledFilter.NamedArgs
		cfg["filter_param_types"] = compiledFilter.ArgTypes
	}
	cfgBytes, _ := json.MarshalIndent(cfg, "", "  ")
	cfgPath := filepath.Join(scriptDir, "config.json")
	if err := os.WriteFile(cfgPath, cfgBytes, 0o600); err != nil {
		return RunOutcome{}, err
	}
	py := os.Getenv("ADS_PYTHON_BIN")
	if py == "" {
		py = "python3"
	}
	var lastRows int64
	lastPush := time.Now()
	onLine := func(line string) {
		if idx := strings.Index(line, "ADS_DLT_PROGRESS "); idx >= 0 {
			var p struct {
				Rows int64 `json:"rows"`
			}
			if json.Unmarshal([]byte(strings.TrimSpace(line[idx+len("ADS_DLT_PROGRESS "):])), &p) == nil {
				lastRows = p.Rows
				if time.Since(lastPush) >= 400*time.Millisecond || lastRows <= 1000 {
					lastPush = time.Now()
					_ = r.Store.UpdateSyncBatchProgress(ctx, batch.ID, "extracting", lastRows, time.Since(started).Milliseconds())
					r.emitProgress(wsID, job.ID, runKey, "extracting", "running", lastRows, started, fmt.Sprintf("已抽取 %d 行…", lastRows))
				}
			}
		}
	}
	runnerRes := runner.RunStream(ctx, 10*time.Minute, scriptDir, runner.SafeEnv(env), onLine, py, scriptPath, cfgPath)
	logText := runner.Redact(strings.TrimSpace(runnerRes.Stdout+"\n"+runnerRes.Stderr), []string{password, env["AWS_SECRET_ACCESS_KEY"]})
	if runnerRes.ExitCode != 0 {
		if ctx.Err() != nil {
			msg := "同步任务已被用户中止"
			return r.finishFailed(context.Background(), job, batch, "canceled", msg, logText, jobRoot)
		}
		msg := fmt.Sprintf("dlt 同步失败（退出码 %d）: %s", runnerRes.ExitCode, lastLines(logText, 2000))
		return r.finishFailed(ctx, job, batch, "failed", msg, logText, jobRoot)
	}
	batch.Stage = "staging"
	batch.ProgressRows = lastRows
	_ = r.Store.UpdateSyncBatchProgress(ctx, batch.ID, "staging", lastRows, time.Since(started).Milliseconds())
	r.emitProgress(wsID, job.ID, runKey, "staging", "running", lastRows, started, "抽取完成，正在校验 Parquet 暂存文件…")
	loadIDs, dltStatePath := parseDLTSummary(runnerRes.Stdout, pipelinesDir, pipelineName)

	// Collect staging files.
	var stagedFiles []model.SyncFile
	var localFiles []string
	if job.StorageMode == "local" {
		files, err := storage.ListParquet(localStagingDir)
		if err != nil {
			return r.finishFailed(ctx, job, batch, "failed", err.Error(), logText, jobRoot)
		}
		for _, f := range files {
			st, _ := os.Stat(f)
			stagedFiles = append(stagedFiles, model.SyncFile{Path: f, SizeBytes: st.Size()})
			localFiles = append(localFiles, f)
		}
	} else {
		s3, err := r.resolveS3(ctx, job)
		if err != nil {
			return r.finishFailed(ctx, job, batch, "failed", err.Error(), logText, jobRoot)
		}
		objs, err := s3.List(ctx, s3Prefix)
		if err != nil {
			return r.finishFailed(ctx, job, batch, "failed", "列举 S3 暂存文件失败: "+err.Error(), logText, jobRoot)
		}
		mirrorDir := filepath.Join(localStagingDir, "remote")
		for i, obj := range objs {
			if !strings.HasSuffix(strings.ToLower(obj.Key), ".parquet") {
				continue
			}
			base := fmt.Sprintf("%03d_%s", i, filepath.Base(obj.Key))
			localPath := filepath.Join(mirrorDir, base)
			if err := s3.Download(ctx, obj.Key, localPath); err != nil {
				return r.finishFailed(ctx, job, batch, "failed", "下载 S3 暂存文件失败: "+err.Error(), logText, jobRoot)
			}
			st, _ := os.Stat(localPath)
			stagedFiles = append(stagedFiles, model.SyncFile{Path: localPath, Key: obj.Key, SizeBytes: st.Size()})
			localFiles = append(localFiles, localPath)
		}
	}
	if len(stagedFiles) == 0 {
		rowsYielded := parseDLTRowsYielded(runnerRes.Stdout)
		if rowsYielded == 0 && (compiledFilter != nil || (job.Mode == "incremental" && job.ConfirmedWatermark != "")) {
			// A5: Distinguish full overwrite vs incremental zero-row behavior!
			// Full overwrite with 0 rows when an existing asset already has data MUST NOT
			// silently mark success or let downstream mistake stale data as a new version.
			if job.Mode == "full" && job.CurrentAssetID != "" {
				msg := "全量覆盖匹配 0 行，已阻止误复用旧版本（请核查过滤条件或确认业务日数据是否存在）"
				return r.finishFailed(ctx, job, batch, "publish_blocked", msg, logText, jobRoot)
			}
			// Incremental (or first-time) empty batch: succeed as no-op with NO new asset
			// version stamped onto the batch, and DO NOT advance confirmed watermark.
			batch.Status = "confirmed"
			batch.Stage = "confirmed"
			batch.FinishedAt = model.NowISO()
			batch.RowCount = 0
			batch.NoNewVersion = true
			batch.AssetVersionID = ""
			batch.ProgressRows = 0
			batch.DurationMs = time.Since(started).Milliseconds()
			batch.WatermarkStart = job.ConfirmedWatermark
			batch.WatermarkEnd = job.ConfirmedWatermark
			batch.LogText = logText
			batch.Error = ""
			if saved, uerr := r.Store.UpsertSyncBatch(ctx, batch); uerr == nil {
				batch = saved
			}
			_ = r.Store.UpdateSyncJobRuntime(ctx, wsID, job.ID, "success", model.NowISO(), "", "", "")
			r.emitProgress(wsID, job.ID, runKey, "confirmed", "confirmed", 0, started, "本批次匹配 0 行（未产生新版本，未推进水位）")
			var asset *model.Asset
			if job.CurrentAssetID != "" {
				if a, aerr := r.Store.GetAsset(ctx, wsID, job.CurrentAssetID); aerr == nil {
					asset = &a
				}
			}
			updatedJob, _ := r.Store.GetSyncJob(ctx, wsID, job.ID)
			return RunOutcome{Job: updatedJob, Batch: batch, Asset: asset, Version: nil, Reused: false, NoNewVersion: true}, nil
		}
		msg := "dlt 未生成 Parquet 文件（源表可能无数据或抽取失败）"
		return r.finishFailed(ctx, job, batch, "failed", msg, logText, jobRoot)
	}
	batch.Files = stagedFiles
	batch.StagingPath = localStagingDir
	if job.StorageMode == "s3" {
		batch.StagingPath = s3Prefix
	}
	batch.DLTStatePath = dltStatePath
	batch.LogText = logText
	batch.Status = "staged"
	batch.WatermarkStart = job.ConfirmedWatermark
	// Compute watermark end from staged snapshot using mapped cursor column name.
	effCursor := effectiveCursorField(job)
	if effCursor != "" && len(localFiles) > 0 {
		wm, err := r.Engine.ScalarString(ctx, localFiles, `MAX("`+strings.ReplaceAll(effCursor, `"`, `""`)+`")`)
		if err == nil && wm != "" && wm != "<nil>" {
			batch.WatermarkEnd = wm
		}
	}
	batch.RowCount = 0
	if _, _, count, err := r.Engine.InspectParquetFiles(ctx, localFiles, 1); err == nil {
		batch.RowCount = count
	}
	batch.ProgressRows = batch.RowCount
	batch.DurationMs = time.Since(started).Milliseconds()
	batch.Stage = "publishing"
	batch, err = r.Store.UpsertSyncBatch(ctx, batch)
	if err != nil {
		return RunOutcome{}, err
	}
	r.emitProgress(wsID, job.ID, runKey, "publishing", "running", batch.RowCount, started, fmt.Sprintf("Parquet 校验通过（%d 行），正在发布到 DuckLake…", batch.RowCount))
	// Persist manifest to staging before publish.
	_ = writeStagingManifest(localStagingDir, map[string]any{
		"jobId": job.ID, "runKey": runKey, "storageMode": job.StorageMode, "files": stagedFiles,
		"loadIds": loadIDs, "rowCount": batch.RowCount, "watermarkEnd": batch.WatermarkEnd, "createdAt": model.NowISO(),
	})
	_ = elapsedSince(started)
	_ = r.Store.UpdateSyncJobRuntime(ctx, wsID, job.ID, "running", model.NowISO(), "", "", "")
	_ = loadIDs
	return r.publishStaged(ctx, job, conn, batch, runKey, jobRoot, false)
}

func elapsedSince(t time.Time) time.Duration { return time.Since(t) }

func pathJoin(parts ...string) string {
	out := []string{}
	for _, p := range parts {
		p = strings.Trim(p, "/")
		if p != "" {
			out = append(out, p)
		}
	}
	return strings.Join(out, "/")
}

func lastLines(text string, max int) string {
	if len(text) <= max {
		return text
	}
	return text[len(text)-max:]
}

func parseDLTRowsYielded(stdout string) int64 {
	for _, line := range strings.Split(stdout, "\n") {
		idx := strings.Index(line, "ADS_DLT_RESULT ")
		if idx < 0 {
			continue
		}
		var parsed struct {
			RowsYielded int64 `json:"rows_yielded"`
		}
		if json.Unmarshal([]byte(strings.TrimSpace(line[idx+len("ADS_DLT_RESULT "):])), &parsed) == nil {
			return parsed.RowsYielded
		}
	}
	return -1
}

func parseDLTSummary(stdout, pipelinesDir, pipelineName string) ([]string, string) {
	statePath := filepath.Join(pipelinesDir, pipelineName, "state.json")
	for _, line := range strings.Split(stdout, "\n") {
		idx := strings.Index(line, "ADS_DLT_RESULT ")
		if idx < 0 {
			continue
		}
		var parsed struct {
			LoadPackages []struct {
				LoadID string `json:"load_id"`
			} `json:"load_packages"`
			StatePath string `json:"state_path"`
		}
		if json.Unmarshal([]byte(strings.TrimSpace(line[idx+len("ADS_DLT_RESULT "):])), &parsed) == nil {
			var ids []string
			for _, p := range parsed.LoadPackages {
				if p.LoadID != "" {
					ids = append(ids, p.LoadID)
				}
			}
			if parsed.StatePath != "" {
				statePath = parsed.StatePath
			}
			return ids, statePath
		}
	}
	return nil, statePath
}

func writeStagingManifest(dir string, v any) error {
	b, _ := json.MarshalIndent(v, "", "  ")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "staging-manifest.json"), b, 0o644)
}

func (r *Runner) finishFailed(ctx context.Context, job model.SyncJob, batch model.SyncBatch, status, errMsg, logText, jobRoot string) (RunOutcome, error) {
	batch.Status = status
	batch.Stage = "failed"
	batch.FinishedAt = model.NowISO()
	batch.Error = errMsg
	batch.LogText = logText
	if saved, err := r.Store.UpsertSyncBatch(ctx, batch); err == nil {
		batch = saved
	}
	_ = r.Store.UpdateSyncJobRuntime(ctx, job.WorkspaceID, job.ID, status, model.NowISO(), errMsg, "", "")
	if status != "canceled" {
		status = "failed"
	}
	r.emitProgress(job.WorkspaceID, job.ID, batch.RunKey, status, status, batch.ProgressRows, time.Now(), errMsg)
	return RunOutcome{Job: job, Batch: batch}, fmt.Errorf("%s", errMsg)
}

func (r *Runner) failBatch(ctx context.Context, job model.SyncJob, batch model.SyncBatch, status, errMsg, logText string) {
	batch.Status, batch.Stage, batch.FinishedAt, batch.Error, batch.LogText = status, status, model.NowISO(), errMsg, logText
	_, _ = r.Store.UpsertSyncBatch(ctx, batch)
	_ = r.Store.UpdateSyncJobRuntime(ctx, job.WorkspaceID, job.ID, status, model.NowISO(), errMsg, "", "")
	r.emitProgress(job.WorkspaceID, job.ID, batch.RunKey, status, status, batch.ProgressRows, time.Now(), errMsg)
}

func (r *Runner) publishStaged(ctx context.Context, job model.SyncJob, conn model.Connection, batch model.SyncBatch, runKey, jobRoot string, reused bool) (RunOutcome, error) {
	if batch.Status == "confirmed" && batch.AssetVersionID != "" {
		var asset *model.Asset
		var version *model.AssetVersion
		if existing, err := r.Store.FindAssetByName(ctx, job.WorkspaceID, "main", job.TargetTable); err == nil {
			asset = &existing
			if v, err := r.Store.GetAssetVersion(ctx, batch.AssetVersionID); err == nil {
				version = &v
			}
		}
		return RunOutcome{Job: job, Batch: batch, Asset: asset, Version: version, Reused: true}, nil
	}
	if len(batch.Files) == 0 {
		// Re-resolve local files if the batch was staged without mirror info.
		if files, err := storage.ListParquet(filepath.Join(jobRoot, "staging", runKey)); err == nil && len(files) > 0 {
			for _, f := range files {
				st, _ := os.Stat(f)
				batch.Files = append(batch.Files, model.SyncFile{Path: f, SizeBytes: st.Size()})
			}
		}
	}
	ws, werr := r.Store.GetWorkspace(ctx, job.WorkspaceID)
	if werr != nil {
		return RunOutcome{}, werr
	}
	if ws.DuckLakeEnabled {
		return r.publishStagedDuckLake(ctx, ws, job, conn, batch, runKey, jobRoot, reused)
	}
	if len(batch.Files) == 0 {
		msg := "暂存批次缺少文件清单，请重新运行同步"
		return r.finishFailed(ctx, job, batch, "failed", msg, batch.LogText, jobRoot)
	}
	localFiles := make([]string, 0, len(batch.Files))
	for _, f := range batch.Files {
		if _, err := os.Stat(f.Path); err != nil {
			msg := "暂存文件不存在（可能已被清理）: " + filepath.Base(f.Path)
			return r.finishFailed(ctx, job, batch, "failed", msg, batch.LogText, jobRoot)
		}
		localFiles = append(localFiles, f.Path)
	}

	// Determine target asset (raw table) by name; stable asset id when updating.
	existing, findErr := r.Store.FindAssetByName(ctx, job.WorkspaceID, "main", job.TargetTable)
	exists := findErr == nil
	if findErr != nil && !errors.Is(findErr, store.ErrNotFound) {
		return RunOutcome{}, findErr
	}
	if exists && existing.Origin != "pipeline" && existing.Origin != "file" {
		return r.finishFailed(ctx, job, batch, "failed", fmt.Sprintf("目标表 %s 已被 %s 来源占用，请更换目标表名", job.TargetTable, existing.Origin), batch.LogText, jobRoot)
	}
	// Crash recovery: if a previous attempt already published the immutable
	// version for this run key but died before confirming the batch, reuse it
	// instead of creating a duplicate version.
	if exists && runKey != "" {
		if existingVer, verr := r.Store.FindAssetVersionByRunKey(ctx, job.WorkspaceID, existing.ID, runKey); verr == nil {
			watermark := job.ConfirmedWatermark
			if job.Mode == "incremental" && batch.WatermarkEnd != "" && batch.WatermarkEnd != "<nil>" {
				watermark = batch.WatermarkEnd
			}
			batch.Status = "confirmed"
			batch.Error = ""
			batch.AssetVersionID = existingVer.ID
			batch.RowCount = existingVer.RowCount
			if err := r.Store.ConfirmSyncBatch(ctx, batch, watermark, existing.ID); err != nil {
				return RunOutcome{}, err
			}
			job, _ = r.Store.GetSyncJob(ctx, job.WorkspaceID, job.ID)
			return RunOutcome{Job: job, Batch: batch, Asset: &existing, Version: &existingVer, Reused: true}, nil
		}
	}
	assetID := ""
	if exists {
		assetID = existing.ID
	} else {
		assetID = store.NewID("asset")
	}
	nextVersion := 1
	if exists {
		nextVersion = existing.CurrentVersion + 1
	}
	versionDir := filepath.Join(r.DataDir, "workspaces", job.WorkspaceID, "assets", assetID, fmt.Sprintf("v%d", nextVersion))
	if err := os.MkdirAll(versionDir, 0o755); err != nil {
		return RunOutcome{}, err
	}
	manifest := Manifest{
		AssetID: assetID, Version: nextVersion, JobID: job.ID, RunKey: runKey,
		SourceTable: job.SourceSchema + "." + job.SourceTable, StorageMode: job.StorageMode,
		StorageKind: job.StorageMode, Watermark: batch.WatermarkEnd, WatermarkAt: model.NowISO(),
		DLTStatePath: batch.DLTStatePath, CreatedAt: model.NowISO(), PrimaryKey: job.PrimaryKey,
	}
	manifest.LoadIDs = parseLoadIDsFromLog(batch.LogText)
	var s3 *storage.S3Store
	if job.StorageMode == "s3" {
		var err error
		s3, err = r.resolveS3(ctx, job)
		if err != nil {
			return r.finishFailed(ctx, job, batch, "failed", err.Error(), batch.LogText, jobRoot)
		}
		manifest.Endpoint = job.S3Endpoint
		manifest.Bucket = job.S3Bucket
		manifest.Prefix = pathJoin(strings.Trim(job.S3Prefix, "/"), "workspaces", job.WorkspaceID, "assets", assetID, fmt.Sprintf("v%d", nextVersion))
	}
	// Publish the full raw state snapshot. Incremental batches overlay the
	// previous published snapshot by primary key; full loads replace it.
	snapshotPath := filepath.Join(versionDir, "data.parquet")
	var sizeBytes int64
	var err error
	if exists && job.Mode != "full" {
		prevVersion, verr := r.Store.GetAssetVersion(ctx, existing.CurrentVersionID)
		if verr != nil {
			_ = os.RemoveAll(versionDir)
			return r.finishFailed(ctx, job, batch, "failed", "读取上一已发布版本失败: "+verr.Error(), batch.LogText, jobRoot)
		}
		prevFiles := prevVersion.Files
		if len(prevFiles) == 0 && prevVersion.StoragePath != "" {
			prevFiles = []string{prevVersion.StoragePath}
		}
		sizeBytes, err = r.Engine.MergeSnapshot(ctx, prevFiles, localFiles, job.PrimaryKey, snapshotPath)
	} else {
		sizeBytes, err = r.Engine.ConsolidateParquet(ctx, localFiles, snapshotPath)
	}
	if err != nil {
		_ = os.RemoveAll(versionDir)
		return r.finishFailed(ctx, job, batch, "failed", "生成快照失败: "+err.Error(), batch.LogText, jobRoot)
	}
	cols, samples, totalRows, err := r.Engine.InspectParquetFiles(ctx, []string{snapshotPath}, 100)
	if err != nil {
		_ = os.RemoveAll(versionDir)
		return r.finishFailed(ctx, job, batch, "failed", "检查快照失败: "+err.Error(), batch.LogText, jobRoot)
	}
	sum, _ := fileSHA256(snapshotPath)
	canonical := ManifestFile{Path: "data.parquet", LocalPath: snapshotPath, SizeBytes: sizeBytes, SHA256: sum}
	if s3 != nil {
		key := pathJoin(manifest.Prefix, "data.parquet")
		if err := s3.PutFile(ctx, key, snapshotPath); err != nil {
			_ = os.RemoveAll(versionDir)
			return r.finishFailed(ctx, job, batch, "failed", "上传 S3 快照失败: "+err.Error(), batch.LogText, jobRoot)
		}
		canonical.Key = key
	}
	manifest.Files = []ManifestFile{canonical}
	for _, f := range batch.Files {
		bf := ManifestFile{SizeBytes: f.SizeBytes}
		if job.StorageMode == "s3" {
			bf.Key = f.Key
		} else {
			bf.Path = f.Path
		}
		if f.Path != "" {
			if bs, err := fileSHA256(f.Path); err == nil {
				bf.SHA256 = bs
			}
		}
		manifest.BatchFiles = append(manifest.BatchFiles, bf)
	}
	manifest.RowCount = totalRows
	manifestBytes, _ := json.MarshalIndent(manifest, "", "  ")
	manifestPath := filepath.Join(versionDir, "manifest.json")
	_ = os.WriteFile(manifestPath, manifestBytes, 0o644)
	if s3 != nil {
		if err := s3.PutBytes(ctx, pathJoin(manifest.Prefix, "manifest.json"), manifestBytes); err != nil {
			_ = os.RemoveAll(versionDir)
			return r.finishFailed(ctx, job, batch, "failed", "写入 S3 manifest 失败: "+err.Error(), batch.LogText, jobRoot)
		}
	}
	batch.ManifestPath = manifestPath

	// Breaking schema change guard before pointer switch.
	if exists {
		if issues := policy.BreakingColumns(existing.Columns, cols); len(issues) > 0 {
			tools, _ := r.Store.ListTools(ctx, job.WorkspaceID)
			affected := policy.AffectedTools(tools, existing.Name)
			msg := "发布被阻断：检测到破坏性字段变更（" + strings.Join(issues, "；") + "）"
			if len(affected) > 0 {
				msg += "；受影响工具: " + strings.Join(affected, ", ")
			}
			batch.Status = "publish_blocked"
			batch.Error = msg
			batch.RowCount = totalRows
			_, _ = r.Store.UpsertSyncBatch(ctx, batch)
			_ = r.Store.UpdateSyncJobRuntime(ctx, job.WorkspaceID, job.ID, "failed", model.NowISO(), msg, "", "")
			return RunOutcome{Job: job, Batch: batch}, fmt.Errorf("%s", msg)
		}
	}
	version := model.AssetVersion{
		WorkspaceID: job.WorkspaceID, StoragePath: snapshotPath, Files: []string{snapshotPath},
		Manifest: manifestBytes, StorageKind: job.StorageMode, RowCount: totalRows, SizeBytes: sizeBytes,
		Columns: cols, SampleRows: samples,
	}
	var savedAsset model.Asset
	var savedVersion model.AssetVersion
	if !exists {
		savedAsset, err = r.Store.CreateAssetWithVersion(ctx, model.Asset{
			ID: assetID, WorkspaceID: job.WorkspaceID, Name: job.TargetTable, Schema: "main",
			ConnectionID: model.LocalConnectionID, StorageEngine: "duckdb", Dialect: "duckdb",
			Origin: "pipeline", SourceJobID: job.ID, Description: fmt.Sprintf("同步入仓自 %s.%s", job.SourceSchema, job.SourceTable),
			Folder: "ODS / 贴源层",
		}, version)
		if err != nil {
			_ = os.RemoveAll(versionDir)
			return r.finishFailed(ctx, job, batch, "failed", err.Error(), batch.LogText, jobRoot)
		}
		v, _ := r.Store.GetAssetVersion(ctx, savedAsset.CurrentVersionID)
		savedVersion = v
	} else {
		savedVersion, err = r.Store.AddAssetVersion(ctx, assetID, version, nil, nil)
		if err != nil {
			_ = os.RemoveAll(versionDir)
			return r.finishFailed(ctx, job, batch, "failed", err.Error(), batch.LogText, jobRoot)
		}
		savedAsset, _ = r.Store.GetAsset(ctx, job.WorkspaceID, assetID)
	}
	// Confirm batch and advance watermark only after raw asset pointer switch.
	watermark := job.ConfirmedWatermark
	if job.Mode == "incremental" && batch.WatermarkEnd != "" && batch.WatermarkEnd != "<nil>" {
		watermark = batch.WatermarkEnd
	}
	batch.Status = "confirmed"
	batch.Error = ""
	batch.AssetVersionID = savedVersion.ID
	batch.RowCount = totalRows
	if err := r.Store.ConfirmSyncBatch(ctx, batch, watermark, savedAsset.ID); err != nil {
		return RunOutcome{}, err
	}
	job, _ = r.Store.GetSyncJob(ctx, job.WorkspaceID, job.ID)
	return RunOutcome{Job: job, Batch: batch, Asset: &savedAsset, Version: &savedVersion, Reused: reused}, nil
}

func parseLoadIDsFromLog(logText string) []string {
	var ids []string
	for _, line := range strings.Split(logText, "\n") {
		idx := strings.Index(line, "ADS_DLT_RESULT ")
		if idx < 0 {
			continue
		}
		var parsed struct {
			LoadPackages []struct {
				LoadID string `json:"load_id"`
			} `json:"load_packages"`
		}
		if json.Unmarshal([]byte(strings.TrimSpace(line[idx+len("ADS_DLT_RESULT "):])), &parsed) == nil {
			for _, p := range parsed.LoadPackages {
				if p.LoadID != "" {
					ids = append(ids, p.LoadID)
				}
			}
		}
	}
	return ids
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (r *Runner) secrets() string {
	if r.SecretDir != "" {
		return r.SecretDir
	}
	return r.DataDir
}
