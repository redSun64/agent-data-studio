package api

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/store"
	"github.com/redSun64/agent-data-studio/internal/sync"
)

func validSQLIdent(s string) bool {
	if s == "" || len(s) > 128 {
		return false
	}
	for i, r := range s {
		if i == 0 {
			if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_') {
				return false
			}
		} else if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_') {
			return false
		}
	}
	return true
}

// validSourceIdent allows hyphens and '$' in external source schema/database
// and table names (e.g. MySQL databases like "geek-special-job"). All SQL
// construction quotes identifiers using the dialect's quote character.
func validSourceIdent(s string) bool {
	if s == "" || len(s) > 128 {
		return false
	}
	for i, r := range s {
		isAlnumOrUnderscore := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_'
		if i == 0 {
			if !isAlnumOrUnderscore {
				return false
			}
		} else if !(isAlnumOrUnderscore || r == '-' || r == '$') {
			return false
		}
	}
	return true
}

func applySyncSchemaDefault(j *model.SyncJob, conn model.Connection) {
	family := model.FamilyOfConnection(conn)
	def := model.DefaultSchemaFor(conn)
	s := strings.TrimSpace(j.SourceSchema)
	if family == model.FamilyMySQL && (s == "" || strings.EqualFold(s, "public")) {
		if def != "" {
			s = def
		} else if strings.TrimSpace(conn.Schema) != "" {
			s = strings.TrimSpace(conn.Schema)
		}
	}
	if s == "" {
		s = def
	}
	j.SourceSchema = s
}

func validateSyncJob(j model.SyncJob, conn model.Connection) error {
	if strings.TrimSpace(j.Name) == "" || len(j.Name) > 96 {
		return errors.New("请填写同步任务名称（不超过 96 个字符）")
	}
	if !validSourceIdent(j.SourceTable) {
		return errors.New("源表名必须是合法标识符")
	}
	if !validSourceIdent(j.SourceSchema) {
		if model.FamilyOfConnection(conn) == model.FamilyMySQL {
			return errors.New("MySQL 同步任务的源 Schema 即源数据库名，仅支持字母、数字、下划线、短横线与 $")
		}
		return errors.New("源 Schema 仅支持字母、数字、下划线、短横线与 $")
	}
	if !validSQLIdent(j.TargetTable) {
		return errors.New("目标表名必须是合法标识符")
	}
	if !validSQLIdent(j.PrimaryKey) {
		return errors.New("主键字段必须是合法标识符")
	}
	if j.Mode != "full" && j.Mode != "incremental" {
		return errors.New("同步模式必须是 full 或 incremental")
	}
	if j.Mode == "incremental" {
		if !validSQLIdent(j.CursorField) {
			return errors.New("增量模式必须指定合法的水位游标字段")
		}
	}
	if j.StorageMode == "" {
		j.StorageMode = "local"
	}
	if j.StorageMode != "local" && j.StorageMode != "s3" {
		return errors.New("存储模式必须是 local 或 s3")
	}
	if j.StorageMode == "s3" {
		if strings.TrimSpace(j.S3Bucket) == "" {
			return errors.New("S3 存储必须填写桶名")
		}
		if j.S3AccessRef == "" || j.S3SecretRef == "" {
			return errors.New("S3 存储必须提供访问凭据引用")
		}
	}
	for _, ref := range []string{j.S3AccessRef, j.S3SecretRef} {
		if ref != "" && !strings.HasPrefix(ref, "env:") && !strings.HasPrefix(ref, "secret://") {
			return errors.New("S3 凭据只能保存 env: 或 secret:// 引用")
		}
	}
	if len(j.ColumnMappings) > 0 {
		seen := map[string]bool{}
		kept := 0
		for _, m := range j.ColumnMappings {
			if !m.Enabled || m.Transform == "drop" {
				continue
			}
			src := strings.TrimSpace(m.SourceColumn)
			dst := strings.TrimSpace(m.TargetColumn)
			if dst == "" {
				dst = src
			}
			if !validSQLIdent(src) {
				return errors.New("字段映射源列名非法: " + src)
			}
			if !validSQLIdent(dst) {
				return errors.New("字段映射目标列名非法: " + dst)
			}
			k := strings.ToLower(dst)
			if seen[k] {
				return errors.New("字段映射存在重复的目标列名: " + dst)
			}
			seen[k] = true
			kept++
		}
		if kept == 0 {
			return errors.New("字段映射至少需要保留一列")
		}
	}
	return nil
}

func (s *Server) syncRunner() *sync.Runner {
	return &sync.Runner{
		Store: s.store, Engine: s.engine, DataDir: s.cfg.DataDir, DuckLake: s.duckLake,
		OnProgress: func(wsID string, ev map[string]any) {
			s.hub.Publish(wsID, "sync_progress", ev)
		},
	}
}

func (s *Server) handleListSyncJobs(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	jobs, err := s.store.ListSyncJobs(r.Context(), ws.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"syncJobs": jobs})
}

func (s *Server) handleGetSyncJob(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	j, err := s.store.GetSyncJob(r.Context(), ws.ID, chi.URLParam(r, "jobId"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "同步任务不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, j)
}

func (s *Server) handleCreateSyncJob(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	var j model.SyncJob
	if err := decodeJSON(r, &j); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	j.WorkspaceID = ws.ID
	j.ID = ""
	if j.Mode == "" {
		j.Mode = "incremental"
	}
	if j.TargetTable == "" {
		j.TargetTable = j.SourceTable
	}
	if j.Name == "" {
		j.Name = j.TargetTable + "_sync"
	}
	conn, err := s.store.GetConnection(r.Context(), ws.ID, j.ConnectionID)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "同步任务引用的连接不存在")
		return
	}
	if conn.Purpose != "sync" || !conn.AllowSync || conn.AllowDirectQuery {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "同步任务只能使用同步入仓用途的连接（分析直连连接禁止同步）")
		return
	}
	if !model.IsSupportedKind(conn.Kind) {
		writeError(w, http.StatusUnprocessableEntity, "unsupported", "当前同步仅支持 PostgreSQL/Kingbase、MySQL/MariaDB/OceanBase 与 SQL Server 源")
		return
	}
	if model.FamilyOfConnection(conn) == model.FamilySQLServer && strings.EqualFold(conn.SSLMode, "verify-full") {
		writeError(w, http.StatusUnprocessableEntity, "unsupported", "SQL Server dlt 同步当前仅支持 disable/prefer/require TLS，verify-full 暂未打通；请改用 require 或使用直连验证")
		return
	}
	applySyncSchemaDefault(&j, conn)
	if err := validateSyncJob(j, conn); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	if ws.DuckLakeEnabled && j.StorageMode != "local" {
		writeError(w, http.StatusUnprocessableEntity, "unsupported", "DuckLake 当前仅支持本地 Parquet 存储，请切换为本地 Parquet 或先关闭 DuckLake")
		return
	}
	saved, err := s.store.CreateSyncJob(r.Context(), j)
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "conflict", "同步任务名称已存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "create_sync_job", saved.Name, 0, "新建同步任务 "+saved.SourceSchema+"."+saved.SourceTable)
	writeJSON(w, http.StatusCreated, saved)
}

func (s *Server) handleUpdateSyncJob(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "jobId")
	existing, err := s.store.GetSyncJob(r.Context(), ws.ID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "同步任务不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	var j model.SyncJob
	if err := decodeJSON(r, &j); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	j.ID, j.WorkspaceID = id, ws.ID
	if j.Name == "" {
		j.Name = existing.Name
	}
	if j.ConnectionID == "" {
		j.ConnectionID = existing.ConnectionID
	}
	if j.SourceSchema == "" {
		j.SourceSchema = existing.SourceSchema
	}
	if j.SourceTable == "" {
		j.SourceTable = existing.SourceTable
	}
	if j.TargetTable == "" {
		j.TargetTable = existing.TargetTable
	}
	if j.PrimaryKey == "" {
		j.PrimaryKey = existing.PrimaryKey
	}
	if j.Mode == "" {
		j.Mode = existing.Mode
	}
	if j.StorageMode == "" {
		j.StorageMode = existing.StorageMode
	}
	if j.CursorField == "" {
		j.CursorField = existing.CursorField
	}
	if j.S3Endpoint == "" {
		j.S3Endpoint = existing.S3Endpoint
	}
	if j.S3Bucket == "" {
		j.S3Bucket = existing.S3Bucket
	}
	if j.S3Prefix == "" {
		j.S3Prefix = existing.S3Prefix
	}
	if j.S3Region == "" {
		j.S3Region = existing.S3Region
	}
	if j.S3AccessRef == "" {
		j.S3AccessRef = existing.S3AccessRef
	}
	if j.S3SecretRef == "" {
		j.S3SecretRef = existing.S3SecretRef
	}
	if !j.S3PathStyle {
		j.S3PathStyle = existing.S3PathStyle
	}
	if j.Revision > 0 && j.Revision < existing.Revision {
		writeError(w, http.StatusConflict, "revision_conflict", "同步任务已被更新，请刷新后重试")
		return
	}
	conn, err := s.store.GetConnection(r.Context(), ws.ID, j.ConnectionID)
	if err != nil || conn.Purpose != "sync" || !conn.AllowSync || conn.AllowDirectQuery {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "同步任务只能使用同步入仓用途的连接")
		return
	}
	if !model.IsSupportedKind(conn.Kind) {
		writeError(w, http.StatusUnprocessableEntity, "unsupported", "当前同步仅支持 PostgreSQL/Kingbase、MySQL/MariaDB/OceanBase 与 SQL Server 源")
		return
	}
	if model.FamilyOfConnection(conn) == model.FamilySQLServer && strings.EqualFold(conn.SSLMode, "verify-full") {
		writeError(w, http.StatusUnprocessableEntity, "unsupported", "SQL Server dlt 同步当前仅支持 disable/prefer/require TLS，verify-full 暂未打通；请改用 require 或使用直连验证")
		return
	}
	applySyncSchemaDefault(&j, conn)
	if err := validateSyncJob(j, conn); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	if ws.DuckLakeEnabled && j.StorageMode != "local" {
		writeError(w, http.StatusUnprocessableEntity, "unsupported", "DuckLake 当前仅支持本地 Parquet 存储，请切换为本地 Parquet 或先关闭 DuckLake")
		return
	}
	j.Status, j.LastRunAt, j.LastError = existing.Status, existing.LastRunAt, existing.LastError
	j.ConfirmedWatermark, j.CurrentAssetID = existing.ConfirmedWatermark, existing.CurrentAssetID
	saved, err := s.store.UpdateSyncJob(r.Context(), j)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleDeleteSyncJob(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	if err := s.store.DeleteSyncJob(r.Context(), ws.ID, chi.URLParam(r, "jobId")); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "同步任务不存在")
			return
		}
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true})
}

func (s *Server) handleRunSyncJob(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	jobID := chi.URLParam(r, "jobId")
	var req sync.RunRequest
	_ = decodeJSON(r, &req)
	runner := s.syncRunner()
	if !s.allowDuckLakeTestFault(w, r, req.TestCrashPoint) {
		return
	}
	runner.TestCrashPoint = req.TestCrashPoint
	if r.URL.Query().Get("async") == "1" {
		job, err := s.store.GetSyncJob(r.Context(), ws.ID, jobID)
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "同步任务不存在")
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
			return
		}
		actor := principalFrom(r).Actor
		runKey := strings.TrimSpace(req.RunKey)
		// Replace any stale cancel handle and allow user cancellation.
		runCtx, cancel := context.WithCancel(context.Background())
		if old, loaded := s.syncCancels.LoadAndDelete(jobID); loaded {
			old.(context.CancelFunc)()
		}
		s.syncCancels.Store(jobID, cancel)
		go func() {
			defer func() {
				cancel()
				s.syncCancels.Delete(jobID)
			}()
			// Respect workspace concurrency limit so multi-table batches don't flood source DB.
			s.hub.Publish(ws.ID, "sync_progress", map[string]any{
				"jobId": jobID, "runKey": runKey, "stage": "preflight", "status": "running",
				"rows": 0, "durationMs": 0, "message": "已加入同步队列，等待执行槽位…",
			})
			select {
			case s.syncSem <- struct{}{}:
				defer func() { <-s.syncSem }()
			case <-runCtx.Done():
				_ = s.store.UpdateSyncJobRuntime(context.Background(), ws.ID, jobID, "canceled", model.NowISO(), "同步任务在排队期间被中止", "", "")
				s.hub.Publish(ws.ID, "sync_progress", map[string]any{
					"jobId": jobID, "runKey": runKey, "stage": "canceled", "status": "canceled",
					"rows": 0, "durationMs": 0, "message": "同步任务已中止",
				})
				s.hub.Publish(ws.ID, "sync", map[string]any{"jobId": jobID, "status": "canceled"})
				return
			}
			outcome, runErr := runner.Run(runCtx, ws.ID, jobID, runKey)
			if runErr != nil {
				finalStatus := "failed"
				if runCtx.Err() != nil {
					finalStatus = "canceled"
				}
				level := "error"
				if finalStatus == "canceled" {
					level = "warn"
				}
				s.audit(ws.ID, "sync", level, actor, "run_sync_job_"+finalStatus, job.Name, 0, runErr.Error())
				s.hub.Publish(ws.ID, "sync_progress", map[string]any{
					"jobId": jobID, "runKey": outcome.Batch.RunKey, "stage": finalStatus, "status": finalStatus,
					"rows": outcome.Batch.ProgressRows, "durationMs": outcome.Batch.DurationMs, "message": runErr.Error(),
				})
				s.hub.Publish(ws.ID, "sync", map[string]any{"jobId": jobID, "runKey": outcome.Batch.RunKey, "status": finalStatus, "error": runErr.Error()})
				return
			}
			s.audit(ws.ID, "sync", "info", actor, "run_sync_job", outcome.Job.Name, outcome.Batch.DurationMs,
				"同步完成 runKey="+outcome.Batch.RunKey+" rows="+itoa(int(outcome.Batch.RowCount)))
			s.hub.Publish(ws.ID, "sync", map[string]any{"jobId": outcome.Job.ID, "runKey": outcome.Batch.RunKey, "status": outcome.Batch.Status, "rows": outcome.Batch.RowCount})
		}()
		writeJSON(w, http.StatusAccepted, map[string]any{"accepted": true, "jobId": jobID, "runKey": runKey, "status": "running"})
		return
	}
	select {
	case s.syncSem <- struct{}{}:
		defer func() { <-s.syncSem }()
	case <-r.Context().Done():
		writeError(w, http.StatusRequestTimeout, "canceled", "等待同步执行槽位超时或被取消")
		return
	}
	outcome, err := runner.Run(r.Context(), ws.ID, jobID, req.RunKey)
	if err != nil {
		if outcome.Batch.ID != "" {
			writeJSON(w, http.StatusUnprocessableEntity, map[string]any{
				"error": map[string]any{"code": "sync_failed", "message": err.Error()},
				"job":   outcome.Job, "batch": outcome.Batch,
			})
			return
		}
		status := http.StatusUnprocessableEntity
		if errors.Is(err, store.ErrNotFound) {
			status = http.StatusNotFound
		}
		writeError(w, status, "sync_failed", err.Error())
		return
	}
	s.audit(ws.ID, "sync", "info", principalFrom(r).Actor, "run_sync_job", outcome.Job.Name, 0,
		"同步完成 runKey="+outcome.Batch.RunKey+" rows="+itoa(int(outcome.Batch.RowCount)))
	s.hub.Publish(ws.ID, "sync", map[string]any{"jobId": outcome.Job.ID, "runKey": outcome.Batch.RunKey, "status": outcome.Batch.Status})
	writeJSON(w, http.StatusOK, outcome)
}

func (s *Server) handleListSyncBatches(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	jobID := chi.URLParam(r, "jobId")
	if _, err := s.store.GetSyncJob(r.Context(), ws.ID, jobID); err != nil {
		writeError(w, http.StatusNotFound, "not_found", "同步任务不存在")
		return
	}
	batches, err := s.store.ListSyncBatches(r.Context(), jobID, 50)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"batches": batches})
}

func (s *Server) handleResetSyncJobState(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	jobID := chi.URLParam(r, "jobId")
	job, err := s.store.GetSyncJob(r.Context(), ws.ID, jobID)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "同步任务不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	if err := s.store.ResetSyncJobWatermark(r.Context(), ws.ID, jobID); err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "sync", "warn", principalFrom(r).Actor, "reset_sync_state", job.Name, 0, "已重置同步位点，下次运行将重新抽取")
	s.hub.Publish(ws.ID, "sync", map[string]any{"jobId": jobID, "status": "idle"})
	updated, _ := s.store.GetSyncJob(r.Context(), ws.ID, jobID)
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleGetSyncBatchLog(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	jobID := chi.URLParam(r, "jobId")
	batchID := chi.URLParam(r, "batchId")
	if _, err := s.store.GetSyncJob(r.Context(), ws.ID, jobID); err != nil {
		writeError(w, http.StatusNotFound, "not_found", "同步任务不存在")
		return
	}
	batches, err := s.store.ListSyncBatches(r.Context(), jobID, 200)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	for _, b := range batches {
		if b.ID == batchID || b.RunKey == batchID {
			writeJSON(w, http.StatusOK, map[string]any{"batchId": b.ID, "runKey": b.RunKey, "logText": b.LogText, "error": b.Error, "stage": b.Stage, "status": b.Status})
			return
		}
	}
	writeError(w, http.StatusNotFound, "not_found", "批次不存在")
}

func (s *Server) handleCancelSyncJob(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	jobID := chi.URLParam(r, "jobId")
	job, err := s.store.GetSyncJob(r.Context(), ws.ID, jobID)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "同步任务不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	if v, ok := s.syncCancels.Load(jobID); ok {
		v.(context.CancelFunc)()
		writeJSON(w, http.StatusOK, map[string]any{"canceled": true, "jobId": jobID, "message": "已发送中止信号"})
		return
	}
	// If the job is stuck in "running" after a crash/restart, reset status cleanly.
	if job.Status == "running" {
		_ = s.store.UpdateSyncJobRuntime(r.Context(), ws.ID, jobID, "canceled", model.NowISO(), "任务已手动中止", "", "")
		s.hub.Publish(ws.ID, "sync_progress", map[string]any{
			"jobId": jobID, "stage": "canceled", "status": "canceled", "rows": 0, "durationMs": 0, "message": "任务已手动中止",
		})
		s.hub.Publish(ws.ID, "sync", map[string]any{"jobId": jobID, "status": "canceled"})
		writeJSON(w, http.StatusOK, map[string]any{"canceled": true, "jobId": jobID, "message": "已清除卡住的运行状态"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"canceled": false, "jobId": jobID, "message": "任务当前不在运行中"})
}
