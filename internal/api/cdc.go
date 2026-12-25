package api

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/redSun64/agent-data-studio/internal/cdcpipeline"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/store"
)

var cdcTargetTypeRe = regexp.MustCompile(`(?i)^(BIGINT|INT|INTEGER|SMALLINT|TINYINT|DOUBLE|FLOAT|REAL|BOOLEAN|BOOL|DATE|TIMESTAMP|VARCHAR|TEXT|STRING|DECIMAL\(\d{1,3},\d{1,3}\))$`)

func (s *Server) cdcSchema(ctx context.Context, ws model.Workspace, conn model.Connection, job model.CDCJob) ([]model.Column, []string, error) {
	connector, err := cdcpipeline.NewConnector(s.cfg.DataDir, conn, job)
	if err != nil {
		return nil, nil, err
	}
	defer connector.Close()
	return connector.LoadSchema(ctx)
}

func validateCDCJob(j model.CDCJob, conn model.Connection, ws model.Workspace) error {
	if strings.TrimSpace(j.Name) == "" || len(j.Name) > 96 {
		return errors.New("请填写 CDC 任务名称（不超过 96 个字符）")
	}
	family := model.FamilyOfConnection(conn)
	if family != model.FamilyMySQL && family != model.FamilyPostgreSQL {
		return errors.New("CDC 当前仅支持 MySQL/MariaDB 与 PostgreSQL/Kingbase 兼容模式")
	}
	if !ws.DuckLakeEnabled {
		return errors.New("CDC 需要工作空间启用 DuckLake")
	}
	if !validSourceIdent(j.SourceTable) {
		return errors.New("源表名必须是合法标识符")
	}
	if !validSourceIdent(j.SourceSchema) {
		return errors.New("源 Schema 仅支持字母、数字、下划线、短横线与 $")
	}
	if !validSQLIdent(j.TargetTable) {
		return errors.New("目标表名必须是合法标识符")
	}
	if j.TargetSchema == "" {
		j.TargetSchema = "main"
	}
	if !validSQLIdent(j.TargetSchema) {
		return errors.New("目标 Schema 必须是合法标识符")
	}
	for _, pk := range j.PrimaryKeys {
		if !validSQLIdent(pk) {
			return errors.New("主键字段必须是合法标识符")
		}
	}
	return nil
}

// validateCDCMappings validates user-supplied column mappings against the
// source schema and ensures every source primary key survives the mapping.
func validateCDCMappings(mappings []model.SyncColumnMapping, cols []model.Column, pks []string) error {
	if len(mappings) == 0 {
		return nil
	}
	sourceCols := map[string]string{}
	for _, c := range cols {
		sourceCols[strings.ToLower(c.Name)] = c.Name
	}
	isPK := func(name string) bool {
		for _, pk := range pks {
			if strings.EqualFold(pk, name) {
				return true
			}
		}
		return false
	}
	seenTarget := map[string]bool{}
	kept := 0
	pkKept := map[string]bool{}
	for _, m := range mappings {
		if !m.Enabled || strings.EqualFold(strings.TrimSpace(m.Transform), "drop") {
			continue
		}
		src := strings.TrimSpace(m.SourceColumn)
		dst := strings.TrimSpace(m.TargetColumn)
		if dst == "" {
			dst = src
		}
		if src == "" {
			return errors.New("字段映射源列名不能为空")
		}
		actualSrc, ok := sourceCols[strings.ToLower(src)]
		if !ok {
			return errors.New("字段映射源列不存在: " + src)
		}
		if !validSQLIdent(dst) {
			return errors.New("字段映射目标列名非法: " + dst)
		}
		k := strings.ToLower(dst)
		if seenTarget[k] {
			return errors.New("字段映射存在重复的目标列名: " + dst)
		}
		seenTarget[k] = true
		tr := strings.ToLower(strings.TrimSpace(m.Transform))
		switch tr {
		case "", "passthrough", "mask_phone", "mask_email", "sha256":
		case "expr":
			return errors.New("CDC 字段映射暂不支持表达式转换")
		default:
			return errors.New("不支持的字段转换方式: " + m.Transform)
		}
		tt := strings.TrimSpace(m.TargetType)
		if tt != "" && !cdcTargetTypeRe.MatchString(tt) {
			return errors.New("字段映射目标类型不支持: " + tt)
		}
		kept++
		if isPK(actualSrc) {
			pkKept[strings.ToLower(actualSrc)] = true
		}
	}
	if kept == 0 {
		return errors.New("字段映射至少需要保留一列")
	}
	for _, pk := range pks {
		if !pkKept[strings.ToLower(pk)] {
			return errors.New("主键列必须在字段映射中保留: " + pk)
		}
	}
	return nil
}

func (s *Server) handleListCDCJobs(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	jobs, err := s.store.ListCDCJobs(r.Context(), ws.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"cdcJobs": jobs})
}

func (s *Server) handleGetCDCJob(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	j, err := s.store.GetCDCJob(r.Context(), ws.ID, chi.URLParam(r, "jobId"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "CDC 任务不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, j)
}

func (s *Server) handleCreateCDCJob(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	var req struct {
		model.CDCJob
		Start       bool                  `json:"start"`
		WhereClause string                `json:"whereClause"`
		FilterExpr  string                `json:"filterExpr"`
		FilterRule  *model.SyncFilterRule `json:"filterRule"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	if strings.TrimSpace(req.WhereClause) != "" || strings.TrimSpace(req.FilterExpr) != "" || req.FilterRule != nil {
		writeError(w, http.StatusUnprocessableEntity, "unsupported", "实时同步（CDC）首版不支持批过滤条件，请移除过滤配置以避免快照与变更流口径不一致")
		return
	}
	j := req.CDCJob
	j.WorkspaceID = ws.ID
	j.ID = ""
	if strings.TrimSpace(j.TargetTable) == "" {
		j.TargetTable = j.SourceTable
	}
	if strings.TrimSpace(j.Name) == "" {
		j.Name = j.TargetTable + "_cdc"
	}
	if j.TargetSchema == "" {
		j.TargetSchema = "main"
	}
	conn, err := s.store.GetConnection(r.Context(), ws.ID, j.ConnectionID)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "CDC 任务引用的连接不存在")
		return
	}
	if conn.Purpose != "sync" || !conn.AllowSync || conn.AllowDirectQuery {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "CDC 任务只能使用同步入仓用途的连接")
		return
	}
	sj := model.SyncJob{SourceSchema: j.SourceSchema}
	applySyncSchemaDefault(&sj, conn)
	j.SourceSchema = sj.SourceSchema
	if j.SourceSchema == "" {
		j.SourceSchema = conn.Database
	}
	if err := validateCDCJob(j, conn, ws); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	cols, sourcePKs, err := s.cdcSchema(r.Context(), ws, conn, j)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "source_error", "读取源表结构与主键失败: "+err.Error())
		return
	}
	if len(j.PrimaryKeys) == 0 {
		j.PrimaryKeys = sourcePKs
	}
	if len(j.PrimaryKeys) == 0 {
		writeError(w, http.StatusUnprocessableEntity, "unsupported", "源表没有主键，暂不支持无主键表的 CDC")
		return
	}
	colSet := map[string]bool{}
	for _, c := range cols {
		colSet[strings.ToLower(c.Name)] = true
	}
	for _, pk := range j.PrimaryKeys {
		if !colSet[strings.ToLower(pk)] {
			writeError(w, http.StatusUnprocessableEntity, "validation_error", "主键列在源表中不存在: "+pk)
			return
		}
	}
	if err := validateCDCMappings(j.ColumnMappings, cols, j.PrimaryKeys); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	j.Columns = cols
	j.Status = "stopped"
	saved, err := s.store.CreateCDCJob(r.Context(), j)
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "conflict", "CDC 任务已存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "cdc", "info", principalFrom(r).Actor, "create_cdc_job", saved.Name, 0, "新建 CDC 任务 "+saved.SourceSchema+"."+saved.SourceTable)
	if req.Start {
		if err := s.cdc.StartJob(r.Context(), ws.ID, saved.ID); err != nil {
			writeError(w, http.StatusUnprocessableEntity, "start_failed", err.Error())
			return
		}
		saved.Status = "running"
	}
	writeJSON(w, http.StatusCreated, saved)
}

func (s *Server) handleUpdateCDCJob(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "jobId")
	existing, err := s.store.GetCDCJob(r.Context(), ws.ID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "CDC 任务不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	if existing.Status == "running" {
		writeError(w, http.StatusConflict, "conflict", "CDC 任务运行中，请先停止再修改")
		return
	}
	var req struct {
		model.CDCJob
		WhereClause string                `json:"whereClause"`
		FilterExpr  string                `json:"filterExpr"`
		FilterRule  *model.SyncFilterRule `json:"filterRule"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	if strings.TrimSpace(req.WhereClause) != "" || strings.TrimSpace(req.FilterExpr) != "" || req.FilterRule != nil {
		writeError(w, http.StatusUnprocessableEntity, "unsupported", "实时同步（CDC）首版不支持批过滤条件，请移除过滤配置以避免快照与变更流口径不一致")
		return
	}
	j := req.CDCJob
	j.ID, j.WorkspaceID = id, ws.ID
	if j.Name == "" {
		j.Name = existing.Name
	}
	if j.Description == "" {
		j.Description = existing.Description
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
	if j.TargetSchema == "" {
		j.TargetSchema = existing.TargetSchema
	}
	if j.TargetTable == "" {
		j.TargetTable = existing.TargetTable
	}
	if len(j.PrimaryKeys) == 0 {
		j.PrimaryKeys = existing.PrimaryKeys
	}
	if j.ColumnMappings == nil {
		j.ColumnMappings = existing.ColumnMappings
	}
	conn, err := s.store.GetConnection(r.Context(), ws.ID, j.ConnectionID)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "CDC 任务引用的连接不存在")
		return
	}
	if conn.Purpose != "sync" || !conn.AllowSync || conn.AllowDirectQuery {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "CDC 任务只能使用同步入仓用途的连接")
		return
	}
	if err := validateCDCJob(j, conn, ws); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	cols, sourcePKs, err := s.cdcSchema(r.Context(), ws, conn, j)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "source_error", "读取源表结构与主键失败: "+err.Error())
		return
	}
	if len(j.PrimaryKeys) == 0 {
		j.PrimaryKeys = sourcePKs
	}
	if len(j.PrimaryKeys) == 0 {
		writeError(w, http.StatusUnprocessableEntity, "unsupported", "源表没有主键，暂不支持无主键表的 CDC")
		return
	}
	colSet := map[string]bool{}
	for _, c := range cols {
		colSet[strings.ToLower(c.Name)] = true
	}
	for _, pk := range j.PrimaryKeys {
		if !colSet[strings.ToLower(pk)] {
			writeError(w, http.StatusUnprocessableEntity, "validation_error", "主键列在源表中不存在: "+pk)
			return
		}
	}
	if err := validateCDCMappings(j.ColumnMappings, cols, j.PrimaryKeys); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	j.Columns = cols
	saved, err := s.store.UpdateCDCJobConfig(r.Context(), j)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	s.audit(ws.ID, "cdc", "info", principalFrom(r).Actor, "update_cdc_job", saved.Name, 0, "更新 CDC 任务配置")
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleDeleteCDCJob(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "jobId")
	if err := s.cdc.StopJob(r.Context(), ws.ID, id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "CDC 任务不存在")
			return
		}
	}
	if err := s.store.DeleteCDCJob(r.Context(), ws.ID, id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "CDC 任务不存在")
			return
		}
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "cdc", "warn", principalFrom(r).Actor, "delete_cdc_job", id, 0, "删除 CDC 任务")
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleStartCDCJob(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "jobId")
	if _, err := s.store.GetCDCJob(r.Context(), ws.ID, id); errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "CDC 任务不存在")
		return
	}
	if err := s.cdc.StartJob(r.Context(), ws.ID, id); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "start_failed", err.Error())
		return
	}
	j, _ := s.store.GetCDCJob(r.Context(), ws.ID, id)
	s.audit(ws.ID, "cdc", "info", principalFrom(r).Actor, "start_cdc_job", id, 0, "启动 CDC 任务")
	writeJSON(w, http.StatusOK, j)
}

func (s *Server) handleStopCDCJob(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "jobId")
	if err := s.cdc.StopJob(r.Context(), ws.ID, id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "CDC 任务不存在")
			return
		}
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	j, _ := s.store.GetCDCJob(r.Context(), ws.ID, id)
	s.audit(ws.ID, "cdc", "info", principalFrom(r).Actor, "stop_cdc_job", id, 0, "停止 CDC 任务")
	writeJSON(w, http.StatusOK, j)
}

func (s *Server) handleResetCDCJob(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "jobId")
	if err := s.cdc.ResetJob(r.Context(), ws.ID, id); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "reset_failed", err.Error())
		return
	}
	j, _ := s.store.GetCDCJob(r.Context(), ws.ID, id)
	s.audit(ws.ID, "cdc", "warn", principalFrom(r).Actor, "reset_cdc_job", id, 0, "复位 CDC 位点并清理本地 WAL")
	writeJSON(w, http.StatusOK, j)
}

func (s *Server) handleListCDCBatches(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "jobId")
	if _, err := s.store.GetCDCJob(r.Context(), ws.ID, id); errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "CDC 任务不存在")
		return
	}
	batches, err := s.store.ListCDCBatches(r.Context(), id, 50)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"batches": batches})
}
