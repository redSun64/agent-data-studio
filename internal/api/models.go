package api

import (
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/models"
	"github.com/redSun64/agent-data-studio/internal/store"
	"github.com/redSun64/agent-data-studio/internal/wfspec"
)

func (s *Server) modelRunner() *models.Runner {
	return &models.Runner{Store: s.store, Engine: s.engine, DataDir: s.cfg.DataDir, DuckLake: s.duckLake}
}

func validateModelPayload(m *model.SqlModel) error {
	m.Name = strings.TrimSpace(m.Name)
	if !validSQLIdent(m.Name) || len(m.Name) > 96 {
		return fmt.Errorf("模型名需以字母或下划线开头，仅包含字母、数字、下划线，最长 96 字符")
	}
	if strings.TrimSpace(m.SQL) == "" {
		return fmt.Errorf("模型 SQL 不能为空")
	}
	if m.Materialization == "" {
		m.Materialization = "table"
	}
	if m.Materialization != "table" && m.Materialization != "view" && m.Materialization != "incremental" {
		return fmt.Errorf("物化方式必须是 table、view 或 incremental")
	}
	if m.DestinationID == "" {
		m.DestinationID = model.LocalConnectionID
	}
	if m.DestinationID != model.LocalConnectionID {
		return fmt.Errorf("模型只能写入平台维护的内置 DuckDB 存储")
	}
	m.Dialect = "duckdb"
	if m.Params == nil {
		m.Params = []model.ModelParam{}
	}
	if m.Tests == nil {
		m.Tests = []model.ModelTest{}
	}
	if m.UpstreamAssetIDs == nil {
		m.UpstreamAssetIDs = []string{}
	}
	for _, t := range m.Tests {
		if t.Column == "" {
			return fmt.Errorf("测试必须指定字段名")
		}
		if t.Type != "unique" && t.Type != "not_null" {
			return fmt.Errorf("不支持的测试类型 %s（支持 unique / not_null）", t.Type)
		}
	}
	// Share schedule/timezone/trigger validation with YAML and Control MCP.
	if err := wfspec.NormalizeModel(m); err != nil {
		return err
	}
	return nil
}

func (s *Server) handleListModels(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	list, err := s.store.ListModels(r.Context(), ws.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"models": list})
}

func (s *Server) handleGetModel(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	m, err := s.store.GetModel(r.Context(), ws.ID, chi.URLParam(r, "modelId"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "模型不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, m)
}

func (s *Server) handleCreateModel(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	var m model.SqlModel
	if err := decodeJSON(r, &m); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	m.WorkspaceID = ws.ID
	m.ID = ""
	if m.Status == "" {
		m.Status = "draft"
	}
	if m.Status != "draft" && m.Status != "published" {
		m.Status = "draft"
	}
	if err := validateModelPayload(&m); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	saved, err := s.store.CreateModel(r.Context(), m)
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "conflict", "模型名称已存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "create_model_draft", saved.Name, 0, "新建 SQL 模型草稿 rev 1")
	s.hub.Publish(ws.ID, "model", map[string]any{"action": "created", "id": saved.ID, "name": saved.Name})
	writeJSON(w, http.StatusCreated, saved)
}

func (s *Server) handleUpdateModel(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "modelId")
	existing, err := s.store.GetModel(r.Context(), ws.ID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "模型不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	var m model.SqlModel
	if err := decodeJSON(r, &m); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	m.ID, m.WorkspaceID = id, ws.ID
	if m.Name == "" {
		m.Name = existing.Name
	}
	if m.Description == "" {
		m.Description = existing.Description
	}
	if m.Folder == "" {
		m.Folder = existing.Folder
	}
	if m.Materialization == "" {
		m.Materialization = existing.Materialization
	}
	if m.DestinationID == "" {
		m.DestinationID = existing.DestinationID
	}
	if m.SQL == "" {
		m.SQL = existing.SQL
	}
	if m.Params == nil {
		m.Params = existing.Params
	}
	if m.Tests == nil {
		m.Tests = existing.Tests
	}
	if m.UpstreamAssetIDs == nil {
		m.UpstreamAssetIDs = existing.UpstreamAssetIDs
	}
	if m.Revision > 0 && m.Revision < existing.Revision {
		writeError(w, http.StatusConflict, "revision_conflict", "模型已被其他操作更新，请刷新后重试")
		return
	}
	if err := validateModelPayload(&m); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	if m.Revision <= existing.Revision {
		m.Revision = existing.Revision + 1
	}
	if existing.Status == "published" {
		m.Status = "modified"
	} else {
		m.Status = "draft"
	}
	saved, err := s.store.UpdateModel(r.Context(), m)
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "revision_conflict", "模型已被其他操作更新或名称冲突")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "update_model_draft", saved.Name, 0, fmt.Sprintf("保存模型草稿 rev %d", saved.Revision))
	s.hub.Publish(ws.ID, "model", map[string]any{"action": "updated", "id": saved.ID, "revision": saved.Revision})
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleDeleteModel(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	if err := s.store.DeleteModel(r.Context(), ws.ID, chi.URLParam(r, "modelId")); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "模型不存在")
			return
		}
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true})
}

func (s *Server) handlePreviewModel(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	var req models.PreviewRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	res, compiled, err := s.modelRunner().Preview(r.Context(), ws.ID, req)
	if err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{
			"error":       map[string]any{"code": "model_preview_error", "message": err.Error()},
			"compiledSql": compiled,
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"columns": res.Columns, "rows": res.Rows, "inputs": res.Inputs, "rowCount": res.RowCount,
		"durationMs": res.DurationMs, "truncated": res.Truncated, "compiledSql": compiled,
	})
}

func (s *Server) handleBuildModel(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	modelID := chi.URLParam(r, "modelId")
	var req models.BuildRequest
	_ = decodeJSON(r, &req)
	if req.RunKey != "" && !safeIDRE.MatchString(req.RunKey) {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "runKey 格式非法")
		return
	}
	mrunner := s.modelRunner()
	if !s.allowDuckLakeTestFault(w, r, req.TestCrashPoint) {
		return
	}
	mrunner.TestCrashPoint = req.TestCrashPoint
	build, err := mrunner.Build(r.Context(), ws.ID, modelID, req.RunKey)
	if build.ID != "" {
		diags, compiled := models.ParseBuildResponse(build)
		if err != nil {
			msg := err.Error()
			status := "failed"
			if build.Status == "publish_blocked" {
				status = "publish_blocked"
			}
			writeJSON(w, http.StatusUnprocessableEntity, map[string]any{
				"error": map[string]any{"code": "model_build_error", "message": msg},
				"build": build, "diagnostics": diags, "compiledSql": compiled,
				"affectedTools": []string{},
			})
			_ = status
			return
		}
		s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "build_model", modelID, build.DurationMs,
			fmt.Sprintf("dbt build 成功 runKey=%s", build.RunKey))
		s.hub.Publish(ws.ID, "model", map[string]any{"action": "built", "id": modelID, "buildId": build.ID})
		writeJSON(w, http.StatusOK, map[string]any{"build": build, "diagnostics": diags, "compiledSql": compiled})
		return
	}
	status := http.StatusUnprocessableEntity
	if errors.Is(err, store.ErrNotFound) {
		status = http.StatusNotFound
	}
	writeError(w, status, "model_build_error", err.Error())
}

func (s *Server) handleListModelBuilds(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	modelID := r.URL.Query().Get("modelId")
	builds, err := s.store.ListModelBuilds(r.Context(), ws.ID, modelID, 30)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"builds": builds})
}

func (s *Server) handleGetModelBuild(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	b, err := s.store.GetModelBuild(r.Context(), ws.ID, chi.URLParam(r, "buildId"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "构建记录不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	diags, compiled := models.ParseBuildResponse(b)
	writeJSON(w, http.StatusOK, map[string]any{"build": b, "diagnostics": diags, "compiledSql": compiled})
}
