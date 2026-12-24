package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/redSun64/agent-data-studio/internal/direct"
	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/store"
	"github.com/redSun64/agent-data-studio/internal/tools"
)

var safeIDRE = regexp.MustCompile(`^[A-Za-z0-9_-]{1,80}$`)

type toolPayload struct {
	ID            string            `json:"id"`
	Name          string            `json:"name"`
	Description   string            `json:"description"`
	SourceMode    string            `json:"sourceMode"`
	ConnectionID  string            `json:"connectionId"`
	Dialect       string            `json:"dialect"`
	Kind          string            `json:"kind"`
	Content       string            `json:"content"`
	Params        []model.ToolParam `json:"params"`
	HasApp        bool              `json:"hasApp"`
	AppURI        string            `json:"appUri"`
	OutputConfig  json.RawMessage   `json:"outputConfig"`
	UIConfig      json.RawMessage   `json:"uiConfig"`
	ReadOnlyGuard *bool             `json:"readOnlyGuard"`
	Status        string            `json:"status"`
	Revision      int               `json:"revision"`
	CreatedBy     string            `json:"createdBy"`
}

func payloadFromTool(t model.Tool) toolPayload {
	guard := t.ReadOnlyGuard
	return toolPayload{
		ID: t.ID, Name: t.Name, Description: t.Description, SourceMode: t.SourceMode, ConnectionID: t.ConnectionID,
		Dialect: t.Dialect, Kind: t.Kind, Content: t.Content, Params: t.Params, HasApp: t.HasApp, AppURI: t.AppURI,
		OutputConfig: t.OutputConfig, UIConfig: t.UIConfig, ReadOnlyGuard: &guard, Status: t.Status, Revision: t.Revision, CreatedBy: t.CreatedBy,
	}
}

func toolFromPayload(p toolPayload, wsID string, existing *model.Tool) model.Tool {
	t := model.Tool{
		ID: p.ID, WorkspaceID: wsID, Name: strings.TrimSpace(p.Name), Description: p.Description, SourceMode: p.SourceMode,
		ConnectionID: p.ConnectionID, Dialect: p.Dialect, Kind: p.Kind, Content: p.Content, Params: p.Params, HasApp: p.HasApp,
		AppURI: p.AppURI, OutputConfig: p.OutputConfig, UIConfig: p.UIConfig, Status: p.Status, Revision: p.Revision, CreatedBy: p.CreatedBy,
	}
	if t.SourceMode == "" {
		t.SourceMode = "warehouse"
	}
	if t.Kind == "" {
		t.Kind = "sql"
	}
	if t.ConnectionID == "" {
		t.ConnectionID = model.LocalConnectionID
	}
	if t.Dialect == "" {
		t.Dialect = "duckdb"
	}
	if t.Params == nil {
		t.Params = []model.ToolParam{}
	}
	if p.ReadOnlyGuard != nil {
		t.ReadOnlyGuard = *p.ReadOnlyGuard
	} else if existing != nil {
		t.ReadOnlyGuard = existing.ReadOnlyGuard
	} else {
		t.ReadOnlyGuard = true
	}
	if t.CreatedBy == "" {
		if existing != nil {
			t.CreatedBy = existing.CreatedBy
		} else {
			t.CreatedBy = "human"
		}
	}
	return t
}

func (s *Server) validateTool(ctx context.Context, wsID string, t model.Tool) error {
	if strings.TrimSpace(t.Name) == "" || len(t.Name) > 96 {
		return fmt.Errorf("请填写工具名（不超过 96 个字符）")
	}
	if strings.TrimSpace(t.Content) == "" {
		return fmt.Errorf("请填写查询内容")
	}
	if t.Kind != "sql" {
		return fmt.Errorf("当前阶段仅支持 SQL 工具，HTTP/Redis 工具将在后续版本开放")
	}
	if t.SourceMode != "" && t.SourceMode != "warehouse" && t.SourceMode != "direct" {
		return fmt.Errorf("不支持的 sourceMode: %s", t.SourceMode)
	}
	if t.SourceMode == "direct" {
		if t.ConnectionID == "" || t.ConnectionID == model.LocalConnectionID {
			return fmt.Errorf("直连工具必须绑定外部分析直连数据源")
		}
		conn, err := s.store.GetConnection(ctx, wsID, t.ConnectionID)
		if err != nil {
			return fmt.Errorf("直连工具引用的外部连接不存在")
		}
		if conn.Purpose != "direct" || !conn.AllowDirectQuery || conn.AllowSync {
			return fmt.Errorf("连接 %s 不是分析直连用途（同步连接禁止创建直连工具）", conn.Name)
		}
		if !model.IsSupportedKind(conn.Kind) {
			return fmt.Errorf("当前直连工具仅支持 PostgreSQL/Kingbase、MySQL/OceanBase 与 SQL Server 外部连接")
		}
		t.Dialect = conn.Dialect
		if t.Dialect == "" {
			if spec, ok := model.LookupKind(conn.Kind); ok {
				t.Dialect = spec.Dialect
			}
		}
	} else {
		if t.ConnectionID != model.LocalConnectionID {
			return fmt.Errorf("warehouse 工具只能绑定内置 DuckDB 平台资产；外部连接请使用 direct")
		}
	}
	seen := map[string]bool{}
	for _, p := range t.Params {
		if !regexp.MustCompile(`^[A-Za-z_]\w*$`).MatchString(p.Name) {
			return fmt.Errorf("参数名 %q 不合法", p.Name)
		}
		if seen[p.Name] {
			return fmt.Errorf("参数名重复: %s", p.Name)
		}
		seen[p.Name] = true
		switch p.Type {
		case "string", "number", "boolean", "date":
		default:
			return fmt.Errorf("参数 %s 类型必须为 string/number/boolean/date", p.Name)
		}
	}
	tmpl, err := tools.ParseSQL(t.Content, t.Params)
	if err != nil {
		return err
	}
	if len(tmpl.Missing) > 0 {
		return fmt.Errorf("缺少参数定义 %s", strings.Join(tmpl.Missing, ", "))
	}
	if err := engine.ValidateTemplateSQL(t.Content); err != nil {
		return err
	}
	return nil
}

func maxRowsForTool(raw json.RawMessage) int {
	maxRows := 50
	if len(raw) > 0 {
		var cfg struct {
			MaxRows int `json:"maxRows"`
		}
		if json.Unmarshal(raw, &cfg) == nil && cfg.MaxRows > 0 {
			maxRows = cfg.MaxRows
		}
	}
	if maxRows > 500 {
		maxRows = 500
	}
	return maxRows
}

type toolExecResult struct {
	engine.QueryResult
	RenderedSQL string         `json:"renderedSql"`
	SQL         string         `json:"sql"`
	Bindings    map[string]any `json:"bindings"`
	Hits        int            `json:"hits"`
	Total       int            `json:"total"`
	LatencyMs   int64          `json:"latencyMs"`
}

func (s *Server) executeToolConfig(ctx context.Context, wsID string, pins []model.AssetPin, cfg toolPayload, input map[string]any) (toolExecResult, error) {
	if input == nil {
		input = map[string]any{}
	}
	maxRows := maxRowsForTool(cfg.OutputConfig)
	if cfg.SourceMode == "direct" {
		conn, err := s.store.GetConnection(ctx, wsID, cfg.ConnectionID)
		if err != nil {
			return toolExecResult{}, fmt.Errorf("直连数据源不存在")
		}
		if conn.Purpose != "direct" || !conn.AllowDirectQuery || conn.AllowSync {
			return toolExecResult{}, fmt.Errorf("连接 %s 不是分析直连用途", conn.Name)
		}
		password, err := direct.ResolveConnectionPassword(conn, s.cfg.DataDir, "")
		if err != nil {
			return toolExecResult{}, err
		}
		res, err := direct.ExecuteDirectTool(ctx, conn, password, cfg.Name, cfg.Content, cfg.Params, input, s.cfg.DataDir)
		if err != nil {
			return toolExecResult{}, err
		}
		if len(res.Rows) > maxRows {
			res.Rows = res.Rows[:maxRows]
			res.RowCount = len(res.Rows)
			res.Truncated = true
		}
		return toolExecResult{
			QueryResult: res.QueryResult, RenderedSQL: res.RenderedSQL, SQL: res.SQL, Bindings: res.Bindings,
			Hits: res.Hits, Total: res.Total, LatencyMs: res.LatencyMs,
		}, nil
	}
	rendered, err := tools.RenderSQL(cfg.Content, cfg.Params, input)
	if err != nil {
		return toolExecResult{}, err
	}
	if err := engine.ValidateSQL(rendered.ExecSQL); err != nil {
		return toolExecResult{}, err
	}
	start := time.Now()
	res, err := s.engine.ExecutePrepared(ctx, pins, rendered.ExecSQL, rendered.ExecArgs, rendered.ExecSQL, engine.QueryOptions{
		MaxRows: maxRows, Truncate: true, Timeout: 8 * time.Second,
	})
	if err != nil {
		return toolExecResult{}, err
	}
	return toolExecResult{
		QueryResult: res, RenderedSQL: rendered.RenderedSQL, SQL: rendered.SQL, Bindings: rendered.Bindings,
		Hits: rendered.Hits, Total: rendered.Total, LatencyMs: time.Since(start).Milliseconds(),
	}, nil
}

func (s *Server) recordToolRun(ctx context.Context, wsID, actor, targetID, targetName, status string, rows int, dur int64, errMsg string) {
	biz := time.Now().UTC().Format("2006-01-02")
	started := model.NowISO()
	logExcerpt := fmt.Sprintf("[INFO] tool=%s rows=%d duration=%dms\n[INFO] status=%s", targetName, rows, dur, status)
	if errMsg != "" {
		logExcerpt += "\n[ERROR] " + errMsg
	}
	run, _ := s.store.CreateRun(ctx, model.Run{WorkspaceID: wsID, TargetType: "tool", TargetID: targetID, TargetName: targetName, Trigger: "manual", BizDate: biz, Status: "running", StartedAt: started})
	run.Status, run.RowsRead, run.DurationMs, run.Error, run.LogExcerpt = status, int64(rows), dur, errMsg, logExcerpt
	_ = s.store.FinishRun(ctx, run)
	s.audit(wsID, "mcp", statusLevel(status), actor, "tool_"+status, targetName, dur, fmt.Sprintf("工具执行 %d 行 (%d ms)", rows, dur))
}

func statusLevel(status string) string {
	if status == "success" {
		return "info"
	}
	return "error"
}

func (s *Server) handleListTools(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	list, err := s.store.ListTools(r.Context(), ws.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"tools": list})
}

func (s *Server) handleGetTool(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	tool, err := s.store.GetTool(r.Context(), ws.ID, chi.URLParam(r, "toolId"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "工具不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, tool)
}

func (s *Server) handleCreateTool(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	var p toolPayload
	if err := decodeJSON(r, &p); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	t := toolFromPayload(p, ws.ID, nil)
	if t.ID != "" && !safeIDRE.MatchString(t.ID) {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "工具 ID 非法")
		return
	}
	if t.ID == "" {
		t.ID = store.NewID("tool")
	}
	if err := s.validateTool(r.Context(), ws.ID, t); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	if t.SourceMode == "direct" {
		if c, err := s.store.GetConnection(r.Context(), ws.ID, t.ConnectionID); err == nil {
			t.Dialect = c.Dialect
		}
	}
	if t.Status != "draft" && t.Status != "modified" {
		t.Status = "draft"
	}
	saved, err := s.store.CreateTool(r.Context(), t)
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "conflict", "工具名已存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "create_tool_draft", saved.Name, 0, "新建 SQL 工具草稿")
	s.hub.Publish(ws.ID, "tool", map[string]any{"action": "created", "id": saved.ID, "name": saved.Name})
	writeJSON(w, http.StatusCreated, saved)
}

func (s *Server) handleUpdateTool(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	toolID := chi.URLParam(r, "toolId")
	existing, err := s.store.GetTool(r.Context(), ws.ID, toolID)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "工具不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	var p toolPayload
	if err := decodeJSON(r, &p); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	p.ID = toolID
	t := toolFromPayload(p, ws.ID, &existing)
	if err := s.validateTool(r.Context(), ws.ID, t); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	if t.SourceMode == "direct" {
		if c, err := s.store.GetConnection(r.Context(), ws.ID, t.ConnectionID); err == nil {
			t.Dialect = c.Dialect
		}
	}
	saved, err := s.store.UpdateTool(r.Context(), t)
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "revision_conflict", "工具已被其他操作更新，请刷新后重试")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "update_tool_draft", saved.Name, 0, fmt.Sprintf("保存工具草稿 rev %d", saved.Revision))
	s.hub.Publish(ws.ID, "tool", map[string]any{"action": "updated", "id": saved.ID, "revision": saved.Revision})
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleDeleteTool(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	if err := s.store.DeleteTool(r.Context(), ws.ID, chi.URLParam(r, "toolId")); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "工具不存在")
			return
		}
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true})
}

type debugRequest struct {
	Tool  *toolPayload   `json:"tool"`
	Input map[string]any `json:"input"`
}

func (s *Server) handleDebugToolGeneric(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	var req debugRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	if req.Tool == nil {
		writeError(w, http.StatusBadRequest, "bad_request", "缺少 tool 定义")
		return
	}
	cfg := *req.Tool
	t := toolFromPayload(cfg, ws.ID, nil)
	if err := s.validateTool(r.Context(), ws.ID, t); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	if t.SourceMode == "direct" {
		if c, err := s.store.GetConnection(r.Context(), ws.ID, t.ConnectionID); err == nil {
			t.Dialect = c.Dialect
		}
	}
	cfg = payloadFromTool(t)
	pins, _, err := s.store.CurrentAssetPins(r.Context(), ws.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.debugAndRespond(w, r, ws, pins, cfg, req.Input, t.ID)
}

func (s *Server) handleDebugTool(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	toolID := chi.URLParam(r, "toolId")
	existing, err := s.store.GetTool(r.Context(), ws.ID, toolID)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "工具不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	var req debugRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	var cfg toolPayload
	if req.Tool != nil {
		cfg = *req.Tool
		t := toolFromPayload(cfg, ws.ID, &existing)
		if err := s.validateTool(r.Context(), ws.ID, t); err != nil {
			writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
			return
		}
		if t.SourceMode == "direct" {
			if c, err := s.store.GetConnection(r.Context(), ws.ID, t.ConnectionID); err == nil {
				t.Dialect = c.Dialect
			}
		}
		cfg = payloadFromTool(t)
	} else {
		cfg = payloadFromTool(existing)
	}
	pins, _, err := s.store.CurrentAssetPins(r.Context(), ws.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.debugAndRespond(w, r, ws, pins, cfg, req.Input, toolID)
}

func (s *Server) debugAndRespond(w http.ResponseWriter, r *http.Request, ws model.Workspace, pins []model.AssetPin, cfg toolPayload, input map[string]any, toolID string) {
	if input == nil {
		input = map[string]any{}
	}
	start := time.Now()
	res, err := s.executeToolConfig(r.Context(), ws.ID, pins, cfg, input)
	actor := principalFrom(r).Actor
	if err != nil {
		s.recordToolRun(r.Context(), ws.ID, actor, toolID, cfg.Name, "failed", 0, time.Since(start).Milliseconds(), err.Error())
		writeError(w, http.StatusUnprocessableEntity, "tool_error", err.Error())
		return
	}
	s.recordToolRun(r.Context(), ws.ID, actor, toolID, cfg.Name, "success", len(res.Rows), time.Since(start).Milliseconds(), "")
	writeJSON(w, http.StatusOK, res)
}
