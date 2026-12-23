package api

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/redSun64/agent-data-studio/internal/direct"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/store"
)

type connectionPayload struct {
	ID              string            `json:"id"`
	Name            string            `json:"name"`
	Kind            string            `json:"kind"`
	Dialect         string            `json:"dialect"`
	EndpointLabel   string            `json:"endpointLabel"`
	Host            string            `json:"host"`
	Port            any               `json:"port"`
	Database        string            `json:"database"`
	Schema          string            `json:"schema"`
	Username        string            `json:"username"`
	SecretRef       string            `json:"secretRef"`
	Password        string            `json:"password"`
	Purpose         string            `json:"purpose"`
	AllowDirect     *bool             `json:"allowDirectQuery"`
	AllowSync       *bool             `json:"allowSync"`
	SSLMode         string            `json:"sslMode"`
	QueryTimeoutSec int               `json:"queryTimeoutSec"`
	PoolSize        int               `json:"poolSize"`
	Revision        int               `json:"revision"`
	Status          string            `json:"status"`
	Tables          []model.TableMeta `json:"tables"`
}

func parsePort(v any, fallback int) int {
	switch x := v.(type) {
	case float64:
		return int(x)
	case int:
		return x
	case string:
		if n, err := strconv.Atoi(strings.TrimSpace(x)); err == nil {
			return n
		}
	}
	return fallback
}

func (p *connectionPayload) toModel(wsID string, existing *model.Connection) model.Connection {
	name := strings.TrimSpace(p.Name)
	kind := strings.ToLower(strings.TrimSpace(p.Kind))
	if kind == "" {
		kind = "postgres"
	}
	dialect := strings.TrimSpace(p.Dialect)
	if dialect == "" {
		dialect = "postgres"
	}
	host := strings.TrimSpace(p.Host)
	port := parsePort(p.Port, 0)
	endpoint := strings.TrimSpace(p.EndpointLabel)
	if host == "" && endpoint != "" {
		h := endpoint
		if i := strings.LastIndex(endpoint, ":"); i > 0 {
			h = endpoint[:i]
			if port == 0 {
				port, _ = strconv.Atoi(endpoint[i+1:])
			}
		}
		host = h
	}
	if port == 0 && kind == "postgres" {
		port = 5432
	}
	purpose := strings.ToLower(strings.TrimSpace(p.Purpose))
	if purpose == "" {
		if p.AllowSync != nil && *p.AllowSync && (p.AllowDirect == nil || !*p.AllowDirect) {
			purpose = "sync"
		} else if existing != nil {
			purpose = existing.Purpose
		} else {
			purpose = "direct"
		}
	}
	c := model.Connection{
		ID: p.ID, WorkspaceID: wsID, Name: name, Role: "source", Kind: kind, Dialect: dialect,
		Host: host, Port: port, Database: strings.TrimSpace(p.Database), Schema: strings.TrimSpace(p.Schema),
		Username: strings.TrimSpace(p.Username), SecretRef: strings.TrimSpace(p.SecretRef), Purpose: purpose,
		SSLMode: strings.TrimSpace(p.SSLMode), QueryTimeoutSec: p.QueryTimeoutSec, PoolSize: p.PoolSize,
		Revision: p.Revision, Status: strings.TrimSpace(p.Status),
	}
	if c.SSLMode == "" {
		c.SSLMode = "prefer"
	}
	if c.Schema == "" {
		c.Schema = "public"
	}
	if p.Tables != nil {
		c.Tables = p.Tables
	}
	if existing != nil {
		if p.Tables == nil {
			c.Tables = existing.Tables
		}
		if c.ID == "" {
			c.ID = existing.ID
		}
		if c.Status == "" {
			c.Status = existing.Status
		}
		if c.LastCheckedAt == "" {
			c.LastCheckedAt = existing.LastCheckedAt
		}
	}
	if c.Tables == nil {
		c.Tables = []model.TableMeta{}
	}
	return c
}

func validateConnection(c model.Connection) error {
	if c.Name == "" || len(c.Name) > 96 {
		return fmt.Errorf("请填写连接名称（不超过 96 个字符）")
	}
	if c.Kind != "postgres" {
		return fmt.Errorf("当前版本外部连接仅支持 PostgreSQL")
	}
	if c.Dialect != "postgres" {
		c.Dialect = "postgres"
	}
	if c.Host == "" || c.Host == "0.0.0.0" || strings.ContainsAny(c.Host, " /?#@") {
		return fmt.Errorf("请填写有效的主机地址")
	}
	if c.Port < 1 || c.Port > 65535 {
		return fmt.Errorf("端口需在 1-65535 之间")
	}
	if c.Username == "" {
		return fmt.Errorf("请填写连接用户名")
	}
	if c.Purpose != "direct" && c.Purpose != "sync" {
		return fmt.Errorf("连接用途必须是 direct 或 sync，二者互斥")
	}
	if c.Purpose == "direct" && strings.TrimSpace(c.Database) == "" {
		return fmt.Errorf("分析直连数据源必须填写数据库名")
	}
	if c.SecretRef != "" && !strings.HasPrefix(c.SecretRef, "env:") && !strings.HasPrefix(c.SecretRef, "secret://") {
		return fmt.Errorf("凭据只保存 env: 或 secret:// 引用，禁止保存明文密码")
	}
	if c.QueryTimeoutSec <= 0 {
		c.QueryTimeoutSec = 15
	}
	if c.PoolSize <= 0 {
		c.PoolSize = 8
	}
	return nil
}

func (s *Server) handleListConnections(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	list, err := s.store.ListConnections(r.Context(), ws.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"connections": list})
}

func (s *Server) handleGetConnection(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	c, err := s.store.GetConnection(r.Context(), ws.ID, chi.URLParam(r, "connectionId"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "连接不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, c)
}

func (s *Server) handleCreateConnection(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	var p connectionPayload
	if err := decodeJSON(r, &p); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	p.ID = ""
	c := p.toModel(ws.ID, nil)
	if err := validateConnection(c); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	// Transient password (test-only, never persisted) can validate inline.
	if p.Password != "" {
		if _, err := direct.TestConnection(r.Context(), c, p.Password, s.cfg.DataDir, false); err == nil {
			c.Status = "connected"
			c.LastCheckedAt = model.NowISO()
		} else {
			c.Status = "standby"
			c.StatusMessage = err.Error()
		}
	}
	if c.Status == "" {
		c.Status = "standby"
	}
	saved, err := s.store.CreateConnection(r.Context(), c)
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "conflict", "连接名称已存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "create_connection", saved.Name, 0, "新建 "+saved.Purpose+" 外部连接")
	writeJSON(w, http.StatusCreated, saved)
}

func (s *Server) handleUpdateConnection(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "connectionId")
	existing, err := s.store.GetConnection(r.Context(), ws.ID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "连接不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	var p connectionPayload
	if err := decodeJSON(r, &p); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	p.ID = id
	c := p.toModel(ws.ID, &existing)
	// Preserve existing fields not provided in patch-style updates.
	if c.Name == "" {
		c.Name = existing.Name
	}
	if c.Host == "" {
		c.Host = existing.Host
		c.Port = existing.Port
	}
	if c.Database == "" && p.Database == "" {
		c.Database = existing.Database
	}
	if c.Username == "" {
		c.Username = existing.Username
	}
	if p.SecretRef == "" {
		c.SecretRef = existing.SecretRef
	}
	if p.Revision <= 0 {
		c.Revision = existing.Revision
	}
	if err := validateConnection(c); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	if existing.Purpose != c.Purpose {
		tools, jobs, err := s.store.ConnectionUsage(r.Context(), ws.ID, id)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
			return
		}
		if existing.Purpose == "direct" && tools > 0 && c.Purpose == "sync" {
			writeError(w, http.StatusConflict, "connection_in_use", fmt.Sprintf("该连接被 %d 个直连工具引用，不能关闭分析直连用途", tools))
			return
		}
		if existing.Purpose == "sync" && jobs > 0 && c.Purpose == "direct" {
			writeError(w, http.StatusConflict, "connection_in_use", fmt.Sprintf("该连接被 %d 个同步任务引用，不能关闭同步用途", jobs))
			return
		}
	}
	if p.Revision > 0 && p.Revision < existing.Revision {
		writeError(w, http.StatusConflict, "revision_conflict", "连接已被其他操作更新，请刷新后重试")
		return
	}
	c.Revision = existing.Revision + 1
	saved, err := s.store.UpdateConnection(r.Context(), c)
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "revision_conflict", "连接已被其他操作更新")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "update_connection", saved.Name, 0, "更新外部连接配置")
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleDeleteConnection(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "connectionId")
	tools, jobs, err := s.store.ConnectionUsage(r.Context(), ws.ID, id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	if tools > 0 || jobs > 0 {
		writeError(w, http.StatusConflict, "connection_in_use", fmt.Sprintf("连接仍被 %d 个工具、%d 个同步任务引用，请先移除引用", tools, jobs))
		return
	}
	if err := s.store.DeleteConnection(r.Context(), ws.ID, id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "连接不存在")
			return
		}
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true})
}

func (s *Server) handleTestConnection(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	var p connectionPayload
	if err := decodeJSON(r, &p); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	var existing *model.Connection
	if p.ID != "" {
		if c, err := s.store.GetConnection(r.Context(), ws.ID, p.ID); err == nil {
			existing = &c
		}
	}
	if existing != nil && p.SecretRef == "" && p.Password == "" {
		// Test uses stored reference; no writes to storage occur here.
	}
	c := p.toModel(ws.ID, existing)
	if existing != nil && p.SecretRef == "" {
		c.SecretRef = existing.SecretRef
	}
	if err := validateConnection(c); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	tables, err := direct.TestConnection(r.Context(), c, p.Password, s.cfg.DataDir, true)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "connection_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "message": "连接测试通过", "status": "connected", "tables": tables})
}

func (s *Server) handleTestSavedConnection(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "connectionId")
	c, err := s.store.GetConnection(r.Context(), ws.ID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "连接不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	tables, testErr := direct.TestConnection(r.Context(), c, "", s.cfg.DataDir, true)
	if testErr != nil {
		c.Status = "error"
		c.StatusMessage = testErr.Error()
		c.LastCheckedAt = model.NowISO()
		_, _ = s.store.UpdateConnection(r.Context(), c)
		writeError(w, http.StatusUnprocessableEntity, "connection_error", testErr.Error())
		return
	}
	c.Tables = tables
	c.Status = "connected"
	c.StatusMessage = ""
	c.LastCheckedAt = model.NowISO()
	updated, err := s.store.UpdateConnection(r.Context(), c)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "test_connection", c.Name, 0, "连接测试通过")
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "message": "连接测试通过", "connection": updated, "tables": tables})
}
