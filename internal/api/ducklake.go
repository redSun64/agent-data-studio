package api

import (
	"errors"
	"net/http"

	"github.com/redSun64/agent-data-studio/internal/store"
)

func (s *Server) handleDuckLakeStatus(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	cid, catalogPath, dataPath := s.duckLake.CatalogPaths(ws)
	state, err := s.store.GetCatalogState(r.Context(), ws.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	pubs, err := s.store.ListPublications(r.Context(), ws.ID, 100)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	pending := 0
	for _, p := range pubs {
		if p.Status == "pending" {
			pending++
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"enabled":               ws.DuckLakeEnabled,
		"catalogId":             cid,
		"catalogPath":           catalogPath,
		"dataPath":              dataPath,
		"blocked":               state.Blocked,
		"blockedReason":         state.Reason,
		"pendingPublications":   pending,
		"faultInjectionEnabled": s.duckLake.AllowTestFault,
		"publications":          pubs,
	})
}

func (s *Server) handleDuckLakeRecover(w http.ResponseWriter, r *http.Request) {
	if p := principalFrom(r); !p.Local && !p.Admin {
		writeError(w, http.StatusForbidden, "forbidden", "需要管理员权限")
		return
	}
	ws := workspaceFrom(r)
	if !ws.DuckLakeEnabled {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "当前工作空间未启用 DuckLake，无需恢复")
		return
	}
	err := s.duckLake.RecoverWorkspace(r.Context(), ws.ID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", err.Error())
			return
		}
		s.audit(ws.ID, "sync", "warn", principalFrom(r).Actor, "ducklake_recover_failed", ws.Name, 0, err.Error())
		writeError(w, http.StatusUnprocessableEntity, "ducklake_recover_error", err.Error())
		return
	}
	s.audit(ws.ID, "sync", "info", principalFrom(r).Actor, "ducklake_recover", ws.Name, 0, "DuckLake 待确认发布恢复完成")
	s.handleDuckLakeStatus(w, r)
}

func (s *Server) handleDuckLakeUnblock(w http.ResponseWriter, r *http.Request) {
	if p := principalFrom(r); !p.Local && !p.Admin {
		writeError(w, http.StatusForbidden, "forbidden", "需要管理员权限")
		return
	}
	ws := workspaceFrom(r)
	var req struct {
		Reason string `json:"reason"`
	}
	_ = decodeJSON(r, &req)
	if err := s.store.SetCatalogBlocked(r.Context(), ws.ID, false, ""); err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "sync", "warn", principalFrom(r).Actor, "ducklake_unblock", ws.Name, 0, "人工解除 DuckLake catalog 阻断: "+req.Reason)
	s.handleDuckLakeStatus(w, r)
}

func (s *Server) allowDuckLakeTestFault(w http.ResponseWriter, r *http.Request, point string) bool {
	if point == "" {
		return true
	}
	p := principalFrom(r)
	if !s.duckLake.AllowTestFault || !workspaceFrom(r).DuckLakeEnabled || (!p.Local && !p.Admin) {
		writeError(w, http.StatusForbidden, "forbidden", "DuckLake 测试故障注入未启用或需要管理员权限")
		return false
	}
	if point != "before_commit" && point != "after_commit" {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "未知 DuckLake 测试故障注入点")
		return false
	}
	return true
}
