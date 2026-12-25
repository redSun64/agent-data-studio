package api

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/redSun64/agent-data-studio/internal/direct"
	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/store"
)

type queryRequest struct {
	SQL           string            `json:"sql"`
	Bindings      map[string]any    `json:"bindings"`
	ConnectionID  string            `json:"connectionId"`
	AssetVersions map[string]string `json:"assetVersions,omitempty"`
	MaxRows       int               `json:"maxRows"`
}

func (s *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	var req queryRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	if req.ConnectionID != "" && req.ConnectionID != model.LocalConnectionID {
		conn, err := s.store.GetConnection(r.Context(), ws.ID, req.ConnectionID)
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "数据源连接不存在")
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
			return
		}
		if conn.Purpose != "direct" || !conn.AllowDirectQuery || conn.AllowSync {
			writeError(w, http.StatusUnprocessableEntity, "validation_error", "该连接为同步入仓用途，禁止用于只读查询")
			return
		}
		if strings.TrimSpace(req.SQL) == "" {
			writeError(w, http.StatusUnprocessableEntity, "validation_error", "SQL 不能为空")
			return
		}
		if req.Bindings == nil {
			req.Bindings = map[string]any{}
		}
		maxRows := req.MaxRows
		if maxRows <= 0 || maxRows > 1000 {
			maxRows = 1000
		}
		start := time.Now()
		res, err := direct.QuerySaved(r.Context(), conn, s.cfg.DataDir, req.SQL, req.Bindings, maxRows)
		if err != nil {
			writeError(w, http.StatusUnprocessableEntity, "query_error", err.Error())
			return
		}
		s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "query_preview", conn.Name, time.Since(start).Milliseconds(),
			"外部只读查询返回 "+itoa(res.RowCount)+" 行")
		writeJSON(w, http.StatusOK, map[string]any{
			"columns": res.Columns, "rows": res.Rows, "inputs": []string{}, "rowCount": res.RowCount,
			"durationMs": time.Since(start).Milliseconds(), "truncated": res.Truncated,
		})
		return
	}
	if strings.TrimSpace(req.SQL) == "" {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "SQL 不能为空")
		return
	}
	if req.Bindings == nil {
		req.Bindings = map[string]any{}
	}
	maxRows := req.MaxRows
	if maxRows <= 0 || maxRows > 1000 {
		maxRows = 1000
	}
	start := time.Now()
	pins, _, err := s.store.CurrentAssetPins(r.Context(), ws.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	// D1: Support explicit pinned asset version reads (e.g. historical snapshot queries).
	if len(req.AssetVersions) > 0 {
		pinned, perr := s.store.PinnedInputs(r.Context(), ws.ID, req.AssetVersions)
		if perr != nil {
			writeError(w, http.StatusUnprocessableEntity, "invalid_asset_version", perr.Error())
			return
		}
		pinByID := map[string]model.AssetPin{}
		for _, p := range pinned {
			pinByID[p.AssetID] = p
		}
		for i := range pins {
			if override, ok := pinByID[pins[i].AssetID]; ok {
				pins[i] = override
				delete(pinByID, pins[i].AssetID)
			}
		}
		for _, extra := range pinByID {
			pins = append(pins, extra)
		}
	}
	res, err := s.engine.ExecuteSQL(r.Context(), pins, req.SQL, req.Bindings, engine.QueryOptions{MaxRows: maxRows, Truncate: false, Timeout: 8 * time.Second})
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "query_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "query_preview", "sql", time.Since(start).Milliseconds(),
		"只读查询返回 "+itoa(res.RowCount)+" 行")
	writeJSON(w, http.StatusOK, map[string]any{
		"columns":    res.Columns,
		"rows":       res.Rows,
		"inputs":     res.Inputs,
		"rowCount":   res.RowCount,
		"durationMs": time.Since(start).Milliseconds(),
	})
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}
