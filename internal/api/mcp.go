package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/store"
)

type mcpReqCtx struct {
	ws           model.Workspace
	release      model.Release
	endpoint     model.ReleaseEndpoint
	actor        string
	toolVersions []model.ToolVersion
}

type mcpReqCtxKey struct{}

func (s *Server) initMCPHandler() {
	s.mcpHTTP = mcp.NewStreamableHTTPHandler(s.mcpServerForRequest, &mcp.StreamableHTTPOptions{
		Stateless:    true,
		JSONResponse: true,
	})
	s.controlMCPHTTP = mcp.NewStreamableHTTPHandler(s.controlServerForRequest, &mcp.StreamableHTTPOptions{
		Stateless:    true,
		JSONResponse: true,
	})
}

func (s *Server) handleMCP(w http.ResponseWriter, r *http.Request) {
	wsParam := chi.URLParam(r, "wsSlug")
	slug := chi.URLParam(r, "slug")
	ws, err := s.store.GetWorkspace(r.Context(), wsParam)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "workspace_not_found", "工作空间不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	rel, snap, err := s.store.GetCurrentRelease(r.Context(), ws.ID)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "release_not_found", "端点尚未发布任何版本")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	var target *model.ReleaseEndpoint
	for i := range snap.Endpoints {
		if snap.Endpoints[i].Slug == slug {
			target = &snap.Endpoints[i]
			break
		}
	}
	if target == nil {
		writeError(w, http.StatusNotFound, "endpoint_not_published", "该端点尚未包含在当前发布版本中")
		return
	}
	actor := "mcp-anonymous"
	if target.AuthMode != "none" {
		token := bearerToken(r)
		if token == "" {
			writeError(w, http.StatusUnauthorized, "unauthorized", "缺少端点访问令牌")
			return
		}
		ep, tok, err := s.store.FindActiveEndpointToken(r.Context(), hashToken(token))
		if err != nil {
			writeError(w, http.StatusUnauthorized, "unauthorized", "端点令牌无效或已吊销")
			return
		}
		if ep.ID != target.ID || ep.WorkspaceID != ws.ID {
			writeError(w, http.StatusForbidden, "forbidden", "令牌不属于该端点")
			return
		}
		s.store.TouchEndpointToken(r.Context(), tok.ID)
		actor = "endpoint-token:" + tok.Prefix
	}
	if len(target.PrebuiltToolKeys) > 0 {
		writeError(w, http.StatusNotImplemented, "unsupported", "预置工具包将在二期开放")
		return
	}
	toolVersions := make([]model.ToolVersion, 0, len(snap.ToolVersions))
	for _, toolID := range target.ToolIDs {
		versionID := snap.ToolVersions[toolID]
		if versionID == "" {
			continue
		}
		tv, err := s.store.GetToolVersion(r.Context(), versionID)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "release_corrupt", "发布快照引用的工具版本缺失: "+toolID)
			return
		}
		toolVersions = append(toolVersions, tv)
	}
	ctx := context.WithValue(r.Context(), mcpReqCtxKey{}, &mcpReqCtx{ws: ws, release: rel, endpoint: *target, actor: actor, toolVersions: toolVersions})
	s.mcpHTTP.ServeHTTP(w, r.WithContext(ctx))
}

func inputSchemaForParams(params []model.ToolParam) json.RawMessage {
	props := map[string]any{}
	required := []string{}
	for _, p := range params {
		prop := map[string]any{"description": p.Description}
		switch p.Type {
		case "number":
			prop["type"] = "number"
		case "boolean":
			prop["type"] = "boolean"
		case "date":
			prop["type"] = "string"
			prop["format"] = "date"
		default:
			prop["type"] = "string"
		}
		if p.DefaultValue != "" {
			switch p.Type {
			case "number":
				if n, err := strconv.ParseFloat(p.DefaultValue, 64); err == nil {
					prop["default"] = n
				}
			case "boolean":
				if b, err := strconv.ParseBool(strings.ToLower(p.DefaultValue)); err == nil {
					prop["default"] = b
				} else if p.DefaultValue == "1" {
					prop["default"] = true
				} else if p.DefaultValue == "0" {
					prop["default"] = false
				}
			default:
				prop["default"] = p.DefaultValue
			}
		}
		props[p.Name] = prop
		if p.Required {
			required = append(required, p.Name)
		}
	}
	schema := map[string]any{"type": "object", "properties": props}
	if len(required) > 0 {
		schema["required"] = required
	}
	b, _ := json.Marshal(schema)
	return b
}

func (s *Server) mcpServerForRequest(r *http.Request) *mcp.Server {
	mc, _ := r.Context().Value(mcpReqCtxKey{}).(*mcpReqCtx)
	if mc == nil {
		return nil
	}
	server := mcp.NewServer(&mcp.Implementation{Name: "agent-data-studio", Version: s.cfg.Version}, nil)
	for i := range mc.toolVersions {
		tv := mc.toolVersions[i]
		tool := &mcp.Tool{Name: tv.Name, Description: tv.Description, InputSchema: inputSchemaForParams(tv.Params)}
		server.AddTool(tool, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return s.callMCPTool(ctx, mc, tv, req)
		})
	}
	return server
}

func (s *Server) callMCPTool(ctx context.Context, mc *mcpReqCtx, tv model.ToolVersion, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	start := time.Now()
	input := map[string]any{}
	if req != nil && req.Params != nil && len(req.Params.Arguments) > 0 && string(bytes.TrimSpace(req.Params.Arguments)) != "null" {
		dec := json.NewDecoder(bytes.NewReader(req.Params.Arguments))
		dec.UseNumber()
		if err := dec.Decode(&input); err != nil {
			return toolError("调用参数应为 JSON 对象: " + err.Error()), nil
		}
	}
	pins := make([]model.AssetPin, 0, len(tv.Assets))
	for _, a := range tv.Assets {
		pins = append(pins, model.AssetPin{AssetID: a.AssetID, Name: a.Name, Schema: a.Schema, Version: a.Version, VersionID: a.VersionID, Path: a.Path, Files: a.Files, Columns: a.Columns, DuckLake: a.DuckLake})
	}
	cfg := toolPayload{
		ID: tv.ToolID, Name: tv.Name, Description: tv.Description, SourceMode: tv.SourceMode, ConnectionID: tv.ConnectionID,
		Dialect: tv.Dialect, Kind: tv.Kind, Content: tv.Content, Params: tv.Params, OutputConfig: tv.OutputConfig,
	}
	res, err := s.executeToolConfig(ctx, mc.ws.ID, pins, cfg, input)
	dur := time.Since(start).Milliseconds()
	if err != nil {
		s.recordToolRun(ctx, mc.ws.ID, mc.actor, tv.ToolID, tv.Name, "failed", 0, dur, err.Error())
		s.audit(mc.ws.ID, "mcp", "error", mc.actor, "mcp_tool_call_failed", tv.Name, dur, "端点 "+mc.endpoint.Slug+" 调用失败: "+err.Error())
		return toolError(err.Error()), nil
	}
	s.store.IncrementToolCall(ctx, tv.ToolID, float64(dur))
	s.store.IncrementEndpointCall(ctx, mc.endpoint.ID, float64(dur))
	s.recordToolRun(ctx, mc.ws.ID, mc.actor, tv.ToolID, tv.Name, "success", len(res.Rows), dur, "")
	s.audit(mc.ws.ID, "mcp", "info", mc.actor, "mcp_tool_call", tv.Name, dur,
		fmt.Sprintf("端点 %s (v%s) 调用工具 %s，返回 %d 行", mc.endpoint.Slug, mc.release.Version, tv.Name, len(res.Rows)))
	out := map[string]any{
		"tool": tv.Name, "columns": res.Columns, "rows": res.Rows, "rowCount": res.RowCount,
		"truncated": res.Truncated, "durationMs": dur, "version": mc.release.Version,
	}
	b, _ := json.Marshal(out)
	var structured any
	_ = json.Unmarshal(b, &structured)
	return &mcp.CallToolResult{
		Content:           []mcp.Content{&mcp.TextContent{Text: string(b)}},
		StructuredContent: structured,
	}, nil
}

func toolError(msg string) *mcp.CallToolResult {
	return &mcp.CallToolResult{
		IsError: true,
		Content: []mcp.Content{&mcp.TextContent{Text: msg}},
	}
}
