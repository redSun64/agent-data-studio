package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/store"
	"github.com/redSun64/agent-data-studio/internal/wfspec"
)

type controlReqCtx struct {
	ws     model.Workspace
	actor  string
	keyID  string
	scopes []string
}

type controlCtxKey struct{}

func (s *Server) handleControlMCP(w http.ResponseWriter, r *http.Request) {
	wsParam := chi.URLParam(r, "wsSlug")
	ws, err := s.store.GetWorkspace(r.Context(), wsParam)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "workspace_not_found", "工作空间不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	token := bearerToken(r)
	mc := &controlReqCtx{ws: ws}
	if token == "" {
		writeError(w, 401, "unauthorized", "Control MCP 需要工作空间 API Key")
		return
	} else if s.cfg.AdminToken != "" && token == s.cfg.AdminToken {
		mc.actor = "admin"
	} else {
		key, kerr := s.store.FindActiveAPIKey(r.Context(), hashToken(token))
		if kerr != nil {
			writeError(w, http.StatusUnauthorized, "unauthorized", "Control API Key 无效或已吊销（端点消费令牌不能用于 Control MCP）")
			return
		}
		if key.WorkspaceID != ws.ID {
			writeError(w, http.StatusForbidden, "forbidden", "当前 API Key 无权访问该工作空间")
			return
		}
		s.store.TouchAPIKey(r.Context(), key.ID)
		mc.actor = "api-key:" + key.Prefix
		mc.keyID = key.ID
		mc.scopes = key.Scopes
	}
	ctx := context.WithValue(r.Context(), controlCtxKey{}, mc)
	s.controlMCPHTTP.ServeHTTP(w, r.WithContext(ctx))
}

func (s *Server) controlServerForRequest(r *http.Request) *mcp.Server {
	mc, _ := r.Context().Value(controlCtxKey{}).(*controlReqCtx)
	if mc == nil {
		return nil
	}
	server := mcp.NewServer(&mcp.Implementation{Name: "agent-data-studio-control", Version: s.cfg.Version}, nil)
	s.registerControlTools(server, mc)
	return server
}

func ctrlDecode(req *mcp.CallToolRequest, dst any) error {
	if req == nil || req.Params == nil || len(bytes.TrimSpace(req.Params.Arguments)) == 0 || string(bytes.TrimSpace(req.Params.Arguments)) == "null" {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(req.Params.Arguments))
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("参数 JSON 非法: %v", err)
	}
	return nil
}

func ctrlResult(v any) *mcp.CallToolResult {
	b, _ := json.Marshal(v)
	var structured any
	_ = json.Unmarshal(b, &structured)
	return &mcp.CallToolResult{
		Content:           []mcp.Content{&mcp.TextContent{Text: string(b)}},
		StructuredContent: structured,
	}
}

func (s *Server) addControlTool(srv *mcp.Server, mc *controlReqCtx, name, desc string, schema map[string]any, fn func(ctx context.Context, req *mcp.CallToolRequest) (any, error)) {

	srv.AddTool(&mcp.Tool{Name: name, Description: desc, InputSchema: schema}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		start := time.Now()
		if mc.keyID != "" && !hasScope(mc.scopes, "write", "admin", "manage", "*") {
			target := ""
			switch name {
			case "upsert_tool_draft":
				target = "tool"
			case "upsert_model_draft":
				target = "model"
			case "upsert_workflow_draft":
				target = "workflow"
			case "submit_change_request":
				var data struct {
					TargetType string `json:"targetType"`
				}
				_ = json.Unmarshal(req.Params.Arguments, &data)
				target = data.TargetType
				if target == "" {
					return toolError("缺少目标类型"), nil
				}
			}
			if target != "" && !hasScope(mc.scopes, target+":draft") && !(target != "tool" && hasScope(mc.scopes, "pipeline:draft")) {
				return toolError("当前令牌没有草稿权限"), nil
			}
		}
		res, err := fn(ctx, req)
		dur := time.Since(start).Milliseconds()
		if err != nil {
			s.audit(mc.ws.ID, "mcp", "warn", mc.actor, "control_mcp_"+name, mc.ws.Slug, dur, "失败: "+err.Error())
			return toolError(err.Error()), nil
		}
		s.audit(mc.ws.ID, "mcp", "info", mc.actor, "control_mcp_"+name, mc.ws.Slug, dur, "Control MCP 调用成功")
		return ctrlResult(res), nil
	})
}

func objSchema(props map[string]any, required ...string) map[string]any {
	s := map[string]any{"type": "object", "properties": props}
	if len(required) > 0 {
		s["required"] = required
	}
	return s
}

func (s *Server) registerControlTools(srv *mcp.Server, mc *controlReqCtx) {
	s.addControlTool(srv, mc, "get_workspace_context", "获取工作空间概览、自主权策略与当前资源计数", objSchema(map[string]any{}), func(ctx context.Context, req *mcp.CallToolRequest) (any, error) {
		assets, _ := s.store.ListAssets(ctx, mc.ws.ID)
		modelsList, _ := s.store.ListModels(ctx, mc.ws.ID)
		workflows, _ := s.store.ListWorkflows(ctx, mc.ws.ID)
		tools, _ := s.store.ListTools(ctx, mc.ws.ID)
		conns, _ := s.store.ListConnections(ctx, mc.ws.ID)
		jobs, _ := s.store.ListSyncJobs(ctx, mc.ws.ID)
		return map[string]any{
			"workspace":      map[string]any{"id": mc.ws.ID, "slug": mc.ws.Slug, "name": mc.ws.Name, "description": mc.ws.Description},
			"autonomyPolicy": mc.ws.AutonomyPolicy,
			"specVersion":    "ads.io/v1",
			"counts":         map[string]any{"assets": len(assets), "models": len(modelsList), "workflows": len(workflows), "tools": len(tools), "connections": len(conns), "syncJobs": len(jobs)},
			"guide":          "先 get_guide / discover_catalog，再 validate_* / dry_run_workflow 校验，最后 upsert_*_draft 或 submit_change_request 提交审核；Agent 不能直接发布。",
		}, nil
	})

	s.addControlTool(srv, mc, "get_guide", "获取 ads.io/v1 资源与工作流编排指南", objSchema(map[string]any{}), func(ctx context.Context, req *mcp.CallToolRequest) (any, error) {
		guide := `# Agent Data Studio Control MCP 指南

1. 先调用 get_workspace_context / discover_catalog / describe_table 了解当前工作空间与输入版本。
2. 资源统一使用 ads.io/v1 声明式语义（WorkspaceBundle / Workflow / Model）。工作流 DAG 节点类型：sync（同步任务）、model（SQL 模型）、ready（就绪）、check（行数阈值）、query（只读 SQL）。
3. 任何写操作先 validate_workflow / validate_model / dry_run_workflow 校验，再通过 upsert_workflow_draft / upsert_model_draft / upsert_tool_draft / submit_change_request 提交变更申请。
4. 变更申请进入人工审核队列，必须由人工在 UI/管理 API 审核批准后才会应用；Agent 令牌不能批准、发布或修改凭据。
5. UI、YAML 与 Control MCP 共用 revision 冲突检测、dry-run 与审计；提交更新时提供 baseRevision。
6. 凭据只允许 env:/secret:// 引用，禁止在资源中出现明文密码或令牌。`
		return map[string]any{"guide": guide, "apiVersion": "ads.io/v1"}, nil
	})

	s.addControlTool(srv, mc, "list_connections", "列出连接元数据（只包含凭据引用，不含密钥）", objSchema(map[string]any{}), func(ctx context.Context, req *mcp.CallToolRequest) (any, error) {
		conns, err := s.store.ListConnections(ctx, mc.ws.ID)
		if err != nil {
			return nil, err
		}
		out := []map[string]any{{"id": model.LocalConnectionID, "name": "内置 DuckDB", "kind": "duckdb", "dialect": "duckdb", "role": "destination", "purpose": "warehouse", "status": "connected"}}
		for _, c := range conns {
			out = append(out, map[string]any{
				"id": c.ID, "name": c.Name, "kind": c.Kind, "dialect": c.Dialect, "purpose": c.Purpose,
				"host": c.Host, "port": c.Port, "database": c.Database, "schema": c.Schema, "username": c.Username,
				"secretRef": c.SecretRef, "status": c.Status, "revision": c.Revision, "allowDirectQuery": c.AllowDirectQuery, "allowSync": c.AllowSync,
			})
		}
		return map[string]any{"connections": out}, nil
	})

	s.addControlTool(srv, mc, "discover_catalog", "发现资产、模型、工作流、同步任务和工具摘要", objSchema(map[string]any{"kind": map[string]any{"type": "string"}}), func(ctx context.Context, req *mcp.CallToolRequest) (any, error) {
		var args struct {
			Kind string `json:"kind"`
		}
		_ = ctrlDecode(req, &args)
		out := map[string]any{}
		want := strings.ToLower(args.Kind)
		if want == "" || want == "assets" || want == "asset" {
			assets, _ := s.store.ListAssets(ctx, mc.ws.ID)
			items := []map[string]any{}
			for _, a := range assets {
				items = append(items, map[string]any{"id": a.ID, "name": a.Name, "schema": a.Schema, "origin": a.Origin, "modelId": a.ModelID, "rowCount": a.RowCount, "currentVersion": a.CurrentVersion, "currentVersionId": a.CurrentVersionID})
			}
			out["assets"] = items
		}
		if want == "" || want == "models" || want == "model" {
			modelsList, _ := s.store.ListModels(ctx, mc.ws.ID)
			items := []map[string]any{}
			for _, m := range modelsList {
				items = append(items, map[string]any{"id": m.ID, "name": m.Name, "materialization": m.Materialization, "status": m.Status, "revision": m.Revision, "triggerMode": m.TriggerMode, "cron": m.Cron, "rowCount": m.RowCount})
			}
			out["models"] = items
		}
		if want == "" || want == "workflows" || want == "workflow" {
			workflows, _ := s.store.ListWorkflows(ctx, mc.ws.ID)
			items := []map[string]any{}
			for _, w := range workflows {
				items = append(items, map[string]any{"id": w.ID, "name": w.Name, "enabled": w.Enabled, "revision": w.Revision, "cron": w.Cron, "timezone": w.Timezone, "steps": len(w.Steps), "lastRunAt": w.LastRunAt})
			}
			out["workflows"] = items
		}
		if want == "" || want == "syncjobs" || want == "sync" {
			jobs, _ := s.store.ListSyncJobs(ctx, mc.ws.ID)
			items := []map[string]any{}
			for _, j := range jobs {
				items = append(items, map[string]any{"id": j.ID, "name": j.Name, "sourceTable": j.SourceTable, "targetTable": j.TargetTable, "mode": j.Mode, "status": j.Status, "confirmedWatermark": j.ConfirmedWatermark, "revision": j.Revision})
			}
			out["syncJobs"] = items
		}
		if want == "" || want == "tools" || want == "tool" {
			tools, _ := s.store.ListTools(ctx, mc.ws.ID)
			items := []map[string]any{}
			for _, t := range tools {
				items = append(items, map[string]any{"id": t.ID, "name": t.Name, "kind": t.Kind, "status": t.Status, "revision": t.Revision, "connectionId": t.ConnectionID})
			}
			out["tools"] = items
		}
		return out, nil
	})

	resolveAsset := func(ctx context.Context, id, name string) (model.Asset, error) {
		if id != "" {
			if a, err := s.store.GetAsset(ctx, mc.ws.ID, id); err == nil {
				return a, nil
			}
		}
		if name != "" {
			if a, err := s.store.FindAssetByName(ctx, mc.ws.ID, "main", name); err == nil {
				return a, nil
			}
		}
		return model.Asset{}, fmt.Errorf("资产不存在")
	}

	s.addControlTool(srv, mc, "describe_table", "查看资产表结构、版本与行数", objSchema(map[string]any{"assetId": map[string]any{"type": "string"}, "name": map[string]any{"type": "string"}}), func(ctx context.Context, req *mcp.CallToolRequest) (any, error) {
		var args struct {
			AssetID string `json:"assetId"`
			Name    string `json:"name"`
		}
		_ = ctrlDecode(req, &args)
		a, err := resolveAsset(ctx, args.AssetID, args.Name)
		if err != nil {
			return nil, err
		}
		versions, _ := s.store.ListAssetVersions(ctx, mc.ws.ID, a.ID)
		vsum := []map[string]any{}
		for _, v := range versions {
			vsum = append(vsum, map[string]any{"id": v.ID, "version": v.Version, "rowCount": v.RowCount, "sizeBytes": v.SizeBytes, "createdAt": v.CreatedAt, "isCurrent": v.IsCurrent})
		}
		return map[string]any{"asset": map[string]any{"id": a.ID, "name": a.Name, "schema": a.Schema, "origin": a.Origin, "description": a.Description, "rowCount": a.RowCount, "currentVersion": a.CurrentVersion, "columns": a.Columns}, "versions": vsum}, nil
	})

	s.addControlTool(srv, mc, "sample_rows", "抽样查看资产样例数据（只读，最多 20 行）", objSchema(map[string]any{"assetId": map[string]any{"type": "string"}, "name": map[string]any{"type": "string"}, "limit": map[string]any{"type": "number"}}), func(ctx context.Context, req *mcp.CallToolRequest) (any, error) {
		var args struct {
			AssetID string `json:"assetId"`
			Name    string `json:"name"`
			Limit   int    `json:"limit"`
		}
		_ = ctrlDecode(req, &args)
		a, err := resolveAsset(ctx, args.AssetID, args.Name)
		if err != nil {
			return nil, err
		}
		limit := args.Limit
		if limit <= 0 || limit > 20 {
			limit = 10
		}
		rows := a.SampleRows
		if len(rows) > limit {
			rows = rows[:limit]
		}
		return map[string]any{"assetId": a.ID, "name": a.Name, "columns": a.Columns, "rows": rows, "returned": len(rows), "totalRows": a.RowCount}, nil
	})

	parseWorkflowArg := func(ctx context.Context, args struct {
		Workflow json.RawMessage `json:"workflow"`
		YAML     string          `json:"yaml"`
	}) (model.Workflow, error) {
		var w model.Workflow
		if len(bytes.TrimSpace(args.Workflow)) > 0 && string(bytes.TrimSpace(args.Workflow)) != "null" {
			if err := json.Unmarshal(args.Workflow, &w); err != nil {
				return w, fmt.Errorf("workflow 参数非法: %v", err)
			}
		} else if strings.TrimSpace(args.YAML) != "" {
			doc, err := wfspec.ParseYAML(args.YAML)
			if err != nil {
				return w, err
			}
			if len(doc.Workflows) == 0 {
				return w, fmt.Errorf("YAML 中未找到工作流定义")
			}
			w = doc.Workflows[0]
		} else {
			return w, fmt.Errorf("需要提供 workflow 对象或 yaml")
		}
		if err := wfspec.NormalizeWorkflow(&w); err != nil {
			return w, err
		}
		if err := s.validateWorkflowResources(ctx, mc.ws.ID, w); err != nil {
			return w, err
		}
		return w, nil
	}

	s.addControlTool(srv, mc, "validate_workflow", "校验工作流 DAG、cron、时区与资源引用（无副作用）", objSchema(map[string]any{"workflow": map[string]any{"type": "object"}, "yaml": map[string]any{"type": "string"}}), func(ctx context.Context, req *mcp.CallToolRequest) (any, error) {
		var args struct {
			Workflow json.RawMessage `json:"workflow"`
			YAML     string          `json:"yaml"`
		}
		_ = ctrlDecode(req, &args)
		w, err := parseWorkflowArg(ctx, args)
		if err != nil {
			return nil, err
		}
		ordered, err := wfspec.TopoSort(w)
		if err != nil {
			return nil, err
		}
		order := []string{}
		for _, st := range ordered {
			order = append(order, st.ID)
		}
		return map[string]any{"valid": true, "name": w.Name, "cron": w.Cron, "timezone": w.Timezone, "steps": len(w.Steps), "topoOrder": order, "notes": []string{"ads.io/v1 校验通过", "DAG 无循环依赖", "资源引用存在"}}, nil
	})

	s.addControlTool(srv, mc, "dry_run_workflow", "对工作流执行无副作用 Dry-run：解析 DAG、调度时间、输入快照与步骤计划", objSchema(map[string]any{"workflowId": map[string]any{"type": "string"}, "workflow": map[string]any{"type": "object"}, "yaml": map[string]any{"type": "string"}, "bizDate": map[string]any{"type": "string"}}), func(ctx context.Context, req *mcp.CallToolRequest) (any, error) {
		var args struct {
			WorkflowID string          `json:"workflowId"`
			Workflow   json.RawMessage `json:"workflow"`
			YAML       string          `json:"yaml"`
			BizDate    string          `json:"bizDate"`
		}
		_ = ctrlDecode(req, &args)
		var w model.Workflow
		var err error
		if args.WorkflowID != "" {
			w, err = s.store.GetWorkflow(ctx, mc.ws.ID, args.WorkflowID)
			if err != nil {
				return nil, fmt.Errorf("工作流不存在")
			}
			err = wfspec.NormalizeWorkflow(&w)
		} else {
			w, err = parseWorkflowArg(ctx, struct {
				Workflow json.RawMessage `json:"workflow"`
				YAML     string          `json:"yaml"`
			}{args.Workflow, args.YAML})
		}
		if err != nil {
			return nil, err
		}
		ordered, err := wfspec.TopoSort(w)
		if err != nil {
			return nil, err
		}
		loc, _ := time.LoadLocation(w.Timezone)
		bizDate := args.BizDate
		if bizDate == "" && loc != nil {
			bizDate = time.Now().In(loc).Format("2006-01-02")
		}
		sched, _ := wfspec.ParseCron(w.Cron)
		next := ""
		if sched != nil && loc != nil {
			next = sched.Next(time.Now().In(loc)).Format(time.RFC3339)
		}
		assets, _ := s.store.ListAssets(ctx, mc.ws.ID)
		modelsList, _ := s.store.ListModels(ctx, mc.ws.ID)
		steps := []map[string]any{}
		for i, st := range ordered {
			steps = append(steps, map[string]any{"seq": i, "id": st.ID, "kind": st.Kind, "ref": st.Ref, "label": st.Label, "parents": st.Parents})
		}
		return map[string]any{
			"valid": true, "workflow": w.Name, "cron": w.Cron, "timezone": w.Timezone, "bizDate": bizDate, "nextTrigger": next,
			"steps": steps, "inputSnapshot": map[string]any{"assets": len(assets), "models": len(modelsList), "capturedAt": model.NowISO()},
			"dryRunReport": []model.DryRunItem{
				{Label: "节点数量", Value: fmt.Sprintf("%d 个", len(ordered))},
				{Label: "调度", Value: w.Cron + " · " + w.Timezone},
				{Label: "下次触发", Value: next},
				{Label: "输入资产", Value: fmt.Sprintf("%d 个", len(assets))},
			},
		}, nil
	})

	s.addControlTool(srv, mc, "upsert_workflow_draft", "提交工作流草稿变更申请（进入待审队列，不直接发布）", objSchema(map[string]any{"workflow": map[string]any{"type": "object"}, "yaml": map[string]any{"type": "string"}, "baseRevision": map[string]any{"type": "number"}, "title": map[string]any{"type": "string"}, "summary": map[string]any{"type": "string"}}), func(ctx context.Context, req *mcp.CallToolRequest) (any, error) {
		var args struct {
			Workflow     json.RawMessage `json:"workflow"`
			YAML         string          `json:"yaml"`
			BaseRevision int             `json:"baseRevision"`
			Title        string          `json:"title"`
			Summary      string          `json:"summary"`
		}
		_ = ctrlDecode(req, &args)
		w, err := parseWorkflowArg(ctx, struct {
			Workflow json.RawMessage `json:"workflow"`
			YAML     string          `json:"yaml"`
		}{args.Workflow, args.YAML})
		if err != nil {
			return nil, err
		}
		if args.BaseRevision > 0 {
			w.Revision = args.BaseRevision
		}
		raw, _ := json.Marshal(w)
		cr, err := s.submitChangeRequest(ctx, mc.ws.ID, mc.actor, model.ChangeRequest{
			Title: args.Title, Summary: args.Summary, AgentName: mc.actor, TargetType: "workflow", BaseRevision: args.BaseRevision, Proposed: raw,
		})
		if err != nil {
			return nil, err
		}
		s.hub.Publish(mc.ws.ID, "change_request", cr)
		return map[string]any{"changeRequestId": cr.ID, "status": cr.Status, "title": cr.Title, "action": cr.Action, "baseRevision": cr.BaseRevision, "validationNotes": cr.ValidationNotes, "dryRunReport": cr.DryRunReport, "note": "已提交人工审核，审核通过前不会发布"}, nil
	})

	parseModelArg := func(args struct {
		Model json.RawMessage `json:"model"`
		YAML  string          `json:"yaml"`
	}) (model.SqlModel, error) {
		var m model.SqlModel
		if len(bytes.TrimSpace(args.Model)) > 0 && string(bytes.TrimSpace(args.Model)) != "null" {
			if err := json.Unmarshal(args.Model, &m); err != nil {
				return m, fmt.Errorf("model 参数非法: %v", err)
			}
		} else if strings.TrimSpace(args.YAML) != "" {
			doc, err := wfspec.ParseYAML(args.YAML)
			if err != nil {
				return m, err
			}
			if len(doc.Models) == 0 {
				return m, fmt.Errorf("YAML 中未找到模型定义")
			}
			m = doc.Models[0]
		} else {
			return m, fmt.Errorf("需要提供 model 对象或 yaml")
		}
		if err := wfspec.NormalizeModel(&m); err != nil {
			return m, err
		}
		if err := validateModelPayload(&m); err != nil {
			return m, err
		}
		return m, nil
	}

	s.addControlTool(srv, mc, "validate_model", "校验模型 SQL、物化方式、测试与参数定义（无副作用）", objSchema(map[string]any{"model": map[string]any{"type": "object"}, "yaml": map[string]any{"type": "string"}}), func(ctx context.Context, req *mcp.CallToolRequest) (any, error) {
		var args struct {
			Model json.RawMessage `json:"model"`
			YAML  string          `json:"yaml"`
		}
		_ = ctrlDecode(req, &args)
		m, err := parseModelArg(args)
		if err != nil {
			return nil, err
		}
		return map[string]any{"valid": true, "name": m.Name, "materialization": m.Materialization, "tests": m.Tests, "params": m.Params, "triggerMode": m.TriggerMode, "cron": m.Cron, "timezone": m.Timezone, "notes": []string{"ads.io/v1 模型校验通过"}}, nil
	})

	s.addControlTool(srv, mc, "upsert_model_draft", "提交模型草稿变更申请（进入待审队列，不直接发布）", objSchema(map[string]any{"model": map[string]any{"type": "object"}, "yaml": map[string]any{"type": "string"}, "baseRevision": map[string]any{"type": "number"}, "title": map[string]any{"type": "string"}, "summary": map[string]any{"type": "string"}}), func(ctx context.Context, req *mcp.CallToolRequest) (any, error) {
		var args struct {
			Model        json.RawMessage `json:"model"`
			YAML         string          `json:"yaml"`
			BaseRevision int             `json:"baseRevision"`
			Title        string          `json:"title"`
			Summary      string          `json:"summary"`
		}
		_ = ctrlDecode(req, &args)
		m, err := parseModelArg(struct {
			Model json.RawMessage `json:"model"`
			YAML  string          `json:"yaml"`
		}{args.Model, args.YAML})
		if err != nil {
			return nil, err
		}
		if args.BaseRevision > 0 {
			m.Revision = args.BaseRevision
		}
		raw, _ := json.Marshal(m)
		cr, err := s.submitChangeRequest(ctx, mc.ws.ID, mc.actor, model.ChangeRequest{
			Title: args.Title, Summary: args.Summary, AgentName: mc.actor, TargetType: "model", BaseRevision: args.BaseRevision, Proposed: raw,
		})
		if err != nil {
			return nil, err
		}
		s.hub.Publish(mc.ws.ID, "change_request", cr)
		return map[string]any{"changeRequestId": cr.ID, "status": cr.Status, "title": cr.Title, "action": cr.Action, "baseRevision": cr.BaseRevision, "validationNotes": cr.ValidationNotes, "dryRunReport": cr.DryRunReport, "note": "已提交人工审核，审核通过前不会发布"}, nil
	})

	s.addControlTool(srv, mc, "upsert_tool_draft", "提交只读 SQL 工具草稿变更申请（进入待审队列）", objSchema(map[string]any{"tool": map[string]any{"type": "object"}, "title": map[string]any{"type": "string"}, "summary": map[string]any{"type": "string"}}), func(ctx context.Context, req *mcp.CallToolRequest) (any, error) {
		var args struct {
			Tool    json.RawMessage `json:"tool"`
			Title   string          `json:"title"`
			Summary string          `json:"summary"`
		}
		_ = ctrlDecode(req, &args)
		if len(bytes.TrimSpace(args.Tool)) == 0 {
			return nil, fmt.Errorf("缺少 tool 对象")
		}
		var t model.Tool
		if err := json.Unmarshal(args.Tool, &t); err != nil {
			return nil, err
		}
		raw, _ := json.Marshal(t)
		cr, err := s.submitChangeRequest(ctx, mc.ws.ID, mc.actor, model.ChangeRequest{
			Title: args.Title, Summary: args.Summary, AgentName: mc.actor, TargetType: "tool", Action: "create", Proposed: raw,
		})
		if err != nil {
			return nil, err
		}
		s.hub.Publish(mc.ws.ID, "change_request", cr)
		return map[string]any{"changeRequestId": cr.ID, "status": cr.Status, "title": cr.Title, "validationNotes": cr.ValidationNotes}, nil
	})

	s.addControlTool(srv, mc, "submit_change_request", "提交通用 ads.io/v1 资源变更申请（待人工审核）", objSchema(map[string]any{"targetType": map[string]any{"type": "string"}, "proposed": map[string]any{"type": "object"}, "baseRevision": map[string]any{"type": "number"}, "title": map[string]any{"type": "string"}, "summary": map[string]any{"type": "string"}}, "targetType", "proposed"), func(ctx context.Context, req *mcp.CallToolRequest) (any, error) {
		var args struct {
			TargetType   string          `json:"targetType"`
			Proposed     json.RawMessage `json:"proposed"`
			BaseRevision int             `json:"baseRevision"`
			Title        string          `json:"title"`
			Summary      string          `json:"summary"`
		}
		_ = ctrlDecode(req, &args)
		cr, err := s.submitChangeRequest(ctx, mc.ws.ID, mc.actor, model.ChangeRequest{
			Title: args.Title, Summary: args.Summary, AgentName: mc.actor, TargetType: args.TargetType, BaseRevision: args.BaseRevision, Proposed: args.Proposed,
		})
		if err != nil {
			return nil, err
		}
		s.hub.Publish(mc.ws.ID, "change_request", cr)
		return map[string]any{"changeRequestId": cr.ID, "status": cr.Status, "title": cr.Title, "action": cr.Action, "validationNotes": cr.ValidationNotes, "dryRunReport": cr.DryRunReport}, nil
	})

	s.addControlTool(srv, mc, "get_change_diff", "查看变更申请的 before/after diff、dry-run 与校验状态", objSchema(map[string]any{"changeRequestId": map[string]any{"type": "string"}}, "changeRequestId"), func(ctx context.Context, req *mcp.CallToolRequest) (any, error) {
		var args struct {
			ChangeRequestID string `json:"changeRequestId"`
		}
		_ = ctrlDecode(req, &args)
		cr, err := s.store.GetChangeRequest(ctx, mc.ws.ID, args.ChangeRequestID)
		if err != nil {
			return nil, fmt.Errorf("变更申请不存在")
		}
		return map[string]any{
			"id": cr.ID, "title": cr.Title, "summary": cr.Summary, "targetType": cr.TargetType, "action": cr.Action, "status": cr.Status,
			"validationPassed": cr.ValidationPassed, "validationNotes": cr.ValidationNotes, "dryRunReport": cr.DryRunReport,
			"yamlBefore": cr.YAMLBefore, "yamlAfter": cr.YAMLAfter, "reviewedBy": cr.ReviewedBy, "reviewedAt": cr.ReviewedAt,
		}, nil
	})

	s.addControlTool(srv, mc, "list_change_requests", "列出变更审核队列", objSchema(map[string]any{"status": map[string]any{"type": "string"}, "limit": map[string]any{"type": "number"}}), func(ctx context.Context, req *mcp.CallToolRequest) (any, error) {
		var args struct {
			Status string `json:"status"`
			Limit  int    `json:"limit"`
		}
		_ = ctrlDecode(req, &args)
		list, err := s.store.ListChangeRequests(ctx, mc.ws.ID, args.Limit)
		if err != nil {
			return nil, err
		}
		out := []map[string]any{}
		for _, cr := range list {
			if args.Status != "" && cr.Status != args.Status {
				continue
			}
			out = append(out, map[string]any{"id": cr.ID, "title": cr.Title, "targetType": cr.TargetType, "action": cr.Action, "status": cr.Status, "risk": cr.Risk, "createdAt": cr.CreatedAt, "agentName": cr.AgentName})
		}
		return map[string]any{"changeRequests": out}, nil
	})

	s.addControlTool(srv, mc, "list_audit_events", "查询工作空间审计与运行事件", objSchema(map[string]any{"limit": map[string]any{"type": "number"}}), func(ctx context.Context, req *mcp.CallToolRequest) (any, error) {
		var args struct {
			Limit int `json:"limit"`
		}
		_ = ctrlDecode(req, &args)
		if args.Limit <= 0 || args.Limit > 100 {
			args.Limit = 50
		}
		events, err := s.store.ListAudit(ctx, mc.ws.ID, args.Limit)
		if err != nil {
			return nil, err
		}
		return map[string]any{"events": events}, nil
	})

	s.addControlTool(srv, mc, "list_runs", "列出工作流运行实例与状态", objSchema(map[string]any{"limit": map[string]any{"type": "number"}}), func(ctx context.Context, req *mcp.CallToolRequest) (any, error) {
		var args struct {
			Limit int `json:"limit"`
		}
		_ = ctrlDecode(req, &args)
		if args.Limit <= 0 || args.Limit > 100 {
			args.Limit = 20
		}
		runs, err := s.store.ListRuns(ctx, mc.ws.ID, args.Limit)
		if err != nil {
			return nil, err
		}
		runs = s.enrichRuns(ctx, mc.ws.ID, runs)
		out := []map[string]any{}
		for _, run := range runs {
			out = append(out, map[string]any{"id": run.ID, "targetType": run.TargetType, "targetId": run.TargetID, "targetName": run.TargetName, "trigger": run.Trigger, "bizDate": run.BizDate, "status": run.Status, "workflowRevision": run.WorkflowRevision, "retryCount": run.RetryCount, "error": run.Error, "startedAt": run.StartedAt, "finishedAt": run.FinishedAt})
		}
		return map[string]any{"runs": out}, nil
	})

	s.addControlTool(srv, mc, "get_run", "查看运行实例步骤与最后日志", objSchema(map[string]any{"runId": map[string]any{"type": "string"}}, "runId"), func(ctx context.Context, req *mcp.CallToolRequest) (any, error) {
		var args struct {
			RunID string `json:"runId"`
		}
		_ = ctrlDecode(req, &args)
		run, err := s.store.GetRun(ctx, mc.ws.ID, args.RunID)
		if err != nil {
			return nil, fmt.Errorf("运行实例不存在")
		}
		run = s.enrichRuns(ctx, mc.ws.ID, []model.Run{run})[0]
		steps, _ := s.store.ListRunSteps(ctx, run.ID)
		logs, _ := s.store.ListRunLogs(ctx, run.ID, 0, 50)
		return map[string]any{"run": map[string]any{"id": run.ID, "targetName": run.TargetName, "status": run.Status, "bizDate": run.BizDate, "trigger": run.Trigger, "timezone": run.Timezone, "workflowRevision": run.WorkflowRevision, "error": run.Error, "results": run.Results}, "steps": steps, "logs": logs}, nil
	})
}
