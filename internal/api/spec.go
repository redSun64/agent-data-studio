package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"gopkg.in/yaml.v3"

	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/store"
	"github.com/redSun64/agent-data-studio/internal/wfspec"
)

type plannedWorkflow struct {
	Proposed     model.Workflow
	Existing     *model.Workflow
	Action       string
	BaseRevision int
}

type plannedModel struct {
	Proposed     model.SqlModel
	Existing     *model.SqlModel
	Action       string
	BaseRevision int
}

type specPlan struct {
	Doc       wfspec.ResourceDoc
	Workflows []plannedWorkflow
	Models    []plannedModel
	Notes     []string
	DryRun    []model.DryRunItem
}

func (s *Server) workspaceBundle(ctx context.Context, ws model.Workspace) (map[string]any, error) {
	workflows, err := s.store.ListWorkflows(ctx, ws.ID)
	if err != nil {
		return nil, err
	}
	modelsList, err := s.store.ListModels(ctx, ws.ID)
	if err != nil {
		return nil, err
	}
	syncJobs, _ := s.store.ListSyncJobs(ctx, ws.ID)
	connections, _ := s.store.ListConnections(ctx, ws.ID)
	sanitizedConns := []map[string]any{}
	for _, c := range connections {
		sanitizedConns = append(sanitizedConns, map[string]any{
			"id": c.ID, "name": c.Name, "kind": c.Kind, "dialect": c.Dialect, "purpose": c.Purpose,
			"host": c.Host, "port": c.Port, "database": c.Database, "schema": c.Schema, "username": c.Username,
			"secretRef": c.SecretRef, "sslMode": c.SSLMode, "revision": c.Revision,
		})
	}
	tools, _ := s.store.ListTools(ctx, ws.ID)
	endpoints, _ := s.store.ListEndpoints(ctx, ws.ID)
	return map[string]any{
		"apiVersion": "ads.io/v1",
		"kind":       "WorkspaceBundle",
		"metadata":   map[string]any{"workspace": ws.Slug, "name": ws.Name},
		"agentPolicy": map[string]any{
			"autonomy":  ws.AutonomyPolicy,
			"controlMcp": "/control-mcp/" + ws.Slug,
		},
		"sources":    sanitizedConns,
		"syncJobs":   syncJobs,
		"models":     modelsList,
		"workflows":  workflows,
		"tools":      tools,
		"endpoints":  endpoints,
		"generatedAt": model.NowISO(),
	}, nil
}

func (s *Server) handleWorkspaceYAML(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	bundle, err := s.workspaceBundle(r.Context(), ws)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	b, err := yaml.Marshal(bundle)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "yaml_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"yaml": string(b), "apiVersion": "ads.io/v1", "kind": "WorkspaceBundle"})
}

func findWorkflowExisting(ctx context.Context, st *store.Store, wsID string, w model.Workflow) *model.Workflow {
	if w.ID != "" {
		if ex, err := st.GetWorkflow(ctx, wsID, w.ID); err == nil {
			return &ex
		}
	}
	if w.Name != "" {
		if ex, err := st.GetWorkflowByName(ctx, wsID, w.Name); err == nil {
			return &ex
		}
	}
	return nil
}

func findModelExisting(ctx context.Context, st *store.Store, wsID string, m model.SqlModel) *model.SqlModel {
	if m.ID != "" {
		if ex, err := st.GetModel(ctx, wsID, m.ID); err == nil {
			return &ex
		}
	}
	if m.Name != "" {
		if ex, err := st.GetModelByName(ctx, wsID, m.Name); err == nil {
			return &ex
		}
	}
	return nil
}

func (s *Server) planSpec(ctx context.Context, wsID string, doc wfspec.ResourceDoc) (specPlan, error) {
	plan := specPlan{Doc: doc, Notes: []string{}, DryRun: []model.DryRunItem{}}
	if len(doc.Workflows) > 80 {
		return plan, fmt.Errorf("单次最多声明 80 个工作流")
	}
	if len(doc.Models) > 200 {
		return plan, fmt.Errorf("单次最多声明 200 个模型")
	}
	allowedModels := map[string]bool{}
	for i := range doc.Models {
		m := doc.Models[i]
		if err := wfspec.NormalizeModel(&m); err != nil {
			return plan, fmt.Errorf("模型 %s: %w", m.Name, err)
		}
		if err := validateModelPayload(&m); err != nil {
			return plan, fmt.Errorf("模型 %s: %w", m.Name, err)
		}
		ex := findModelExisting(ctx, s.store, wsID, m)
		action := "create"
		baseRev := 0
		if ex != nil {
			action = "update"
			baseRev = ex.Revision
			if m.Revision == 0 || m.Revision != ex.Revision {
				return plan, fmt.Errorf("revision_conflict: 模型 %s 当前 rev %d，提交 rev %d，请刷新后重试", ex.Name, ex.Revision, m.Revision)
			}
			m.ID = ex.ID
		} else if m.Revision > 0 {
			// A create draft may carry revision 1; ignore mismatch on create.
			m.Revision = 1
		}
		allowedModels[strings.ToLower(m.Name)] = true
		plan.Models = append(plan.Models, plannedModel{Proposed: m, Existing: ex, Action: action, BaseRevision: baseRev})
	}
	for i := range doc.Workflows {
		w := doc.Workflows[i]
		if err := wfspec.NormalizeWorkflow(&w); err != nil {
			return plan, fmt.Errorf("工作流 %s: %w", w.Name, err)
		}
		ex := findWorkflowExisting(ctx, s.store, wsID, w)
		action := "create"
		baseRev := 0
		if ex != nil {
			action = "update"
			baseRev = ex.Revision
			if w.Revision == 0 || w.Revision != ex.Revision {
				return plan, fmt.Errorf("revision_conflict: 工作流 %s 当前 rev %d，提交 rev %d，请刷新后重试", ex.Name, ex.Revision, w.Revision)
			}
			w.ID = ex.ID
		} else if w.Revision > 0 {
			w.Revision = 1
		}
		if err := s.validateWorkflowResourcesWithModels(ctx, wsID, w, allowedModels); err != nil {
			return plan, fmt.Errorf("工作流 %s: %w", w.Name, err)
		}
		plan.Workflows = append(plan.Workflows, plannedWorkflow{Proposed: w, Existing: ex, Action: action, BaseRevision: baseRev})
	}
	plan.Notes = append(plan.Notes, fmt.Sprintf("ads.io/v1 校验通过：%d 个工作流、%d 个模型", len(plan.Workflows), len(plan.Models)))
	for _, pw := range plan.Workflows {
		next := ""
		if sched, err := wfspec.ParseCron(pw.Proposed.Cron); err == nil {
			if loc, lerr := time.LoadLocation(pw.Proposed.Timezone); lerr == nil {
				next = sched.Next(time.Now().In(loc)).Format(time.RFC3339)
			}
		}
		plan.DryRun = append(plan.DryRun, model.DryRunItem{Label: "工作流 " + pw.Proposed.Name, Value: fmt.Sprintf("%s · %d 节点 · %s(%s)", pw.Action, len(pw.Proposed.Steps), pw.Proposed.Cron, pw.Proposed.Timezone)})
		if next != "" {
			plan.DryRun = append(plan.DryRun, model.DryRunItem{Label: "下次触发 " + pw.Proposed.Name, Value: next})
		}
	}
	for _, pm := range plan.Models {
		plan.DryRun = append(plan.DryRun, model.DryRunItem{Label: "模型 " + pm.Proposed.Name, Value: fmt.Sprintf("%s · %s · %d 项测试", pm.Action, pm.Proposed.Materialization, len(pm.Proposed.Tests))})
	}
	if len(plan.DryRun) == 0 {
		plan.DryRun = append(plan.DryRun, model.DryRunItem{Label: "变更资源", Value: "0 项"})
	}
	return plan, nil
}

func (s *Server) handleValidateYAML(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	var req struct {
		YAML          string         `json:"yaml"`
		BaseRevisions map[string]int `json:"baseRevisions"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	doc, err := wfspec.ParseYAML(req.YAML)
	if err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{
			"valid": false, "errors": []string{err.Error()}, "notes": []string{}, "dryRun": []model.DryRunItem{},
		})
		return
	}
	if len(req.BaseRevisions) > 0 {
		doc.BaseRevs = req.BaseRevisions
	}
	plan, err := s.planSpec(r.Context(), ws.ID, doc)
	if err != nil {
		status := http.StatusUnprocessableEntity
		code := "validation_error"
		if strings.Contains(err.Error(), "revision_conflict") {
			status, code = http.StatusConflict, "revision_conflict"
		}
		writeJSON(w, status, map[string]any{
			"valid": false, "error": map[string]any{"code": code, "message": err.Error()},
			"errors": []string{err.Error()}, "notes": []string{}, "dryRun": []model.DryRunItem{},
		})
		return
	}
	changes := []map[string]any{}
	for _, pw := range plan.Workflows {
		changes = append(changes, map[string]any{"kind": "Workflow", "name": pw.Proposed.Name, "action": pw.Action, "revision": pw.BaseRevision})
	}
	for _, pm := range plan.Models {
		changes = append(changes, map[string]any{"kind": "Model", "name": pm.Proposed.Name, "action": pm.Action, "revision": pm.BaseRevision})
	}
	writeJSON(w, http.StatusOK, map[string]any{"valid": true, "notes": plan.Notes, "dryRun": plan.DryRun, "changes": changes})
}

func (s *Server) applyPlan(ctx context.Context, ws model.Workspace, plan specPlan, actor string) (map[string]any, error) {
	appliedWorkflows := []map[string]any{}
	appliedModels := []map[string]any{}
	for _, pm := range plan.Models {
		m := pm.Proposed
		m.WorkspaceID = ws.ID
		var saved model.SqlModel
		var err error
		if pm.Existing != nil {
			m.ID = pm.Existing.ID
			m.Revision = pm.Existing.Revision
			m.PublishedAssetID = pm.Existing.PublishedAssetID
			m.LastBuildID = pm.Existing.LastBuildID
			m.LastBuiltAt = pm.Existing.LastBuiltAt
			m.LastDurationMs = pm.Existing.LastDurationMs
			m.RowCount = pm.Existing.RowCount
			if pm.Existing.Status == "published" && (pm.Existing.SQL != m.SQL || pm.Existing.Materialization != m.Materialization) {
				m.Status = "modified"
			} else if m.Status == "" {
				m.Status = pm.Existing.Status
			}
			saved, err = s.store.UpdateModel(ctx, m)
		} else {
			m.ID = ""
			m.Revision = 1
			m.Status = "draft"
			saved, err = s.store.CreateModel(ctx, m)
		}
		if err != nil {
			return nil, err
		}
		appliedModels = append(appliedModels, map[string]any{"id": saved.ID, "name": saved.Name, "action": pm.Action, "revision": saved.Revision})
		s.audit(ws.ID, "admin", "info", actor, "apply_model_spec", saved.Name, 0, fmt.Sprintf("%s 模型 rev %d", pm.Action, saved.Revision))
		s.hub.Publish(ws.ID, "model", map[string]any{"action": "upserted", "id": saved.ID, "name": saved.Name, "revision": saved.Revision})
	}
	for _, pw := range plan.Workflows {
		w := pw.Proposed
		w.WorkspaceID = ws.ID
		var saved model.Workflow
		var err error
		if pw.Existing != nil {
			w.ID = pw.Existing.ID
			w.Revision = pw.Existing.Revision
			w.CreatedBy = pw.Existing.CreatedBy
			w.CreatedAt = pw.Existing.CreatedAt
			w.LastRunAt = pw.Existing.LastRunAt
			saved, err = s.store.UpdateWorkflow(ctx, w)
		} else {
			w.ID = ""
			w.Revision = 1
			if w.CreatedBy == "" {
				w.CreatedBy = actor
			}
			saved, err = s.store.CreateWorkflow(ctx, w)
		}
		if err != nil {
			return nil, err
		}
		appliedWorkflows = append(appliedWorkflows, map[string]any{"id": saved.ID, "name": saved.Name, "action": pw.Action, "revision": saved.Revision})
		s.audit(ws.ID, "admin", "info", actor, "apply_workflow_spec", saved.Name, 0, fmt.Sprintf("%s 工作流 rev %d，cron=%s", pw.Action, saved.Revision, saved.Cron))
		s.hub.Publish(ws.ID, "workflow", saved)
	}
	s.wf.Wake()
	return map[string]any{"workflows": appliedWorkflows, "models": appliedModels}, nil
}

func (s *Server) handleApplyYAML(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	var req struct {
		YAML          string         `json:"yaml"`
		BaseRevisions map[string]int `json:"baseRevisions"`
		Review        bool           `json:"review"`
		Title         string         `json:"title"`
		Summary       string         `json:"summary"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	doc, err := wfspec.ParseYAML(req.YAML)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	if len(req.BaseRevisions) > 0 {
		doc.BaseRevs = req.BaseRevisions
	}
	plan, err := s.planSpec(r.Context(), ws.ID, doc)
	if err != nil {
		status := http.StatusUnprocessableEntity
		code := "validation_error"
		if strings.Contains(err.Error(), "revision_conflict") {
			status, code = http.StatusConflict, "revision_conflict"
		}
		writeError(w, status, code, err.Error())
		return
	}
	actor := principalFrom(r).Actor
	if req.Review {
		proposed, _ := json.Marshal(doc)
		cr := model.ChangeRequest{
			WorkspaceID: ws.ID, Title: req.Title, Summary: req.Summary, AgentName: actor, TargetType: "yaml", Action: "update",
			Risk: "medium", ValidationPassed: true, ValidationNotes: plan.Notes, DryRunReport: plan.DryRun,
			YAMLBefore: "", YAMLAfter: req.YAML, Proposed: proposed,
		}
		if cr.Title == "" {
			cr.Title = "YAML 工作空间变更"
		}
		saved, cerr := s.store.CreateChangeRequest(r.Context(), cr)
		if cerr != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", cerr.Error())
			return
		}
		s.audit(ws.ID, "admin", "info", actor, "submit_yaml_change_request", saved.Title, 0, "YAML 变更待人工审核")
		s.hub.Publish(ws.ID, "change_request", saved)
		writeJSON(w, http.StatusCreated, map[string]any{"changeRequest": saved, "valid": true, "notes": plan.Notes, "dryRun": plan.DryRun})
		return
	}
	result, err := s.applyPlan(r.Context(), ws, plan, actor)
	if err != nil {
		if errors.Is(err, store.ErrConflict) {
			writeError(w, http.StatusConflict, "revision_conflict", "资源在应用时发生 revision 冲突")
			return
		}
		writeError(w, http.StatusInternalServerError, "apply_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"applied": true, "result": result, "valid": true, "notes": plan.Notes, "dryRun": plan.DryRun})
}

// submitChangeRequest validates a proposed resource and records a pending
// review item. It never mutates live resources; approval is a separate step.
func (s *Server) submitChangeRequest(ctx context.Context, wsID, actor string, req model.ChangeRequest) (model.ChangeRequest, error) {
	req.WorkspaceID = wsID
	req.Status = "pending"
	if req.AgentName == "" {
		req.AgentName = actor
	}
	if req.AgentName == "" {
		req.AgentName = "agent"
	}
	req.ValidationNotes = []string{}
	req.DryRunReport = []model.DryRunItem{}
	switch req.TargetType {
	case "workflow":
		var w model.Workflow
		if err := json.Unmarshal(req.Proposed, &w); err != nil {
			return req, fmt.Errorf("工作流草稿 JSON 非法: %v", err)
		}
		if err := wfspec.NormalizeWorkflow(&w); err != nil {
			return req, err
		}
		if err := s.validateWorkflowResources(ctx, wsID, w); err != nil {
			return req, err
		}
		ex := findWorkflowExisting(ctx, s.store, wsID, w)
		if req.BaseRevision > 0 || (w.Revision > 0 && ex != nil) {
			if ex == nil {
				return req, fmt.Errorf("revision_conflict: 目标工作流不存在")
			}
			base := req.BaseRevision
			if base == 0 {
				base = w.Revision
			}
			if ex.Revision != base {
				return req, fmt.Errorf("revision_conflict: 工作流当前 rev %d，提交基于 rev %d", ex.Revision, base)
			}
		} else if ex != nil {
			return req, fmt.Errorf("revision_conflict: 工作流 %s 已存在，请提供 baseRevision", ex.Name)
		}
		if ex == nil {
			req.Action = "create"
			req.TargetID = ""
			req.BaseRevision = 0
		} else {
			req.Action = "update"
			req.TargetID = ex.ID
			req.BaseRevision = ex.Revision
			w.ID = ex.ID
			w.Revision = ex.Revision
		}
		before, _ := yaml.Marshal(ex)
		after, _ := yaml.Marshal(w)
		req.Proposed, _ = json.Marshal(w)
		req.YAMLBefore, req.YAMLAfter = string(before), string(after)
		req.Title = defaultString(req.Title, req.Action+" 工作流 "+w.Name)
		req.Summary = defaultString(req.Summary, fmt.Sprintf("%s工作流 %s，%d 个节点，cron=%s", req.Action, w.Name, len(w.Steps), w.Cron))
		req.Risk = defaultString(req.Risk, "low")
		req.ValidationPassed = true
		req.ValidationNotes = append(req.ValidationNotes, "ads.io/v1 工作流定义校验通过", "DAG 无循环依赖且资源引用存在", "cron 与 timezone 合法")
		req.DryRunReport = append(req.DryRunReport,
			model.DryRunItem{Label: "节点数量", Value: fmt.Sprintf("%d 个", len(w.Steps))},
			model.DryRunItem{Label: "调度表达式", Value: w.Cron + " · " + w.Timezone},
			model.DryRunItem{Label: "变更动作", Value: req.Action},
		)
	case "model":
		var m model.SqlModel
		if err := json.Unmarshal(req.Proposed, &m); err != nil {
			return req, fmt.Errorf("模型草稿 JSON 非法: %v", err)
		}
		if err := wfspec.NormalizeModel(&m); err != nil {
			return req, err
		}
		if err := validateModelPayload(&m); err != nil {
			return req, err
		}
		ex := findModelExisting(ctx, s.store, wsID, m)
		if req.BaseRevision > 0 || (m.Revision > 0 && ex != nil) {
			if ex == nil {
				return req, fmt.Errorf("revision_conflict: 目标模型不存在")
			}
			base := req.BaseRevision
			if base == 0 {
				base = m.Revision
			}
			if ex.Revision != base {
				return req, fmt.Errorf("revision_conflict: 模型当前 rev %d，提交基于 rev %d", ex.Revision, base)
			}
		} else if ex != nil {
			return req, fmt.Errorf("revision_conflict: 模型 %s 已存在，请提供 baseRevision", ex.Name)
		}
		if ex == nil {
			req.Action = "create"
			req.TargetID = ""
			req.BaseRevision = 0
		} else {
			req.Action = "update"
			req.TargetID = ex.ID
			req.BaseRevision = ex.Revision
			m.ID = ex.ID
			m.Revision = ex.Revision
		}
		before, _ := yaml.Marshal(ex)
		after, _ := yaml.Marshal(m)
		req.Proposed, _ = json.Marshal(m)
		req.YAMLBefore, req.YAMLAfter = string(before), string(after)
		req.Title = defaultString(req.Title, req.Action+" 模型 "+m.Name)
		req.Summary = defaultString(req.Summary, fmt.Sprintf("%s模型 %s（%s），%d 项质量测试", req.Action, m.Name, m.Materialization, len(m.Tests)))
		req.Risk = defaultString(req.Risk, "low")
		req.ValidationPassed = true
		req.ValidationNotes = append(req.ValidationNotes, "ads.io/v1 模型定义校验通过", "SQL、物化方式与质量测试合法", "仅写入内置 DuckDB 存储")
		req.DryRunReport = append(req.DryRunReport,
			model.DryRunItem{Label: "物化方式", Value: m.Materialization},
			model.DryRunItem{Label: "测试数量", Value: fmt.Sprintf("%d 项", len(m.Tests))},
			model.DryRunItem{Label: "变更动作", Value: req.Action},
		)
	case "yaml":
		var doc wfspec.ResourceDoc
		if err := json.Unmarshal(req.Proposed, &doc); err != nil {
			return req, fmt.Errorf("YAML 资源草稿非法: %v", err)
		}
		plan, err := s.planSpec(ctx, wsID, doc)
		if err != nil {
			return req, err
		}
		req.ValidationPassed = true
		req.ValidationNotes = plan.Notes
		req.DryRunReport = plan.DryRun
		req.Title = defaultString(req.Title, "YAML 工作空间变更")
		req.Summary = defaultString(req.Summary, fmt.Sprintf("YAML 声明 %d 个工作流、%d 个模型", len(plan.Workflows), len(plan.Models)))
		req.Risk = defaultString(req.Risk, "medium")
		req.Action = "update"
	case "tool":
		var t model.Tool
		if err := json.Unmarshal(req.Proposed, &t); err != nil {
			return req, fmt.Errorf("工具草稿 JSON 非法: %v", err)
		}
		if t.Status == "" {
			t.Status = "draft"
		}
		if t.Revision <= 0 {
			t.Revision = 1
		}
		if err := s.validateTool(ctx, wsID, t); err != nil {
			return req, err
		}
		req.Action = "create"
		req.Title = defaultString(req.Title, "新增工具草稿 "+t.Name)
		req.Summary = defaultString(req.Summary, "Agent 提交的工具草稿，等待人工审核")
		req.Risk = defaultString(req.Risk, "low")
		req.ValidationPassed = true
		req.ValidationNotes = []string{"工具 SQL 模板参数校验通过", "只读守卫已启用"}
		req.YAMLAfter = t.Content
		req.DryRunReport = []model.DryRunItem{{Label: "工具类型", Value: t.Kind}, {Label: "参数数量", Value: fmt.Sprintf("%d 个", len(t.Params))}}
	default:
		return req, fmt.Errorf("不支持的变更目标类型 %s", req.TargetType)
	}
	return s.store.CreateChangeRequest(ctx, req)
}

func defaultString(v, def string) string {
	if strings.TrimSpace(v) != "" {
		return v
	}
	return def
}

func (s *Server) handleListChangeRequests(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	list, err := s.store.ListChangeRequests(r.Context(), ws.ID, 100)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"changeRequests": list})
}

func (s *Server) handleGetChangeRequest(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	cr, err := s.store.GetChangeRequest(r.Context(), ws.ID, chi.URLParam(r, "crId"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "变更申请不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, cr)
}

func (s *Server) handleCreateChangeRequest(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	var cr model.ChangeRequest
	if err := decodeJSON(r, &cr); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	saved, err := s.submitChangeRequest(r.Context(), ws.ID, principalFrom(r).Actor, cr)
	if err != nil {
		status := http.StatusUnprocessableEntity
		code := "validation_error"
		if strings.Contains(err.Error(), "revision_conflict") {
			status, code = http.StatusConflict, "revision_conflict"
		}
		writeError(w, status, code, err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "create_change_request", saved.Title, 0, saved.Summary)
	s.hub.Publish(ws.ID, "change_request", saved)
	writeJSON(w, http.StatusCreated, saved)
}

func (s *Server) applyChangeRequest(ctx context.Context, ws model.Workspace, cr model.ChangeRequest, actor string) (map[string]any, error) {
	switch cr.TargetType {
	case "workflow":
		var w model.Workflow
		if err := json.Unmarshal(cr.Proposed, &w); err != nil {
			return nil, err
		}
		if err := wfspec.NormalizeWorkflow(&w); err != nil {
			return nil, err
		}
		if err := s.validateWorkflowResources(ctx, ws.ID, w); err != nil {
			return nil, err
		}
		ex := findWorkflowExisting(ctx, s.store, ws.ID, w)
		if cr.BaseRevision == 0 {
			if ex != nil {
				return nil, fmt.Errorf("revision_conflict: 工作流 %s 在审核期间已存在，请重新提交", ex.Name)
			}
			w.ID = ""
			w.WorkspaceID = ws.ID
			w.Revision = 1
			w.CreatedBy = cr.AgentName
			saved, err := s.store.CreateWorkflow(ctx, w)
			if err != nil {
				return nil, err
			}
			s.audit(ws.ID, "admin", "info", actor, "apply_workflow_change", saved.Name, 0, fmt.Sprintf("审核通过并创建工作流 rev %d", saved.Revision))
			s.hub.Publish(ws.ID, "workflow", saved)
			return map[string]any{"targetType": "workflow", "id": saved.ID, "name": saved.Name, "revision": saved.Revision}, nil
		}
		if ex == nil {
			return nil, fmt.Errorf("revision_conflict: 目标工作流已被删除")
		}
		if ex.Revision != cr.BaseRevision {
			return nil, fmt.Errorf("revision_conflict: 工作流当前 rev %d，审核基于 rev %d", ex.Revision, cr.BaseRevision)
		}
		w.ID, w.WorkspaceID, w.Revision = ex.ID, ws.ID, ex.Revision
		w.CreatedBy, w.CreatedAt, w.LastRunAt = ex.CreatedBy, ex.CreatedAt, ex.LastRunAt
		saved, err := s.store.UpdateWorkflow(ctx, w)
		if err != nil {
			if errors.Is(err, store.ErrConflict) {
				return nil, fmt.Errorf("revision_conflict: 工作流在审核期间被修改")
			}
			return nil, err
		}
		s.audit(ws.ID, "admin", "info", actor, "apply_workflow_change", saved.Name, 0, fmt.Sprintf("审核通过并更新工作流 rev %d", saved.Revision))
		s.hub.Publish(ws.ID, "workflow", saved)
		return map[string]any{"targetType": "workflow", "id": saved.ID, "name": saved.Name, "revision": saved.Revision}, nil
	case "model":
		var m model.SqlModel
		if err := json.Unmarshal(cr.Proposed, &m); err != nil {
			return nil, err
		}
		if err := wfspec.NormalizeModel(&m); err != nil {
			return nil, err
		}
		if err := validateModelPayload(&m); err != nil {
			return nil, err
		}
		ex := findModelExisting(ctx, s.store, ws.ID, m)
		if cr.BaseRevision == 0 {
			if ex != nil {
				return nil, fmt.Errorf("revision_conflict: 模型 %s 在审核期间已存在，请重新提交", ex.Name)
			}
			m.ID, m.WorkspaceID, m.Revision, m.Status = "", ws.ID, 1, "draft"
			saved, err := s.store.CreateModel(ctx, m)
			if err != nil {
				return nil, err
			}
			s.audit(ws.ID, "admin", "info", actor, "apply_model_change", saved.Name, 0, "审核通过并创建模型草稿 rev 1")
			s.hub.Publish(ws.ID, "model", saved)
			return map[string]any{"targetType": "model", "id": saved.ID, "name": saved.Name, "revision": saved.Revision}, nil
		}
		if ex == nil {
			return nil, fmt.Errorf("revision_conflict: 目标模型已被删除")
		}
		if ex.Revision != cr.BaseRevision {
			return nil, fmt.Errorf("revision_conflict: 模型当前 rev %d，审核基于 rev %d", ex.Revision, cr.BaseRevision)
		}
		m.ID, m.WorkspaceID, m.Revision = ex.ID, ws.ID, ex.Revision
		m.PublishedAssetID, m.LastBuildID, m.LastBuiltAt, m.LastDurationMs, m.RowCount = ex.PublishedAssetID, ex.LastBuildID, ex.LastBuiltAt, ex.LastDurationMs, ex.RowCount
		if ex.Status == "published" && (ex.SQL != m.SQL || ex.Materialization != m.Materialization) {
			m.Status = "modified"
		} else if m.Status == "" {
			m.Status = ex.Status
		}
		saved, err := s.store.UpdateModel(ctx, m)
		if err != nil {
			if errors.Is(err, store.ErrConflict) {
				return nil, fmt.Errorf("revision_conflict: 模型在审核期间被修改")
			}
			return nil, err
		}
		s.audit(ws.ID, "admin", "info", actor, "apply_model_change", saved.Name, 0, fmt.Sprintf("审核通过并更新模型 rev %d", saved.Revision))
		s.hub.Publish(ws.ID, "model", saved)
		return map[string]any{"targetType": "model", "id": saved.ID, "name": saved.Name, "revision": saved.Revision}, nil
	case "yaml":
		var doc wfspec.ResourceDoc
		if err := json.Unmarshal(cr.Proposed, &doc); err != nil {
			return nil, err
		}
		plan, err := s.planSpec(ctx, ws.ID, doc)
		if err != nil {
			return nil, err
		}
		result, err := s.applyPlan(ctx, ws, plan, actor)
		if err != nil {
			return nil, err
		}
		return map[string]any{"targetType": "yaml", "result": result}, nil
	case "tool":
		var t model.Tool
		if err := json.Unmarshal(cr.Proposed, &t); err != nil {
			return nil, err
		}
		if err := s.validateTool(ctx, ws.ID, t); err != nil {
			return nil, err
		}
		t.WorkspaceID = ws.ID
		t.ID = ""
		t.Status = "draft"
		t.Revision = 1
		t.CreatedBy = "agent"
		saved, err := s.store.CreateTool(ctx, t)
		if err != nil {
			return nil, err
		}
		s.audit(ws.ID, "admin", "info", actor, "apply_tool_change", saved.Name, 0, "审核通过并创建工具草稿")
		s.hub.Publish(ws.ID, "tool", saved)
		return map[string]any{"targetType": "tool", "id": saved.ID, "name": saved.Name}, nil
	default:
		return nil, fmt.Errorf("不支持的变更类型 %s", cr.TargetType)
	}
}

func (s *Server) handleApproveChangeRequest(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "crId")
	cr, err := s.store.GetChangeRequest(r.Context(), ws.ID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "变更申请不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	if cr.Status != "pending" {
		writeError(w, http.StatusConflict, "invalid_state", "该变更申请已处理")
		return
	}
	actor := principalFrom(r).Actor
	result, err := s.applyChangeRequest(r.Context(), ws, cr, actor)
	if err != nil {
		status := http.StatusUnprocessableEntity
		code := "apply_error"
		if strings.Contains(err.Error(), "revision_conflict") || errors.Is(err, store.ErrConflict) {
			status, code = http.StatusConflict, "revision_conflict"
		}
		s.audit(ws.ID, "admin", "error", actor, "approve_change_request_failed", cr.Title, 0, err.Error())
		writeError(w, status, code, err.Error())
		return
	}
	rb, _ := json.Marshal(result)
	if err := s.store.UpdateChangeRequestStatus(r.Context(), ws.ID, id, "approved", actor, rb); err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", actor, "approve_change_request", cr.Title, 0, "人工审核通过并应用")
	s.hub.Publish(ws.ID, "change_request", map[string]any{"id": id, "status": "approved"})
	cr.Status = "approved"
	cr.ReviewedBy = actor
	cr.ReviewedAt = model.NowISO()
	cr.Result = rb
	writeJSON(w, http.StatusOK, map[string]any{"changeRequest": cr, "applied": result})
}

func (s *Server) handleRejectChangeRequest(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "crId")
	cr, err := s.store.GetChangeRequest(r.Context(), ws.ID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "变更申请不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	if cr.Status != "pending" {
		writeError(w, http.StatusConflict, "invalid_state", "该变更申请已处理")
		return
	}
	var req struct {
		Reason string `json:"reason"`
	}
	_ = decodeJSON(r, &req)
	actor := principalFrom(r).Actor
	rb, _ := json.Marshal(map[string]any{"reason": req.Reason})
	if err := s.store.UpdateChangeRequestStatus(r.Context(), ws.ID, id, "rejected", actor, rb); err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "warn", actor, "reject_change_request", cr.Title, 0, defaultString(req.Reason, "人工驳回"))
	s.hub.Publish(ws.ID, "change_request", map[string]any{"id": id, "status": "rejected"})
	cr.Status, cr.ReviewedBy, cr.ReviewedAt = "rejected", actor, model.NowISO()
	writeJSON(w, http.StatusOK, map[string]any{"changeRequest": cr})
}
