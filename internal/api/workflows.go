package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/store"
	"github.com/redSun64/agent-data-studio/internal/wfspec"
	"github.com/redSun64/agent-data-studio/internal/workflow"
)

func (s *Server) requireManage(w http.ResponseWriter, r *http.Request) bool {
	p := principalFrom(r)
	if p.Local || p.Admin {
		return true
	}
	for _, sc := range p.Scopes {
		switch strings.ToLower(sc) {
		case "write", "admin", "*", "workflow:write", "manage":
			return true
		}
	}
	if p.KeyID == "" {
		// Unauthenticated local-open mode.
		if s.cfg.AdminToken == "" && p.Actor == "local-user" {
			return true
		}
	}
	writeError(w, http.StatusForbidden, "forbidden", "需要工作空间管理权限（只读或草稿令牌不可执行此管理操作）")
	return false
}

func (s *Server) validateWorkflowResources(ctx context.Context, wsID string, w model.Workflow) error {
	return s.validateWorkflowResourcesWithModels(ctx, wsID, w, nil)
}

func (s *Server) validateWorkflowResourcesWithModels(ctx context.Context, wsID string, w model.Workflow, allowedModels map[string]bool) error {
	seenModels := map[string]bool{}
	for _, st := range w.Steps {
		switch st.Kind {
		case "sync":
			if _, err := s.store.GetSyncJob(ctx, wsID, st.Ref); err != nil {
				if errors.Is(err, store.ErrNotFound) {
					// Allow matching by sync job name for declarative YAML specs.
					jobs, _ := s.store.ListSyncJobs(ctx, wsID)
					found := false
					for _, j := range jobs {
						if strings.EqualFold(j.Name, st.Ref) {
							found = true
							break
						}
					}
					if !found {
						return fmt.Errorf("节点 %s 引用的同步任务 %s 不存在", st.Label, st.Ref)
					}
				} else {
					return err
				}
			}
		case "model":
			mdl, err := s.store.GetModel(ctx, wsID, st.Ref)
			if err != nil {
				modelsList, _ := s.store.ListModels(ctx, wsID)
				found := false
				for _, item := range modelsList {
					if strings.EqualFold(item.Name, st.Ref) || item.ID == st.Ref {
						mdl = item
						found = true
						break
					}
				}
				if !found && allowedModels != nil {
					for name := range allowedModels {
						if strings.EqualFold(name, st.Ref) {
							mdl = model.SqlModel{ID: "pending:" + strings.ToLower(name), Name: name}
							found = true
							break
						}
					}
				}
				if !found {
					return fmt.Errorf("节点 %s 引用的模型 %s 不存在", st.Label, st.Ref)
				}
			}
			if seenModels[mdl.ID] {
				return fmt.Errorf("同一模型 %s 在一个工作流中只能写入一次", mdl.Name)
			}
			seenModels[mdl.ID] = true
		case "ready", "check":
			if _, err := s.store.GetAsset(ctx, wsID, st.Ref); err != nil {
				if _, ferr := s.store.FindAssetByName(ctx, wsID, "main", st.Ref); ferr != nil {
					return fmt.Errorf("节点 %s 引用的资产 %s 不存在", st.Label, st.Ref)
				}
			}
		case "query":
			if err := engine.ValidateSQL(st.SQL); err != nil {
				return fmt.Errorf("节点 %s 查询 SQL 非法: %v", st.Label, err)
			}
		default:
			return fmt.Errorf("节点 %s 类型 %s 不受支持", st.Label, st.Kind)
		}
	}
	return nil
}

func (s *Server) handleListWorkflows(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	list, err := s.store.ListWorkflows(r.Context(), ws.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workflows": list})
}

func (s *Server) handleGetWorkflow(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	wf, err := s.store.GetWorkflow(r.Context(), ws.ID, chi.URLParam(r, "workflowId"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "工作流不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, wf)
}

func (s *Server) handleCreateWorkflow(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	var wf model.Workflow
	if err := decodeJSON(r, &wf); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	wf.WorkspaceID = ws.ID
	wf.ID = ""
	wf.Revision = 1
	wf.CreatedAt, wf.UpdatedAt, wf.LastRunAt = "", "", ""
	if wf.CreatedBy == "" {
		wf.CreatedBy = principalFrom(r).Actor
	}
	if err := wfspec.NormalizeWorkflow(&wf); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	if err := s.validateWorkflowResources(r.Context(), ws.ID, wf); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	if wf.Enabled {
		wf.Status = "published"
	} else {
		wf.Status = "draft"
	}
	saved, err := s.store.CreateWorkflow(r.Context(), wf)
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "conflict", "工作流名称已存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "create_workflow", saved.Name, 0, fmt.Sprintf("保存工作流 rev %d，%d 个节点，cron=%s", saved.Revision, len(saved.Steps), saved.Cron))
	s.hub.Publish(ws.ID, "workflow", saved)
	writeJSON(w, http.StatusCreated, saved)
}

func (s *Server) handleUpdateWorkflow(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "workflowId")
	existing, err := s.store.GetWorkflow(r.Context(), ws.ID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "工作流不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	var wf model.Workflow
	if err := decodeJSON(r, &wf); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	wf.ID, wf.WorkspaceID = id, ws.ID
	if wf.Name == "" {
		wf.Name = existing.Name
	}
	if wf.Description == "" {
		wf.Description = existing.Description
	}
	if wf.Steps == nil {
		wf.Steps = existing.Steps
	}
	if wf.Cron == "" && wf.Time != "" {
		// NormalizeWorkflow derives cron from HH:MM.
	} else if wf.Cron == "" {
		wf.Cron = existing.Cron
	}
	if wf.Time == "" {
		if wf.Cron == existing.Cron {
			wf.Time = existing.Time
		} else {
			wf.Time = wfspec.TimeFromCron(wf.Cron)
		}
	}
	if wf.Timezone == "" {
		wf.Timezone = existing.Timezone
	}
	if wf.CreatedBy == "" {
		wf.CreatedBy = existing.CreatedBy
	}
	if wf.Revision > 0 && wf.Revision != existing.Revision {
		writeError(w, http.StatusConflict, "revision_conflict", fmt.Sprintf("工作流已被更新（当前 rev %d），请刷新后重试", existing.Revision))
		return
	}
	if wf.Enabled {
		wf.Status = "published"
	} else {
		wf.Status = "draft"
	}
	if err := wfspec.NormalizeWorkflow(&wf); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	if err := s.validateWorkflowResources(r.Context(), ws.ID, wf); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	saved, err := s.store.UpdateWorkflow(r.Context(), wf)
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "revision_conflict", "工作流名称冲突或已被其他操作更新")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "update_workflow", saved.Name, 0, fmt.Sprintf("保存工作流 rev %d，%d 个节点，cron=%s timezone=%s", saved.Revision, len(saved.Steps), saved.Cron, saved.Timezone))
	s.hub.Publish(ws.ID, "workflow", saved)
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleDeleteWorkflow(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "workflowId")
	if err := s.store.DeleteWorkflow(r.Context(), ws.ID, id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "工作流不存在")
			return
		}
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "delete_workflow", id, 0, "删除工作流定义")
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true})
}

func (s *Server) handleRunWorkflow(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "workflowId")
	var req model.WorkflowRunRequest
	_ = decodeJSON(r, &req)
	if strings.HasSuffix(r.URL.Path, "/backfill") {
		req.Trigger = "backfill"
	}
	actor := principalFrom(r).Actor
	run, created, err := s.wf.CreateRun(r.Context(), workflow.CreateRunInput{
		WorkspaceID: ws.ID, WorkflowID: id, BizDate: req.BizDate, Trigger: req.Trigger, IdempotencyKey: req.IdempotencyKey, Actor: actor,
	})
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "工作流不存在")
		return
	}
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "conflict", "幂等键冲突")
		return
	}
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	run = s.enrichRuns(r.Context(), ws.ID, []model.Run{run})[0]
	writeJSON(w, status, map[string]any{"run": run, "created": created, "reused": !created})
}

func (s *Server) handleGetRun(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	run, err := s.store.GetRun(r.Context(), ws.ID, chi.URLParam(r, "runId"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "运行实例不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	run = s.enrichRuns(r.Context(), ws.ID, []model.Run{run})[0]
	steps, _ := s.store.ListRunSteps(r.Context(), run.ID)
	writeJSON(w, http.StatusOK, map[string]any{"run": run, "steps": steps})
}

func (s *Server) handleListRunSteps(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	run, err := s.store.GetRun(r.Context(), ws.ID, chi.URLParam(r, "runId"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "运行实例不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	steps, err := s.store.ListRunSteps(r.Context(), run.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"steps": steps})
}

func (s *Server) handleListRunLogs(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	run, err := s.store.GetRun(r.Context(), ws.ID, chi.URLParam(r, "runId"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "运行实例不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	after, _ := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
	logs, err := s.store.ListRunLogs(r.Context(), run.ID, after, 1000)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	var next int64 = after
	for _, l := range logs {
		if l.Seq > next {
			next = l.Seq
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"logs": logs, "nextAfter": next})
}

func (s *Server) handleCancelRun(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	run, err := s.wf.CancelRun(r.Context(), ws.ID, chi.URLParam(r, "runId"), principalFrom(r).Actor)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "运行实例不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"run": run, "cancelRequested": true})
}

func (s *Server) handleRetryRun(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	run, err := s.wf.RetryRun(r.Context(), ws.ID, chi.URLParam(r, "runId"), principalFrom(r).Actor)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "运行实例不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "retry_error", err.Error())
		return
	}
	run = s.enrichRuns(r.Context(), ws.ID, []model.Run{run})[0]
	writeJSON(w, http.StatusCreated, map[string]any{"run": run})
}

// enrichRuns attaches the captured workflow graph and per-step results so the
// Ops UI can display durable diagnostics without re-fetching every step.
func (s *Server) enrichRuns(ctx context.Context, wsID string, runs []model.Run) []model.Run {
	out := make([]model.Run, 0, len(runs))
	for _, run := range runs {
		if run.TargetType == "workflow" {
			if len(run.Definition) > 0 {
				run.Flow = run.Definition
			}
			if steps, err := s.store.ListRunSteps(ctx, run.ID); err == nil && len(steps) > 0 {
				results := make([]model.StepResult, 0, len(steps))
				for _, rs := range steps {
					status := rs.Status
					switch status {
					case "pending":
						status = "waiting"
					}
					detail := rs.Detail
					if detail == "" {
						detail = rs.Error
					}
					ms := rs.DurationMs
					results = append(results, model.StepResult{ID: rs.StepID, Status: status, Detail: detail, Ms: ms})
				}
				run.Results = results
			}
		}
		out = append(out, run)
	}
	return out
}

func (s *Server) handleListRuns(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	offset, _ := strconv.Atoi(q.Get("offset"))
	if offset < 0 {
		offset = 0
	}
	filter := store.RunFilter{
		Status:     strings.TrimSpace(q.Get("status")),
		TargetType: strings.TrimSpace(q.Get("targetType")),
		Query:      strings.TrimSpace(q.Get("q")),
		Limit:      limit,
		Offset:     offset,
	}
	runs, total, err := s.store.ListRunsFiltered(r.Context(), ws.ID, filter)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	enriched := s.enrichRuns(r.Context(), ws.ID, runs)
	writeJSON(w, http.StatusOK, map[string]any{
		"runs":    enriched,
		"total":   total,
		"limit":   limit,
		"offset":  offset,
		"hasMore": offset+len(enriched) < total,
	})
}

