package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/store"
	"github.com/redSun64/agent-data-studio/internal/wfspec"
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

// bindWorkflowTaskIDs persists stable ScheduledTask IDs on sync/model workflow
// steps, reusing an existing unique task or creating a single unpublished draft
// for new resources, and rejecting ambiguous multiple candidates (T37/T38).
func (s *Server) bindWorkflowTaskIDs(ctx context.Context, ws model.Workspace, wf *model.Workflow) error {
	tasks, err := s.store.ListScheduledTasks(ctx, ws.ID)
	if err != nil {
		return err
	}
	for i := range wf.Steps {
		st := &wf.Steps[i]
		if st.Kind != "sync" && st.Kind != "model" {
			continue
		}
		if st.TaskID != "" {
			found := false
			for _, tk := range tasks {
				if tk.ID == st.TaskID {
					found = true
					break
				}
			}
			if !found {
				return fmt.Errorf("节点「%s」引用的 taskId %s 不存在", st.Label, st.TaskID)
			}
			continue
		}
		cands := []model.ScheduledTask{}
		for _, tk := range tasks {
			if tk.Kind == st.Kind && tk.RefID == st.Ref {
				cands = append(cands, tk)
			}
		}
		if len(cands) == 1 {
			st.TaskID = cands[0].ID
			continue
		}
		if len(cands) > 1 {
			names := make([]string, 0, len(cands))
			for _, c := range cands {
				names = append(names, fmt.Sprintf("%s(%s)", c.Name, c.ID))
			}
			return fmt.Errorf("资源「%s」存在多个调度任务候选：%s，请指定 taskId", st.Label, strings.Join(names, "、"))
		}
		// No existing task: create one draft task for this workflow member.
		outputName := ""
		refID := st.Ref
		name := st.Label
		if st.Kind == "model" {
			m, merr := s.store.GetModel(ctx, ws.ID, st.Ref)
			if merr != nil {
				if all, lerr := s.store.ListModels(ctx, ws.ID); lerr == nil {
					for _, x := range all {
						if strings.EqualFold(x.Name, st.Ref) {
							m = x
							merr = nil
							break
						}
					}
				}
			}
			if merr != nil {
				continue
			}
			refID = m.ID
			name = m.Name
			outputName = ws.Slug + "." + m.Name
		} else {
			j, jerr := s.store.GetSyncJob(ctx, ws.ID, st.Ref)
			if jerr != nil {
				if all, lerr := s.store.ListSyncJobs(ctx, ws.ID); lerr == nil {
					for _, x := range all {
						if strings.EqualFold(x.Name, st.Ref) {
							j = x
							jerr = nil
							break
						}
					}
				}
			}
			if jerr != nil {
				continue
			}
			refID = j.ID
			name = j.Name
			outputName = ws.Slug + "." + j.TargetTable
		}
		mode := "cron"
		if strings.TrimSpace(wf.Cron) == "" {
			mode = "manual"
		}
		tz := wf.Timezone
		if tz == "" {
			tz = "Asia/Shanghai"
		}
		created, cerr := s.store.CreateScheduledTask(ctx, model.ScheduledTask{
			WorkspaceID: ws.ID, Kind: st.Kind, RefID: refID, Name: name, OutputName: outputName,
			Cron: wf.Cron, Time: wf.Time, Timezone: tz, BizDateOffsetDays: wf.BizDateOffsetDays,
			ScheduleMode: mode, EmptyPolicy: "block", TimeoutSec: 300, MaxConcurrent: 1, RetryIntervalSec: 30,
		})
		if cerr != nil {
			return fmt.Errorf("为节点「%s」创建调度草稿失败: %w", st.Label, cerr)
		}
		st.TaskID = created.ID
		st.Ref = refID
		tasks = append(tasks, created)
	}
	return nil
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
	if err := s.bindWorkflowTaskIDs(r.Context(), ws, &wf); err != nil {
		writeError(w, http.StatusConflict, "task_binding_conflict", err.Error())
		return
	}
	if wf.Enabled {
		if err := validateWorkflowPublishConstraints(wf); err != nil {
			writeError(w, http.StatusUnprocessableEntity, "unsupported_schedule_feature", err.Error())
			return
		}
		s.capturePublishedDefs(r.Context(), ws.ID, &wf)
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
	// New unified workflows (created as drafts with bound stable taskId) default to node mode.
	// Legacy workflows created/published via the old API remain without a cutover row (compat mode).
	if !saved.Enabled {
		hasTaskID := false
		for _, st := range saved.Steps {
			if st.TaskID != "" {
				hasTaskID = true
				break
			}
		}
		if hasTaskID {
			_ = s.store.UpsertWorkflowCutover(r.Context(), model.WorkflowCutover{
				WorkspaceID: ws.ID, WorkflowID: saved.ID, Mode: "node",
				Actor: principalFrom(r).Actor, AcknowledgedDiff: true,
			})
		}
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
	if err := s.bindWorkflowTaskIDs(r.Context(), ws, &wf); err != nil {
		writeError(w, http.StatusConflict, "task_binding_conflict", err.Error())
		return
	}
	if existing.HasUnpublishedDraft {
		writeError(w, http.StatusConflict, "unpublished_draft_exists", "当前工作流存在未发布草稿，请使用「保存草稿」、「发布调度」或「更新调度时间（/schedule）」接口，避免草稿被静默发布或覆盖")
		return
	}
	if wf.Enabled {
		if err := validateWorkflowPublishConstraints(wf); err != nil {
			writeError(w, http.StatusUnprocessableEntity, "unsupported_schedule_feature", err.Error())
			return
		}
		if existing.PublishedRevision == 0 {
			s.capturePublishedDefs(r.Context(), ws.ID, &wf)
		}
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
	wf, err := s.store.GetWorkflow(r.Context(), ws.ID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "工作流不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	var req model.WorkflowRunRequest
	_ = decodeJSON(r, &req)
	taskIDs := []string{}
	for _, st := range wf.Steps {
		if st.TaskID != "" {
			taskIDs = append(taskIDs, st.TaskID)
		}
	}
	if len(taskIDs) == 0 {
		writeError(w, http.StatusUnprocessableEntity, "not_migrated", "该旧工作流尚未绑定 Dagster 节点任务（taskId），请先在工作流画布绑定或迁移。")
		return
	}
	if !s.dg.Enabled() {
		writeError(w, http.StatusServiceUnavailable, "dagster_disabled", "Dagster 编排引擎未启用")
		return
	}
	res, err := s.dg.LaunchManualRun(r.Context(), ws.ID, taskIDs, req.BizDate, "", "with_upstream", req.IdempotencyKey, "")
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "run_error", err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, res)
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
	runID := chi.URLParam(r, "runId")
	if !s.dg.Enabled() {
		writeError(w, http.StatusGone, "legacy_engine_removed", "旧 go-workflows 引擎已下线，请通过 Dagster 运行操作取消。")
		return
	}
	if err := s.dg.Client.TerminateRun(r.Context(), runID); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "cancel_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"runId": runID, "cancelRequested": true})
}

func (s *Server) handleRetryRun(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	runID := chi.URLParam(r, "runId")
	if !s.dg.Enabled() {
		writeError(w, http.StatusGone, "legacy_engine_removed", "旧 go-workflows 引擎已下线，请通过 Dagster 运行操作重试。")
		return
	}
	newID, err := s.dg.Client.RetryRun(r.Context(), runID)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "retry_error", err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"parentRunId": runID, "dagsterRunId": newID})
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

func validateWorkflowPublishConstraints(wf model.Workflow) error {
	for _, st := range wf.Steps {
		if len(st.ExternalDeps) > 0 {
			return fmt.Errorf("节点「%s」配置了跨流程外部依赖（%s），当前引擎尚未接入节点级跨流程调度，请先移除后发布", st.Label, strings.Join(st.ExternalDeps, ", "))
		}
		if st.DependsOnPrev {
			return fmt.Errorf("节点「%s」开启了跨周期自依赖，当前引擎尚未接入跨周期实例解析，请先关闭后发布", st.Label)
		}
	}
	return nil
}

func (s *Server) handleSaveWorkflowDraft(w http.ResponseWriter, r *http.Request) {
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
	if wf.Steps == nil {
		wf.Steps = existing.Steps
	}
	if wf.Cron == "" && wf.Time == "" {
		wf.Cron, wf.Time = existing.Cron, existing.Time
	}
	if wf.Timezone == "" {
		wf.Timezone = existing.Timezone
	}
	if err := wfspec.NormalizeWorkflow(&wf); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	if err := s.validateWorkflowResources(r.Context(), ws.ID, wf); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	if err := s.bindWorkflowTaskIDs(r.Context(), ws, &wf); err != nil {
		writeError(w, http.StatusConflict, "task_binding_conflict", err.Error())
		return
	}
	saved, err := s.store.SaveWorkflowDraft(r.Context(), wf)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "save_workflow_draft", saved.Name, 0, fmt.Sprintf("保存草稿 d%d（线上版本 r%d 未变更）", saved.DraftRevision, saved.PublishedRevision))
	s.hub.Publish(ws.ID, "workflow", saved)
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handlePublishWorkflow(w http.ResponseWriter, r *http.Request) {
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
	_ = decodeJSON(r, &wf)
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
	if wf.Cron == "" && wf.Time == "" {
		wf.Cron, wf.Time = existing.Cron, existing.Time
	}
	if wf.Timezone == "" {
		wf.Timezone = existing.Timezone
	}
	if err := wfspec.NormalizeWorkflow(&wf); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	if err := s.validateWorkflowResources(r.Context(), ws.ID, wf); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	if err := s.bindWorkflowTaskIDs(r.Context(), ws, &wf); err != nil {
		writeError(w, http.StatusConflict, "task_binding_conflict", err.Error())
		return
	}
	if err := validateWorkflowPublishConstraints(wf); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "unsupported_schedule_feature", err.Error())
		return
	}
	s.capturePublishedDefs(r.Context(), ws.ID, &wf)
	saved, err := s.store.PublishWorkflow(r.Context(), ws.ID, id, wf)
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "conflict", "工作流名称冲突")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "publish_workflow", saved.Name, 0, fmt.Sprintf("发布工作流 r%d，cron=%s timezone=%s", saved.PublishedRevision, saved.Cron, saved.Timezone))
	s.hub.Publish(ws.ID, "workflow", saved)
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) capturePublishedDefs(ctx context.Context, wsID string, wf *model.Workflow) {
	// T15/A2: Freeze ONLY the models & sync jobs referenced by this workflow
	// (plus transitive model dependencies), stripping live runtime state so
	// publishing never freezes stale watermarks or empty asset IDs.
	referencedSync := map[string]bool{}
	referencedModel := map[string]bool{}
	for _, st := range wf.Steps {
		if st.Kind == "sync" {
			referencedSync[st.Ref] = true
		} else if st.Kind == "model" {
			referencedModel[st.Ref] = true
		}
	}
	allAssets, _ := s.store.ListAssets(ctx, wsID)
	assetByID := map[string]model.Asset{}
	for _, a := range allAssets {
		assetByID[a.ID] = a
	}
	if modelsList, err := s.store.ListModels(ctx, wsID); err == nil {
		byID := map[string]model.SqlModel{}
		byName := map[string]model.SqlModel{}
		for _, m := range modelsList {
			byID[m.ID] = m
			byName[strings.ToLower(m.Name)] = m
		}
		queue := []model.SqlModel{}
		seen := map[string]bool{}
		for ref := range referencedModel {
			if m, ok := byID[ref]; ok && !seen[m.ID] {
				seen[m.ID] = true
				queue = append(queue, m)
			} else if m, ok := byName[strings.ToLower(ref)]; ok && !seen[m.ID] {
				seen[m.ID] = true
				queue = append(queue, m)
			}
		}
		frozenModels := []model.SqlModel{}
		for len(queue) > 0 {
			m := queue[0]
			queue = queue[1:]
			// Strip live runtime status fields while keeping definition fields immutable.
			m.LastBuildID, m.LastBuiltAt, m.LastDurationMs, m.RowCount, m.Error = "", "", 0, 0, ""
			frozenModels = append(frozenModels, m)
			for _, aid := range m.UpstreamAssetIDs {
				if a, ok := assetByID[aid]; ok && a.ModelID != "" && !seen[a.ModelID] {
					if um, uok := byID[a.ModelID]; uok {
						seen[um.ID] = true
						queue = append(queue, um)
					}
				}
			}
		}
		wf.PublishedModels = frozenModels
	}
	if jobs, err := s.store.ListSyncJobs(ctx, wsID); err == nil {
		frozenJobs := []model.SyncJob{}
		for _, j := range jobs {
			if !referencedSync[j.ID] && !referencedSync[j.Name] {
				continue
			}
			// Clear runtime state — live watermark & currentAssetId are bound at run start!
			j.ConfirmedWatermark = ""
			j.CurrentAssetID = ""
			j.Status = ""
			j.LastRunAt = ""
			j.LastError = ""
			j.ConfirmedBatchID = ""
			j.ConfirmedBatchKey = ""
			j.ConfirmedPublicationID = ""
			frozenJobs = append(frozenJobs, j)
		}
		wf.PublishedSyncJobs = frozenJobs
	}
}

func (s *Server) handleUpdateWorkflowSchedule(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "workflowId")
	existing, err := s.store.GetPublishedWorkflow(r.Context(), ws.ID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "工作流不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	if existing.PublishedRevision == 0 && !existing.Enabled {
		writeError(w, http.StatusUnprocessableEntity, "not_published", "工作流尚未发布，请先在工作流页显式发布后再修改线上调度")
		return
	}
	var req struct {
		Cron              *string `json:"cron"`
		Time              *string `json:"time"`
		Timezone          *string `json:"timezone"`
		BizDateOffsetDays *int    `json:"bizDateOffsetDays"`
		Enabled           *bool   `json:"enabled"`
		ScheduleRevision  int     `json:"scheduleRevision"`
		Revision          int     `json:"revision"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	cronExpr := existing.Cron
	timeLabel := existing.Time
	tz := existing.Timezone
	offset := existing.BizDateOffsetDays
	enabled := existing.Enabled
	if req.Cron != nil && strings.TrimSpace(*req.Cron) != "" {
		cronExpr = strings.TrimSpace(*req.Cron)
		timeLabel = wfspec.TimeFromCron(cronExpr)
	} else if req.Time != nil && strings.TrimSpace(*req.Time) != "" {
		c, cerr := wfspec.CronFromTime(strings.TrimSpace(*req.Time))
		if cerr != nil {
			writeError(w, http.StatusUnprocessableEntity, "validation_error", cerr.Error())
			return
		}
		cronExpr = c
		timeLabel = strings.TrimSpace(*req.Time)
	}
	if _, serr := wfspec.ParseCron(cronExpr); serr != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", serr.Error())
		return
	}
	if req.Timezone != nil && strings.TrimSpace(*req.Timezone) != "" {
		tz = strings.TrimSpace(*req.Timezone)
		if _, terr := time.LoadLocation(tz); terr != nil {
			writeError(w, http.StatusUnprocessableEntity, "validation_error", "时区非法: "+terr.Error())
			return
		}
	}
	if req.BizDateOffsetDays != nil {
		if *req.BizDateOffsetDays < -31 || *req.BizDateOffsetDays > 7 {
			writeError(w, http.StatusUnprocessableEntity, "validation_error", "业务日偏移需在 -31..7 天之间")
			return
		}
		offset = *req.BizDateOffsetDays
	}
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	saved, err := s.store.UpdateWorkflowSchedule(r.Context(), ws.ID, id, cronExpr, timeLabel, tz, offset, enabled, req.ScheduleRevision)
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "revision_conflict", "工作流版本冲突，请刷新后重试")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "update_workflow_schedule", saved.Name, 0, fmt.Sprintf("仅更新线上调度属性 enabled=%v cron=%s tz=%s offset=%d（未改动任务步骤与草稿）", enabled, cronExpr, tz, offset))
	s.hub.Publish(ws.ID, "workflow", saved)
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handlePauseWorkflow(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "workflowId")
	saved, err := s.store.SetWorkflowEnabled(r.Context(), ws.ID, id, false)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "工作流不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "pause_workflow", saved.Name, 0, "暂停工作流调度")
	s.hub.Publish(ws.ID, "workflow", saved)
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleWorkflowPublishPreview(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "workflowId")
	draft, err := s.store.GetWorkflow(r.Context(), ws.ID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "工作流不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	published, _ := s.store.GetPublishedWorkflow(r.Context(), ws.ID, id)
	pubSteps := map[string]model.WorkflowStep{}
	if draft.PublishedRevision > 0 {
		for _, st := range published.Steps {
			pubSteps[st.ID] = st
		}
	}
	draftSteps := map[string]model.WorkflowStep{}
	var added, removed, modified []string
	for _, st := range draft.Steps {
		draftSteps[st.ID] = st
		if old, ok := pubSteps[st.ID]; !ok {
			added = append(added, st.Label)
		} else if old.Kind != st.Kind || old.Ref != st.Ref || strings.Join(old.Parents, ",") != strings.Join(st.Parents, ",") || old.SQL != st.SQL || old.Min != st.Min {
			modified = append(modified, st.Label)
		}
	}
	for sid, old := range pubSteps {
		if _, ok := draftSteps[sid]; !ok {
			removed = append(removed, old.Label)
		}
	}
	var blockers []string
	if err := wfspec.NormalizeWorkflow(&draft); err != nil {
		blockers = append(blockers, err.Error())
	} else {
		if err := s.validateWorkflowResources(r.Context(), ws.ID, draft); err != nil {
			blockers = append(blockers, err.Error())
		}
		if err := validateWorkflowPublishConstraints(draft); err != nil {
			blockers = append(blockers, err.Error())
		}
	}
	var conflicts []string
	allModels, _ := s.store.ListModels(r.Context(), ws.ID)
	modelByID := map[string]model.SqlModel{}
	for _, m := range allModels {
		modelByID[m.ID] = m
	}
	allWfs, _ := s.store.ListWorkflows(r.Context(), ws.ID)
	for _, st := range draft.Steps {
		if st.Kind == "model" {
			if m, ok := modelByID[st.Ref]; ok && m.TriggerMode == "cron" && strings.TrimSpace(m.Cron) != "" {
				conflicts = append(conflicts, fmt.Sprintf("模型「%s」另有独立 Cron（%s），工作流启用后将优先按工作流调度，请确认无重复触发意图", m.Name, m.Cron))
			}
		}
		for _, other := range allWfs {
			if other.ID == draft.ID || !other.Enabled {
				continue
			}
			for _, os := range other.Steps {
				if os.Kind == st.Kind && os.Ref == st.Ref && (st.Kind == "sync" || st.Kind == "model") {
					conflicts = append(conflicts, fmt.Sprintf("节点「%s」同时被已启用工作流「%s」调度，可能产生重复运行", st.Label, other.Name))
				}
			}
		}
	}
	var nextRuns []string
	if sched, serr := wfspec.ParseCron(draft.Cron); serr == nil {
		loc, lerr := time.LoadLocation(draft.Timezone)
		if lerr != nil {
			loc = time.UTC
		}
		t := time.Now().In(loc)
		for i := 0; i < 3; i++ {
			t = sched.Next(t)
			nextRuns = append(nextRuns, t.Format("2006-01-02 15:04:05 MST"))
		}
	}
	scheduleChanged := draft.PublishedRevision > 0 && (published.Cron != draft.Cron || published.Timezone != draft.Timezone)
	writeJSON(w, http.StatusOK, map[string]any{
		"workflowId":        draft.ID,
		"publishedRevision": draft.PublishedRevision,
		"draftRevision":     draft.DraftRevision,
		"scheduleChanged":   scheduleChanged,
		"oldCron":           published.Cron,
		"newCron":           draft.Cron,
		"timezone":          draft.Timezone,
		"addedSteps":        added,
		"removedSteps":      removed,
		"modifiedSteps":     modified,
		"nextRuns":          nextRuns,
		"conflicts":         conflicts,
		"blockers":          blockers,
		"canPublish":        len(blockers) == 0,
	})
}

