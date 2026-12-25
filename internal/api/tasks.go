package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/redSun64/agent-data-studio/internal/dagster"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/scheduler"
	"github.com/redSun64/agent-data-studio/internal/store"
)

func (s *Server) handleListTasks(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	list, err := s.store.ListScheduledTasks(r.Context(), ws.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"tasks": list})
}

func (s *Server) handleGetTask(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	t, err := s.store.GetScheduledTask(r.Context(), ws.ID, chi.URLParam(r, "taskId"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "调度任务不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	consumers, _ := s.store.ListTaskConsumers(r.Context(), ws.ID, t.ID)
	writeJSON(w, http.StatusOK, map[string]any{"task": t, "consumers": consumers})
}

func (s *Server) handleCreateTask(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	var t model.ScheduledTask
	if err := decodeJSON(r, &t); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	t.WorkspaceID = ws.ID
	t.ID = ""
	if t.OutputName == "" {
		t.OutputName = ws.Slug + "." + t.Name
	}
	if t.Timezone == "" {
		t.Timezone = "Asia/Shanghai"
	}
	if t.ScheduleMode == "" {
		t.ScheduleMode = "cron"
	}
	saved, err := s.store.CreateScheduledTask(r.Context(), t)
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "conflict", "输出名已存在，请使用工作空间内唯一输出名")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, saved)
}

func (s *Server) handleUpdateTask(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "taskId")
	existing, err := s.store.GetScheduledTask(r.Context(), ws.ID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "调度任务不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	var req struct {
		model.ScheduledTask
		ExpectedScheduleRevision int `json:"expectedScheduleRevision"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	t := req.ScheduledTask
	if t.Name == "" {
		t.Name = existing.Name
	}
	if t.OutputName == "" {
		t.OutputName = existing.OutputName
	}
	if t.Timezone == "" {
		t.Timezone = existing.Timezone
	}
	if t.ScheduleMode == "" {
		t.ScheduleMode = existing.ScheduleMode
	}
	if t.EmptyPolicy == "" {
		t.EmptyPolicy = existing.EmptyPolicy
	}
	if t.RetryIntervalSec <= 0 {
		t.RetryIntervalSec = existing.RetryIntervalSec
	}
	if t.TimeoutSec <= 0 {
		t.TimeoutSec = existing.TimeoutSec
	}
	if t.MaxConcurrent <= 0 {
		t.MaxConcurrent = existing.MaxConcurrent
	}
	// F1: For an already-published task, PATCH saves ONLY the unpublished draft snapshot!
	// It MUST NEVER modify live planner columns, published dependencies, or enabled state.
	if existing.PublishedRevision > 0 {
		draft := model.TaskDraftConfig{
			Name:              t.Name,
			OutputName:        t.OutputName,
			Cron:              t.Cron,
			Time:              t.Time,
			Timezone:          t.Timezone,
			BizDateOffsetDays: t.BizDateOffsetDays,
			ScheduleMode:      t.ScheduleMode,
			DependsOnPrev:     t.DependsOnPrev,
			FirstPlannedAt:    t.FirstPlannedAt,
			MaxRetries:        t.MaxRetries,
			RetryIntervalSec:  t.RetryIntervalSec,
			TimeoutSec:        t.TimeoutSec,
			MaxConcurrent:     t.MaxConcurrent,
			EmptyPolicy:       t.EmptyPolicy,
			Dependencies:      t.Dependencies,
		}
		draftBytes, _ := json.Marshal(draft)
		saved, serr := s.store.SaveTaskDraft(r.Context(), ws.ID, id, draftBytes, req.ExpectedScheduleRevision)
		if errors.Is(serr, store.ErrConflict) {
			writeError(w, http.StatusConflict, "revision_conflict", "任务已被其他页面修改，请刷新后重试")
			return
		}
		if serr != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", serr.Error())
			return
		}
		writeJSON(w, http.StatusOK, saved)
		return
	}
	if req.ExpectedScheduleRevision > 0 && existing.ScheduleRevision != req.ExpectedScheduleRevision {
		writeError(w, http.StatusConflict, "revision_conflict", "任务已被其他页面修改，请刷新后重试")
		return
	}
	t.ID = id
	t.WorkspaceID = ws.ID
	t.OutputID = existing.OutputID
	t.PublishedRevision = existing.PublishedRevision
	t.PublishedDef = existing.PublishedDef
	t.PublishedAt = existing.PublishedAt
	t.Enabled = existing.Enabled
	saved, err := s.store.UpdateScheduledTask(r.Context(), t)
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "conflict", "输出名冲突")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleDeleteTask(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "taskId")
	consumers, _ := s.store.ListTaskConsumers(r.Context(), ws.ID, id)
	if len(consumers) > 0 && r.URL.Query().Get("force") != "1" {
		names := make([]string, 0, len(consumers))
		for _, c := range consumers {
			names = append(names, c.Name)
		}
		writeError(w, http.StatusConflict, "has_consumers", "存在下游消费任务："+strings.Join(names, ", "))
		return
	}
	if err := s.store.DeleteScheduledTask(r.Context(), ws.ID, id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "调度任务不存在")
			return
		}
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true})
}

func writePublishError(w http.ResponseWriter, err error) {
	var pe *scheduler.PublishError
	if errors.As(err, &pe) {
		status := pe.HTTPStatus
		if status <= 0 {
			status = http.StatusConflict
		}
		payload := map[string]any{
			"error": map[string]any{"code": pe.Code, "message": pe.Message},
		}
		if len(pe.Conflicts) > 0 {
			payload["conflicts"] = pe.Conflicts
		}
		if pe.Preview != nil {
			payload["preview"] = pe.Preview
		}
		writeJSON(w, status, payload)
		return
	}
	writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
}

// handlePublishTask adapts single-task publish directly onto the unified
// BatchPublish transaction (len(TaskIDs) == 1) so preview, validation,
// revision gating, instance replanning, idempotency, and rollback match 100%.
func (s *Server) handlePublishTask(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	taskID := chi.URLParam(r, "taskId")
	var req struct {
		ExpectedScheduleRevision int    `json:"expectedScheduleRevision"`
		ExpectedDraftRevision    int    `json:"expectedDraftRevision"`
		IdempotencyKey           string `json:"idempotencyKey"`
		TestFailLoad             bool   `json:"testFailLoad"`
		TestFailLoadReason       string `json:"testFailLoadReason"`
		TestFailFinalReload      bool   `json:"testFailFinalReload"`
		TestReturnStaleLoaded    bool   `json:"testReturnStaleLoaded"`
		TestFailScheduleToggle   bool   `json:"testFailScheduleToggle"`
	}
	_ = decodeJSON(r, &req)
	schedRevs := map[string]int{}
	if req.ExpectedScheduleRevision > 0 {
		schedRevs[taskID] = req.ExpectedScheduleRevision
	}
	draftRevs := map[string]int{}
	if req.ExpectedDraftRevision > 0 {
		draftRevs[taskID] = req.ExpectedDraftRevision
	}
	pubReq := scheduler.PublishRequest{
		WorkspaceID:               ws.ID,
		TaskIDs:                   []string{taskID},
		ExpectedScheduleRevisions: schedRevs,
		ExpectedDraftRevisions:    draftRevs,
		IdempotencyKey:            req.IdempotencyKey,
		Actor:                     principalFrom(r).Actor,
	}
	var resp map[string]any
	var err error
	if s.dg.Enabled() {
		resp, err = s.dg.PublishRelease(r.Context(), dagster.PublishOptions{
			PublishRequest:         pubReq,
			TestFailLoad:           req.TestFailLoad,
			TestFailLoadReason:     req.TestFailLoadReason,
			TestFailFinalReload:    req.TestFailFinalReload,
			TestReturnStaleLoaded:  req.TestReturnStaleLoaded,
			TestFailScheduleToggle: req.TestFailScheduleToggle,
		})
	} else {
		resp, err = s.sched.BatchPublish(r.Context(), pubReq)
	}
	if err != nil {
		writePublishError(w, err)
		return
	}
	// N05: Preserve dagsterSyncStatus/dagsterLoadedReleaseId/dagsterSyncError/scheduleSyncWarnings in single publish response!
	if syncStatus, _ := resp["dagsterSyncStatus"].(string); syncStatus != "" && syncStatus != "synced" {
		writeJSON(w, http.StatusOK, resp)
		return
	}
	switch list := resp["published"].(type) {
	case []model.ScheduledTask:
		if len(list) > 0 {
			writeJSON(w, http.StatusOK, list[0])
			return
		}
	case []any:
		if len(list) > 0 {
			writeJSON(w, http.StatusOK, list[0])
			return
		}
	}
	saved, gerr := s.store.GetScheduledTask(r.Context(), ws.ID, taskID)
	if gerr != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", gerr.Error())
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handlePauseTask(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	var req struct {
		ExpectedScheduleRevision int `json:"expectedScheduleRevision"`
	}
	_ = decodeJSON(r, &req)
	var saved model.ScheduledTask
	var err error
	if s.dg.Enabled() {
		saved, err = s.dg.SetTaskEnabled(r.Context(), ws.ID, chi.URLParam(r, "taskId"), false, req.ExpectedScheduleRevision)
	} else {
		saved, err = s.store.SetScheduledTaskEnabled(r.Context(), ws.ID, chi.URLParam(r, "taskId"), false, req.ExpectedScheduleRevision)
	}
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "调度任务不存在")
		return
	}
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "revision_conflict", "任务已被其他页面修改，请刷新后重试")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleResumeTask(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "taskId")
	existing, err := s.store.GetScheduledTask(r.Context(), ws.ID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "调度任务不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	if existing.PublishedRevision <= 0 {
		writeError(w, http.StatusUnprocessableEntity, "not_published", "任务尚未发布，请先发布后再启用")
		return
	}
	var req struct {
		ExpectedScheduleRevision int `json:"expectedScheduleRevision"`
	}
	_ = decodeJSON(r, &req)
	// F1 / T29: Resume ONLY toggles enabled=true — NEVER re-publishes or activates unpublished drafts!
	var saved model.ScheduledTask
	if s.dg.Enabled() {
		saved, err = s.dg.SetTaskEnabled(r.Context(), ws.ID, id, true, req.ExpectedScheduleRevision)
	} else {
		saved, err = s.store.SetScheduledTaskEnabled(r.Context(), ws.ID, id, true, req.ExpectedScheduleRevision)
	}
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "revision_conflict", "任务已被其他页面修改，请刷新后重试")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	if !s.dg.Enabled() {
		s.sched.Wake()
	}
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleRunTask(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	var req struct {
		BizDate        string `json:"bizDate"`
		LogicalPeriod  string `json:"logicalPeriod"`
		IdempotencyKey string `json:"idempotencyKey"`
		Mode           string `json:"mode"` // default | use_existing | with_upstream
		TestFault      string `json:"testFault"`
	}
	_ = decodeJSON(r, &req)
	if s.dg.Enabled() {
		res, err := s.dg.LaunchManualRun(r.Context(), ws.ID, []string{chi.URLParam(r, "taskId")}, req.BizDate, req.LogicalPeriod, req.Mode, req.IdempotencyKey, req.TestFault)
		if err != nil {
			var pe *scheduler.PublishError
			if errors.As(err, &pe) {
				writePublishError(w, err)
				return
			}
			writeError(w, http.StatusUnprocessableEntity, "run_error", err.Error())
			return
		}
		code := http.StatusCreated
		if reused, _ := res["reused"].(bool); reused {
			code = http.StatusOK
		}
		writeJSON(w, code, res)
		return
	}
	inst, created, err := s.sched.TriggerManual(r.Context(), ws.ID, chi.URLParam(r, "taskId"), req.BizDate, req.IdempotencyKey, req.Mode)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "run_error", err.Error())
		return
	}
	code := http.StatusOK
	if created {
		code = http.StatusCreated
	}
	writeJSON(w, code, map[string]any{"instance": inst, "created": created, "reused": !created})
}

func (s *Server) handleSearchTaskOutputs(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	tasks, _ := s.store.ListScheduledTasks(r.Context(), ws.ID)
	assets, _ := s.store.ListAssets(r.Context(), ws.ID)
	out := []map[string]any{}
	for _, t := range tasks {
		if q == "" || strings.Contains(strings.ToLower(t.OutputName+" "+t.Name), q) {
			out = append(out, map[string]any{
				"source": "task", "taskId": t.ID, "outputId": t.OutputID, "outputName": t.OutputName,
				"name": t.Name, "kind": t.Kind, "cron": t.Cron, "enabled": t.Enabled,
			})
		}
	}
	for _, a := range assets {
		name := ws.Slug + "." + a.Name
		if q == "" || strings.Contains(strings.ToLower(name+" "+a.Name), q) {
			out = append(out, map[string]any{
				"source": "asset", "assetId": a.ID, "outputName": name,
				"name": a.Name, "kind": a.Origin,
			})
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"outputs": out})
}

func (s *Server) handleListTaskInstances(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	q := r.URL.Query()
	list, err := s.store.ListTaskInstances(r.Context(), ws.ID, q.Get("taskId"), q.Get("bizDate"), q.Get("status"), q.Get("trigger"), 100)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"instances": list})
}

func (s *Server) handleGetTaskInstance(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	ti, err := s.store.GetTaskInstance(r.Context(), ws.ID, chi.URLParam(r, "instanceId"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "实例不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"instance": ti})
}

func (s *Server) handleGetTaskInstanceDAG(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	rootID := chi.URLParam(r, "instanceId")
	root, err := s.store.GetTaskInstance(r.Context(), ws.ID, rootID)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "实例不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	limit := 50
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if n, perr := strconv.Atoi(raw); perr == nil && n > 0 {
			if n > 200 {
				n = 200
			}
			limit = n
		}
	}
	nodes := map[string]model.TaskInstance{root.ID: root}
	edges := []map[string]any{}
	seenEdge := map[string]bool{}
	truncated := false
	upstreamCount := 0
	downstreamCount := 0

	// Traverse upstream dependencies
	upQueue := []model.TaskInstance{root}
	for len(upQueue) > 0 {
		cur := upQueue[0]
		upQueue = upQueue[1:]
		for _, d := range cur.Dependencies {
			fromKey := d.UpstreamInstanceID
			if fromKey == "" {
				fromKey = d.UpstreamAssetID + ":" + d.UpstreamOutputName
			}
			ek := fromKey + "->" + cur.ID + ":" + d.DepType
			if !seenEdge[ek] {
				seenEdge[ek] = true
				edges = append(edges, map[string]any{
					"direction": "upstream",
					"from":      d.UpstreamInstanceID, "to": cur.ID,
					"fromInstanceId": d.UpstreamInstanceID, "fromTaskId": d.UpstreamTaskID,
					"fromAssetId": d.UpstreamAssetID, "fromOutputName": d.UpstreamOutputName,
					"toInstanceId": cur.ID, "depType": d.DepType,
					"expectedPlannedAtUtc": d.ExpectedPlannedAtUTC,
					"satisfied":            d.Satisfied, "boundVersionId": d.BoundVersionID, "reason": d.Reason,
				})
			}
			if d.UpstreamInstanceID != "" {
				if _, ok := nodes[d.UpstreamInstanceID]; !ok {
					if len(nodes) >= limit {
						truncated = true
						continue
					}
					if up, uerr := s.store.GetTaskInstance(r.Context(), ws.ID, d.UpstreamInstanceID); uerr == nil {
						nodes[up.ID] = up
						upstreamCount++
						upQueue = append(upQueue, up)
					}
				}
			}
		}
	}

	// Traverse downstream consumers (blocked/dependent instances — T35!)
	downQueue := []model.TaskInstance{root}
	for len(downQueue) > 0 {
		cur := downQueue[0]
		downQueue = downQueue[1:]
		consumers, cerr := s.store.ListDownstreamTaskInstances(r.Context(), ws.ID, cur.ID, limit)
		if cerr != nil {
			continue
		}
		for _, dn := range consumers {
			for _, d := range dn.Dependencies {
				if d.UpstreamInstanceID != cur.ID {
					continue
				}
				ek := cur.ID + "->" + dn.ID + ":" + d.DepType
				if !seenEdge[ek] {
					seenEdge[ek] = true
					edges = append(edges, map[string]any{
						"direction": "downstream",
						"from":      cur.ID, "to": dn.ID,
						"fromInstanceId": cur.ID, "fromTaskId": cur.TaskID,
						"fromOutputName": d.UpstreamOutputName, "toInstanceId": dn.ID,
						"depType": d.DepType, "expectedPlannedAtUtc": d.ExpectedPlannedAtUTC,
						"satisfied": d.Satisfied, "boundVersionId": d.BoundVersionID, "reason": d.Reason,
					})
				}
			}
			if _, ok := nodes[dn.ID]; !ok {
				if len(nodes) >= limit {
					truncated = true
					continue
				}
				nodes[dn.ID] = dn
				downstreamCount++
				downQueue = append(downQueue, dn)
			}
		}
	}

	list := make([]model.TaskInstance, 0, len(nodes))
	for _, n := range nodes {
		list = append(list, n)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"rootId": root.ID, "nodes": list, "edges": edges,
		"upstreamCount": upstreamCount, "downstreamCount": downstreamCount,
		"limit": limit, "truncated": truncated,
	})
}

func (s *Server) handleRetryTaskInstance(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	id := chi.URLParam(r, "instanceId")
	if s.dg.Enabled() {
		// R07: Route instance retry strictly through Dagster OSS (never resurrect legacy s.sched!).
		runID := id
		if ex, gerr := s.store.GetDagsterExecutionByRunID(r.Context(), ws.ID, id); gerr == nil && ex.DagsterRunID != "" {
			runID = ex.DagsterRunID
		} else if ex, gerr := s.store.GetDagsterExecution(r.Context(), id); gerr == nil && ex.DagsterRunID != "" {
			runID = ex.DagsterRunID
		} else if _, serr := s.store.GetTaskInstance(r.Context(), ws.ID, id); serr == nil {
			writeError(w, http.StatusConflict, "legacy_instance_readonly", "旧调度历史实例为只读归档；请通过当前 Dagster 调度计划或按周期手动补跑")
			return
		}
		newRunID, err := s.dg.Client.RetryRun(r.Context(), runID)
		if err != nil {
			writeError(w, http.StatusUnprocessableEntity, "retry_error", err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"parentRunId": runID, "dagsterRunId": newRunID, "engine": "dagster"})
		return
	}
	ti, err := s.sched.RetryInstance(r.Context(), ws.ID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "实例不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "retry_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"instance": ti})
}

func (s *Server) handleListCutovers(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	list, err := s.store.ListWorkflowCutovers(r.Context(), ws.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"cutovers": list})
}

func (s *Server) handleTaskPublishPreview(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	raw := strings.TrimSpace(r.URL.Query().Get("taskIds"))
	ids := []string{}
	if raw != "" {
		for _, part := range strings.Split(raw, ",") {
			if p := strings.TrimSpace(part); p != "" {
				ids = append(ids, p)
			}
		}
	}
	if len(ids) == 0 {
		all, _ := s.store.ListScheduledTasks(r.Context(), ws.ID)
		for _, tk := range all {
			if tk.HasUnpublishedDraft {
				ids = append(ids, tk.ID)
			}
		}
	}
	if len(ids) == 0 {
		writeError(w, http.StatusBadRequest, "bad_request", "需要至少选择一个任务 taskIds")
		return
	}
	pubReq := scheduler.PublishRequest{
		WorkspaceID: ws.ID,
		TaskIDs:     ids,
		Actor:       principalFrom(r).Actor,
	}
	var prev map[string]any
	var err error
	if s.dg.Enabled() {
		prev, err = s.dg.PreviewPublish(r.Context(), pubReq)
	} else {
		prev, err = s.sched.PreviewPublish(r.Context(), pubReq)
	}
	if err != nil {
		writePublishError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, prev)
}

func (s *Server) handleBatchPublishTasks(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	var req struct {
		TaskIDs                   []string       `json:"taskIds"`
		ExpectedScheduleRevisions map[string]int `json:"expectedScheduleRevisions"`
		ExpectedDraftRevisions    map[string]int `json:"expectedDraftRevisions"`
		IdempotencyKey            string         `json:"idempotencyKey"`
		TestFailLoad              bool           `json:"testFailLoad"`
		TestFailLoadReason        string         `json:"testFailLoadReason"`
		TestFailFinalReload       bool           `json:"testFailFinalReload"`
		TestReturnStaleLoaded     bool           `json:"testReturnStaleLoaded"`
		TestFailScheduleToggle    bool           `json:"testFailScheduleToggle"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	pubReq := scheduler.PublishRequest{
		WorkspaceID:               ws.ID,
		TaskIDs:                   req.TaskIDs,
		ExpectedScheduleRevisions: req.ExpectedScheduleRevisions,
		ExpectedDraftRevisions:    req.ExpectedDraftRevisions,
		IdempotencyKey:            req.IdempotencyKey,
		Actor:                     principalFrom(r).Actor,
	}
	var resp map[string]any
	var err error
	if s.dg.Enabled() {
		resp, err = s.dg.PublishRelease(r.Context(), dagster.PublishOptions{
			PublishRequest:         pubReq,
			TestFailLoad:           req.TestFailLoad,
			TestFailLoadReason:     req.TestFailLoadReason,
			TestFailFinalReload:    req.TestFailFinalReload,
			TestReturnStaleLoaded:  req.TestReturnStaleLoaded,
			TestFailScheduleToggle: req.TestFailScheduleToggle,
		})
	} else {
		resp, err = s.sched.BatchPublish(r.Context(), pubReq)
	}
	if err != nil {
		writePublishError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleRunPreviewTasks(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	q := r.URL.Query()
	raw := strings.TrimSpace(q.Get("taskIds"))
	ids := []string{}
	if raw != "" {
		for _, part := range strings.Split(raw, ",") {
			if p := strings.TrimSpace(part); p != "" {
				ids = append(ids, p)
			}
		}
	}
	if len(ids) == 0 {
		writeError(w, http.StatusBadRequest, "bad_request", "需要 taskIds")
		return
	}
	if s.dg.Enabled() {
		prev, err := s.dg.PreviewManualRun(r.Context(), ws.ID, ids, q.Get("bizDate"), q.Get("logicalPeriod"), q.Get("mode"))
		if err != nil {
			var pe *scheduler.PublishError
			if errors.As(err, &pe) {
				writePublishError(w, err)
				return
			}
			writeError(w, http.StatusUnprocessableEntity, "preview_error", err.Error())
			return
		}
		writeJSON(w, http.StatusOK, prev)
		return
	}
	prev, err := s.sched.PreviewManualRun(r.Context(), ws.ID, ids, q.Get("bizDate"), q.Get("mode"))
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "preview_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, prev)
}

func (s *Server) handleBatchRunTasks(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	var req struct {
		TaskIDs        []string `json:"taskIds"`
		BizDate        string   `json:"bizDate"`
		LogicalPeriod  string   `json:"logicalPeriod"`
		Mode           string   `json:"mode"`
		IdempotencyKey string   `json:"idempotencyKey"`
		TestFault      string   `json:"testFault"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	if s.dg.Enabled() {
		res, err := s.dg.LaunchManualRun(r.Context(), ws.ID, req.TaskIDs, req.BizDate, req.LogicalPeriod, req.Mode, req.IdempotencyKey, req.TestFault)
		if err != nil {
			var pe *scheduler.PublishError
			if errors.As(err, &pe) {
				writePublishError(w, err)
				return
			}
			writeError(w, http.StatusUnprocessableEntity, "run_error", err.Error())
			return
		}
		code := http.StatusCreated
		if reused, _ := res["reused"].(bool); reused {
			code = http.StatusOK
		}
		writeJSON(w, code, res)
		return
	}
	insts, err := s.sched.TriggerManualBatch(r.Context(), ws.ID, req.TaskIDs, req.BizDate, req.IdempotencyKey, req.Mode)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "run_error", err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"instances": insts, "count": len(insts)})
}

func (s *Server) handleTrialTask(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	var req struct {
		TaskID        string   `json:"taskId"`
		TaskIDs       []string `json:"taskIds"`
		BizDate       string   `json:"bizDate"`
		LogicalPeriod string   `json:"logicalPeriod"`
		Mode          string   `json:"mode"` // single | with_upstream | flow
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	ids := req.TaskIDs
	if len(ids) == 0 {
		tid := strings.TrimSpace(req.TaskID)
		if tid == "" {
			tid = chi.URLParam(r, "taskId")
		}
		if tid != "" {
			ids = []string{tid}
		}
	}
	if len(ids) == 0 {
		writeError(w, http.StatusBadRequest, "bad_request", "需要 taskId 或 taskIds")
		return
	}
	// N06: Validate logicalPeriod/bizDate consistently with LaunchManualRun before isolated trial!
	trialBizDate := req.BizDate
	trialPeriod := req.LogicalPeriod
	if s.dg.Enabled() {
		firstTask, ferr := s.store.GetScheduledTask(r.Context(), ws.ID, ids[0])
		if ferr != nil {
			writeError(w, http.StatusNotFound, "not_found", "任务不存在")
			return
		}
		pk, bd, _, _, _, _, rerr := dagster.ResolveLogicalPeriod(firstTask, req.BizDate, req.LogicalPeriod, time.Now())
		if rerr != nil {
			writePublishError(w, rerr)
			return
		}
		trialPeriod = pk
		trialBizDate = bd
	}
	mode := strings.TrimSpace(req.Mode)
	if mode == "" {
		if len(ids) > 1 {
			mode = "flow"
		} else {
			mode = "single"
		}
	}
	res, err := s.sched.RunDAGTrial(r.Context(), ws.ID, ids, trialBizDate, mode, trialPeriod)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "trial_error", err.Error())
		return
	}
	if trialPeriod != "" {
		res["logicalPeriod"] = trialPeriod
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleWorkflowShadowDiff(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	now := time.Now().UTC().Truncate(time.Minute)
	diff, err := s.sched.ShadowDiff(r.Context(), ws.ID, chi.URLParam(r, "workflowId"), now, now.Add(24*time.Hour))
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "shadow_diff_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, diff)
}

func (s *Server) handleWorkflowCutover(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	ws := workspaceFrom(r)
	var req struct {
		Mode string `json:"mode"` // legacy | shadow | node
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	res, err := s.sched.CutoverWorkflow(r.Context(), ws.ID, chi.URLParam(r, "workflowId"), req.Mode)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "cutover_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}
