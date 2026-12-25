package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/redSun64/agent-data-studio/internal/ducklake"
	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/models"
	"github.com/redSun64/agent-data-studio/internal/store"
	syncpkg "github.com/redSun64/agent-data-studio/internal/sync"
	"github.com/redSun64/agent-data-studio/internal/syncfilter"
	"github.com/redSun64/agent-data-studio/internal/wfspec"
)

// ExecResult captures the outcome of one task instance execution.
type ExecResult struct {
	OutputAssetID   string
	OutputVersionID string
	RowCount        int64
	NoNewVersion    bool
	RunID           string
	BatchID         string
	LogText         string
}

// Executor runs one claimed task instance. Production uses DefaultExecutor;
// integration tests may inject a deterministic hook to verify ordering/recovery.
type Executor func(ctx context.Context, inst model.TaskInstance, task model.ScheduledTask, boundInputs map[string]string) (ExecResult, error)

// Engine owns durable node-level task planning, dependency gating, concurrency
// limits, waiting diagnosis, automatic retries, failure recovery, and shadow/cutover coordination.
type Engine struct {
	Store         *store.Store
	SQLEngine     *engine.Engine
	DuckLake      *ducklake.Manager
	DataDir       string
	SecretDir     string
	MaxConcurrent int
	Lookahead     time.Duration
	Exec          Executor
	Notify        func(wsID, typ string, data any)
	Audit         func(wsID, category, level, actor, action, target string, durationMs int64, detail string)
	// PublishTxHook is an optional test hook invoked inside BatchPublish's SQLite transaction
	// (stages: "after_task_write", "before_commit") to verify atomic rollback on failure.
	PublishTxHook func(stage, taskID string) error

	mu      sync.Mutex
	ctx     context.Context
	cancel  context.CancelFunc
	running map[string]bool
	wg      sync.WaitGroup
	wakeCh  chan struct{}
	started bool
}

func New(st *store.Store, eng *engine.Engine, dl *ducklake.Manager, dataDir string, maxConcurrent int) *Engine {
	if maxConcurrent <= 0 {
		maxConcurrent = 2
	}
	e := &Engine{
		Store: st, SQLEngine: eng, DuckLake: dl, DataDir: dataDir, MaxConcurrent: maxConcurrent,
		Lookahead: 24 * time.Hour, // F5: Always pre-generate next 24h planned instances (never executed early!).
		running:   map[string]bool{}, wakeCh: make(chan struct{}, 1),
	}
	e.Exec = e.defaultExecute
	return e
}

func (e *Engine) Wake() {
	if e == nil {
		return
	}
	select {
	case e.wakeCh <- struct{}{}:
	default:
	}
}

func (e *Engine) Start(parent context.Context) {
	if e == nil || e.Store == nil {
		return
	}
	e.mu.Lock()
	if e.started {
		e.mu.Unlock()
		return
	}
	e.started = true
	e.ctx, e.cancel = context.WithCancel(parent)
	ctx := e.ctx
	e.mu.Unlock()

	e.recoverRunning(ctx)
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		e.loop(ctx)
	}()
}

func (e *Engine) Close() {
	if e == nil {
		return
	}
	e.mu.Lock()
	if !e.started {
		e.mu.Unlock()
		return
	}
	cancel := e.cancel
	e.started = false
	e.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	e.wg.Wait()
}

func (e *Engine) recoverRunning(ctx context.Context) {
	active, err := e.Store.ListActiveTaskInstances(ctx)
	if err != nil {
		return
	}
	for _, ti := range active {
		if ti.Status == "running" {
			ti.Status = "waiting_upstream"
			ti.WaitReason = "进程重启后恢复等待调度（保留原起始状态与发布版本）"
			_ = e.Store.UpdateTaskInstance(ctx, ti)
		}
	}
}

func (e *Engine) loop(ctx context.Context) {
	_, _ = e.Tick(ctx, time.Now().UTC(), true)
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, _ = e.Tick(ctx, time.Now().UTC(), true)
		case <-e.wakeCh:
			_, _ = e.Tick(ctx, time.Now().UTC(), true)
		}
	}
}

// PublishTask publishes a single task by delegating to the unified BatchPublish
// transaction so single and batch publish share identical validation, locking,
// instance replanning, and rollback guarantees (V1–V7).
func (e *Engine) PublishTask(ctx context.Context, wsID, taskID string) (model.ScheduledTask, error) {
	cur, err := e.Store.GetScheduledTask(ctx, wsID, taskID)
	if err != nil {
		return model.ScheduledTask{}, err
	}
	resp, err := e.BatchPublish(ctx, PublishRequest{
		WorkspaceID:               wsID,
		TaskIDs:                   []string{taskID},
		ExpectedScheduleRevisions: map[string]int{taskID: cur.ScheduleRevision},
		Actor:                     "scheduler",
	})
	if err != nil {
		return model.ScheduledTask{}, err
	}
	if list, ok := resp["published"].([]model.ScheduledTask); ok && len(list) > 0 {
		return list[0], nil
	}
	return e.Store.GetScheduledTask(ctx, wsID, taskID)
}

// sameCronFrequency compares actual firing counts across a full 5-week probe
// window spanning complete weeks and month/year boundaries (U7 / F6).
func sameCronFrequency(cronA, tzA, cronB, tzB string) bool {
	if strings.TrimSpace(cronA) == strings.TrimSpace(cronB) && tzA == tzB {
		return true
	}
	sA, errA := wfspec.ParseCron(cronA)
	sB, errB := wfspec.ParseCron(cronB)
	if errA != nil || errB != nil {
		return false
	}
	lA, err1 := time.LoadLocation(tzA)
	lB, err2 := time.LoadLocation(tzB)
	if err1 != nil || err2 != nil {
		return false
	}
	probeStart := time.Date(2025, 12, 29, 0, 0, 0, 0, time.UTC)
	probeEnd := time.Date(2026, 2, 2, 0, 0, 0, 0, time.UTC) // 35 days = 5 weeks crossing year/month boundary
	cA := countCronFirings(sA, lA, probeStart, probeEnd)
	cB := countCronFirings(sB, lB, probeStart, probeEnd)
	return cA > 0 && cA == cB
}

func countCronFirings(s interface{ Next(time.Time) time.Time }, loc *time.Location, start, end time.Time) int {
	n := 0
	t := start.In(loc).Add(-time.Second)
	for {
		t = s.Next(t)
		if t.IsZero() || !t.Before(end) {
			break
		}
		n++
		if n > 500000 {
			break
		}
	}
	return n
}

// ApplyDraftToTask projects a task's unpublished draft config onto a copy of the
// task without mutating the live published row (U1 / T37–T38 shared draft view).
func ApplyDraftToTask(t model.ScheduledTask) model.ScheduledTask {
	if !t.HasUnpublishedDraft || len(t.DraftDef) == 0 {
		return t
	}
	var draft model.TaskDraftConfig
	if uerr := json.Unmarshal(t.DraftDef, &draft); uerr != nil || (draft.Name == "" && draft.Cron == "" && draft.ScheduleMode == "") {
		return t
	}
	if draft.Name != "" {
		t.Name = draft.Name
	}
	if draft.OutputName != "" {
		t.OutputName = draft.OutputName
	}
	t.Cron = draft.Cron
	t.Time = draft.Time
	if draft.Timezone != "" {
		t.Timezone = draft.Timezone
	}
	t.BizDateOffsetDays = draft.BizDateOffsetDays
	if draft.ScheduleMode != "" {
		t.ScheduleMode = draft.ScheduleMode
	}
	t.DependsOnPrev = draft.DependsOnPrev
	t.FirstPlannedAt = draft.FirstPlannedAt
	t.MaxRetries = draft.MaxRetries
	if draft.RetryIntervalSec > 0 {
		t.RetryIntervalSec = draft.RetryIntervalSec
	}
	if draft.TimeoutSec > 0 {
		t.TimeoutSec = draft.TimeoutSec
	}
	if draft.MaxConcurrent > 0 {
		t.MaxConcurrent = draft.MaxConcurrent
	}
	if draft.EmptyPolicy != "" {
		t.EmptyPolicy = draft.EmptyPolicy
	}
	if draft.Dependencies != nil {
		t.Dependencies = draft.Dependencies
	}
	return t
}

// ValidateTaskCandidate statelessly validates a publication candidate against a
// proposed task map (shared by single publish, batch preview, and batch publish).
func ValidateTaskCandidate(t model.ScheduledTask, byID map[string]model.ScheduledTask) error {
	outName := strings.TrimSpace(t.OutputName)
	if outName == "" {
		return fmt.Errorf("输出名 outputName 不能为空")
	}
	lowerOut := strings.ToLower(outName)
	for _, other := range byID {
		if other.ID != t.ID && strings.ToLower(other.OutputName) == lowerOut {
			return fmt.Errorf("输出名 %q 已被任务 %s 占用，空间内必须唯一", outName, other.Name)
		}
	}
	if t.ScheduleMode == "" {
		t.ScheduleMode = "cron"
	}
	if t.ScheduleMode != "cron" && t.ScheduleMode != "manual" {
		return fmt.Errorf("不支持的调度模式 %q", t.ScheduleMode)
	}
	if t.ScheduleMode == "cron" {
		if _, err := wfspec.ParseCron(t.Cron); err != nil {
			return err
		}
		tz := t.Timezone
		if tz == "" {
			tz = "Asia/Shanghai"
		}
		if _, err := time.LoadLocation(tz); err != nil {
			return fmt.Errorf("时区 %q 非法: %w", tz, err)
		}
	}
	if t.EmptyPolicy == "" {
		t.EmptyPolicy = "block"
	}
	if t.EmptyPolicy != "block" && t.EmptyPolicy != "allow_existing" && t.EmptyPolicy != "allow_empty" {
		return fmt.Errorf("不支持的空批消费策略 %q（block / allow_existing / allow_empty）", t.EmptyPolicy)
	}
	if t.DependsOnPrev && t.ScheduleMode != "cron" {
		return fmt.Errorf("手动任务不支持跨周期自依赖")
	}
	for i := range t.Dependencies {
		d := &t.Dependencies[i]
		if d.Ignored {
			continue
		}
		if d.DepType == "same_cycle" {
			var up model.ScheduledTask
			var ok bool
			if d.UpstreamTaskID != "" {
				up, ok = byID[d.UpstreamTaskID]
			} else if d.UpstreamOutputName != "" {
				for _, x := range byID {
					if strings.ToLower(x.OutputName) == strings.ToLower(d.UpstreamOutputName) {
						up, ok = x, true
						break
					}
				}
			}
			if !ok {
				return fmt.Errorf("同周期依赖 %q 找不到已登记的生产任务（如为静态表或历史资产，请改用 read_existing）", d.UpstreamOutputName)
			}
			if up.ID == t.ID {
				return fmt.Errorf("同周期依赖不能指向自身（跨周期请开启 dependsOnPrev）")
			}
			if t.ScheduleMode == "cron" && up.ScheduleMode == "cron" {
				if cerr := validateSameCycleCompatibility(up, t); cerr != nil {
					return cerr
				}
			}
		} else if d.DepType == "read_existing" || d.DepType == "ready_check" {
			if d.UpstreamAssetID == "" && d.UpstreamOutputName == "" {
				return fmt.Errorf("依赖缺少 upstreamAssetId 或 upstreamOutputName")
			}
		} else {
			return fmt.Errorf("不支持的依赖类型 %q", d.DepType)
		}
	}
	return detectCycle(t.ID, byID)
}

// expandManualRunDAG expands targetIDs into a deduplicated, topologically sorted
// execution order (upstreams before downstreams) plus the set of shared ancestors
// referenced by >=2 nodes in the expanded graph (V3 / T39 / T48).
func expandManualRunDAG(targetIDs []string, byID map[string]model.ScheduledTask, includeUpstream bool) (order []string, shared []string, missing []string, err error) {
	targetSet := map[string]bool{}
	for _, id := range targetIDs {
		targetSet[id] = true
	}
	inSet := map[string]bool{}
	refCount := map[string]int{}
	var mark func(id string)
	mark = func(id string) {
		tk, ok := byID[id]
		if !ok {
			missing = append(missing, fmt.Sprintf("任务 %s 不存在", id))
			return
		}
		if inSet[id] {
			return
		}
		inSet[id] = true
		if includeUpstream {
			for _, d := range tk.Dependencies {
				if d.Ignored || d.DepType != "same_cycle" || d.UpstreamTaskID == "" {
					continue
				}
				refCount[d.UpstreamTaskID]++
				mark(d.UpstreamTaskID)
			}
		}
	}
	for _, id := range targetIDs {
		mark(id)
	}
	// Detect shared upstreams (either referenced by >=2 downstreams inside graph or both target + upstream).
	for id := range inSet {
		if refCount[id] >= 2 || (targetSet[id] && refCount[id] >= 1) {
			shared = append(shared, id)
		}
	}
	// Deterministic topological sort (DFS post-order over sorted node IDs so caller order never matters).
	keys := make([]string, 0, len(inSet))
	for id := range inSet {
		keys = append(keys, id)
	}
	// simple insertion sort (avoid extra import)
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j] < keys[j-1]; j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
	const (
		unvisited = 0
		visiting  = 1
		visited   = 2
	)
	state := map[string]int{}
	var dfs func(id string) error
	dfs = func(id string) error {
		state[id] = visiting
		tk := byID[id]
		if includeUpstream {
			for _, d := range tk.Dependencies {
				if d.Ignored || d.DepType != "same_cycle" || d.UpstreamTaskID == "" {
					continue
				}
				if !inSet[d.UpstreamTaskID] {
					continue
				}
				if state[d.UpstreamTaskID] == visiting {
					return fmt.Errorf("检测到同周期循环依赖（%s → %s）", tk.Name, d.UpstreamOutputName)
				}
				if state[d.UpstreamTaskID] == unvisited {
					if derr := dfs(d.UpstreamTaskID); derr != nil {
						return derr
					}
				}
			}
		}
		state[id] = visited
		order = append(order, id)
		return nil
	}
	for _, id := range keys {
		if state[id] == unvisited {
			if derr := dfs(id); derr != nil {
				return nil, nil, missing, derr
			}
		}
	}
	return order, shared, missing, nil
}

// TriggerManualBatch expands the full DAG first, deduplicates every node by
// (run idempotencyKey, taskID), creates instances in topological order so any
// target that is also an upstream of another target (V3 bothTargets) or a diamond
// ancestor is created EXACTLY ONCE, and binds downstream edges to that unique ID.
func (e *Engine) TriggerManualBatch(ctx context.Context, wsID string, taskIDs []string, bizDate, idempotencyKey, mode string) ([]model.TaskInstance, error) {
	targetIDs := dedupeTaskIDs(taskIDs)
	if len(targetIDs) == 0 {
		return nil, fmt.Errorf("taskIds 不能为空")
	}
	if strings.TrimSpace(mode) == "" {
		mode = "default"
	}
	mode = strings.ToLower(strings.TrimSpace(mode))
	if mode != "default" && mode != "use_existing" && mode != "with_upstream" {
		return nil, fmt.Errorf("不支持的手动运行方式 %q（可选 default / use_existing / with_upstream）", mode)
	}
	base := strings.TrimSpace(idempotencyKey)
	if base == "" {
		base = "tm-batch-" + store.NewID("b")
	}
	allTasks, err := e.Store.ListScheduledTasks(ctx, wsID)
	if err != nil {
		return nil, err
	}
	byID := map[string]model.ScheduledTask{}
	for _, tk := range allTasks {
		byID[tk.ID] = tk
	}
	order, _, missing, err := expandManualRunDAG(targetIDs, byID, mode == "with_upstream")
	if err != nil {
		return nil, err
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("%s", strings.Join(missing, "；"))
	}
	for _, id := range order {
		tk := byID[id]
		if tk.PublishedRevision <= 0 || len(tk.PublishedDef) == 0 {
			return nil, fmt.Errorf("任务 %s 尚未发布", tk.Name)
		}
	}

	instByTask := map[string]model.TaskInstance{}
	anyCreated := false
	for _, tid := range order {
		tk := byID[tid]
		planned, effectiveBiz := e.plannedForBizDate(tk, bizDate)
		rc, rerr := syncfilter.BuildRunContext(planned, tk.Timezone, bizDate, tk.BizDateOffsetDays)
		if rerr != nil {
			return nil, rerr
		}
		rcBytes, _ := json.Marshal(rc)
		idem := base + ":inst:" + tid

		deps := []model.TaskInstanceDep{}
		for _, d := range tk.Dependencies {
			if d.Ignored {
				continue
			}
			if d.DepType == "same_cycle" {
				if mode == "with_upstream" {
					if upInst, ok := instByTask[d.UpstreamTaskID]; ok {
						deps = append(deps, model.TaskInstanceDep{
							UpstreamInstanceID:   upInst.ID,
							UpstreamTaskID:       d.UpstreamTaskID,
							UpstreamOutputName:   d.UpstreamOutputName,
							DepType:              "same_cycle",
							ExpectedPlannedAtUTC: upInst.PlannedAtUTC,
							Reason:               "同次批量运行绑定唯一上游实例",
						})
						continue
					}
				}
				switch mode {
				case "use_existing":
					aid := d.UpstreamAssetID
					if aid == "" && d.UpstreamTaskID != "" {
						if upTask, ok := byID[d.UpstreamTaskID]; ok {
							tbl := extractTargetTable(upTask)
							if a, aerr := e.Store.FindAssetByName(ctx, wsID, "main", tbl); aerr == nil {
								aid = a.ID
							}
						}
					}
					deps = append(deps, model.TaskInstanceDep{
						UpstreamTaskID:     d.UpstreamTaskID,
						UpstreamAssetID:    aid,
						UpstreamOutputName: d.UpstreamOutputName,
						DepType:            "read_existing",
						Reason:             "手动模式显式选择使用已有数据",
					})
				default:
					matchedID := ""
					expectedPlannedStr := ""
					if upTask, ok := byID[d.UpstreamTaskID]; ok {
						if upPlanned, uok := resolveUpstreamPlannedUTC(upTask, planned); uok {
							expectedPlannedStr = upPlanned.Format(time.RFC3339)
							if upTask.Enabled && upTask.PublishedRevision > 0 {
								if exact, eerr := e.Store.GetScheduledTaskInstance(ctx, wsID, d.UpstreamTaskID, expectedPlannedStr); eerr == nil && exact.TriggerKind == "schedule" && !exact.IsShadow {
									matchedID = exact.ID
								}
							}
						}
					}
					reason := "默认等待同周期调度上游产出"
					if matchedID != "" {
						reason = fmt.Sprintf("已匹配同周期调度上游实例 %s（%s）", matchedID, expectedPlannedStr)
					} else if expectedPlannedStr != "" {
						reason = fmt.Sprintf("未找到上游「%s」在 %s 的周期实例，请先补跑上游或改用联动上游模式", d.UpstreamOutputName, expectedPlannedStr)
					}
					deps = append(deps, model.TaskInstanceDep{
						UpstreamInstanceID:   matchedID,
						UpstreamTaskID:       d.UpstreamTaskID,
						UpstreamOutputName:   d.UpstreamOutputName,
						DepType:              "same_cycle",
						ExpectedPlannedAtUTC: expectedPlannedStr,
						Reason:               reason,
					})
				}
			} else {
				deps = append(deps, model.TaskInstanceDep{
					UpstreamAssetID:    d.UpstreamAssetID,
					UpstreamOutputName: d.UpstreamOutputName,
					DepType:            d.DepType,
				})
			}
		}

		instDef := make(json.RawMessage, len(tk.PublishedDef))
		copy(instDef, tk.PublishedDef)
		inst := model.TaskInstance{
			WorkspaceID: wsID, TaskID: tk.ID, TaskName: tk.Name, TaskKind: tk.Kind,
			OutputID: tk.OutputID, OutputName: tk.OutputName, TargetTable: extractTargetTable(tk),
			TaskRevision: tk.PublishedRevision, InstanceDef: instDef,
			TriggerKind: "manual", ManualMode: mode, EmptyPolicy: tk.EmptyPolicy,
			PlannedAtUTC: planned.Format(time.RFC3339), BizDate: effectiveBiz, Timezone: tk.Timezone,
			RunContext: rcBytes, Status: "waiting_upstream",
			MaxAttempts: 1 + tk.MaxRetries, RetryIntervalSec: tk.RetryIntervalSec,
			IdempotencyKey: idem,
		}
		saved, created, cerr := e.Store.CreateTaskInstanceWithDeps(ctx, inst, deps)
		if cerr != nil {
			return nil, cerr
		}
		if created {
			anyCreated = true
			if e.Audit != nil && mode != "default" {
				e.Audit(wsID, "run", "info", "local-user", "manual_task_"+mode, tk.Name, 0, fmt.Sprintf("instance=%s bizDate=%s mode=%s", saved.ID, effectiveBiz, mode))
			}
		}
		instByTask[tid] = saved
	}
	if anyCreated {
		e.Wake()
	}
	out := make([]model.TaskInstance, 0, len(targetIDs))
	for _, tid := range targetIDs {
		out = append(out, instByTask[tid])
	}
	return out, nil
}

func (e *Engine) plannedForBizDate(t model.ScheduledTask, bizDate string) (time.Time, string) {
	nowUTC := time.Now().UTC().Truncate(time.Minute)
	planned := nowUTC
	trimBiz := strings.TrimSpace(bizDate)
	if trimBiz != "" && t.ScheduleMode == "cron" && strings.TrimSpace(t.Cron) != "" {
		if bd, berr := time.Parse("2006-01-02", trimBiz); berr == nil {
			loc, lerr := time.LoadLocation(t.Timezone)
			if lerr != nil {
				loc = time.UTC
			}
			schedDay := bd.AddDate(0, 0, -t.BizDateOffsetDays)
			dayStart := time.Date(schedDay.Year(), schedDay.Month(), schedDay.Day(), 0, 0, 0, 0, loc)
			if sc, scerr := wfspec.ParseCron(t.Cron); scerr == nil {
				if fire := sc.Next(dayStart.Add(-time.Second)); !fire.IsZero() && fire.Before(dayStart.Add(24*time.Hour)) {
					planned = fire.UTC().Truncate(time.Minute)
				}
			}
		}
	}
	rc, err := syncfilter.BuildRunContext(planned, t.Timezone, bizDate, t.BizDateOffsetDays)
	if err != nil {
		return planned, strings.TrimSpace(bizDate)
	}
	return planned, rc.BizDate
}

// PreviewManualRun reports the exact execution scope (targets, deduped upstreams,
// existing instances/versions, missing upstreams) using the SAME topological
// expansion helper as TriggerManualBatch (V3 / T32 / T39).
func (e *Engine) PreviewManualRun(ctx context.Context, wsID string, taskIDs []string, bizDate, mode string) (map[string]any, error) {
	targetIDs := dedupeTaskIDs(taskIDs)
	if len(targetIDs) == 0 {
		return nil, fmt.Errorf("taskIds 不能为空")
	}
	if strings.TrimSpace(mode) == "" {
		mode = "default"
	}
	mode = strings.ToLower(strings.TrimSpace(mode))
	tasks, err := e.Store.ListScheduledTasks(ctx, wsID)
	if err != nil {
		return nil, err
	}
	byID := map[string]model.ScheduledTask{}
	for _, tk := range tasks {
		byID[tk.ID] = tk
	}
	targetSet := map[string]bool{}
	for _, id := range targetIDs {
		targetSet[id] = true
	}
	order, shared, missing, derr := expandManualRunDAG(targetIDs, byID, mode == "with_upstream")
	if derr != nil {
		return nil, derr
	}
	items := make([]map[string]any, 0, len(order))
	for _, tid := range order {
		tk := byID[tid]
		role := "upstream"
		if targetSet[tid] {
			role = "target"
		}
		planned, effectiveBiz := e.plannedForBizDate(tk, bizDate)
		plannedStr := planned.Format(time.RFC3339)
		existingID, existingVer := "", ""
		if ex, gerr := e.Store.GetScheduledTaskInstance(ctx, wsID, tk.ID, plannedStr); gerr == nil {
			existingID, existingVer = ex.ID, ex.OutputVersionID
		}
		waitReason := ""
		if role != "target" {
			waitReason = "同次批量运行中作为共享上游仅执行一次"
		} else if mode == "default" {
			for _, d := range tk.Dependencies {
				if d.Ignored || d.DepType != "same_cycle" {
					continue
				}
				if upTask, ok := byID[d.UpstreamTaskID]; ok {
					if upPlanned, uok := resolveUpstreamPlannedUTC(upTask, planned); uok {
						upStr := upPlanned.Format(time.RFC3339)
						if ex, gerr := e.Store.GetScheduledTaskInstance(ctx, wsID, d.UpstreamTaskID, upStr); gerr == nil && !ex.IsShadow && ex.TriggerKind == "schedule" {
							if ex.Status != "success" {
								waitReason = fmt.Sprintf("等待上游「%s」（%s）预计周期实例：%s", upTask.Name, upStr, ex.Status)
							}
						} else {
							waitReason = fmt.Sprintf("上游「%s」在 %s 无周期实例，请先补跑或选择联动上游", upTask.Name, upStr)
						}
					}
				}
			}
		}
		items = append(items, map[string]any{
			"taskId": tk.ID, "name": tk.Name, "kind": tk.Kind, "outputName": tk.OutputName,
			"role": role, "plannedAtUtc": plannedStr, "bizDate": effectiveBiz,
			"existingInstanceId": existingID, "boundVersionId": existingVer,
			"reused":       existingID != "",
			"waitReason":   waitReason,
			"publishedRev": tk.PublishedRevision,
			"hasDraft":     tk.HasUnpublishedDraft,
			"enabled":      tk.Enabled,
			"manualMode":   mode,
		})
	}
	return map[string]any{
		"taskIds": targetIDs, "mode": mode, "bizDate": bizDate,
		"items": items, "executionOrder": order, "sharedUpstreams": shared,
		"missing": missing, "trial": false,
	}, nil
}

func containsStr(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

// RunTaskTrial executes a single task inside an isolated SQLite + DuckLake copy.
func (e *Engine) RunTaskTrial(ctx context.Context, wsID, taskID, bizDate string) (map[string]any, error) {
	return e.RunDAGTrial(ctx, wsID, []string{taskID}, bizDate, "single")
}

// RunDAGTrial runs 1..N tasks (no 3-node truncation!) inside ONE shared isolated
// SQLite + DuckLake sandbox using draft configs & latest model/sync definitions.
// Outputs produced by upstream trial steps are passed to downstream steps via
// boundInputs; any failed upstream blocks all downstream dependents (T48).
func (e *Engine) RunDAGTrial(ctx context.Context, wsID string, taskIDs []string, bizDate, mode string, logicalPeriod ...string) (map[string]any, error) {
	targets := dedupeTaskIDs(taskIDs)
	if len(targets) == 0 {
		return nil, fmt.Errorf("taskIds 不能为空")
	}
	includeUp := mode == "with_upstream" || mode == "flow"
	allTasks, err := e.Store.ListScheduledTasks(ctx, wsID)
	if err != nil {
		return nil, err
	}
	byID := map[string]model.ScheduledTask{}
	for _, tk := range allTasks {
		byID[tk.ID] = ApplyDraftToTask(tk)
	}
	order, _, missing, err := expandManualRunDAG(targets, byID, includeUp)
	if err != nil {
		return nil, err
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("%s", strings.Join(missing, "；"))
	}
	trialPeriod := ""
	if len(logicalPeriod) > 0 {
		trialPeriod = strings.TrimSpace(logicalPeriod[0])
	}
	// Resolve and validate every trial task BEFORE creating the isolated
	// sandbox or executing anything. The selected logical period must be used
	// by the real sync filter / dbt process, not appended to the response later.
	periods := map[string]string{}
	bizDates := map[string]string{}
	plannedTimes := map[string]time.Time{}
	for _, tid := range order {
		planned, pk, bd, rerr := resolveTrialPeriod(byID[tid], bizDate, trialPeriod, time.Now())
		if rerr != nil {
			return nil, rerr
		}
		periods[tid], bizDates[tid], plannedTimes[tid] = pk, bd, planned
	}

	trialID := store.NewID("trial")
	baseDir := e.DataDir
	if baseDir == "" {
		baseDir = os.TempDir()
	}
	isoDir := filepath.Join(baseDir, "trials", trialID)
	if err := os.MkdirAll(isoDir, 0700); err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(isoDir) }()

	dbPath := filepath.Join(isoDir, "catalog.db")
	tmpFile, err := os.CreateTemp(isoDir, "snapshot-*")
	if err != nil {
		return nil, err
	}
	tmpName := tmpFile.Name()
	_ = tmpFile.Close()
	if _, err := e.Store.DB().ExecContext(ctx, "VACUUM INTO ?", tmpName); err != nil {
		_ = os.Remove(tmpName)
		return nil, fmt.Errorf("创建试跑隔离库失败: %w", err)
	}
	if err := os.Rename(tmpName, dbPath); err != nil {
		_ = os.Remove(tmpName)
		return nil, err
	}
	isoSt, err := store.Open(dbPath)
	if err != nil {
		return nil, err
	}
	defer isoSt.Close()
	readRoot := isoDir
	if e.DuckLake != nil && e.DuckLake.DataDir != "" {
		readRoot = e.DuckLake.DataDir
	}
	isoLake := ducklake.NewIsolatedManager(isoSt, isoDir, readRoot)
	isoEng := engine.New(isoDir)
	isoEng.PinResolver = isoLake
	isoSched := New(isoSt, isoEng, isoLake, isoDir, 1)
	isoSched.SecretDir = e.secretDir()
	if e.Exec != nil {
		// Use custom Exec only when caller replaced defaultExecute (e.g. unit test fault injection).
		// Production uses isoSched.defaultExecute against the isolated store & DuckLake.
	}

	boundInputs := map[string]string{}
	if pins, _, perr := isoSt.CurrentAssetPins(ctx, wsID); perr == nil {
		for _, p := range pins {
			boundInputs[p.AssetID] = p.VersionID
		}
	}

	failedOrBlocked := map[string]string{}
	results := make([]map[string]any, 0, len(order))
	var totalDur int64
	overallStatus := "success"
	firstErr := ""
	firstLog := ""
	firstAsset, firstVer := "", ""
	firstNoNew := false
	firstBiz, firstPlanned := "", ""

	for _, tid := range order {
		cand := byID[tid]
		// Always load latest model/sync definition inside the isolated store so draft edits are exercised!
		switch cand.Kind {
		case "sync":
			job, jerr := isoSt.GetSyncJob(ctx, wsID, cand.RefID)
			if jerr != nil {
				failedOrBlocked[tid] = fmt.Sprintf("引用的同步任务 %s 不存在: %v", cand.RefID, jerr)
				overallStatus = "failed"
				if firstErr == "" {
					firstErr = failedOrBlocked[tid]
				}
				results = append(results, map[string]any{
					"taskId": tid, "taskName": cand.Name, "status": "failed",
					"durationMs": 0, "error": failedOrBlocked[tid], "isolated": true,
				})
				continue
			}
			job.ConfirmedWatermark, job.CurrentAssetID, job.Status, job.LastRunAt, job.LastError = "", "", "", "", ""
			cand.PublishedDef, _ = json.Marshal(job)
		case "model":
			mdl, merr := isoSt.GetModel(ctx, wsID, cand.RefID)
			if merr != nil {
				failedOrBlocked[tid] = fmt.Sprintf("引用的模型 %s 不存在: %v", cand.RefID, merr)
				overallStatus = "failed"
				if firstErr == "" {
					firstErr = failedOrBlocked[tid]
				}
				results = append(results, map[string]any{
					"taskId": tid, "taskName": cand.Name, "status": "failed",
					"durationMs": 0, "error": failedOrBlocked[tid], "isolated": true,
				})
				continue
			}
			mdl.LastBuildID, mdl.LastBuiltAt, mdl.LastDurationMs, mdl.RowCount, mdl.Error = "", "", 0, 0, ""
			cand.PublishedDef, _ = json.Marshal(mdl)
		default:
			failedOrBlocked[tid] = fmt.Sprintf("不支持的任务类型 %q", cand.Kind)
			overallStatus = "failed"
			results = append(results, map[string]any{
				"taskId": tid, "taskName": cand.Name, "status": "failed",
				"durationMs": 0, "error": failedOrBlocked[tid], "isolated": true,
			})
			continue
		}

		// Block downstream if any same_cycle upstream failed or was blocked in this trial DAG.
		blockedBy := ""
		for _, d := range cand.Dependencies {
			if d.Ignored || d.DepType != "same_cycle" {
				continue
			}
			if _, bad := failedOrBlocked[d.UpstreamTaskID]; bad {
				blockedBy = d.UpstreamOutputName
				if up, ok := byID[d.UpstreamTaskID]; ok && up.Name != "" {
					blockedBy = up.Name
				}
				break
			}
		}
		if blockedBy != "" {
			msg := fmt.Sprintf("上游试跑失败，已阻断（阻塞源：%s）", blockedBy)
			failedOrBlocked[tid] = msg
			overallStatus = "failed"
			results = append(results, map[string]any{
				"taskId": tid, "taskName": cand.Name, "status": "blocked",
				"durationMs": 0, "error": msg, "blockedBy": blockedBy, "isolated": true,
			})
			continue
		}

		planned, effectiveBiz, trialPK := plannedTimes[tid], bizDates[tid], periods[tid]
		if firstBiz == "" {
			firstBiz = effectiveBiz
			firstPlanned = planned.Format(time.RFC3339)
		}
		rc, _ := syncfilter.BuildRunContextWithPeriod(planned, cand.Timezone, effectiveBiz, cand.BizDateOffsetDays, trialPK)
		rcBytes, _ := json.Marshal(rc)
		inst := model.TaskInstance{
			ID: trialID + "-" + tid, WorkspaceID: wsID, TaskID: cand.ID, TaskName: cand.Name, TaskKind: cand.Kind,
			OutputID: cand.OutputID, OutputName: cand.OutputName, TargetTable: extractTargetTable(cand),
			TaskRevision: cand.PublishedRevision, InstanceDef: cand.PublishedDef,
			TriggerKind: "trial", ManualMode: "trial", EmptyPolicy: cand.EmptyPolicy,
			PlannedAtUTC: planned.Format(time.RFC3339), LogicalPeriod: trialPK, BizDate: effectiveBiz, Timezone: cand.Timezone,
			RunContext: rcBytes, Status: "running", Attempt: 1, MaxAttempts: 1, RetryIntervalSec: cand.RetryIntervalSec,
			IdempotencyKey: "trial:" + trialID + ":" + tid,
		}
		start := time.Now()
		res, rerr := isoSched.defaultExecute(ctx, inst, cand, boundInputs)
		dur := time.Since(start).Milliseconds()
		totalDur += dur
		status := "success"
		errMsg := ""
		if rerr != nil {
			status = "failed"
			errMsg = rerr.Error()
			failedOrBlocked[tid] = errMsg
			overallStatus = "failed"
			if firstErr == "" {
				firstErr = errMsg
			}
		} else if res.OutputAssetID != "" && res.OutputVersionID != "" {
			// Pass isolated trial output version forward to downstream steps in the SAME trial DAG!
			boundInputs[res.OutputAssetID] = res.OutputVersionID
		}
		if firstLog == "" {
			firstLog = res.LogText
		}
		if len(results) == 0 {
			firstAsset, firstVer, firstNoNew = res.OutputAssetID, res.OutputVersionID, res.NoNewVersion
		}
		results = append(results, map[string]any{
			"taskId": cand.ID, "taskName": cand.Name, "status": status,
			"durationMs": dur, "bizDate": effectiveBiz, "plannedAtUtc": planned.Format(time.RFC3339),
			"logicalPeriod": trialPK, "outputAssetId": res.OutputAssetID, "outputVersionId": res.OutputVersionID,
			"rowCount":     res.RowCount,
			"noNewVersion": res.NoNewVersion, "logText": res.LogText, "error": errMsg,
			"isolated": true,
		})
	}

	firstName := ""
	if len(order) > 0 {
		firstName = byID[order[0]].Name
	}
	return map[string]any{
		"trialId": trialID, "taskId": targets[0], "taskName": firstName,
		"mode": mode, "executionOrder": order, "items": results,
		"status": overallStatus, "durationMs": totalDur,
		"bizDate": firstBiz, "logicalPeriod": trialPeriod, "plannedAtUtc": firstPlanned,
		"outputAssetId": firstAsset, "outputVersionId": firstVer,
		"noNewVersion": firstNoNew, "logText": firstLog, "error": firstErr,
		"isolated": true,
	}, nil
}

// resolveTrialPeriod mirrors the production canonical-period rules for the
// isolated legacy trial path. It is intentionally local to scheduler to avoid
// importing internal/dagster (which imports scheduler for publish types).
func resolveTrialPeriod(t model.ScheduledTask, bizDate, logicalPeriod string, now time.Time) (time.Time, string, string, error) {
	tzName := strings.TrimSpace(t.Timezone)
	if tzName == "" {
		tzName = "Asia/Shanghai"
	}
	loc, err := time.LoadLocation(tzName)
	if err != nil {
		loc = time.UTC
	}
	nowLocal := now.In(loc)
	bd := strings.TrimSpace(bizDate)
	pk := strings.TrimSpace(logicalPeriod)
	freq := "daily"
	if strings.EqualFold(strings.TrimSpace(t.ScheduleMode), "manual") {
		freq = "manual"
	} else if parts := strings.Fields(t.Cron); len(parts) == 5 && parts[1] == "*" && parts[2] == "*" && parts[3] == "*" && parts[4] == "*" {
		freq = "hourly"
	}
	sched, schedErr := wfspec.ParseCron(t.Cron)
	if freq == "hourly" {
		if pk == "" {
			if bd != "" {
				return time.Time{}, "", "", fmt.Errorf("小时任务「%s」试跑必须指定小时分区 logicalPeriod（例如 %s-08:00）", t.Name, bd)
			}
			if schedErr == nil {
				cursor := nowLocal.Add(-2 * time.Hour).Truncate(time.Minute)
				for i := 0; i < 200; i++ {
					next := sched.Next(cursor)
					if next.IsZero() || next.After(nowLocal) {
						break
					}
					pk = next.In(loc).Format("2006-01-02-15:00")
					cursor = next
				}
			}
			if pk == "" {
				pk = nowLocal.Add(-time.Hour).Format("2006-01-02-15:00")
			}
		}
		hourBase, perr := time.ParseInLocation("2006-01-02-15:04", pk, loc)
		if perr != nil || hourBase.Minute() != 0 {
			return time.Time{}, "", "", fmt.Errorf("小时分区格式无效（分钟必须为 00）: %q", pk)
		}
		expectedBD := hourBase.AddDate(0, 0, t.BizDateOffsetDays).Format("2006-01-02")
		if bd != "" && bd != expectedBD {
			return time.Time{}, "", "", fmt.Errorf("业务日 %s 与小时分区 %s（偏移 %d 天）冲突，应为 %s", bd, pk, t.BizDateOffsetDays, expectedBD)
		}
		bd = expectedBD
		planned := hourBase
		if schedErr == nil {
			if fire := sched.Next(hourBase.Add(-time.Second)); !fire.IsZero() && fire.Before(hourBase.Add(time.Hour)) {
				planned = fire
			}
		}
		return planned.In(loc), pk, bd, nil
	}
	if freq == "manual" {
		if bd == "" {
			bd = nowLocal.Format("2006-01-02")
		}
		if pk == "" {
			pk = bd
		}
		return nowLocal.Truncate(time.Minute), pk, bd, nil
	}
	if pk == "" {
		if bd != "" {
			pk = bd
		} else {
			pk = nowLocal.AddDate(0, 0, t.BizDateOffsetDays).Format("2006-01-02")
		}
	}
	d, perr := time.ParseInLocation("2006-01-02", pk, loc)
	if perr != nil {
		return time.Time{}, "", "", fmt.Errorf("日分区格式无效: %q，应为 YYYY-MM-DD", pk)
	}
	if bd == "" {
		bd = pk
	}
	return d.In(loc), pk, bd, nil
}

// validateSameCycleCompatibility performs U7/F6 validation for a same_cycle dependency:
// checks full-week & month-boundary coverage, reports concrete missing dates (e.g. weekends),
// rejects incompatible frequencies/stagger lags, while permitting valid staggered offsets.
func validateSameCycleCompatibility(up, down model.ScheduledTask) error {
	if strings.TrimSpace(up.Cron) == "" || strings.TrimSpace(down.Cron) == "" {
		return nil
	}
	sUp, errUp := wfspec.ParseCron(up.Cron)
	sDn, errDn := wfspec.ParseCron(down.Cron)
	if errUp != nil || errDn != nil {
		return fmt.Errorf("Cron 表达式非法：上游 %q / 当前 %q", up.Cron, down.Cron)
	}
	locUp, err1 := time.LoadLocation(up.Timezone)
	locDn, err2 := time.LoadLocation(down.Timezone)
	if err1 != nil || err2 != nil {
		return fmt.Errorf("时区非法：上游 %q / 当前 %q", up.Timezone, down.Timezone)
	}
	probeStart := time.Date(2025, 12, 29, 0, 0, 0, 0, time.UTC) // Monday
	probeEnd := time.Date(2026, 2, 2, 0, 0, 0, 0, time.UTC)     // 5 full weeks crossing year & Jan/Feb boundary
	upCount := countCronFirings(sUp, locUp, probeStart, probeEnd)
	dnCount := countCronFirings(sDn, locDn, probeStart, probeEnd)
	if upCount == 0 || dnCount == 0 {
		return fmt.Errorf("同周期依赖计划无有效触发：上游 %s（%s %s，%d 次） / 当前 %s（%s %s，%d 次）",
			up.Name, up.Cron, up.Timezone, upCount, down.Name, down.Cron, down.Timezone, dnCount)
	}
	if upCount != dnCount {
		// Scan full weeks for concrete calendar dates where one side has a firing and the other does not.
		upDates := map[string]int{}
		dnDates := map[string]int{}
		scanEnd := probeStart.Add(21 * 24 * time.Hour)
		for t := sUp.Next(probeStart.In(locUp).Add(-time.Second)); !t.IsZero() && t.Before(scanEnd); t = sUp.Next(t) {
			upDates[t.UTC().Format("2006-01-02")]++
		}
		for t := sDn.Next(probeStart.In(locDn).Add(-time.Second)); !t.IsZero() && t.Before(scanEnd); t = sDn.Next(t) {
			dnDates[t.UTC().Format("2006-01-02")]++
		}
		missingUp := []string{}
		missingDn := []string{}
		for d := 0; d < 21; d++ {
			ds := probeStart.AddDate(0, 0, d).Format("2006-01-02")
			if dnDates[ds] > 0 && upDates[ds] == 0 {
				missingUp = append(missingUp, ds)
			}
			if upDates[ds] > 0 && dnDates[ds] == 0 {
				missingDn = append(missingDn, ds)
			}
		}
		if len(missingUp) > 0 {
			sample := missingUp
			if len(sample) > 4 {
				sample = sample[:4]
			}
			return fmt.Errorf("同周期因周末/日历覆盖不兼容：上游 %s（%s %s）在 %s 无计划触发，但当前任务 %s（%s %s）需同周期消费；请调整日程或改用跨周期/读取已有依赖",
				up.Name, up.Cron, up.Timezone, strings.Join(sample, "、"), down.Name, down.Cron, down.Timezone)
		}
		if len(missingDn) > 0 {
			sample := missingDn
			if len(sample) > 4 {
				sample = sample[:4]
			}
			return fmt.Errorf("同周期日程覆盖不匹配：当前任务 %s（%s %s）在 %s 无触发，而上游 %s（%s %s）有触发；请调整日程或改用显式依赖",
				down.Name, down.Cron, down.Timezone, strings.Join(sample, "、"), up.Name, up.Cron, up.Timezone)
		}
		return fmt.Errorf("同周期周期频次不兼容：上游 %s（%s %s，35 天 %d 次）与当前任务 %s（%s %s，35 天 %d 次）不一致",
			up.Name, up.Cron, up.Timezone, upCount, down.Name, down.Cron, down.Timezone, dnCount)
	}

	// Equal total frequency: verify each sampled downstream firing maps to a reasonable same-cycle upstream firing.
	avgPeriod := probeEnd.Sub(probeStart) / time.Duration(dnCount)
	maxLag := 24 * time.Hour
	if avgPeriod <= 24*time.Hour {
		maxLag = avgPeriod
	}
	sampleLimit := dnCount
	if sampleLimit > 120 {
		sampleLimit = 120
	}
	seen := 0
	for t := sDn.Next(probeStart.In(locDn).Add(-time.Second)); !t.IsZero() && t.Before(probeEnd) && seen < sampleLimit; t = sDn.Next(t) {
		seen++
		dnUTC := t.UTC().Truncate(time.Minute)
		upFire, ok := resolveUpstreamPlannedUTC(up, dnUTC)
		if !ok {
			return fmt.Errorf("同周期计划时刻无法配对：当前任务 %s 在 %s 找不到上游 %s 的触发点",
				down.Name, dnUTC.Format(time.RFC3339), up.Name)
		}
		lag := dnUTC.Sub(upFire)
		if lag < 0 || lag > maxLag {
			return fmt.Errorf("同周期错时跨度超出兼容范围：当前任务 %s 在 %s 对应最近上游 %s 为 %s（间隔 %s，超出 %s 周期上限）",
				down.Name, dnUTC.Format(time.RFC3339), up.Name, upFire.Format(time.RFC3339), lag, maxLag)
		}
	}
	return nil
}

// rebindInvalidatedDependents updates active downstream instances whose upstream
// instance was canceled due to an upstream schedule change (U2).
func (e *Engine) rebindInvalidatedDependents(ctx context.Context, wsID string, upstream model.ScheduledTask, canceledIDs []string) {
	canceled := map[string]bool{}
	for _, id := range canceledIDs {
		canceled[id] = true
	}
	active, err := e.Store.ListActiveTaskInstances(ctx)
	if err != nil {
		return
	}
	for _, inst := range active {
		if inst.WorkspaceID != wsID {
			continue
		}
		changed := false
		for i := range inst.Dependencies {
			dep := &inst.Dependencies[i]
			if dep.UpstreamTaskID != upstream.ID {
				continue
			}
			rebind := canceled[dep.UpstreamInstanceID] || dep.UpstreamInstanceID == ""
			if !rebind {
				continue
			}
			dep.UpstreamInstanceID = ""
			dep.Satisfied = false
			dep.BoundVersionID = ""
			if dep.DepType == "same_cycle" {
				if downPlanned, perr := time.Parse(time.RFC3339, inst.PlannedAtUTC); perr == nil {
					if expected, ok := resolveUpstreamPlannedUTC(upstream, downPlanned); ok {
						dep.ExpectedPlannedAtUTC = expected.Format(time.RFC3339)
						if existing, gerr := e.Store.GetScheduledTaskInstance(ctx, wsID, upstream.ID, dep.ExpectedPlannedAtUTC); gerr == nil && !existing.IsShadow && existing.TriggerKind == "schedule" {
							dep.UpstreamInstanceID = existing.ID
						}
					}
				}
				dep.Reason = "上游计划已变更，等待按新计划绑定 " + dep.ExpectedPlannedAtUTC
			} else {
				dep.Reason = "上游实例已撤销，等待重新绑定"
			}
			changed = true
		}
		if changed {
			_ = e.Store.ReplaceTaskInstanceDeps(ctx, inst.ID, inst.Dependencies)
		}
	}
}

// resolveUpstreamPlannedUTC returns the upstream task's OWN scheduled firing at or
// immediately before downPlannedUTC (F2: never fabricates an off-schedule upstream instance!).
func resolveUpstreamPlannedUTC(up model.ScheduledTask, downPlannedUTC time.Time) (time.Time, bool) {
	if up.ScheduleMode != "cron" || strings.TrimSpace(up.Cron) == "" {
		return downPlannedUTC.UTC().Truncate(time.Minute), true
	}
	loc, err := time.LoadLocation(up.Timezone)
	if err != nil {
		return time.Time{}, false
	}
	sched, err := wfspec.ParseCron(up.Cron)
	if err != nil {
		return time.Time{}, false
	}
	target := downPlannedUTC.In(loc).Truncate(time.Minute)
	// Look back up to 45 days so monthly schedules resolve accurately too.
	lookback := target.Add(-45 * 24 * time.Hour)
	var latest time.Time
	for next := sched.Next(lookback); !next.IsZero() && !next.After(target); next = sched.Next(next) {
		latest = next
	}
	if latest.IsZero() {
		return time.Time{}, false
	}
	return latest.UTC().Truncate(time.Minute), true
}

func detectCycle(startID string, byID map[string]model.ScheduledTask) error {
	const (
		unvisited = 0
		visiting  = 1
		visited   = 2
	)
	state := map[string]int{}
	var dfs func(id string) error
	dfs = func(id string) error {
		state[id] = visiting
		if task, ok := byID[id]; ok {
			for _, d := range task.Dependencies {
				if d.Ignored || d.DepType != "same_cycle" || d.UpstreamTaskID == "" {
					continue
				}
				if state[d.UpstreamTaskID] == visiting {
					return fmt.Errorf("检测到同周期循环依赖（%s → %s）", task.Name, d.UpstreamOutputName)
				}
				if state[d.UpstreamTaskID] == unvisited {
					if err := dfs(d.UpstreamTaskID); err != nil {
						return err
					}
				}
			}
		}
		state[id] = visited
		return nil
	}
	return dfs(startID)
}

// Tick performs one idempotent planning pass + one dispatch pass.
func (e *Engine) Tick(ctx context.Context, now time.Time, asyncExec bool) (int, error) {
	created, err := e.PlanAll(ctx, now)
	if err != nil {
		slog.Warn("scheduler plan error", "err", err)
	}
	_, derr := e.DispatchOnce(ctx, now, asyncExec)
	if derr != nil {
		slog.Warn("scheduler dispatch error", "err", derr)
		if err == nil {
			err = derr
		}
	}
	return created, err
}

func (e *Engine) PlanAll(ctx context.Context, now time.Time) (int, error) {
	workspaces, err := e.Store.ListWorkspaces(ctx)
	if err != nil {
		return 0, err
	}
	totalCreated := 0
	for _, ws := range workspaces {
		n, perr := e.PlanWorkspace(ctx, ws.ID, now)
		totalCreated += n
		if perr != nil {
			slog.Warn("plan workspace failed", "ws", ws.ID, "err", perr)
		}
	}
	return totalCreated, nil
}

func (e *Engine) PlanWorkspace(ctx context.Context, wsID string, now time.Time) (int, error) {
	tasks, err := e.Store.ListScheduledTasks(ctx, wsID)
	if err != nil {
		return 0, err
	}
	nowUTC := now.UTC().Truncate(time.Minute)
	cursorStr, _ := e.Store.GetSchedulerCursor(ctx, wsID)
	var fromUTC time.Time
	if cursorStr != "" {
		if parsed, perr := time.Parse(time.RFC3339, cursorStr); perr == nil {
			fromUTC = parsed.UTC().Truncate(time.Minute)
		}
	}
	if fromUTC.IsZero() {
		fromUTC = nowUTC.Add(-time.Minute)
	}
	// Batch catch-up up to 72h in slices of 24h to prevent silent dropping of downtime gaps!
	planEndUTC := nowUTC
	if e.Lookahead > 0 {
		planEndUTC = nowUTC.Add(e.Lookahead).Truncate(time.Minute)
	}
	cursorAdvanceTo := nowUTC
	if nowUTC.Sub(fromUTC) > 24*time.Hour {
		cursorAdvanceTo = fromUTC.Add(24 * time.Hour)
		planEndUTC = cursorAdvanceTo
	}
	if planEndUTC.Before(fromUTC) {
		return 0, nil
	}

	taskByID := map[string]model.ScheduledTask{}
	for _, t := range tasks {
		taskByID[t.ID] = t
	}
	created := 0
	hadErr := false
	for _, t := range tasks {
		if !t.Enabled || t.PublishedRevision <= 0 || t.ScheduleMode != "cron" || strings.TrimSpace(t.Cron) == "" {
			continue
		}
		loc, lerr := time.LoadLocation(t.Timezone)
		if lerr != nil {
			continue
		}
		sched, serr := wfspec.ParseCron(t.Cron)
		if serr != nil {
			continue
		}
		scanStart := fromUTC.In(loc).Add(-time.Second)
		if t.FirstPlannedAt != "" {
			if fp, perr := time.Parse(time.RFC3339, t.FirstPlannedAt); perr == nil {
				fpStart := fp.In(loc).Add(-time.Second)
				if fpStart.After(scanStart) {
					scanStart = fpStart
				}
			}
		}
		for fire := sched.Next(scanStart); !fire.IsZero() && !fire.UTC().Truncate(time.Minute).After(planEndUTC); fire = sched.Next(fire) {
			_, isNew, cerr := e.ensureScheduledInstance(ctx, t, fire.UTC().Truncate(time.Minute), taskByID)
			if cerr != nil {
				hadErr = true
				slog.Warn("ensure scheduled instance failed", "task", t.ID, "err", cerr)
				continue
			}
			if isNew {
				created++
			}
		}
	}
	// Only advance cursor past reliably processed range (never skip over failures or move backwards!).
	if !hadErr {
		_ = e.Store.AdvanceSchedulerCursor(ctx, wsID, cursorAdvanceTo.Format(time.RFC3339))
	}
	return created, nil
}

func (e *Engine) ensureScheduledInstance(ctx context.Context, t model.ScheduledTask, plannedUTC time.Time, taskByID map[string]model.ScheduledTask) (model.TaskInstance, bool, error) {
	plannedStr := plannedUTC.Format(time.RFC3339)
	if existing, err := e.Store.GetScheduledTaskInstance(ctx, t.WorkspaceID, t.ID, plannedStr); err == nil {
		return existing, false, nil
	}
	// N2: Do NOT auto-create a scheduled instance for a paused/unpublished task!
	if !t.Enabled || t.PublishedRevision <= 0 {
		return model.TaskInstance{}, false, fmt.Errorf("任务 %s 已暂停或未发布", t.Name)
	}
	rc, err := syncfilter.BuildRunContext(plannedUTC, t.Timezone, "", t.BizDateOffsetDays)
	if err != nil {
		return model.TaskInstance{}, false, err
	}
	rcBytes, _ := json.Marshal(rc)
	maxAttempts := 1 + t.MaxRetries
	if maxAttempts < 1 {
		maxAttempts = 1
	}

	// Build concrete dependency edges BEFORE inserting instance atomically.
	deps := []model.TaskInstanceDep{}
	for _, d := range t.Dependencies {
		if d.Ignored {
			continue
		}
		switch d.DepType {
		case "same_cycle":
			upTask, ok := taskByID[d.UpstreamTaskID]
			if !ok {
				return model.TaskInstance{}, false, fmt.Errorf("上游任务 %s 不存在", d.UpstreamOutputName)
			}
			// F2: Resolve upstream's OWN scheduled firing at or before plannedUTC (never invent 03:30 for hourly 0 * * * *!).
			upPlannedUTC, okUp := resolveUpstreamPlannedUTC(upTask, plannedUTC)
			if !okUp {
				return model.TaskInstance{}, false, fmt.Errorf("无法解析上游 %s 对应计划时间", upTask.Name)
			}
			upPlannedStr := upPlannedUTC.Format(time.RFC3339)
			// N2: If upstream task is paused, DO NOT recursively create or dispatch it!
			// Record an unsatisfied edge naming the paused upstream and its exact expected planned instant.
			if !upTask.Enabled || upTask.PublishedRevision <= 0 {
				deps = append(deps, model.TaskInstanceDep{
					UpstreamTaskID:       upTask.ID,
					UpstreamOutputName:   upTask.OutputName,
					DepType:              "same_cycle",
					ExpectedPlannedAtUTC: upPlannedStr,
					Satisfied:            false,
					Reason:               fmt.Sprintf("上游任务「%s」（%s）已暂停或未发布", upTask.Name, upPlannedStr),
				})
				continue
			}
			upInst, _, uerr := e.ensureScheduledInstance(ctx, upTask, upPlannedUTC, taskByID)
			if uerr != nil {
				return model.TaskInstance{}, false, fmt.Errorf("解析同周期上游 %s（%s）失败: %w", upTask.Name, upPlannedStr, uerr)
			}
			deps = append(deps, model.TaskInstanceDep{
				UpstreamInstanceID:   upInst.ID,
				UpstreamTaskID:       upTask.ID,
				UpstreamOutputName:   upTask.OutputName,
				DepType:              "same_cycle",
				ExpectedPlannedAtUTC: upPlannedStr,
				Satisfied:            false,
				Reason:               "等待同周期上游 " + upTask.Name + " (" + upPlannedStr + ")",
			})
		case "read_existing", "ready_check":
			deps = append(deps, model.TaskInstanceDep{
				UpstreamAssetID:    d.UpstreamAssetID,
				UpstreamOutputName: d.UpstreamOutputName,
				DepType:            d.DepType,
				Satisfied:          false,
			})
		}
	}
	if t.DependsOnPrev && t.ScheduleMode == "cron" {
		isFirst := false
		if t.FirstPlannedAt != "" {
			if fp, perr := time.Parse(time.RFC3339, t.FirstPlannedAt); perr == nil && !plannedUTC.After(fp.UTC().Truncate(time.Minute)) {
				isFirst = true
			}
		}
		if !isFirst {
			if prevUTC, ok := previousFiring(t.Cron, t.Timezone, plannedUTC); ok {
				prevInst, _, perr := e.ensureScheduledInstance(ctx, t, prevUTC, taskByID)
				if perr == nil && prevInst.ID != "" {
					deps = append(deps, model.TaskInstanceDep{
						UpstreamInstanceID: prevInst.ID,
						UpstreamTaskID:     t.ID,
						UpstreamOutputName: t.OutputName,
						DepType:            "prev_cycle",
						Satisfied:          false,
						Reason:             "等待上一周期实例 " + prevUTC.Format("2006-01-02 15:04Z"),
					})
				}
			}
		}
	}

	// N3: Snapshot the immutable published definition onto the instance itself!
	instDef := make(json.RawMessage, len(t.PublishedDef))
	copy(instDef, t.PublishedDef)
	inst := model.TaskInstance{
		WorkspaceID:      t.WorkspaceID,
		TaskID:           t.ID,
		TaskName:         t.Name,
		TaskKind:         t.Kind,
		OutputID:         t.OutputID,
		OutputName:       t.OutputName,
		TargetTable:      extractTargetTable(t),
		TaskRevision:     t.PublishedRevision,
		InstanceDef:      instDef,
		TriggerKind:      "schedule",
		EmptyPolicy:      t.EmptyPolicy,
		PlannedAtUTC:     plannedStr,
		BizDate:          rc.BizDate,
		Timezone:         t.Timezone,
		RunContext:       rcBytes,
		Status:           "waiting_time",
		MaxAttempts:      maxAttempts,
		RetryIntervalSec: t.RetryIntervalSec,
		IdempotencyKey:   fmt.Sprintf("tasksched:%s:%s:%s", t.WorkspaceID, t.ID, plannedStr),
	}
	if e.isTaskShadowed(ctx, t.WorkspaceID, t.ID) {
		inst.IsShadow = true
		inst.Status = "waiting_upstream"
		inst.WaitReason = "影子对比模式：仅记录计划不自动执行"
	}
	return e.Store.CreateTaskInstanceWithDeps(ctx, inst, deps)
}

func previousFiring(cronExpr, tz string, plannedUTC time.Time) (time.Time, bool) {
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return time.Time{}, false
	}
	sched, err := wfspec.ParseCron(cronExpr)
	if err != nil {
		return time.Time{}, false
	}
	target := plannedUTC.In(loc)
	// Look back 45 days so monthly cron tasks (e.g. 0 3 1 * *) locate last month accurately.
	lookback := target.Add(-45 * 24 * time.Hour)
	var prev time.Time
	for next := sched.Next(lookback); !next.IsZero() && next.Before(target); next = sched.Next(next) {
		prev = next
	}
	if prev.IsZero() {
		return time.Time{}, false
	}
	return prev.UTC().Truncate(time.Minute), true
}

func extractTargetTable(t model.ScheduledTask) string {
	if t.Kind == "sync" && len(t.PublishedDef) > 0 {
		var job model.SyncJob
		if json.Unmarshal(t.PublishedDef, &job) == nil {
			return job.TargetTable
		}
	}
	if t.Kind == "model" && len(t.PublishedDef) > 0 {
		var mdl model.SqlModel
		if json.Unmarshal(t.PublishedDef, &mdl) == nil {
			return mdl.Name
		}
	}
	return t.Name
}

// resolveUpstreamAssetID locates the real workspace Asset ID produced by an upstream task instance (N1).
func (e *Engine) resolveUpstreamAssetID(ctx context.Context, up model.TaskInstance) string {
	if up.OutputAssetID != "" {
		return up.OutputAssetID
	}
	if up.TaskKind == "sync" {
		if tk, err := e.Store.GetScheduledTask(ctx, up.WorkspaceID, up.TaskID); err == nil {
			if j, jerr := e.Store.GetSyncJob(ctx, up.WorkspaceID, tk.RefID); jerr == nil && j.CurrentAssetID != "" {
				return j.CurrentAssetID
			}
		}
		if up.TargetTable != "" {
			if a, aerr := e.Store.FindAssetByName(ctx, up.WorkspaceID, "main", up.TargetTable); aerr == nil {
				return a.ID
			}
		}
	} else if up.TaskKind == "model" {
		if tk, err := e.Store.GetScheduledTask(ctx, up.WorkspaceID, up.TaskID); err == nil {
			if a, aerr := e.Store.FindAssetByModelID(ctx, up.WorkspaceID, tk.RefID); aerr == nil {
				return a.ID
			}
		}
		if up.TargetTable != "" {
			if a, aerr := e.Store.FindAssetByName(ctx, up.WorkspaceID, "main", up.TargetTable); aerr == nil {
				return a.ID
			}
		}
	}
	return ""
}

// workflowOwnership determines which scheduled tasks are currently owned by
// enabled legacy workflows (legacy or shadow cutover mode) vs shadow-only
// comparison mode (U4 / U5). A workflow in "node" mode yields no ownership.
func (e *Engine) workflowOwnership(ctx context.Context, wsID string) (legacyOwned map[string]bool, shadowed map[string]bool) {
	legacyOwned = map[string]bool{}
	shadowed = map[string]bool{}
	workflows, err := e.Store.ListWorkflows(ctx, wsID)
	if err != nil {
		return legacyOwned, shadowed
	}
	cutovers, _ := e.Store.ListWorkflowCutovers(ctx, wsID)
	cutByWF := map[string]model.WorkflowCutover{}
	for _, c := range cutovers {
		cutByWF[c.WorkflowID] = c
	}
	tasks, terr := e.Store.ListScheduledTasks(ctx, wsID)
	if terr != nil {
		return legacyOwned, shadowed
	}
	for _, wf := range workflows {
		if !wf.Enabled {
			continue
		}
		mode := "legacy"
		if c, ok := cutByWF[wf.ID]; ok && c.Mode != "" {
			mode = c.Mode
		}
		if mode == "node" {
			continue
		}
		for _, st := range wf.Steps {
			if st.Kind != "sync" && st.Kind != "model" {
				continue
			}
			matchedExplicit := false
			if st.TaskID != "" {
				for _, tk := range tasks {
					if tk.ID == st.TaskID {
						legacyOwned[tk.ID] = true
						if mode == "shadow" {
							shadowed[tk.ID] = true
						}
						matchedExplicit = true
						break
					}
				}
			}
			if matchedExplicit {
				continue
			}
			for _, tk := range tasks {
				if tk.Kind == st.Kind && tk.RefID == st.Ref {
					legacyOwned[tk.ID] = true
					if mode == "shadow" {
						shadowed[tk.ID] = true
					}
				}
			}
		}
	}
	return legacyOwned, shadowed
}

func (e *Engine) isTaskShadowed(ctx context.Context, wsID, taskID string) bool {
	_, shadowed := e.workflowOwnership(ctx, wsID)
	return shadowed[taskID]
}

// DispatchOnce evaluates all waiting instances: time -> shadow -> ownership -> retry backoff -> enabled -> upstream -> resources -> run!
func (e *Engine) DispatchOnce(ctx context.Context, now time.Time, asyncExec bool) (int, error) {
	active, err := e.Store.ListActiveTaskInstances(ctx)
	if err != nil {
		return 0, err
	}
	type ownPair struct {
		legacy map[string]bool
		shadow map[string]bool
	}
	ownCache := map[string]ownPair{}
	getOwn := func(wsID string) (map[string]bool, map[string]bool) {
		if p, ok := ownCache[wsID]; ok {
			return p.legacy, p.shadow
		}
		l, s := e.workflowOwnership(ctx, wsID)
		ownCache[wsID] = ownPair{legacy: l, shadow: s}
		return l, s
	}
	runningGlobal := 0
	runningByTask := map[string]int{}
	runningTargets := map[string]bool{}
	runningWSWrites := map[string]bool{}
	for _, ti := range active {
		if ti.Status == "running" {
			runningGlobal++
			runningByTask[ti.TaskID]++
			if ti.TargetTable != "" {
				runningTargets[strings.ToLower(ti.TargetTable)] = true
			}
			if ti.TaskKind == "sync" || ti.TaskKind == "model" {
				runningWSWrites[ti.WorkspaceID] = true
			}
		}
	}

	started := 0
	for _, ti := range active {
		if ti.Status == "running" {
			continue
		}
		// U4: Historical shadow comparison instances are permanently isolated and NEVER dispatched.
		if ti.IsShadow {
			continue
		}
		planned, perr := time.Parse(time.RFC3339, ti.PlannedAtUTC)
		if perr == nil && now.UTC().Before(planned) {
			if ti.Status != "waiting_time" {
				ti.Status = "waiting_time"
				ti.WaitReason = "等待计划时间 " + ti.PlannedAtUTC
				ti.BlockingInstanceID = ""
				_ = e.Store.UpdateTaskInstance(ctx, ti)
			}
			continue
		}
		// Respect automatic retry backoff timestamp.
		if ti.NextRetryAt != "" {
			if nr, nerr := time.Parse(time.RFC3339, ti.NextRetryAt); nerr == nil && now.UTC().Before(nr) {
				if ti.Status != "waiting_time" {
					ti.Status = "waiting_time"
					ti.WaitReason = "等待自动重试时间 " + ti.NextRetryAt
					_ = e.Store.UpdateTaskInstance(ctx, ti)
				}
				continue
			}
		}
		task, terr := e.Store.GetScheduledTask(ctx, ti.WorkspaceID, ti.TaskID)
		if terr != nil {
			continue
		}
		// F3 + U4 + U5: Legacy/shadow workflow ownership guards.
		// Shadow mode: legacy owns production, node only records isolated comparison (zero dispatch).
		// Legacy mode: enabled legacy workflow owns production, node registry MUST NOT double-dispatch.
		legacyOwn, shadowOwn := getOwn(ti.WorkspaceID)
		if ti.TriggerKind == "schedule" && shadowOwn[ti.TaskID] {
			reason := fmt.Sprintf("影子对比模式：任务「%s」仅生成隔离计划用于比对，不执行生产写入", task.Name)
			if !ti.IsShadow || ti.Status != "waiting_upstream" || ti.WaitReason != reason {
				ti.IsShadow = true
				ti.Status = "waiting_upstream"
				ti.WaitReason = reason
				ti.BlockingInstanceID = ""
				_ = e.Store.UpdateTaskInstance(ctx, ti)
			}
			continue
		}
		if ti.TriggerKind == "schedule" && legacyOwn[ti.TaskID] {
			reason := fmt.Sprintf("旧工作流持有任务「%s」的生产触发权（legacy 模式），节点不重复执行", task.Name)
			if ti.Status != "waiting_upstream" || ti.WaitReason != reason {
				ti.Status = "waiting_upstream"
				ti.WaitReason = reason
				ti.BlockingInstanceID = ""
				_ = e.Store.UpdateTaskInstance(ctx, ti)
			}
			continue
		}
		// N2: Never automatically execute a paused task's scheduled instance!
		if ti.TriggerKind == "schedule" && !task.Enabled {
			reason := fmt.Sprintf("任务「%s」已暂停，未自动执行", task.Name)
			if ti.Status != "waiting_upstream" || ti.WaitReason != reason {
				ti.Status = "waiting_upstream"
				ti.WaitReason = reason
				_ = e.Store.UpdateTaskInstance(ctx, ti)
			}
			continue
		}
		// N3: Use the immutable definition frozen onto the instance at creation time!
		if len(ti.InstanceDef) == 0 {
			ti.Status = "failed"
			ti.Error = "实例缺少已发布定义快照，拒绝回退至当前定义"
			_ = e.Store.UpdateTaskInstance(ctx, ti)
			continue
		}
		pinnedTask := task
		pinnedTask.PublishedDef = ti.InstanceDef
		pinnedTask.PublishedRevision = ti.TaskRevision

		emptyPolicy := ti.EmptyPolicy
		if emptyPolicy == "" {
			emptyPolicy = "block"
		}

		// Evaluate all instance dependencies WITHOUT occupying an execution slot!
		blockedReason := ""
		blockingID := ""
		boundInputs := map[string]string{}
		depsChanged := false
		for i := range ti.Dependencies {
			d := &ti.Dependencies[i]
			switch d.DepType {
			case "same_cycle", "prev_cycle":
				// N2 + F2 + U2: Re-connect paused/missing upstream strictly by its persisted expectedPlannedAtUtc,
				// updating to the latest upstream schedule firing for same_cycle dependencies.
				if d.UpstreamInstanceID == "" && d.UpstreamTaskID != "" {
					targetPlanned := d.ExpectedPlannedAtUTC
					if d.DepType == "same_cycle" {
						if upTask, uerr := e.Store.GetScheduledTask(ctx, ti.WorkspaceID, d.UpstreamTaskID); uerr == nil {
							if pTime, perr := time.Parse(time.RFC3339, ti.PlannedAtUTC); perr == nil {
								if resolved, ok := resolveUpstreamPlannedUTC(upTask, pTime); ok {
									resolvedStr := resolved.Format(time.RFC3339)
									if targetPlanned != resolvedStr {
										targetPlanned = resolvedStr
										d.ExpectedPlannedAtUTC = targetPlanned
									}
								}
							}
						}
					}
					if targetPlanned == "" {
						targetPlanned = ti.PlannedAtUTC
					}
					if upInst, uerr := e.Store.GetScheduledTaskInstance(ctx, ti.WorkspaceID, d.UpstreamTaskID, targetPlanned); uerr == nil && upInst.TriggerKind == "schedule" && !upInst.IsShadow {
						d.UpstreamInstanceID = upInst.ID
						depsChanged = true
					} else {
						blockedReason = fmt.Sprintf("上游任务「%s」（%s）已暂停、尚未生成当期实例或计划已变更", d.UpstreamOutputName, targetPlanned)
						d.Satisfied = false
						d.Reason = blockedReason
						depsChanged = true
						break
					}
				}
				up, uerr := e.Store.GetTaskInstance(ctx, ti.WorkspaceID, d.UpstreamInstanceID)
				if uerr != nil {
					blockedReason = fmt.Sprintf("找不到上游实例 %s", d.UpstreamInstanceID)
					blockingID = d.UpstreamInstanceID
					d.Satisfied = false
					d.Reason = blockedReason
					depsChanged = true
					break
				}
				if up.Status == "canceled" {
					blockedReason = fmt.Sprintf("上游实例「%s」（%s）已被新计划撤销，等待重新绑定", up.TaskName, up.PlannedAtUTC)
					blockingID = up.ID
					d.Satisfied = false
					d.Reason = blockedReason
					depsChanged = true
					break
				}
				if up.Status != "success" {
					blockedReason = fmt.Sprintf("等待上游「%s」（%s），当前状态：%s", up.TaskName, up.PlannedAtUTC, up.Status)
					blockingID = up.ID
					d.Satisfied = false
					d.Reason = blockedReason
					depsChanged = true
					break
				}
				// N6: Handle upstream success with NO new version (empty batch)!
				if up.NoNewVersion || up.OutputVersionID == "" {
					switch emptyPolicy {
					case "block":
						blockedReason = fmt.Sprintf("上游「%s」（%s）本周期未产生新版本（空批次），策略禁止消费旧数据", up.TaskName, up.PlannedAtUTC)
						blockingID = up.ID
						d.Satisfied = false
						d.Reason = blockedReason
						depsChanged = true
					case "allow_existing":
						aid := e.resolveUpstreamAssetID(ctx, up)
						if aid == "" {
							blockedReason = fmt.Sprintf("上游「%s」无新版本且找不到既有资产版本", up.TaskName)
							blockingID = up.ID
							d.Satisfied = false
							d.Reason = blockedReason
							depsChanged = true
							break
						}
						a, aerr := e.Store.GetAsset(ctx, ti.WorkspaceID, aid)
						if aerr != nil || a.CurrentVersionID == "" {
							blockedReason = fmt.Sprintf("上游「%s」无新版本且既有资产无可用版本", up.TaskName)
							blockingID = up.ID
							d.Satisfied = false
							d.Reason = blockedReason
							depsChanged = true
							break
						}
						boundInputs[a.ID] = a.CurrentVersionID
						d.Satisfied = true
						d.BoundVersionID = a.CurrentVersionID
						d.Reason = "允许消费既有版本"
						depsChanged = true
					case "allow_empty":
						d.Satisfied = true
						d.Reason = "允许上游空产出继续"
						depsChanged = true
					}
					break
				}
				// N1: Pin inputs strictly by REAL AssetID -> VersionID (never outputName!).
				aid := e.resolveUpstreamAssetID(ctx, up)
				if aid == "" {
					blockedReason = fmt.Sprintf("无法解析上游「%s」产出对应的资产 ID", up.TaskName)
					blockingID = up.ID
					d.Satisfied = false
					d.Reason = blockedReason
					depsChanged = true
					break
				}
				if !d.Satisfied || d.BoundVersionID != up.OutputVersionID || d.UpstreamAssetID != aid {
					d.Satisfied = true
					d.UpstreamAssetID = aid
					d.BoundVersionID = up.OutputVersionID
					d.Reason = "上游已完成"
					depsChanged = true
				}
				boundInputs[aid] = up.OutputVersionID

			case "read_existing":
				aid := d.UpstreamAssetID
				if aid == "" && d.UpstreamOutputName != "" {
					parts := strings.Split(d.UpstreamOutputName, ".")
					tbl := parts[len(parts)-1]
					if a, aerr := e.Store.FindAssetByName(ctx, ti.WorkspaceID, "main", tbl); aerr == nil {
						aid = a.ID
					}
				}
				a, aerr := e.Store.GetAsset(ctx, ti.WorkspaceID, aid)
				if aerr != nil || a.CurrentVersionID == "" {
					blockedReason = fmt.Sprintf("静态资产 %s 尚无可用版本", d.UpstreamOutputName)
					d.Satisfied = false
					d.Reason = blockedReason
					depsChanged = true
				} else {
					boundInputs[a.ID] = a.CurrentVersionID
					d.Satisfied = true
					d.UpstreamAssetID = a.ID
					d.BoundVersionID = a.CurrentVersionID
					d.Reason = "读取已有版本"
					depsChanged = true
				}
			case "ready_check":
				if reason := e.checkAssetCDCReady(ctx, ti.WorkspaceID, d.UpstreamAssetID, d.UpstreamOutputName); reason != "" {
					blockedReason = reason
					d.Satisfied = false
					d.Reason = reason
					depsChanged = true
				} else {
					d.Satisfied = true
					d.Reason = "就绪检查通过"
					depsChanged = true
				}
			}
		}
		if depsChanged {
			_ = e.Store.ReplaceTaskInstanceDeps(ctx, ti.ID, ti.Dependencies)
		}
		if blockedReason != "" {
			if ti.Status != "waiting_upstream" || ti.WaitReason != blockedReason || ti.BlockingInstanceID != blockingID {
				ti.Status = "waiting_upstream"
				ti.WaitReason = blockedReason
				ti.BlockingInstanceID = blockingID
				_ = e.Store.UpdateTaskInstance(ctx, ti)
			}
			continue
		}

		// Concurrency & target-table / workspace DuckLake publish mutex check (waiting does NOT occupy a slot!).
		tKey := strings.ToLower(ti.TargetTable)
		isWSWrite := e.DuckLake != nil && (task.Kind == "sync" || task.Kind == "model")
		if runningGlobal >= e.MaxConcurrent || runningByTask[ti.TaskID] >= task.MaxConcurrent || (tKey != "" && runningTargets[tKey]) || (isWSWrite && runningWSWrites[ti.WorkspaceID]) {
			reason := fmt.Sprintf("等待执行槽位（全局 %d/%d，本任务 %d/%d）", runningGlobal, e.MaxConcurrent, runningByTask[ti.TaskID], task.MaxConcurrent)
			if tKey != "" && runningTargets[tKey] {
				reason = fmt.Sprintf("目标表 %s 正在写入，等待写锁释放", ti.TargetTable)
			} else if isWSWrite && runningWSWrites[ti.WorkspaceID] {
				reason = "同工作空间正在执行 DuckLake 发布，等待写入锁释放"
			}
			if ti.Status != "waiting_resource" || ti.WaitReason != reason {
				ti.Status = "waiting_resource"
				ti.WaitReason = reason
				ti.BlockingInstanceID = ""
				_ = e.Store.UpdateTaskInstance(ctx, ti)
			}
			continue
		}

		// Bind live start watermark/assetId right before first attempt and persist atomically!
		if task.Kind == "sync" && !ti.HasStartState && ti.TriggerKind != "backfill" {
			live, lerr := e.Store.GetSyncJob(ctx, ti.WorkspaceID, task.RefID)
			if lerr != nil {
				ti.Status = "failed"
				ti.Error = "读取同步任务实时状态失败: " + lerr.Error()
				_ = e.Store.UpdateTaskInstance(ctx, ti)
				continue
			}
			ti.StartWatermark = live.ConfirmedWatermark
			ti.StartAssetID = live.CurrentAssetID
			ti.HasStartState = true
		}

		ti.Status = "running"
		ti.Attempt++
		ti.NextRetryAt = ""
		ti.WaitReason = ""
		ti.BlockingInstanceID = ""
		ti.Error = ""
		ti.StartedAt = model.NowISO()
		ti.FinishedAt = ""
		if uerr := e.Store.UpdateTaskInstance(ctx, ti); uerr != nil {
			continue
		}

		runningGlobal++
		runningByTask[ti.TaskID]++
		if tKey != "" {
			runningTargets[tKey] = true
		}
		if isWSWrite {
			runningWSWrites[ti.WorkspaceID] = true
		}
		started++

		runOne := func(inst model.TaskInstance, tk model.ScheduledTask, inputs map[string]string) {
			start := time.Now()
			timeout := time.Duration(tk.TimeoutSec) * time.Second
			if timeout <= 0 {
				timeout = 5 * time.Minute
			}
			rctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			res, rerr := e.Exec(rctx, inst, tk, inputs)
			inst.DurationMs = time.Since(start).Milliseconds()
			inst.FinishedAt = model.NowISO()
			inst.LogText = res.LogText
			inst.RunID = res.RunID
			inst.BatchID = res.BatchID
			if rerr != nil {
				inst.Error = rerr.Error()
				if inst.Attempt < inst.MaxAttempts {
					delay := time.Duration(inst.RetryIntervalSec) * time.Second
					if delay <= 0 {
						delay = 30 * time.Second
					}
					nextAt := now.UTC().Add(delay).Format(time.RFC3339)
					inst.Status = "waiting_time"
					inst.NextRetryAt = nextAt
					inst.WaitReason = fmt.Sprintf("执行失败，将于 %s 自动重试（第 %d/%d 次）：%s", nextAt, inst.Attempt+1, inst.MaxAttempts, rerr.Error())
				} else {
					inst.Status = "failed"
					inst.NextRetryAt = ""
				}
				_ = e.Store.UpdateTaskInstance(context.Background(), inst)
				if e.Notify != nil {
					e.Notify(inst.WorkspaceID, "task_instance", inst)
				}
				return
			}
			inst.Status = "success"
			inst.NextRetryAt = ""
			inst.OutputAssetID = res.OutputAssetID
			inst.OutputVersionID = res.OutputVersionID
			inst.NoNewVersion = res.NoNewVersion
			inst.Error = ""
			_ = e.Store.UpdateTaskInstance(context.Background(), inst)
			if e.Notify != nil {
				e.Notify(inst.WorkspaceID, "task_instance", inst)
			}
			e.Wake()
		}

		if asyncExec {
			e.mu.Lock()
			e.running[ti.ID] = true
			e.mu.Unlock()
			e.wg.Add(1)
			go func(inst model.TaskInstance, tk model.ScheduledTask, inputs map[string]string) {
				defer e.wg.Done()
				defer func() {
					e.mu.Lock()
					delete(e.running, inst.ID)
					e.mu.Unlock()
				}()
				runOne(inst, tk, inputs)
			}(ti, pinnedTask, boundInputs)
		} else {
			runOne(ti, pinnedTask, boundInputs)
			runningGlobal--
			runningByTask[ti.TaskID]--
			if tKey != "" {
				delete(runningTargets, tKey)
			}
		}
	}
	return started, nil
}

// CheckCDCReady verifies whether an asset backed by a CDC job is healthy & caught up (T13 / D13).
func (e *Engine) CheckCDCReady(ctx context.Context, wsID, assetID, outputName string) string {
	return e.checkAssetCDCReady(ctx, wsID, assetID, outputName)
}

func (e *Engine) checkAssetCDCReady(ctx context.Context, wsID, assetID, outputName string) string {
	cdcJobs, err := e.Store.ListCDCJobs(ctx, wsID)
	if err != nil {
		return "读取 CDC 状态失败: " + err.Error()
	}
	for _, cj := range cdcJobs {
		if cj.CurrentAssetID != assetID && !strings.EqualFold(cj.TargetTable, outputName) {
			continue
		}
		if cj.Status != "running" {
			return fmt.Sprintf("CDC 任务 %s 当前状态 %s（未运行）", cj.Name, cj.Status)
		}
		if strings.TrimSpace(cj.LastError) != "" {
			return fmt.Sprintf("CDC 任务 %s 异常: %s", cj.Name, cj.LastError)
		}
		if strings.TrimSpace(cj.LastRunAt) == "" && strings.TrimSpace(cj.PublishedPosition) == "" {
			return fmt.Sprintf("CDC 任务 %s 缺少心跳与检查点指标", cj.Name)
		}
		if cj.PersistedPosition != "" && cj.PersistedPosition != cj.PublishedPosition {
			if strings.TrimSpace(cj.LastRunAt) == "" {
				return fmt.Sprintf("CDC 任务 %s 有积压且缺少时间戳", cj.Name)
			}
			t, perr := time.Parse(time.RFC3339, strings.TrimSpace(cj.LastRunAt))
			if perr != nil {
				return fmt.Sprintf("CDC 任务 %s 时间戳非法: %q", cj.Name, cj.LastRunAt)
			}
			if time.Since(t) > 60*time.Second {
				return fmt.Sprintf("CDC 任务 %s 积压延迟超过 60 秒", cj.Name)
			}
		}
	}
	return ""
}

func (e *Engine) secretDir() string {
	if e != nil && e.SecretDir != "" {
		return e.SecretDir
	}
	if e != nil {
		return e.DataDir
	}
	return ""
}

func (e *Engine) defaultExecute(ctx context.Context, inst model.TaskInstance, task model.ScheduledTask, boundInputs map[string]string) (ExecResult, error) {
	var rc model.RunContext
	if len(inst.RunContext) > 0 {
		_ = json.Unmarshal(inst.RunContext, &rc)
	}
	runKey := fmt.Sprintf("task-%s-a%d", inst.ID, inst.Attempt)
	switch task.Kind {
	case "sync":
		var frozen model.SyncJob
		if err := json.Unmarshal(task.PublishedDef, &frozen); err != nil {
			return ExecResult{}, fmt.Errorf("已发布同步定义损坏: %w", err)
		}
		if inst.HasStartState {
			frozen.ConfirmedWatermark = inst.StartWatermark
			frozen.CurrentAssetID = inst.StartAssetID
		}
		r := &syncpkg.Runner{
			Store: e.Store, Engine: e.SQLEngine, DataDir: e.DataDir, SecretDir: e.secretDir(), DuckLake: e.DuckLake,
			Snapshot: &frozen, PinRuntimeState: inst.HasStartState, RunContext: &rc, LogicalPeriod: inst.LogicalPeriod,
		}
		outcome, err := r.Run(ctx, inst.WorkspaceID, task.RefID, runKey)
		if err != nil {
			return ExecResult{BatchID: outcome.Batch.ID, LogText: outcome.Batch.LogText}, err
		}
		assetID, verID := "", ""
		if outcome.Asset != nil {
			assetID = outcome.Asset.ID
		}
		if outcome.Version != nil {
			verID = outcome.Version.ID
		}
		rowCount := int64(0)
		if outcome.Version != nil {
			rowCount = outcome.Version.RowCount
		} else if outcome.Batch.RowCount > 0 {
			rowCount = outcome.Batch.RowCount
		}
		return ExecResult{OutputAssetID: assetID, OutputVersionID: verID, RowCount: rowCount, NoNewVersion: outcome.NoNewVersion, BatchID: outcome.Batch.ID, LogText: outcome.Batch.LogText}, nil
	case "model":
		var frozen model.SqlModel
		if err := json.Unmarshal(task.PublishedDef, &frozen); err != nil {
			return ExecResult{}, fmt.Errorf("已发布模型定义损坏: %w", err)
		}
		allModels, _ := e.Store.ListModels(ctx, inst.WorkspaceID)
		r := &models.Runner{Store: e.Store, Engine: e.SQLEngine, DataDir: e.DataDir, DuckLake: e.DuckLake, InputVersions: boundInputs, BizDate: inst.BizDate, LogicalPeriod: inst.LogicalPeriod, Timezone: inst.Timezone, PeriodStart: rc.PeriodStart, PeriodEnd: rc.PeriodEnd}
		build, err := r.BuildWithModels(ctx, inst.WorkspaceID, frozen, allModels, runKey)
		if err != nil {
			return ExecResult{LogText: build.LogText}, err
		}
		// N1: Look up the EXACT target model's asset & version ID (never iterate map randomly!).
		assetID, verID := "", ""
		rowCount := int64(0)
		if a, aerr := e.Store.FindAssetByModelID(ctx, inst.WorkspaceID, frozen.ID); aerr == nil {
			assetID = a.ID
			if v, ok := build.PublishedVersionIDs["asset:"+a.ID]; ok {
				verID = v
			} else if v, ok := build.PublishedVersionIDs[a.ID]; ok {
				verID = v
			} else {
				verID = a.CurrentVersionID
			}
			if verID != "" {
				if ver, verr := e.Store.GetAssetVersion(ctx, verID); verr == nil {
					rowCount = ver.RowCount
				}
			}
		}
		return ExecResult{OutputAssetID: assetID, OutputVersionID: verID, RowCount: rowCount, LogText: build.LogText}, nil
	default:
		return ExecResult{}, errors.New("不支持的任务类型: " + task.Kind)
	}
}

// RetryInstance resets a failed/canceled instance while preserving its pinned
// start watermark/assetId, instance definition, and run context. Downstreams auto-wake!
func (e *Engine) RetryInstance(ctx context.Context, wsID, instID string) (model.TaskInstance, error) {
	ti, err := e.Store.GetTaskInstance(ctx, wsID, instID)
	if err != nil {
		return ti, err
	}
	if ti.IsShadow {
		return ti, fmt.Errorf("影子对比记录已隔离，不允许重试执行（U4）")
	}
	if ti.Status != "failed" && ti.Status != "canceled" {
		return ti, fmt.Errorf("仅失败或已取消的实例可重试（当前：%s）", ti.Status)
	}
	if ti.Attempt >= ti.MaxAttempts {
		ti.MaxAttempts = ti.Attempt + 1
	}
	ti.Status = "waiting_upstream"
	ti.NextRetryAt = ""
	ti.WaitReason = "已提交重试，等待调度执行（保留原起始水位与发布版本）"
	ti.Error = ""
	if err := e.Store.UpdateTaskInstance(ctx, ti); err != nil {
		return ti, err
	}
	e.Wake()
	return ti, nil
}

// TriggerManual creates a manual TaskInstance from the published task definition.
// N4: By default ("default") resolves required upstream dependencies and waits!
// Explicit bypass modes ("use_existing" / "with_upstream") are audited.
func (e *Engine) TriggerManual(ctx context.Context, wsID, taskID, bizDate, idempotencyKey string, modes ...string) (model.TaskInstance, bool, error) {
	mode := "default"
	if len(modes) > 0 && strings.TrimSpace(modes[0]) != "" {
		mode = strings.ToLower(strings.TrimSpace(modes[0]))
	}
	if mode != "default" && mode != "use_existing" && mode != "with_upstream" {
		return model.TaskInstance{}, false, fmt.Errorf("不支持的手动运行方式 %q（可选 default / use_existing / with_upstream）", mode)
	}
	t, err := e.Store.GetScheduledTask(ctx, wsID, taskID)
	if err != nil {
		return model.TaskInstance{}, false, err
	}
	if t.PublishedRevision <= 0 || len(t.PublishedDef) == 0 {
		return model.TaskInstance{}, false, fmt.Errorf("任务 %s 尚未发布", t.Name)
	}
	expectedPlanned := time.Now().UTC().Truncate(time.Minute)
	trimBiz := strings.TrimSpace(bizDate)
	if trimBiz != "" && t.ScheduleMode == "cron" && strings.TrimSpace(t.Cron) != "" {
		if bd, berr := time.Parse("2006-01-02", trimBiz); berr == nil {
			loc, lerr := time.LoadLocation(t.Timezone)
			if lerr != nil {
				loc = time.UTC
			}
			schedDay := bd.AddDate(0, 0, -t.BizDateOffsetDays)
			dayStart := time.Date(schedDay.Year(), schedDay.Month(), schedDay.Day(), 0, 0, 0, 0, loc)
			if sc, scerr := wfspec.ParseCron(t.Cron); scerr == nil {
				if fire := sc.Next(dayStart.Add(-time.Second)); !fire.IsZero() && fire.Before(dayStart.Add(24*time.Hour)) {
					expectedPlanned = fire.UTC().Truncate(time.Minute)
				}
			}
		}
	}
	planned := expectedPlanned
	rc, err := syncfilter.BuildRunContext(planned, t.Timezone, bizDate, t.BizDateOffsetDays)
	if err != nil {
		return model.TaskInstance{}, false, err
	}
	rcBytes, _ := json.Marshal(rc)
	idem := strings.TrimSpace(idempotencyKey)
	if idem == "" {
		idem = "taskmanual:" + store.NewID("tm")
	}

	// Build dependencies according to explicit manual mode (N4).
	deps := []model.TaskInstanceDep{}
	for _, d := range t.Dependencies {
		if d.Ignored {
			continue
		}
		if d.DepType == "same_cycle" {
			switch mode {
			case "use_existing":
				aid := d.UpstreamAssetID
				if aid == "" && d.UpstreamTaskID != "" {
					if upTask, uerr := e.Store.GetScheduledTask(ctx, wsID, d.UpstreamTaskID); uerr == nil {
						tbl := extractTargetTable(upTask)
						if a, aerr := e.Store.FindAssetByName(ctx, wsID, "main", tbl); aerr == nil {
							aid = a.ID
						}
					}
				}
				deps = append(deps, model.TaskInstanceDep{
					UpstreamTaskID:     d.UpstreamTaskID,
					UpstreamAssetID:    aid,
					UpstreamOutputName: d.UpstreamOutputName,
					DepType:            "read_existing",
					Reason:             "手动模式显式选择使用已有数据",
				})
			case "with_upstream":
				baseKey := idem
				if idx := strings.Index(baseKey, ":target:"); idx >= 0 {
					baseKey = baseKey[:idx]
				}
				upKey := baseKey + ":up:" + d.UpstreamTaskID
				upInst, _, uerr := e.TriggerManual(ctx, wsID, d.UpstreamTaskID, rc.BizDate, upKey, "with_upstream")
				if uerr != nil {
					return model.TaskInstance{}, false, fmt.Errorf("触发上游 %s 失败: %w", d.UpstreamOutputName, uerr)
				}
				deps = append(deps, model.TaskInstanceDep{
					UpstreamInstanceID: upInst.ID,
					UpstreamTaskID:     d.UpstreamTaskID,
					UpstreamOutputName: d.UpstreamOutputName,
					DepType:            "same_cycle",
					Reason:             "连同上游手动运行",
				})
			default:
				// U3 + F7: Default mode strictly resolves the selected business day / timezone / offset / planned instant.
				// Binds ONLY scheduled upstream instances (trigger_kind == 'schedule') for that exact instant;
				// NEVER binds an unrelated manual instance or today's instance for a historical day!
				matchedID := ""
				expectedPlannedStr := ""
				upTask, uerr := e.Store.GetScheduledTask(ctx, wsID, d.UpstreamTaskID)
				if uerr == nil {
					if upPlanned, ok := resolveUpstreamPlannedUTC(upTask, planned); ok {
						expectedPlannedStr = upPlanned.Format(time.RFC3339)
						if upTask.Enabled && upTask.PublishedRevision > 0 {
							if exact, eerr := e.Store.GetScheduledTaskInstance(ctx, wsID, d.UpstreamTaskID, expectedPlannedStr); eerr == nil && exact.TriggerKind == "schedule" && !exact.IsShadow {
								matchedID = exact.ID
							}
						}
					}
				}
				reason := "默认等待同周期调度上游产出"
				if matchedID != "" {
					reason = fmt.Sprintf("已匹配同周期调度上游实例 %s（%s）", matchedID, expectedPlannedStr)
				} else if expectedPlannedStr != "" {
					reason = fmt.Sprintf("未找到上游「%s」在 %s 的周期实例，请先补跑上游或改用联动上游模式", d.UpstreamOutputName, expectedPlannedStr)
				}
				deps = append(deps, model.TaskInstanceDep{
					UpstreamInstanceID:   matchedID,
					UpstreamTaskID:       d.UpstreamTaskID,
					UpstreamOutputName:   d.UpstreamOutputName,
					DepType:              "same_cycle",
					ExpectedPlannedAtUTC: expectedPlannedStr,
					Reason:               reason,
				})
			}
		} else {
			deps = append(deps, model.TaskInstanceDep{
				UpstreamAssetID:    d.UpstreamAssetID,
				UpstreamOutputName: d.UpstreamOutputName,
				DepType:            d.DepType,
			})
		}
	}

	instDef := make(json.RawMessage, len(t.PublishedDef))
	copy(instDef, t.PublishedDef)
	inst := model.TaskInstance{
		WorkspaceID: wsID, TaskID: t.ID, TaskName: t.Name, TaskKind: t.Kind,
		OutputID: t.OutputID, OutputName: t.OutputName, TargetTable: extractTargetTable(t),
		TaskRevision: t.PublishedRevision, InstanceDef: instDef,
		TriggerKind: "manual", ManualMode: mode, EmptyPolicy: t.EmptyPolicy,
		PlannedAtUTC: planned.Format(time.RFC3339), BizDate: rc.BizDate, Timezone: t.Timezone,
		RunContext: rcBytes, Status: "waiting_upstream",
		MaxAttempts: 1 + t.MaxRetries, RetryIntervalSec: t.RetryIntervalSec,
		IdempotencyKey: idem,
	}
	saved, created, err := e.Store.CreateTaskInstanceWithDeps(ctx, inst, deps)
	if err != nil {
		return saved, false, err
	}
	if created && e.Audit != nil && mode != "default" {
		e.Audit(wsID, "run", "info", "local-user", "manual_task_"+mode, t.Name, 0, fmt.Sprintf("instance=%s bizDate=%s mode=%s", saved.ID, rc.BizDate, mode))
	}
	if created {
		e.Wake()
	}
	return saved, created, nil
}

// ShadowDiff compares legacy workflow cron firings vs node-level scheduled tasks
// without writing or executing any runs (T20/N5).
func cronFiringsUTC(cronExpr, tz string, from, to time.Time) []string {
	out := []string{}
	loc, lerr := time.LoadLocation(tz)
	if lerr != nil || loc == nil {
		loc = time.UTC
	}
	sched, serr := wfspec.ParseCron(cronExpr)
	if serr != nil {
		return out
	}
	for next := sched.Next(from.In(loc).Add(-time.Second)); !next.IsZero() && !next.After(to); next = sched.Next(next) {
		out = append(out, next.UTC().Truncate(time.Minute).Format(time.RFC3339))
	}
	return out
}

func equalStringSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (e *Engine) ShadowDiff(ctx context.Context, wsID, workflowID string, from, to time.Time) (map[string]any, error) {
	wf, err := e.Store.GetPublishedWorkflow(ctx, wsID, workflowID)
	if err != nil {
		return nil, err
	}
	legacyFirings := cronFiringsUTC(wf.Cron, wf.Timezone, from, to)
	tasks, _ := e.Store.ListScheduledTasks(ctx, wsID)
	matchedTasks := []map[string]any{}
	unmigratedSteps := []string{}
	blockedReasons := []string{}
	stepTaskID := map[string]string{}
	stepByID := map[string]model.WorkflowStep{}
	for _, st := range wf.Steps {
		stepByID[st.ID] = st
	}
	for _, st := range wf.Steps {
		if st.Kind != "sync" && st.Kind != "model" {
			continue
		}
		found := false
		var matched model.ScheduledTask
		if st.TaskID != "" {
			for _, tk := range tasks {
				if tk.ID == st.TaskID {
					found = true
					matched = tk
					break
				}
			}
		}
		if !found {
			for _, tk := range tasks {
				if tk.Kind == st.Kind && tk.RefID == st.Ref {
					found = true
					matched = tk
					break
				}
			}
		}
		if found {
			tk := matched
			stepTaskID[st.ID] = tk.ID
			nodeFirings := []string{}
			if tk.ScheduleMode == "cron" {
				nodeFirings = cronFiringsUTC(tk.Cron, tk.Timezone, from, to)
			}
			// U6 / 月任务: If both legacy and node have zero firings in the 24h window, expand to cover a full month cycle!
			if len(legacyFirings) == 0 && len(nodeFirings) == 0 && to.Sub(from) < 45*24*time.Hour {
				nodeFirings = cronFiringsUTC(tk.Cron, tk.Timezone, from, from.Add(45*24*time.Hour))
			}
			if tk.PublishedRevision <= 0 {
				blockedReasons = append(blockedReasons, fmt.Sprintf("任务「%s」尚未发布", tk.Name))
			}
			if !tk.Enabled {
				blockedReasons = append(blockedReasons, fmt.Sprintf("任务「%s」处于暂停状态", tk.Name))
			}
			// F4 + U6: Compare timezone, cadence, exact plan timestamps, and bizDate offset!
			if tk.ScheduleMode == "cron" && strings.TrimSpace(wf.Cron) != "" {
				if wf.Timezone != "" && tk.Timezone != "" && wf.Timezone != tk.Timezone {
					blockedReasons = append(blockedReasons, fmt.Sprintf("时区不一致：旧工作流 %s 与节点任务「%s」%s", wf.Timezone, tk.Name, tk.Timezone))
				}
				if !sameCronFrequency(wf.Cron, wf.Timezone, tk.Cron, tk.Timezone) {
					blockedReasons = append(blockedReasons, fmt.Sprintf("计划频次不一致：旧工作流 %s（%s）与节点任务「%s」%s（%s）", wf.Cron, wf.Timezone, tk.Name, tk.Cron, tk.Timezone))
				} else if !equalStringSlices(legacyFirings, nodeFirings) {
					blockedReasons = append(blockedReasons, fmt.Sprintf("计划触发时刻不一致：旧工作流 %s 与节点任务「%s」%s 的实际触发时刻不同，需显式确认调整", wf.Cron, tk.Name, tk.Cron))
				}
				if wf.BizDateOffsetDays != tk.BizDateOffsetDays {
					blockedReasons = append(blockedReasons, fmt.Sprintf("业务日偏移不一致：旧工作流 T%+d 与节点任务「%s」T%+d", wf.BizDateOffsetDays, tk.Name, tk.BizDateOffsetDays))
				}
			}
			matchedTasks = append(matchedTasks, map[string]any{
				"taskId": tk.ID, "name": tk.Name, "taskName": tk.Name, "stepLabel": st.Label,
				"outputName": tk.OutputName, "kind": tk.Kind, "cron": tk.Cron, "timezone": tk.Timezone,
				"bizDateOffsetDays": tk.BizDateOffsetDays,
				"enabled":           tk.Enabled, "publishedRevision": tk.PublishedRevision, "nodeFirings": nodeFirings,
			})
		}
		if !found {
			unmigratedSteps = append(unmigratedSteps, st.Label)
		}
	}
	// U6: Compare dependency topology between workflow parents and task dependencies, plus self-dep flag.
	depsByTask := map[string]model.ScheduledTask{}
	for _, tk := range tasks {
		depsByTask[tk.ID] = tk
	}
	for _, st := range wf.Steps {
		tid, ok := stepTaskID[st.ID]
		if !ok {
			continue
		}
		tk := depsByTask[tid]
		if tk.ID == "" {
			continue
		}
		if tk.DependsOnPrev != st.DependsOnPrev {
			blockedReasons = append(blockedReasons, fmt.Sprintf("任务「%s」的上一周期自依赖配置与节点画布不一致", tk.Name))
		}
		for _, parentStepID := range st.Parents {
			parentTID, pok := stepTaskID[parentStepID]
			if !pok {
				if _, exists := stepByID[parentStepID]; exists {
					blockedReasons = append(blockedReasons, fmt.Sprintf("节点「%s」依赖未迁移父节点 %s", st.Label, parentStepID))
				}
				continue
			}
			hasDep := false
			for _, d := range tk.Dependencies {
				if d.Ignored {
					continue
				}
				if d.UpstreamTaskID == parentTID && d.DepType == "same_cycle" {
					hasDep = true
					break
				}
			}
			if !hasDep {
				blockedReasons = append(blockedReasons, fmt.Sprintf("依赖不一致：节点任务「%s」缺少对上游 %s 的同周期依赖", tk.Name, parentTID))
			}
		}
	}
	if len(matchedTasks) == 0 {
		blockedReasons = append(blockedReasons, "没有匹配的已登记节点任务，禁止切换")
	}
	if len(unmigratedSteps) > 0 {
		blockedReasons = append(blockedReasons, "存在未迁移节点："+strings.Join(unmigratedSteps, ", "))
	}
	cutover, _ := e.Store.GetWorkflowCutover(ctx, workflowID)
	return map[string]any{
		"workflowId":      workflowID,
		"workflowName":    wf.Name,
		"currentMode":     cutover.Mode,
		"legacyCron":      wf.Cron,
		"legacyFirings":   legacyFirings,
		"matchedTasks":    matchedTasks,
		"unmigratedSteps": unmigratedSteps,
		"blockedReasons":  blockedReasons,
		"canCutover":      len(blockedReasons) == 0,
		"window":          map[string]string{"from": from.UTC().Format(time.RFC3339), "to": to.UTC().Format(time.RFC3339)},
	}, nil
}

// CutoverWorkflow switches a workflow between legacy / shadow / node triggering.
// N5: Strictly rejects switching to node when tasks are missing, unmapped, unpublished, or paused.
// On rollback to legacy, NEVER pauses shared upstream tasks consumed by other enabled tasks!
func (e *Engine) CutoverWorkflow(ctx context.Context, wsID, workflowID, mode string) (map[string]any, error) {
	mode = strings.ToLower(strings.TrimSpace(mode))
	if mode != "legacy" && mode != "shadow" && mode != "node" {
		return nil, fmt.Errorf("cutover mode 仅支持 legacy / shadow / node")
	}
	wf, err := e.Store.GetPublishedWorkflow(ctx, wsID, workflowID)
	if err != nil {
		return nil, err
	}
	diff, err := e.ShadowDiff(ctx, wsID, workflowID, time.Now().UTC(), time.Now().UTC().Add(24*time.Hour))
	if err != nil {
		return nil, err
	}
	matchedTaskIDs := []string{}
	if arr, ok := diff["matchedTasks"].([]map[string]any); ok {
		for _, m := range arr {
			if tid, ok := m["taskId"].(string); ok && tid != "" {
				matchedTaskIDs = append(matchedTaskIDs, tid)
			}
		}
	}
	if mode == "node" {
		if can, _ := diff["canCutover"].(bool); !can {
			reasons, _ := diff["blockedReasons"].([]string)
			return diff, fmt.Errorf("无法切换到节点调度：%s", strings.Join(reasons, "；"))
		}
		if _, err := e.Store.SetWorkflowEnabled(ctx, wsID, workflowID, false); err != nil {
			return nil, err
		}
		// U4: Remove unstarted future shadow records at/after cutover instant so the first
		// formal planned point after cutover can materialize cleanly, while historical shadow
		// records stay permanently isolated (IsShadow=true) and never execute!
		cutNow := time.Now().UTC().Truncate(time.Minute).Format(time.RFC3339)
		_ = e.Store.DeleteFutureShadowInstances(ctx, wsID, matchedTaskIDs, cutNow)
	}
	if mode == "shadow" {
		// U4: Isolate any already-queued unstarted schedule instances for matched tasks as shadow records.
		for _, tid := range matchedTaskIDs {
			_ = e.Store.MarkTaskInstancesShadow(ctx, wsID, tid)
		}
	}
	inFlight := []string{}
	keptShared := []string{}
	if mode == "legacy" {
		tasks, _ := e.Store.ListScheduledTasks(ctx, wsID)
		active, _ := e.Store.ListActiveTaskInstances(ctx)
		wfTaskIDs := map[string]bool{}
		for _, st := range wf.Steps {
			for _, tk := range tasks {
				if tk.Kind == st.Kind && tk.RefID == st.Ref {
					wfTaskIDs[tk.ID] = true
				}
			}
		}
		for _, st := range wf.Steps {
			for _, tk := range tasks {
				if tk.Kind == st.Kind && tk.RefID == st.Ref && tk.Enabled {
					// Check if any OTHER enabled task outside this workflow consumes this task!
					consumers, _ := e.Store.ListTaskConsumers(ctx, wsID, tk.ID)
					shared := false
					for _, c := range consumers {
						if c.Enabled && !wfTaskIDs[c.ID] {
							shared = true
							break
						}
					}
					if shared {
						keptShared = append(keptShared, tk.Name)
						continue
					}
					tk.Enabled = false
					_, _ = e.Store.UpdateScheduledTask(ctx, tk)
					for _, inst := range active {
						if inst.TaskID == tk.ID && inst.Status == "running" {
							inFlight = append(inFlight, inst.ID)
						}
					}
				}
			}
		}
		if _, err := e.Store.SetWorkflowEnabled(ctx, wsID, workflowID, true); err != nil {
			return nil, err
		}
	}
	diff["currentMode"] = mode
	diffJSON, _ := json.Marshal(diff)
	inFlightJSON, _ := json.Marshal(inFlight)
	keptSharedJSON, _ := json.Marshal(keptShared)
	err = e.Store.UpsertWorkflowCutover(ctx, model.WorkflowCutover{
		WorkflowID: workflowID, WorkspaceID: wsID, Mode: mode,
		Actor:        "scheduler",
		InFlightJSON: inFlightJSON, KeptSharedJSON: keptSharedJSON,
		CutoverAt: model.NowISO(), ShadowDiff: diffJSON,
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"workflowId":        workflowID,
		"mode":              mode,
		"inFlightInstances": inFlight,
		"keptSharedTasks":   keptShared,
		"shadowDiff":        diff,
	}, nil
}
