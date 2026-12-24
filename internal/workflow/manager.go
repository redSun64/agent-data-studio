package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/redSun64/agent-data-studio/internal/ducklake"
	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/store"
	"github.com/redSun64/agent-data-studio/internal/wfspec"
)

// Manager owns the durable workflow state machine, retryable scheduler loop
// and crash recovery. All authoritative state is persisted in SQLite; process
// restarts re-queue unfinished runs and re-execute steps idempotently.
type Manager struct {
	Store         *store.Store
	Engine        *engine.Engine
	DataDir       string
	DuckLake      *ducklake.Manager
	MaxConcurrent int
	Notify        func(wsID, typ string, data any)
	Audit         func(wsID, category, level, actor, action, target string, durationMs int64, detail string)

	mu     sync.Mutex
	ctx    context.Context
	cancel context.CancelFunc
	active map[string]context.CancelFunc

	wakeCh  chan struct{}
	wg      sync.WaitGroup
	started bool
}

func NewManager(st *store.Store, eng *engine.Engine, dataDir string, maxConcurrent int) *Manager {
	if maxConcurrent <= 0 {
		maxConcurrent = 2
	}
	return &Manager{
		Store: st, Engine: eng, DataDir: dataDir, DuckLake: ducklake.NewManager(st, dataDir), MaxConcurrent: maxConcurrent,
		active: map[string]context.CancelFunc{}, wakeCh: make(chan struct{}, 1),
	}
}

func (m *Manager) Wake() {
	if m == nil {
		return
	}
	select {
	case m.wakeCh <- struct{}{}:
	default:
	}
}

func (m *Manager) Start(parent context.Context) {
	if m == nil || m.Store == nil {
		return
	}
	m.mu.Lock()
	if m.started {
		m.mu.Unlock()
		return
	}
	m.started = true
	m.ctx, m.cancel = context.WithCancel(parent)
	ctx := m.ctx
	m.mu.Unlock()
	m.recoverRuns(ctx)
	m.wg.Add(2)
	go func() { defer m.wg.Done(); m.dispatchLoop(ctx) }()
	go func() { defer m.wg.Done(); m.schedulerLoop(ctx) }()
	m.Wake()
}

func (m *Manager) Close() {
	if m == nil {
		return
	}
	m.mu.Lock()
	if !m.started {
		m.mu.Unlock()
		return
	}
	cancel := m.cancel
	m.started = false
	for _, c := range m.active {
		if c != nil {
			c()
		}
	}
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	m.wg.Wait()
}

func (m *Manager) recoverRuns(ctx context.Context) {
	runs, err := m.Store.ListUnfinishedWorkflowRuns(ctx)
	if err != nil {
		return
	}
	for _, r := range runs {
		if m.Store.IsRunCancelRequested(ctx, r.ID) {
			_ = m.finalizeCanceled(ctx, r, "进程重启后确认取消")
			continue
		}
		_ = m.Store.ResetRunForRecovery(ctx, r.ID)
		_ = m.appendLog(ctx, r.WorkspaceID, r.ID, "warn", "", "检测到未完成运行，已恢复排队并从断点步骤幂等续跑")
	}
}

func (m *Manager) schedulerLoop(ctx context.Context) {
	// Evaluate immediately so a restart in the scheduled minute is not missed.
	m.schedulerTick(ctx)
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.schedulerTick(ctx)
		}
	}
}

func dueInMinute(schedule cron.Schedule, now time.Time, loc *time.Location) bool {
	local := now.In(loc)
	minuteStart := time.Date(local.Year(), local.Month(), local.Day(), local.Hour(), local.Minute(), 0, 0, loc)
	next := schedule.Next(minuteStart.Add(-time.Second))
	return next.Equal(minuteStart)
}

func (m *Manager) schedulerTick(ctx context.Context) {
	now := time.Now()
	workflows, err := m.Store.ListAllEnabledWorkflows(ctx)
	managedModels := map[string]bool{}
	if err == nil {
		for _, w := range workflows {
			for _, s := range w.Steps {
				if s.Kind == "model" {
					managedModels[w.WorkspaceID+":"+s.Ref] = true
				}
			}
		}
		for _, w := range workflows {
			if !w.Enabled || strings.TrimSpace(w.Cron) == "" {
				continue
			}
			loc, lerr := time.LoadLocation(w.Timezone)
			if lerr != nil {
				continue
			}
			sched, serr := wfspec.ParseCron(w.Cron)
			if serr != nil || !dueInMinute(sched, now, loc) {
				continue
			}
			bizDate := now.In(loc).Format("2006-01-02")
			_, _, cerr := m.CreateRun(ctx, CreateRunInput{
				WorkspaceID: w.WorkspaceID, WorkflowID: w.ID, BizDate: bizDate, Trigger: "schedule", Actor: "scheduler",
			})
			if cerr == nil {
				// CreateRun already audits and logs.
				continue
			}
		}
	}
	// Standalone model cron triggers are disabled while a model is managed by
	// any enabled workflow.
	workspaces, werr := m.Store.ListWorkspaces(ctx)
	if werr != nil {
		return
	}
	for _, ws := range workspaces {
		modelsList, merr := m.Store.ListModels(ctx, ws.ID)
		if merr != nil {
			continue
		}
		for _, mdl := range modelsList {
			if mdl.TriggerMode != "cron" || strings.TrimSpace(mdl.Cron) == "" {
				continue
			}
			if managedModels[ws.ID+":"+mdl.ID] {
				continue
			}
			loc, lerr := time.LoadLocation(mdl.Timezone)
			if lerr != nil {
				continue
			}
			sched, serr := wfspec.ParseCron(mdl.Cron)
			if serr != nil || !dueInMinute(sched, now, loc) {
				continue
			}
			bizDate := now.In(loc).Format("2006-01-02")
			m.scheduleStandaloneModel(ctx, ws.ID, mdl, bizDate)
		}
	}
}

type CreateRunInput struct {
	WorkspaceID    string
	WorkflowID     string
	BizDate        string
	Trigger        string
	IdempotencyKey string
	Actor          string
}

func snapshotNow(ctx context.Context, st *store.Store, wsID string, w model.Workflow, trigger, bizDate, timezone string) (model.InputSnapshot, error) {
	snap := model.InputSnapshot{
		CapturedAt: model.NowISO(), Timezone: timezone, BizDate: bizDate, WorkflowID: w.ID, WorkflowRev: w.Revision,
		AssetVersions: map[string]string{}, Trigger: trigger,
	}
	assets, err := st.ListAssets(ctx, wsID)
	if err != nil {
		return snap, err
	}
	for _, a := range assets {
		if a.CurrentVersionID != "" {
			snap.AssetVersions[a.ID] = a.CurrentVersionID
		}
	}
	modelsList, err := st.ListModels(ctx, wsID)
	if err != nil {
		return snap, err
	}
	snap.Models = modelsList
	jobs, err := st.ListSyncJobs(ctx, wsID)
	if err == nil {
		snap.SyncJobs = jobs
	}
	return snap, nil
}

func (m *Manager) CreateRun(ctx context.Context, in CreateRunInput) (model.Run, bool, error) {
	if strings.TrimSpace(in.WorkflowID) == "" {
		return model.Run{}, false, fmt.Errorf("缺少工作流 ID")
	}
	w, err := m.Store.GetWorkflow(ctx, in.WorkspaceID, in.WorkflowID)
	if err != nil {
		return model.Run{}, false, err
	}
	if err := wfspec.NormalizeWorkflow(&w); err != nil {
		return model.Run{}, false, fmt.Errorf("工作流定义非法: %w", err)
	}
	trigger := strings.ToLower(strings.TrimSpace(in.Trigger))
	if trigger == "" {
		trigger = "manual"
	}
	switch trigger {
	case "manual", "schedule", "backfill":
	default:
		return model.Run{}, false, fmt.Errorf("不支持的触发方式 %s", trigger)
	}
	loc, err := time.LoadLocation(w.Timezone)
	if err != nil {
		return model.Run{}, false, err
	}
	bizDate := strings.TrimSpace(in.BizDate)
	if bizDate == "" {
		bizDate = time.Now().In(loc).Format("2006-01-02")
	}
	if _, err := time.Parse("2006-01-02", bizDate); err != nil {
		return model.Run{}, false, fmt.Errorf("业务日格式必须为 YYYY-MM-DD")
	}
	idem := strings.TrimSpace(in.IdempotencyKey)
	if idem == "" {
		idem = "wf:" + bizDate
	}
	if len(idem) > 128 {
		return model.Run{}, false, fmt.Errorf("幂等键过长（最多 128 字符）")
	}
	if existing, err := m.Store.GetRunByIdempotency(ctx, in.WorkspaceID, w.ID, idem); err == nil {
		return existing, false, nil
	} else if err != nil && !errors.Is(err, store.ErrNotFound) {
		return model.Run{}, false, err
	}
	snap, err := snapshotNow(ctx, m.Store, in.WorkspaceID, w, trigger, bizDate, w.Timezone)
	if err != nil {
		return model.Run{}, false, err
	}
	defBytes, _ := json.Marshal(w)
	snapBytes, _ := json.Marshal(snap)
	run := model.Run{
		ID: store.NewID("run"), WorkspaceID: in.WorkspaceID, TargetType: "workflow", TargetID: w.ID, TargetName: w.Name,
		Trigger: trigger, BizDate: bizDate, Status: "queued", StartedAt: model.NowISO(),
		WorkflowID: w.ID, WorkflowRevision: w.Revision, IdempotencyKey: idem, Timezone: w.Timezone,
		DefinitionVersion: w.Revision, Definition: defBytes, InputSnapshot: snapBytes,
	}
	var steps []model.RunStep
	ordered, err := wfspec.TopoSort(w)
	if err != nil {
		return model.Run{}, false, err
	}
	for i, s := range ordered {
		maxAttempts := 1 + s.Retries
		if maxAttempts < 1 {
			maxAttempts = 1
		}
		steps = append(steps, model.RunStep{
			ID: store.NewID("rst"), RunID: run.ID, WorkspaceID: in.WorkspaceID, StepID: s.ID, Kind: s.Kind, Ref: s.Ref,
			Label: s.Label, Seq: i, Status: "pending", MaxAttempts: maxAttempts,
		})
	}
	actor := in.Actor
	if actor == "" {
		actor = "local-user"
	}
	saved, err := m.Store.CreateRun(ctx, run, steps...)
	if err != nil {
		if existing, ierr := m.Store.GetRunByIdempotency(ctx, in.WorkspaceID, w.ID, idem); ierr == nil {
			return existing, false, nil
		}
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.Run{}, false, store.ErrConflict
		}
		return model.Run{}, false, err
	}
	_ = m.appendLog(ctx, in.WorkspaceID, saved.ID, "info", "", fmt.Sprintf("已创建运行：工作流 %s r%d，业务日 %s，触发 %s，幂等键 %s", w.Name, w.Revision, bizDate, trigger, idem))
	m.Store.SetWorkflowLastRun(context.Background(), in.WorkspaceID, w.ID, model.NowISO())
	if m.Audit != nil {
		m.Audit(in.WorkspaceID, "run", "info", actor, "create_workflow_run", w.Name, 0, fmt.Sprintf("run=%s rev=%d bizDate=%s trigger=%s", saved.ID, w.Revision, bizDate, trigger))
	}
	if m.Notify != nil {
		m.Notify(in.WorkspaceID, "run", saved)
	}
	m.Wake()
	return saved, true, nil
}

// RetryRun creates a new attempt from a failed run, reusing successful step
// results and retrying failed/waiting steps with the original definition and
// input snapshot.
func (m *Manager) RetryRun(ctx context.Context, wsID, runID, actor string) (model.Run, error) {
	old, err := m.Store.GetRun(ctx, wsID, runID)
	if err != nil {
		return model.Run{}, err
	}
	if old.TargetType != "workflow" {
		return model.Run{}, fmt.Errorf("仅工作流运行支持从失败节点续跑")
	}
	if old.Status != "failed" && old.Status != "canceled" {
		return model.Run{}, fmt.Errorf("仅失败或已取消的运行可续跑")
	}
	oldSteps, err := m.Store.ListRunSteps(ctx, runID)
	if err != nil {
		return model.Run{}, err
	}
	retryCount := old.RetryCount + 1
	idem := fmt.Sprintf("retry:%s:%d", old.ID, retryCount)
	if existing, err := m.Store.GetRunByIdempotency(ctx, wsID, old.TargetID, idem); err == nil {
		return existing, nil
	}
	run := model.Run{
		ID: store.NewID("run"), WorkspaceID: wsID, TargetType: "workflow", TargetID: old.TargetID, TargetName: old.TargetName,
		Trigger: old.Trigger, BizDate: old.BizDate, Status: "queued", StartedAt: model.NowISO(),
		WorkflowID: old.WorkflowID, WorkflowRevision: old.WorkflowRevision, IdempotencyKey: idem, Timezone: old.Timezone,
		DefinitionVersion: old.DefinitionVersion, Definition: old.Definition, InputSnapshot: old.InputSnapshot,
		RetryOf: old.ID, RetryCount: retryCount,
	}
	var steps []model.RunStep
	for i, rs := range oldSteps {
		if rs.Status == "success" || rs.Status == "reused" {
			rs.ID = store.NewID("rst")
			rs.RunID = run.ID
			rs.Status = "reused"
			rs.Reused = true
			rs.UpdatedAt = ""
			rs.Seq = i
			steps = append(steps, rs)
			continue
		}
		steps = append(steps, model.RunStep{
			ID: store.NewID("rst"), RunID: run.ID, WorkspaceID: wsID, StepID: rs.StepID, Kind: rs.Kind, Ref: rs.Ref,
			Label: rs.Label, Seq: i, Status: "pending", MaxAttempts: rs.MaxAttempts, UpdatedAt: "",
		})
	}
	saved, err := m.Store.CreateRun(ctx, run, steps...)
	if err != nil {
		return model.Run{}, err
	}
	if actor == "" {
		actor = "local-user"
	}
	_ = m.appendLog(ctx, wsID, saved.ID, "info", "", fmt.Sprintf("失败续跑：来源运行 %s，复用已成功步骤，重试第 %d 次", old.ID, retryCount))
	if m.Audit != nil {
		m.Audit(wsID, "run", "info", actor, "retry_workflow_run", saved.TargetName, 0, fmt.Sprintf("from=%s to=%s retry=%d", old.ID, saved.ID, retryCount))
	}
	if m.Notify != nil {
		m.Notify(wsID, "run", saved)
	}
	m.Wake()
	return saved, nil
}

func (m *Manager) CancelRun(ctx context.Context, wsID, runID, actor string) (model.Run, error) {
	r, err := m.Store.RequestRunCancel(ctx, wsID, runID)
	if err != nil {
		return r, err
	}
	if actor == "" {
		actor = "local-user"
	}
	m.mu.Lock()
	cancel := m.active[runID]
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	} else if r.Status == "queued" || r.Status == "pending" {
		_ = m.finalizeCanceled(context.Background(), r, "运行在开始前被取消")
	}
	_ = m.appendLog(ctx, wsID, runID, "warn", "", "收到取消请求，终止执行中的子进程")
	if m.Audit != nil {
		m.Audit(wsID, "run", "warn", actor, "cancel_workflow_run", r.TargetName, 0, "run="+runID)
	}
	if updated, gerr := m.Store.GetRun(ctx, wsID, runID); gerr == nil {
		r = updated
	}
	if m.Notify != nil {
		m.Notify(wsID, "run", r)
	}
	return r, nil
}

func (m *Manager) RecoverIfNeeded() {
	m.mu.Lock()
	started := m.started
	ctx := m.ctx
	m.mu.Unlock()
	if started && ctx != nil {
		m.recoverRuns(ctx)
		m.Wake()
	}
}

func (m *Manager) finalizeCanceled(ctx context.Context, r model.Run, detail string) error {
	steps, _ := m.Store.ListRunSteps(ctx, r.ID)
	for _, rs := range steps {
		if rs.Status == "pending" || rs.Status == "running" || rs.Status == "waiting" {
			rs.Status = "canceled"
			rs.Detail = detail
			rs.FinishedAt = model.NowISO()
			_ = m.Store.UpdateRunStep(ctx, rs)
		}
	}
	r.Status = "canceled"
	r.FinishedAt = model.NowISO()
	r.Error = "已取消"
	r.LogExcerpt = detail
	return m.Store.FinishRun(ctx, r)
}

func stepRunKey(runID, stepID, kind string) string {
	sum := sha256.Sum256([]byte(runID + ":" + stepID))
	suffix := hex.EncodeToString(sum[:12])
	prefix := "wf-" + kind + "-"
	return prefix + suffix
}

var (
	secretKVRE = regexp.MustCompile(`(?i)(password|passwd|secret|token|api[_-]?key|access[_-]?key)\s*[:=]\s*[^\s,;]+`)
	bearerRE   = regexp.MustCompile(`(?i)bearer\s+[A-Za-z0-9._\-]+`)
	credURLRE  = regexp.MustCompile(`([a-z][a-z0-9+.-]*://[^:/\s]+:)[^@\s]+(@)`)
)

// RedactLog removes credential-looking values before persisting run logs.
func RedactLog(text string) string {
	out := bearerRE.ReplaceAllString(text, "Bearer ***")
	out = secretKVRE.ReplaceAllString(out, "$1=***")
	out = credURLRE.ReplaceAllString(out, "$1***$2")
	for _, kv := range os.Environ() {
		parts := strings.SplitN(kv, "=", 2)
		if len(parts) != 2 || len(parts[1]) < 6 {
			continue
		}
		key := strings.ToUpper(parts[0])
		if strings.Contains(key, "SECRET") || strings.Contains(key, "PASSWORD") || strings.Contains(key, "TOKEN") {
			out = strings.ReplaceAll(out, parts[1], "***")
		}
	}
	if len(out) > 16000 {
		out = out[:16000] + "\n…（日志已截断）"
	}
	return out
}

func (m *Manager) appendLog(ctx context.Context, wsID, runID, level, stepID, msg string) error {
	if m == nil || m.Store == nil {
		return nil
	}
	cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	l, err := m.Store.AppendRunLog(cctx, model.RunLog{
		WorkspaceID: wsID, RunID: runID, Level: level, StepID: stepID, Message: RedactLog(msg),
	})
	if err == nil && m.Notify != nil {
		m.Notify(wsID, "run_log", l)
	}
	return err
}
