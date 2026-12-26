package dagster

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/redSun64/agent-data-studio/internal/ducklake"
	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/models"
	"github.com/redSun64/agent-data-studio/internal/scheduler"
	"github.com/redSun64/agent-data-studio/internal/store"
	syncpkg "github.com/redSun64/agent-data-studio/internal/sync"
	"github.com/redSun64/agent-data-studio/internal/syncfilter"
	"github.com/redSun64/agent-data-studio/internal/wfspec"
)

var identSanitizeRE = regexp.MustCompile(`[^a-zA-Z0-9_]+`)

// SanitizeIdent mirrors dagster/factory.py sanitize_ident so Go and Python derive identical AssetKeys/job/schedule names.
func SanitizeIdent(raw string) string {
	s := strings.Trim(identSanitizeRE.ReplaceAllString(strings.TrimSpace(raw), "_"), "_")
	if s == "" {
		s = "item"
	}
	if s[0] >= '0' && s[0] <= '9' {
		s = "n_" + s
	}
	return strings.ToLower(s)
}

// ReleaseSnapshot is the immutable JSON contract served to dagster/definitions.py.
type ReleaseSnapshot struct {
	ReleaseID          string        `json:"releaseId"`
	WorkspaceID        string        `json:"workspaceId"`
	WorkspaceSlug      string        `json:"workspaceSlug"`
	Seq                int           `json:"seq"`
	Tasks              []ReleaseTask `json:"tasks"`
	TestFailLoad       bool          `json:"testFailLoad,omitempty"`
	TestFailLoadReason string        `json:"testFailLoadReason,omitempty"`
}

type ReleaseOutput struct {
	OutputID   string `json:"outputId"`
	OutputName string `json:"outputName"`
	AssetID    string `json:"assetId,omitempty"`
}

type ReleaseTask struct {
	TaskID            string                 `json:"taskId"`
	Name              string                 `json:"name"`
	Kind              string                 `json:"kind"` // sync | model
	RefID             string                 `json:"refId"`
	OutputID          string                 `json:"outputId"`
	OutputName        string                 `json:"outputName"`
	Outputs           []ReleaseOutput        `json:"outputs"`
	ScheduleMode      string                 `json:"scheduleMode"` // cron | manual
	Frequency         string                 `json:"frequency"`    // hourly | daily | manual
	Cron              string                 `json:"cron"`
	Timezone          string                 `json:"timezone"`
	BizDateOffsetDays int                    `json:"bizDateOffsetDays"`
	Enabled           bool                   `json:"enabled"`
	DependsOnPrev     bool                   `json:"dependsOnPrev"`
	FirstPlannedAt    string                 `json:"firstPlannedAt,omitempty"`
	MaxRetries        int                    `json:"maxRetries"`
	RetryIntervalSec  int                    `json:"retryIntervalSec"`
	TimeoutSec        int                    `json:"timeoutSec"`
	EmptyPolicy       string                 `json:"emptyPolicy"`
	PublishedRevision int                    `json:"publishedRevision"`
	FrozenDef         json.RawMessage        `json:"frozenDef"`
	Dependencies      []model.TaskDependency `json:"dependencies"`
}

// Orchestrator manages the Studio <-> Dagster OSS lifecycle (single scheduling authority).
type Orchestrator struct {
	Store         *store.Store
	SQLEngine     *engine.Engine
	DuckLake      *ducklake.Manager
	Client        *Client
	DataDir       string
	SecretDir     string
	InternalToken string
	Notify        func(wsID, typ string, data any)
	Audit         func(wsID, category, level, actor, action, target string, durationMs int64, detail string)

	mu              sync.Mutex
	wsWriteMu       map[string]*sync.Mutex
	manualReqMu     map[string]*manualLock
	ctx             context.Context
	cancel          context.CancelFunc
	wg              sync.WaitGroup
	started         bool
	AllowTestFaults bool
	// PublishProbeHook is called right after Phase 2 candidate probe returns (for deterministic D4 race testing).
	PublishProbeHook func(wsID, candidateID string)

	// Gated test-only hooks for strict Scenario 03 & 06 verification (ONLY active when AllowTestFaults == true).
	hookMu     sync.Mutex
	armedHooks map[string]TestHookSpec
	holdChs    map[string]chan struct{}
	holdLog    map[string]map[string]any
}

// TestHookSpec configures a single gated fault/hold point for isolated acceptance testing (03/06).
type TestHookSpec struct {
	Target        string `json:"target"`        // hold_before_write_lock | sync_writing | dbt_executing | launched_unacknowledged
	TaskID        string `json:"taskId"`        // optional task filter
	LogicalPeriod string `json:"logicalPeriod"` // optional logicalPeriod filter
	ReleaseAfter  int    `json:"releaseAfter"`  // optional auto-release timeout seconds (default 300)
}

// manualGroupPlan is one immutable Dagster job group inside a manual request.
// A multi-task request may span hourly/daily jobs, so recovery must be per
// group rather than assuming one Run per request.
type manualGroupPlan struct {
	LaunchKey     string     `json:"launchKey"`
	JobName       string     `json:"jobName"`
	TaskIDs       []string   `json:"taskIds"`
	AssetKeys     [][]string `json:"assetKeys"`
	LogicalPeriod string     `json:"logicalPeriod"`
	BizDate       string     `json:"bizDate"`
	Frequency     string     `json:"frequency"`
}

// manualRequestPlan is persisted before the first Dagster launch. It contains
// no secrets and lets a restarted Studio determine exactly which groups were
// intended and which real Runs already exist.
type manualRequestPlan struct {
	ReleaseID string            `json:"releaseId"`
	RequestID string            `json:"requestId"`
	ExecKey   string            `json:"execKey"`
	Mode      string            `json:"mode"`
	TestFault string            `json:"testFault,omitempty"`
	TaskIDs   []string          `json:"taskIds"`
	Warnings  []string          `json:"warnings"`
	Groups    []manualGroupPlan `json:"groups"`
}

type manualLock struct {
	mu   sync.Mutex
	refs int // owner and waiters, guarded by Orchestrator.mu
}

func (o *Orchestrator) lockManualRequest(wsID, reqID string) func() {
	key := wsID + "\x00" + reqID
	o.mu.Lock()
	if o.manualReqMu == nil {
		o.manualReqMu = map[string]*manualLock{}
	}
	m := o.manualReqMu[key]
	if m == nil {
		m = &manualLock{}
		o.manualReqMu[key] = m
	}
	m.refs++
	o.mu.Unlock()
	m.mu.Lock()
	return func() {
		m.mu.Unlock()
		o.mu.Lock()
		m.refs--
		if m.refs == 0 {
			delete(o.manualReqMu, key)
		}
		o.mu.Unlock()
	}
}

func (o *Orchestrator) ArmTestHook(spec TestHookSpec) string {
	if !o.AllowTestFaults {
		return ""
	}
	o.hookMu.Lock()
	defer o.hookMu.Unlock()
	if o.armedHooks == nil {
		o.armedHooks = map[string]TestHookSpec{}
		o.holdChs = map[string]chan struct{}{}
		o.holdLog = map[string]map[string]any{}
	}
	key := spec.Target + ":" + spec.TaskID + ":" + spec.LogicalPeriod
	o.armedHooks[key] = spec
	return key
}

func (o *Orchestrator) ReleaseTestHold(key string) bool {
	if !o.AllowTestFaults {
		return false
	}
	o.hookMu.Lock()
	ch, ok := o.holdChs[key]
	if ok && ch != nil {
		select {
		case <-ch:
		default:
			close(ch)
		}
		if rec, exists := o.holdLog[key]; exists {
			rec["releasedAt"] = time.Now().UTC().Format(time.RFC3339)
		}
	}
	delete(o.armedHooks, key)
	o.hookMu.Unlock()
	return ok
}

func (o *Orchestrator) ListTestHolds() map[string]map[string]any {
	o.hookMu.Lock()
	defer o.hookMu.Unlock()
	out := map[string]map[string]any{}
	for k, v := range o.holdLog {
		cp := map[string]any{}
		for fk, fv := range v {
			cp[fk] = fv
		}
		out[k] = cp
	}
	return out
}

func (o *Orchestrator) matchAndWaitTestHook(ctx context.Context, target, taskID, period string, meta map[string]any) {
	if !o.AllowTestFaults {
		return
	}
	o.hookMu.Lock()
	var matchedKey string
	var spec TestHookSpec
	for k, sp := range o.armedHooks {
		if sp.Target != target {
			continue
		}
		if sp.TaskID != "" && sp.TaskID != taskID {
			continue
		}
		if sp.LogicalPeriod != "" && sp.LogicalPeriod != period {
			continue
		}
		matchedKey = k
		spec = sp
		break
	}
	if matchedKey == "" {
		o.hookMu.Unlock()
		return
	}
	ch := make(chan struct{})
	o.holdChs[matchedKey] = ch
	nowStr := time.Now().UTC().Format(time.RFC3339Nano)
	rec := map[string]any{
		"key":       matchedKey,
		"target":    target,
		"taskId":    taskID,
		"period":    period,
		"waitingAt": nowStr,
	}
	for k, v := range meta {
		rec[k] = v
	}
	o.holdLog[matchedKey] = rec
	slog.Info("ads test hook entered", "key", matchedKey, "target", target, "taskId", taskID, "period", period)
	o.hookMu.Unlock()

	timeout := time.Duration(spec.ReleaseAfter) * time.Second
	if timeout <= 0 {
		timeout = 300 * time.Second
	}
	select {
	case <-ch:
		slog.Info("ads test hook released", "key", matchedKey)
	case <-ctx.Done():
	case <-time.After(timeout):
		slog.Warn("ads test hook timed out", "key", matchedKey)
	}
}

func NewOrchestrator(st *store.Store, eng *engine.Engine, dl *ducklake.Manager, cli *Client, dataDir, internalToken string) *Orchestrator {
	return &Orchestrator{
		Store:         st,
		SQLEngine:     eng,
		DuckLake:      dl,
		Client:        cli,
		DataDir:       dataDir,
		InternalToken: internalToken,
		wsWriteMu:     map[string]*sync.Mutex{},
	}
}

func (o *Orchestrator) workspaceWriteLock(wsID string) *sync.Mutex {
	o.mu.Lock()
	defer o.mu.Unlock()
	m, ok := o.wsWriteMu[wsID]
	if !ok {
		m = &sync.Mutex{}
		o.wsWriteMu[wsID] = m
	}
	return m
}

func (o *Orchestrator) Enabled() bool {
	return o != nil && o.Client != nil && o.Client.Enabled()
}

func (o *Orchestrator) Start(parent context.Context) {
	if !o.Enabled() {
		return
	}
	o.mu.Lock()
	if o.started {
		o.mu.Unlock()
		return
	}
	o.started = true
	o.ctx, o.cancel = context.WithCancel(parent)
	ctx := o.ctx
	o.mu.Unlock()

	o.wg.Add(1)
	go func() {
		defer o.wg.Done()
		// Startup reconciliation: verify Dagster loaded active releases & schedule states match Studio.
		o.ReconcileAll(ctx)
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				o.ReconcileAll(ctx)
			}
		}
	}()
}

func (o *Orchestrator) Close() {
	if o == nil {
		return
	}
	o.mu.Lock()
	if !o.started {
		o.mu.Unlock()
		return
	}
	cancel := o.cancel
	o.started = false
	o.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	o.wg.Wait()
}

func InferFrequency(scheduleMode, cronExpr string) string {
	if strings.ToLower(strings.TrimSpace(scheduleMode)) == "manual" {
		return "manual"
	}
	parts := strings.Fields(strings.TrimSpace(cronExpr))
	if len(parts) == 5 {
		if parts[1] == "*" && parts[2] == "*" && parts[3] == "*" && parts[4] == "*" {
			return "hourly"
		}
		if parts[2] == "*" && parts[3] == "*" && parts[4] == "*" {
			return "daily"
		}
	}
	return "daily"
}

func (o *Orchestrator) JobNameFor(wsSlug string, t model.ScheduledTask) string {
	freq := InferFrequency(t.ScheduleMode, t.Cron)
	if freq == "manual" {
		return fmt.Sprintf("ads_job_%s_manual", SanitizeIdent(wsSlug))
	}
	tz := t.Timezone
	if tz == "" {
		tz = "Asia/Shanghai"
	}
	return fmt.Sprintf("ads_job_%s_%s_%s", SanitizeIdent(wsSlug), freq, SanitizeIdent(tz))
}

func (o *Orchestrator) ScheduleNameFor(wsSlug, taskID string) string {
	return fmt.Sprintf("sched_%s_%s", SanitizeIdent(wsSlug), SanitizeIdent(taskID))
}

func (o *Orchestrator) AssetKeyPath(wsSlug, outputID string) []string {
	return []string{SanitizeIdent(wsSlug), SanitizeIdent(outputID)}
}

// BuildLiveState returns real-time per-task enabled state so Dagster Schedule & Sensor
// fail closed immediately after pause without waiting for a code-location reload (D2).
func (o *Orchestrator) BuildLiveState(ctx context.Context) (map[string]any, error) {
	workspaces, err := o.Store.ListWorkspaces(ctx)
	if err != nil {
		return nil, err
	}
	byWS := map[string]map[string]any{}
	for _, ws := range workspaces {
		tasks, terr := o.Store.ListScheduledTasks(ctx, ws.ID)
		if terr != nil {
			continue
		}
		tMap := map[string]any{}
		for _, tk := range tasks {
			pausedAt, resumedAt := o.Store.GetTaskPauseWindow(ctx, ws.ID, tk.ID)
			windows := o.Store.ListTaskPauseWindows(ctx, ws.ID, tk.ID)
			tMap[tk.ID] = map[string]any{
				"enabled":           tk.Enabled,
				"publishedRevision": tk.PublishedRevision,
				"cron":              tk.Cron,
				"timezone":          tk.Timezone,
				"scheduleMode":      tk.ScheduleMode,
				"pausedAt":          pausedAt,
				"resumedAt":         resumedAt,
				"pauseWindows":      windows,
			}
		}
		byWS[ws.ID] = tMap
	}
	return map[string]any{"workspaces": byWS}, nil
}

// ValidateSameCycleOrder rejects same-cycle edges where upstream fires strictly later
// than downstream in the same logical period (D5). Allows equal time (sensor waits) and staggered order (up <= down).
func ValidateSameCycleOrder(up, down model.ScheduledTask) error {
	if up.ScheduleMode != "cron" || down.ScheduleMode != "cron" {
		return nil
	}
	upF := InferFrequency(up.ScheduleMode, up.Cron)
	dnF := InferFrequency(down.ScheduleMode, down.Cron)
	if upF != dnF {
		return fmt.Errorf("同周期依赖频率不兼容：上游「%s」（%s）与下游「%s」（%s）", up.Name, upF, down.Name, dnF)
	}
	if up.Timezone != down.Timezone {
		return fmt.Errorf("同周期依赖时区不兼容：上游「%s」（%s）与下游「%s」（%s）", up.Name, up.Timezone, down.Name, down.Timezone)
	}
	upParts := strings.Fields(strings.TrimSpace(up.Cron))
	dnParts := strings.Fields(strings.TrimSpace(down.Cron))
	if len(upParts) != 5 || len(dnParts) != 5 {
		return nil
	}
	parseNum := func(s string) (int, bool) {
		var n int
		if _, err := fmt.Sscanf(s, "%d", &n); err != nil {
			return 0, false
		}
		for _, ch := range s {
			if ch < '0' || ch > '9' {
				return 0, false
			}
		}
		return n, true
	}
	if upF == "hourly" {
		upM, ok1 := parseNum(upParts[0])
		dnM, ok2 := parseNum(dnParts[0])
		if ok1 && ok2 && upM > dnM {
			return fmt.Errorf("同周期依赖上游晚于下游：上游「%s」（每小时第 %02d 分）晚于下游「%s」（每小时第 %02d 分），请调整调度时间或一并修改下游", up.Name, upM, down.Name, dnM)
		}
	} else if upF == "daily" {
		upH, ok1 := parseNum(upParts[1])
		upM, ok2 := parseNum(upParts[0])
		dnH, ok3 := parseNum(dnParts[1])
		dnM, ok4 := parseNum(dnParts[0])
		if ok1 && ok2 && ok3 && ok4 && (upH*60+upM) > (dnH*60+dnM) {
			return fmt.Errorf("同周期依赖上游晚于下游：上游「%s」（每日 %02d:%02d）晚于下游「%s」（每日 %02d:%02d），请调整调度时间或一并修改下游", up.Name, upH, upM, down.Name, dnH, dnM)
		}
	}
	return nil
}

// BuildBootstrap returns all workspaces' active release snapshots + pending candidate snapshots for definitions.py.
func (o *Orchestrator) BuildBootstrap(ctx context.Context) (map[string]any, error) {
	workspaces, err := o.Store.ListWorkspaces(ctx)
	if err != nil {
		return nil, err
	}
	activeReleases := []ReleaseSnapshot{}
	candidateReleases := []ReleaseSnapshot{}
	for _, ws := range workspaces {
		st, err := o.Store.GetDagsterState(ctx, ws.ID)
		if err != nil {
			return nil, err
		}
		if st.ActiveReleaseID != "" {
			if rel, gerr := o.Store.GetDagsterRelease(ctx, st.ActiveReleaseID); gerr == nil && len(rel.Snapshot) > 0 {
				var snap ReleaseSnapshot
				if json.Unmarshal(rel.Snapshot, &snap) == nil {
					activeReleases = append(activeReleases, snap)
				}
			}
		} else {
			// Synthesize an empty release so Dagster always has a clean repository entry.
			activeReleases = append(activeReleases, ReleaseSnapshot{
				ReleaseID:     "rel-empty-" + ws.ID,
				WorkspaceID:   ws.ID,
				WorkspaceSlug: ws.Slug,
				Seq:           0,
				Tasks:         []ReleaseTask{},
			})
		}
		if st.PendingCandidateID != "" {
			if cand, gerr := o.Store.GetDagsterRelease(ctx, st.PendingCandidateID); gerr == nil && len(cand.Snapshot) > 0 {
				var snap ReleaseSnapshot
				if json.Unmarshal(cand.Snapshot, &snap) == nil {
					candidateReleases = append(candidateReleases, snap)
				}
			}
		}
	}
	return map[string]any{
		"activeReleases":    activeReleases,
		"candidateReleases": candidateReleases,
	}, nil
}

// ReconcileAll ensures Dagster's loaded release and schedule states match Studio's active release.
func (o *Orchestrator) ReconcileAll(ctx context.Context) {
	if !o.Enabled() {
		return
	}
	// P0-01: finish manual requests whose Dagster Run was persisted before
	// Studio could save the link/response. This must happen even if the
	// subsequent release/schedule metadata query is temporarily unavailable.
	o.recoverLaunchingManualRequests(ctx)

	workspaces, err := o.Store.ListWorkspaces(ctx)
	if err != nil {
		return
	}
	meta, err := o.Client.GetLoadedMetadata(ctx)
	if err != nil {
		for _, ws := range workspaces {
			_ = o.Store.SetDagsterLoaded(ctx, ws.ID, "", err.Error())
		}
		return
	}
	needReload := false
	for _, ws := range workspaces {
		st, gerr := o.Store.GetDagsterState(ctx, ws.ID)
		if gerr != nil || st.ActiveReleaseID == "" {
			continue
		}
		loadedID := meta.ReleaseIDs[ws.ID]
		if loadedID == "" && len(workspaces) == 1 {
			loadedID = meta.ReleaseID
		}
		if loadedID != st.ActiveReleaseID {
			needReload = true
		}
	}
	if needReload {
		reloaded, rerr := o.Client.ReloadRepositoryLocation(ctx)
		if rerr != nil {
			slog.Warn("dagster reconcile reload failed", "err", rerr)
			for _, ws := range workspaces {
				st, _ := o.Store.GetDagsterState(ctx, ws.ID)
				if st.ActiveReleaseID != "" {
					_ = o.Store.SetDagsterLoaded(ctx, ws.ID, st.LoadedReleaseID, rerr.Error())
				}
			}
			return
		}
		meta = reloaded
	}
	for _, ws := range workspaces {
		st, gerr := o.Store.GetDagsterState(ctx, ws.ID)
		if gerr != nil || st.ActiveReleaseID == "" {
			continue
		}
		loadedID := meta.ReleaseIDs[ws.ID]
		if loadedID == "" && len(workspaces) == 1 {
			loadedID = meta.ReleaseID
		}
		if loadedID != st.ActiveReleaseID {
			msg := fmt.Sprintf("Dagster 尚未加载目标版本（target=%s loaded=%s）", st.ActiveReleaseID, loadedID)
			_ = o.Store.SetDagsterLoaded(ctx, ws.ID, loadedID, msg)
			_ = o.Store.UpdateDagsterReleaseStatus(ctx, st.ActiveReleaseID, "sync_pending", false, msg)
			continue
		}

		// P1-03: A Release is effective ONLY when the target snapshot is loaded,
		// every expected Schedule exists, and every RUNNING/STOPPED state has
		// been verified after any corrective toggle. Missing schedules, query
		// failures, start failures and stop failures all keep sync_pending.
		tasks, terr := o.Store.ListScheduledTasks(ctx, ws.ID)
		if terr != nil {
			msg := fmt.Sprintf("读取任务调度状态失败: %v", terr)
			_ = o.Store.SetDagsterLoaded(ctx, ws.ID, loadedID, msg)
			_ = o.Store.UpdateDagsterReleaseStatus(ctx, st.ActiveReleaseID, "sync_pending", false, msg)
			continue
		}
		issues, changed := o.reconcileSchedules(ctx, ws, tasks)
		if changed {
			// Re-query after toggles; a successful mutation response alone is
			// not proof that Dagster persisted the desired instigation state.
			issues = append(issues, o.verifySchedules(ctx, ws, tasks)...)
		}
		if len(issues) > 0 {
			msg := "Dagster 调度状态尚未完全生效: " + strings.Join(issues, "; ")
			_ = o.Store.SetDagsterLoaded(ctx, ws.ID, loadedID, msg)
			_ = o.Store.UpdateDagsterReleaseStatus(ctx, st.ActiveReleaseID, "sync_pending", false, msg)
		} else {
			_ = o.Store.SetDagsterLoaded(ctx, ws.ID, loadedID, "")
			_ = o.Store.UpdateDagsterReleaseStatus(ctx, st.ActiveReleaseID, "active", true, "")
		}
	}
	// R10/06: Reconcile stale in-flight 'running' executions against Dagster's real terminal status
	// (marks failed/canceled if Studio crashed or restarted mid-flight; never overwrites committed success).
	// Query all recently-running rows too: an explicit restart/reconcile must
	// converge a killed Studio-side execution promptly, not wait two minutes.
	cutoff := time.Now().UTC().Add(-5 * time.Second).Format(time.RFC3339)
	if stale, serr := o.Store.ListStaleRunningDagsterExecutions(ctx, cutoff, 50); serr == nil {
		for _, ex := range stale {
			if ex.DagsterRunID == "" {
				continue
			}
			run, rerr := o.Client.GetRun(ctx, ex.DagsterRunID)
			if rerr != nil {
				continue
			}
			switch run.Status {
			case "CANCELED", "CANCELING":
				ex.Status = "canceled"
				ex.Error = "Dagster 运行已取消（重启对账收敛，不自动复活）"
				ex.FinishedAt = model.NowISO()
				_ = o.Store.UpsertDagsterExecution(ctx, ex)
			case "FAILURE":
				ex.Status = "failed"
				if ex.Error == "" {
					ex.Error = "Dagster 运行已失败（重启对账收敛，可显式重试）"
				}
				ex.FinishedAt = model.NowISO()
				_ = o.Store.UpsertDagsterExecution(ctx, ex)
			}
		}
	}
}

// reconcileSchedules applies only schedule state mutations. It returns all
// unresolved problems (including missing Schedule definitions) and whether a
// mutation was attempted, so the caller can re-query and verify.
func (o *Orchestrator) reconcileSchedules(ctx context.Context, ws model.Workspace, tasks []model.ScheduledTask) ([]string, bool) {
	schedStates, err := o.Client.ListSchedules(ctx)
	if err != nil {
		return []string{"Schedule 状态查询失败: " + err.Error()}, false
	}
	issues := []string{}
	changed := false
	for _, t := range tasks {
		if t.PublishedRevision <= 0 || t.ScheduleMode != "cron" {
			continue
		}
		sname := o.ScheduleNameFor(ws.Slug, t.ID)
		curStatus, ok := schedStates[sname]
		if !ok {
			issues = append(issues, fmt.Sprintf("Schedule %s 不存在", sname))
			continue
		}
		want := "STOPPED"
		if t.Enabled {
			want = "RUNNING"
		}
		if curStatus == want {
			continue
		}
		changed = true
		var serr error
		if want == "RUNNING" {
			serr = o.Client.StartSchedule(ctx, sname)
		} else {
			serr = o.Client.StopSchedule(ctx, sname)
		}
		if serr != nil {
			issues = append(issues, fmt.Sprintf("Schedule %s 设置 %s 失败: %v", sname, want, serr))
		}
	}
	return issues, changed
}

// verifySchedules re-reads Dagster's authoritative Schedule states after a
// toggle. Missing/query errors are reported, never ignored.
func (o *Orchestrator) verifySchedules(ctx context.Context, ws model.Workspace, tasks []model.ScheduledTask) []string {
	schedStates, err := o.Client.ListSchedules(ctx)
	if err != nil {
		return []string{"Schedule 状态复核失败: " + err.Error()}
	}
	issues := []string{}
	for _, t := range tasks {
		if t.PublishedRevision <= 0 || t.ScheduleMode != "cron" {
			continue
		}
		sname := o.ScheduleNameFor(ws.Slug, t.ID)
		want := "STOPPED"
		if t.Enabled {
			want = "RUNNING"
		}
		cur, ok := schedStates[sname]
		if !ok {
			issues = append(issues, fmt.Sprintf("Schedule %s 复核时不存在", sname))
			continue
		}
		if cur != want {
			issues = append(issues, fmt.Sprintf("Schedule %s 复核状态为 %s（期望 %s）", sname, cur, want))
		}
	}
	return issues
}

func (o *Orchestrator) freezeTaskSnapshotTx(ctx context.Context, tx *sql.Tx, wsID string, t model.ScheduledTask) (ReleaseTask, error) {
	var defBytes []byte
	switch t.Kind {
	case "sync":
		job, err := o.Store.GetSyncJobTx(ctx, tx, wsID, t.RefID)
		if err != nil {
			return ReleaseTask{}, fmt.Errorf("引用的同步任务 %s 不存在: %w", t.RefID, err)
		}
		job.ConfirmedWatermark = ""
		job.CurrentAssetID = ""
		job.Status = ""
		job.LastRunAt = ""
		job.LastError = ""
		job.ConfirmedBatchID = ""
		job.ConfirmedBatchKey = ""
		job.ConfirmedPublicationID = ""
		defBytes, err = json.Marshal(job)
		if err != nil {
			return ReleaseTask{}, err
		}
	case "model":
		mdl, err := o.Store.GetModelTx(ctx, tx, wsID, t.RefID)
		if err != nil {
			return ReleaseTask{}, fmt.Errorf("引用的模型 %s 不存在: %w", t.RefID, err)
		}
		mdl.LastBuildID, mdl.LastBuiltAt, mdl.LastDurationMs, mdl.RowCount, mdl.Error = "", "", 0, 0, ""
		defBytes, err = json.Marshal(mdl)
		if err != nil {
			return ReleaseTask{}, err
		}
	default:
		return ReleaseTask{}, fmt.Errorf("不支持的任务类型 %q（仅支持 sync / model）", t.Kind)
	}
	return ReleaseTask{
		TaskID:            t.ID,
		Name:              t.Name,
		Kind:              t.Kind,
		RefID:             t.RefID,
		OutputID:          t.OutputID,
		OutputName:        t.OutputName,
		Outputs:           []ReleaseOutput{{OutputID: t.OutputID, OutputName: t.OutputName}},
		ScheduleMode:      t.ScheduleMode,
		Frequency:         InferFrequency(t.ScheduleMode, t.Cron),
		Cron:              t.Cron,
		Timezone:          t.Timezone,
		BizDateOffsetDays: t.BizDateOffsetDays,
		Enabled:           t.Enabled,
		DependsOnPrev:     t.DependsOnPrev,
		FirstPlannedAt:    t.FirstPlannedAt,
		MaxRetries:        t.MaxRetries,
		RetryIntervalSec:  t.RetryIntervalSec,
		TimeoutSec:        t.TimeoutSec,
		EmptyPolicy:       t.EmptyPolicy,
		PublishedRevision: t.PublishedRevision,
		FrozenDef:         defBytes,
		Dependencies:      t.Dependencies,
	}, nil
}

type PublishOptions struct {
	scheduler.PublishRequest
	TestFailLoad           bool
	TestFailLoadReason     string
	TestFailFinalReload    bool
	TestReturnStaleLoaded  bool
	TestFailScheduleToggle bool
}

// candidateGraph keeps the preview and the CAS publication on the same validation
// path. Preview may omit revisions, but a supplied stale revision is still an error.
func candidateGraph(allTasks []model.ScheduledTask, taskIDs []string, seen map[string]bool, req scheduler.PublishRequest, preview bool) (map[string]model.ScheduledTask, map[string]model.ScheduledTask, map[string]int, []scheduler.PublishConflict) {
	expectedDraftRevs := map[string]int{}
	liveByID := map[string]model.ScheduledTask{}
	for _, tk := range allTasks {
		liveByID[tk.ID] = tk
	}
	candTasks := map[string]model.ScheduledTask{}
	for id, live := range liveByID {
		if seen[id] {
			expectedDraftRevs[id] = live.DraftRevision
		}
		if !seen[id] {
			candTasks[id] = live
			continue
		}
		cand := scheduler.ApplyDraftToTask(live)
		cand.Dependencies = append([]model.TaskDependency(nil), cand.Dependencies...)
		cand.OutputName = strings.TrimSpace(cand.OutputName)
		if cand.ScheduleMode == "" {
			cand.ScheduleMode = "cron"
		}
		if cand.Timezone == "" {
			cand.Timezone = "Asia/Shanghai"
		}
		if cand.EmptyPolicy == "" {
			cand.EmptyPolicy = "block"
		}
		if cand.RetryIntervalSec <= 0 {
			cand.RetryIntervalSec = 30
		}
		if cand.MaxConcurrent <= 0 {
			cand.MaxConcurrent = 1
		}
		cand.PublishedRevision = live.PublishedRevision + 1
		cand.PublishedAt = model.NowISO()
		cand.HasUnpublishedDraft = false
		cand.DraftDef = nil
		if cand.ScheduleMode == "cron" && live.PublishedRevision == 0 {
			cand.Enabled = true
		}
		if cand.Dependencies == nil {
			cand.Dependencies = []model.TaskDependency{}
		}
		// Normalize dependency task IDs
		for i := range cand.Dependencies {
			d := &cand.Dependencies[i]
			if d.Ignored || d.DepType != "same_cycle" {
				continue
			}
			if d.UpstreamTaskID == "" && d.UpstreamOutputName != "" {
				for _, x := range liveByID {
					if strings.EqualFold(x.OutputName, d.UpstreamOutputName) {
						d.UpstreamTaskID = x.ID
						break
					}
				}
			}
		}
		candTasks[id] = cand
	}

	// Sync outputName across candidate map (handles renames in same batch)
	candByOut := map[string]model.ScheduledTask{}
	for _, tk := range candTasks {
		candByOut[strings.ToLower(strings.TrimSpace(tk.OutputName))] = tk
	}
	for _, id := range taskIDs {
		cand, ok := candTasks[id]
		if !ok {
			continue
		}
		for i := range cand.Dependencies {
			d := &cand.Dependencies[i]
			if d.Ignored || d.DepType != "same_cycle" {
				continue
			}
			if d.UpstreamTaskID != "" {
				if up, uok := candTasks[d.UpstreamTaskID]; uok {
					d.UpstreamOutputName = up.OutputName
				}
			} else if d.UpstreamOutputName != "" {
				if up, uok := candByOut[strings.ToLower(strings.TrimSpace(d.UpstreamOutputName))]; uok {
					d.UpstreamTaskID = up.ID
					d.UpstreamOutputName = up.OutputName
				}
			}
		}
		candTasks[id] = cand
	}

	conflicts := []scheduler.PublishConflict{}

	for _, id := range taskIDs {
		live, ok := liveByID[id]
		if !ok {
			conflicts = append(conflicts, scheduler.PublishConflict{TaskID: id, Code: "not_found", Message: "任务不存在"})
			continue
		}
		expSched := req.ExpectedScheduleRevisions[id]
		if expSched <= 0 && !preview {
			conflicts = append(conflicts, scheduler.PublishConflict{
				TaskID: id, TaskName: live.Name, Code: "revision_required",
				Message: fmt.Sprintf("任务「%s」缺少确认的修订号 expectedScheduleRevision，请刷新预览后重新确认", live.Name),
			})
		} else if expSched > 0 && live.ScheduleRevision != expSched {
			conflicts = append(conflicts, scheduler.PublishConflict{
				TaskID: id, TaskName: live.Name, Code: "revision_conflict",
				Message: fmt.Sprintf("任务「%s」修订已变化（期望 %d，当前 %d），请刷新后重试", live.Name, expSched, live.ScheduleRevision),
			})
		}
		if expDraft := req.ExpectedDraftRevisions[id]; expDraft > 0 && live.DraftRevision != expDraft {
			conflicts = append(conflicts, scheduler.PublishConflict{
				TaskID: id, TaskName: live.Name, Code: "draft_conflict",
				Message: fmt.Sprintf("任务「%s」草稿修订已变化（期望 %d，当前 %d），请刷新后重试", live.Name, expDraft, live.DraftRevision),
			})
		}
		cand := candTasks[id]
		if verr := scheduler.ValidateTaskCandidate(cand, candTasks); verr != nil {
			conflicts = append(conflicts, scheduler.PublishConflict{TaskID: id, TaskName: live.Name, Code: "publish_conflict", Message: verr.Error()})
		}
		for _, d := range cand.Dependencies {
			if d.Ignored || d.DepType != "same_cycle" || d.UpstreamTaskID == "" {
				continue
			}
			up, uok := candTasks[d.UpstreamTaskID]
			if !uok {
				conflicts = append(conflicts, scheduler.PublishConflict{TaskID: id, TaskName: live.Name, Code: "publish_conflict", Message: fmt.Sprintf("上游任务 %s 不存在", d.UpstreamOutputName)})
				continue
			}
			if up.PublishedRevision == 0 && !seen[up.ID] {
				conflicts = append(conflicts, scheduler.PublishConflict{TaskID: id, TaskName: live.Name, Code: "publish_conflict", Message: fmt.Sprintf("上游任务「%s」尚未发布，请先发布上游或一并选中", up.Name)})
			}
			if oerr := ValidateSameCycleOrder(up, cand); oerr != nil {
				conflicts = append(conflicts, scheduler.PublishConflict{TaskID: id, TaskName: live.Name, Code: "upstream_later_than_downstream", Message: oerr.Error()})
			}
		}
	}

	// Check unselected live downstream compatibility (frequency, timezone, AND D5 upstream <= downstream order!)
	for _, other := range liveByID {
		if seen[other.ID] || other.PublishedRevision <= 0 {
			continue
		}
		for _, d := range other.Dependencies {
			if d.Ignored || d.DepType != "same_cycle" || d.UpstreamTaskID == "" || !seen[d.UpstreamTaskID] {
				continue
			}
			upCand := candTasks[d.UpstreamTaskID]
			if other.ScheduleMode == "cron" && upCand.ScheduleMode == "manual" {
				conflicts = append(conflicts, scheduler.PublishConflict{
					TaskID: upCand.ID, TaskName: upCand.Name, Code: "publish_conflict",
					Message: fmt.Sprintf("未选中的正式下游任务「%s」为定时同周期消费，不能将上游「%s」改为仅手动", other.Name, upCand.Name),
				})
				continue
			}
			if other.ScheduleMode == "cron" && upCand.ScheduleMode == "cron" {
				if oerr := ValidateSameCycleOrder(upCand, other); oerr != nil {
					conflicts = append(conflicts, scheduler.PublishConflict{
						TaskID: upCand.ID, TaskName: upCand.Name, Code: "upstream_later_than_downstream",
						Message: fmt.Sprintf("未选中的正式下游任务「%s」不兼容：%s", other.Name, oerr.Error()),
					})
				}
			}
		}
	}

	return liveByID, candTasks, expectedDraftRevs, conflicts
}

// PublishRelease implements Rule 3:
// 1. Validate full candidate graph (single or batch) in Studio.
// 2. Persist immutable candidate release snapshot (status=candidate).
// 3. Trigger Dagster code-location probe (builds candidate in isolation, keeps active release live).
// 4. CAS commit in SQLite (verifies base release + task revisions + saves idempotency receipt).
// 5. Reload Dagster code location to activate committed release & reconcile schedule states.
func (o *Orchestrator) PublishRelease(ctx context.Context, opts PublishOptions) (map[string]any, error) {
	req := opts.PublishRequest
	ws, err := o.Store.GetWorkspace(ctx, req.WorkspaceID)
	if err != nil {
		return nil, err
	}
	// Clean & deduplicate target taskIDs
	seen := map[string]bool{}
	taskIDs := []string{}
	for _, raw := range req.TaskIDs {
		id := strings.TrimSpace(raw)
		if id != "" && !seen[id] {
			seen[id] = true
			taskIDs = append(taskIDs, id)
		}
	}
	if len(taskIDs) == 0 {
		return nil, &scheduler.PublishError{
			HTTPStatus: http.StatusBadRequest,
			Code:       "bad_request",
			Message:    "需要至少选择一个任务 taskIds",
		}
	}
	req.TaskIDs = taskIDs
	if strings.TrimSpace(req.Actor) == "" {
		req.Actor = "local-user"
	}

	// Idempotency receipt pre-check
	idemKey := strings.TrimSpace(req.IdempotencyKey)
	receiptKey := ""
	reqHash := publishReqHash(req, taskIDs)
	if idemKey != "" {
		receiptKey = "publish:" + req.WorkspaceID + ":" + idemKey
	}

	var baseReleaseID string
	var candidateSnap ReleaseSnapshot
	var preview map[string]any
	var candTasks map[string]model.ScheduledTask
	var reusedResp map[string]any
	var nextSeq int
	expectedDraftRevs := map[string]int{}

	// Phase 1: Validate & prepare immutable candidate snapshot inside a read-consistent tx (NO live mutation!).
	prepErr := o.Store.WithTx(ctx, func(tx *sql.Tx) error {
		if receiptKey != "" {
			rec, found, gerr := o.Store.GetPublishReceiptTx(ctx, tx, receiptKey)
			if gerr != nil {
				return gerr
			}
			if found {
				if rec.RequestHash != "" && rec.RequestHash != reqHash {
					return &scheduler.PublishError{
						HTTPStatus: http.StatusConflict,
						Code:       "idempotency_conflict",
						Message:    "幂等键已被不同的发布请求占用（任务范围或修订号不一致），请刷新预览并使用新的请求键",
					}
				}
				var obj map[string]any
				if err := json.Unmarshal([]byte(rec.ResponseJSON), &obj); err != nil {
					return err
				}
				obj["reused"] = true
				reusedResp = obj
				return nil
			}
		}

		st, err := o.Store.GetDagsterStateTx(ctx, tx, req.WorkspaceID)
		if err != nil {
			return err
		}
		baseReleaseID = st.ActiveReleaseID

		allTasks, err := o.Store.ListScheduledTasksTx(ctx, tx, req.WorkspaceID)
		if err != nil {
			return err
		}
		var conflicts []scheduler.PublishConflict
		_, candTasks, expectedDraftRevs, conflicts = candidateGraph(allTasks, taskIDs, seen, req, false)
		releaseTasks := []ReleaseTask{}
		seenOutputs := map[string]string{}
		if len(conflicts) > 0 {
			code := "publish_conflict"
			for _, c := range conflicts {
				if c.Code == "revision_required" || c.Code == "revision_conflict" || c.Code == "draft_conflict" {
					code = c.Code
					break
				}
			}
			return &scheduler.PublishError{
				HTTPStatus: http.StatusConflict,
				Code:       code,
				Message:    conflicts[0].Message,
				Conflicts:  conflicts,
			}
		}

		// Freeze every published task into the candidate release snapshot
		sortedIDs := make([]string, 0, len(candTasks))
		for id, tk := range candTasks {
			if tk.PublishedRevision > 0 || seen[id] {
				sortedIDs = append(sortedIDs, id)
			}
		}
		sort.Strings(sortedIDs)
		for _, id := range sortedIDs {
			tk := candTasks[id]
			outKey := strings.ToLower(strings.TrimSpace(tk.OutputName))
			if prev, dup := seenOutputs[outKey]; dup {
				return &scheduler.PublishError{
					HTTPStatus: http.StatusConflict,
					Code:       "writer_conflict",
					Message:    fmt.Sprintf("输出资产 %q 存在多个写入方（%s 与 %s）", tk.OutputName, prev, tk.Name),
				}
			}
			seenOutputs[outKey] = tk.Name
			rt, ferr := o.freezeTaskSnapshotTx(ctx, tx, req.WorkspaceID, tk)
			if ferr != nil {
				return &scheduler.PublishError{HTTPStatus: http.StatusUnprocessableEntity, Code: "resource_error", Message: ferr.Error()}
			}
			tk.PublishedDef = rt.FrozenDef
			candTasks[id] = tk
			releaseTasks = append(releaseTasks, rt)
		}

		// Compute human-readable diff using shared preview engine
		seq := 1
		var maxSeq int
		_ = tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM dagster_releases WHERE workspace_id=?`, req.WorkspaceID).Scan(&maxSeq)
		nextSeq = maxSeq + 1
		_ = seq

		candidateSnap = ReleaseSnapshot{
			ReleaseID:          store.NewID("rel"),
			WorkspaceID:        ws.ID,
			WorkspaceSlug:      ws.Slug,
			Seq:                nextSeq,
			Tasks:              releaseTasks,
			TestFailLoad:       opts.TestFailLoad,
			TestFailLoadReason: opts.TestFailLoadReason,
		}
		preview = map[string]any{"taskIds": taskIDs, "releaseId": candidateSnap.ReleaseID, "seq": nextSeq}
		return nil
	})
	if prepErr != nil {
		return nil, prepErr
	}
	if reusedResp != nil {
		// The receipt is written before the final reload. Re-read the persisted
		// state on replay so a pending release cannot appear active.
		if o.Enabled() {
			state, err := o.Store.GetDagsterState(ctx, ws.ID)
			if err != nil {
				return nil, err
			}
			reusedResp["dagsterLoadedReleaseId"] = state.LoadedReleaseID
			reusedResp["dagsterSyncStatus"] = "synced"
			if state.ActiveReleaseID != reusedResp["releaseId"] {
				reusedResp["dagsterSyncStatus"] = "superseded"
				reusedResp["dagsterSyncError"] = "该版本已被后续发布替代"
			} else if state.LoadedReleaseID != state.ActiveReleaseID || state.LastSyncError != "" {
				reusedResp["dagsterSyncStatus"] = "sync_pending"
				reusedResp["dagsterSyncError"] = state.LastSyncError
			}
		}
		return reusedResp, nil
	}

	snapBytes, _ := json.Marshal(candidateSnap)
	diffBytes, _ := json.Marshal(preview)
	candRec, err := o.Store.CreateDagsterRelease(ctx, store.DagsterRelease{
		ID:            candidateSnap.ReleaseID,
		WorkspaceID:   ws.ID,
		Seq:           nextSeq,
		Status:        "candidate",
		BaseReleaseID: baseReleaseID,
		Snapshot:      snapBytes,
		Diff:          diffBytes,
		Actor:         req.Actor,
	})
	if err != nil {
		return nil, err
	}

	// Phase 2: Candidate Load Probe on Dagster (WITHOUT exposing candidate schedules or mutating live release!)
	if o.Enabled() {
		if err := o.Store.SetDagsterPendingCandidate(ctx, ws.ID, candRec.ID); err != nil {
			return nil, err
		}
		_, reloadErr := o.Client.ReloadRepositoryLocation(ctx)
		// Clear pending pointer after probe
		_ = o.Store.SetDagsterPendingCandidate(ctx, ws.ID, "")
		probed, gerr := o.Store.GetDagsterRelease(ctx, candRec.ID)
		if reloadErr != nil {
			errMsg := fmt.Sprintf("Dagster 候选版本校验失败: %v", reloadErr)
			_ = o.Store.UpdateDagsterReleaseStatus(ctx, candRec.ID, "failed", false, errMsg)
			return nil, &scheduler.PublishError{HTTPStatus: http.StatusUnprocessableEntity, Code: "candidate_load_failed", Message: errMsg}
		}
		if gerr != nil || probed.Status != "probe_ok" {
			errMsg := "Dagster 候选版本未通过加载校验"
			if gerr == nil && probed.ProbeError != "" {
				errMsg = "Dagster 候选版本加载失败：" + probed.ProbeError
			}
			_ = o.Store.UpdateDagsterReleaseStatus(ctx, candRec.ID, "failed", false, errMsg)
			return nil, &scheduler.PublishError{HTTPStatus: http.StatusUnprocessableEntity, Code: "candidate_load_failed", Message: errMsg}
		}
	} else {
		// Offline/unit-test mode (no Dagster server): simulate clean candidate validation
		if opts.TestFailLoad {
			errMsg := opts.TestFailLoadReason
			if errMsg == "" {
				errMsg = "Simulated candidate release load failure"
			}
			_ = o.Store.UpdateDagsterReleaseStatus(ctx, candRec.ID, "failed", false, errMsg)
			return nil, &scheduler.PublishError{HTTPStatus: http.StatusUnprocessableEntity, Code: "candidate_load_failed", Message: "Dagster 候选版本加载失败：" + errMsg}
		}
		_ = o.Store.UpdateDagsterReleaseProbe(ctx, candRec.ID, true, "")
	}

	// Deterministic test barrier hook right before Phase 3 commit (D4 race test)
	if o.PublishProbeHook != nil {
		o.PublishProbeHook(ws.ID, candRec.ID)
	}

	// Phase 3: Atomic CAS commit in Studio SQLite (D4: re-verify schedule_revision & draft_revision AFTER probe!)
	var publishedTasks []model.ScheduledTask
	var resp map[string]any
	commitErr := o.Store.WithTx(ctx, func(tx *sql.Tx) error {
		st, err := o.Store.GetDagsterStateTx(ctx, tx, ws.ID)
		if err != nil {
			return err
		}
		if st.ActiveReleaseID != baseReleaseID {
			return &scheduler.PublishError{
				HTTPStatus: http.StatusConflict,
				Code:       "release_conflict",
				Message:    fmt.Sprintf("工作空间生效版本已变化（期望 %s，当前 %s），请刷新预览后重新发布", baseReleaseID, st.ActiveReleaseID),
			}
		}
		liveNowList, lerr := o.Store.ListScheduledTasksTx(ctx, tx, ws.ID)
		if lerr != nil {
			return lerr
		}
		liveNow := map[string]model.ScheduledTask{}
		for _, tk := range liveNowList {
			liveNow[tk.ID] = tk
		}
		pubItems := make([]map[string]any, 0, len(taskIDs))
		publishedTasks = make([]model.ScheduledTask, 0, len(taskIDs))
		for _, id := range taskIDs {
			curLive, ok := liveNow[id]
			if !ok {
				return &scheduler.PublishError{HTTPStatus: http.StatusConflict, Code: "not_found", Message: fmt.Sprintf("任务 %s 已被删除", id)}
			}
			expSched := req.ExpectedScheduleRevisions[id]
			expDraft := expectedDraftRevs[id]
			if req.ExpectedDraftRevisions[id] > 0 {
				expDraft = req.ExpectedDraftRevisions[id]
			}
			if curLive.ScheduleRevision != expSched || curLive.DraftRevision != expDraft {
				return &scheduler.PublishError{
					HTTPStatus: http.StatusConflict,
					Code:       "revision_conflict",
					Message:    fmt.Sprintf("任务「%s」在候选校验期间已被其他窗口修改（期望修订 %d/草稿 %d，当前 %d/%d），新草稿已保留，请刷新预览后重试", curLive.Name, expSched, expDraft, curLive.ScheduleRevision, curLive.DraftRevision),
				}
			}
			cand := candTasks[id]
			saved, uerr := o.Store.UpdateScheduledTaskPublishedCASTx(ctx, tx, cand, expSched, expDraft)
			if errors.Is(uerr, store.ErrConflict) {
				return &scheduler.PublishError{
					HTTPStatus: http.StatusConflict,
					Code:       "revision_conflict",
					Message:    fmt.Sprintf("任务「%s」修订冲突或输出名冲突，新草稿已保留，请刷新后重试", cand.Name),
				}
			}
			if uerr != nil {
				return uerr
			}
			saved.Dependencies = cand.Dependencies
			publishedTasks = append(publishedTasks, saved)
			pubItems = append(pubItems, map[string]any{
				"taskId": saved.ID, "name": saved.Name, "publishedRevision": saved.PublishedRevision,
				"scheduleRevision": saved.ScheduleRevision, "cron": saved.Cron, "timezone": saved.Timezone,
				"enabled": saved.Enabled, "releaseId": candRec.ID,
			})
		}
		if err := o.Store.MarkDagsterReleaseActiveTx(ctx, tx, ws.ID, candRec.ID); err != nil {
			return err
		}
		resp = map[string]any{
			"releaseId": candRec.ID,
			"seq":       nextSeq,
			"engine":    "dagster",
			"published": publishedTasks,
			"items":     pubItems,
			"count":     len(publishedTasks),
			"reused":    false,
		}
		if receiptKey != "" {
			rb, _ := json.Marshal(resp)
			if err := o.Store.SavePublishReceiptTx(ctx, tx, store.PublishReceipt{
				IdempotencyKey: receiptKey,
				WorkspaceID:    ws.ID,
				RequestHash:    reqHash,
				ResponseJSON:   string(rb),
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if commitErr != nil {
		_ = o.Store.UpdateDagsterReleaseStatus(ctx, candRec.ID, "failed", false, commitErr.Error())
		return nil, commitErr
	}

	// Phase 4: Activate committed release in Dagster & reconcile schedules (N05: never report synced unless loaded==target & zero warnings!).
	if o.Enabled() {
		var meta RepoMetadata
		var rerr error
		if o.AllowTestFaults && opts.TestFailFinalReload {
			rerr = fmt.Errorf("受控测试故障：最终重载连接中断（sync_pending）")
		} else {
			meta, rerr = o.Client.ReloadRepositoryLocation(ctx)
		}
		if rerr != nil {
			_ = o.Store.UpdateDagsterReleaseStatus(ctx, candRec.ID, "sync_pending", false, rerr.Error())
			_ = o.Store.SetDagsterLoaded(ctx, ws.ID, baseReleaseID, rerr.Error())
			resp["dagsterLoadedReleaseId"] = baseReleaseID
			resp["dagsterSyncStatus"] = "sync_pending"
			resp["dagsterSyncError"] = rerr.Error()
		} else {
			loadedID := meta.ReleaseIDs[ws.ID]
			if loadedID == "" {
				loadedID = meta.ReleaseID
			}
			if o.AllowTestFaults && opts.TestReturnStaleLoaded {
				loadedID = baseReleaseID
			}
			resp["dagsterLoadedReleaseId"] = loadedID
			// Reconcile schedule RUNNING/STOPPED state immediately (persists start_timestamp at publish time).
			var schedWarnings []string
			if o.AllowTestFaults && opts.TestFailScheduleToggle {
				schedWarnings = append(schedWarnings, "受控测试故障：调度启停状态同步失败")
			} else {
				for _, tk := range publishedTasks {
					if tk.ScheduleMode != "cron" {
						continue
					}
					sname := o.ScheduleNameFor(ws.Slug, tk.ID)
					if tk.Enabled {
						if serr := o.Client.StartSchedule(ctx, sname); serr != nil {
							slog.Warn("dagster startSchedule after publish failed", "schedule", sname, "err", serr)
							schedWarnings = append(schedWarnings, fmt.Sprintf("%s: %v", sname, serr))
						}
					} else {
						if serr := o.Client.StopSchedule(ctx, sname); serr != nil {
							slog.Warn("dagster stopSchedule after publish failed", "schedule", sname, "err", serr)
							schedWarnings = append(schedWarnings, fmt.Sprintf("%s: %v", sname, serr))
						}
					}
				}
			}
			if len(schedWarnings) > 0 {
				resp["scheduleSyncWarnings"] = schedWarnings
			}
			// N05: ONLY report 'synced' when loadedID matches committed target AND zero schedule warnings!
			if loadedID != candRec.ID || len(schedWarnings) > 0 {
				errMsg := fmt.Sprintf("Dagster 尚未完全同步目标版本（target=%s loaded=%s）", candRec.ID, loadedID)
				if len(schedWarnings) > 0 {
					errMsg += "；调度启停警告: " + strings.Join(schedWarnings, "; ")
				}
				_ = o.Store.SetDagsterLoaded(ctx, ws.ID, loadedID, errMsg)
				_ = o.Store.UpdateDagsterReleaseStatus(ctx, candRec.ID, "sync_pending", false, errMsg)
				resp["dagsterSyncStatus"] = "sync_pending"
				resp["dagsterSyncError"] = errMsg
			} else {
				_ = o.Store.SetDagsterLoaded(ctx, ws.ID, loadedID, "")
				_ = o.Store.UpdateDagsterReleaseStatus(ctx, candRec.ID, "active", true, "")
				resp["dagsterSyncStatus"] = "synced"
			}
		}
	}

	if o.Audit != nil {
		o.Audit(ws.ID, "publish", "info", req.Actor, "dagster_release_publish", candRec.ID, 0, fmt.Sprintf("seq=%d tasks=%d", nextSeq, len(publishedTasks)))
	}
	return resp, nil
}

func publishReqHash(req scheduler.PublishRequest, taskIDs []string) string {
	sorted := append([]string(nil), taskIDs...)
	sort.Strings(sorted)
	type pair struct {
		ID       string `json:"id"`
		SchedRev int    `json:"schedRev"`
		DraftRev int    `json:"draftRev"`
	}
	pairs := make([]pair, 0, len(sorted))
	for _, id := range sorted {
		pairs = append(pairs, pair{ID: id, SchedRev: req.ExpectedScheduleRevisions[id], DraftRev: req.ExpectedDraftRevisions[id]})
	}
	b, _ := json.Marshal(struct {
		WS    string `json:"ws"`
		Tasks []pair `json:"tasks"`
	}{WS: req.WorkspaceID, Tasks: pairs})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// SetTaskEnabled toggles ONLY runtime enabled state & Dagster schedule (NEVER publishes draft!).
func (o *Orchestrator) SetTaskEnabled(ctx context.Context, wsID, taskID string, enabled bool, expectedRev int) (model.ScheduledTask, error) {
	ws, err := o.Store.GetWorkspace(ctx, wsID)
	if err != nil {
		return model.ScheduledTask{}, err
	}
	saved, err := o.Store.SetScheduledTaskEnabled(ctx, wsID, taskID, enabled, expectedRev)
	if err != nil {
		return saved, err
	}
	if o.Enabled() && saved.PublishedRevision > 0 && saved.ScheduleMode == "cron" {
		sname := o.ScheduleNameFor(ws.Slug, saved.ID)
		if enabled {
			if serr := o.Client.StartSchedule(ctx, sname); serr != nil {
				slog.Warn("dagster startSchedule failed", "schedule", sname, "err", serr)
			}
		} else {
			if serr := o.Client.StopSchedule(ctx, sname); serr != nil {
				slog.Warn("dagster stopSchedule failed", "schedule", sname, "err", serr)
			}
		}
	}
	return saved, nil
}

// ExecuteRequest is sent by Dagster OSS asset functions to execute ONE node via Studio's real dlt/dbt/DuckLake path.
type ExecuteRequest struct {
	ReleaseID            string            `json:"releaseId"`
	WorkspaceID          string            `json:"workspaceId"`
	TaskID               string            `json:"taskId"`
	TaskRevision         int               `json:"taskRevision"`
	DagsterRunID         string            `json:"dagsterRunId"`
	LogicalPeriod        string            `json:"logicalPeriod"`
	BizDate              string            `json:"bizDate"`
	Timezone             string            `json:"timezone"`
	TriggerKind          string            `json:"triggerKind"`
	ManualMode           string            `json:"manualMode"`
	SourceExecKey        string            `json:"sourceExecKey"`
	ExecKey              string            `json:"execKey"`
	Attempt              int               `json:"attempt"`
	BoundInputs          map[string]string `json:"boundInputs"`
	ReadExistingAssetIDs []string          `json:"readExistingAssetIds"`
	TestFault            string            `json:"testFault"`
}

type ExecuteResponse struct {
	OK              bool             `json:"ok"`
	Reused          bool             `json:"reused,omitempty"`
	ExecKey         string           `json:"execKey"`
	ReleaseID       string           `json:"releaseId"`
	TaskID          string           `json:"taskId"`
	OutputAssetID   string           `json:"outputAssetId,omitempty"`
	OutputVersionID string           `json:"outputVersionId,omitempty"`
	Outputs         []map[string]any `json:"outputs,omitempty"`
	RowCount        int64            `json:"rowCount"`
	NoNewVersion    bool             `json:"noNewVersion,omitempty"`
	BizDate         string           `json:"bizDate,omitempty"`
	BatchID         string           `json:"batchId,omitempty"`
	DurationMs      int64            `json:"durationMs"`
	LogText         string           `json:"logText,omitempty"`
	Error           string           `json:"error,omitempty"`
}

// ExecuteNode executes a single node strictly from the immutable release snapshot (Rule 2, 3, 5).
// Does NOT retry internally — Dagster owns retries!
// Returns already-committed output immediately if exec_key already succeeded (covers commit-then-lost-response!).
func (o *Orchestrator) ExecuteNode(ctx context.Context, req ExecuteRequest) ExecuteResponse {
	start := time.Now()
	enteredAt := start.UTC().Format(time.RFC3339)
	execKey := strings.TrimSpace(req.ExecKey)
	if execKey == "" {
		execKey = fmt.Sprintf("run:%s:%s:%s", req.WorkspaceID, req.DagsterRunID, req.TaskID)
	}
	if req.Attempt <= 0 {
		req.Attempt = 1
	}

	// Rule 5: Check committed ledger FIRST before touching source or DuckLake!
	existing, gerr := o.Store.GetDagsterExecution(ctx, execKey)
	if gerr == nil && existing.Status == "success" {
		// A real Dagster reexecution can reuse a committed business result (for
		// example after a lost HTTP response). Keep that run in the attempt
		// ledger even though no data is written again.
		if req.DagsterRunID != "" && req.DagsterRunID != existing.DagsterRunID {
			if attempt, aerr := o.Store.StartDagsterExecutionAttempt(ctx, store.DagsterExecutionAttempt{
				ExecKey: execKey, DagsterRunID: req.DagsterRunID, WorkspaceID: req.WorkspaceID,
				TaskID: existing.TaskID, StartedAt: enteredAt,
			}, req.Attempt); aerr == nil && attempt > 0 {
				_ = o.Store.FinishDagsterExecutionAttempt(ctx, execKey, req.DagsterRunID,
					"success", "", existing.OutputVersionID, existing.RowCount)
			}
		}
		return ExecuteResponse{
			OK:              true,
			Reused:          true,
			ExecKey:         execKey,
			ReleaseID:       existing.ReleaseID,
			TaskID:          existing.TaskID,
			OutputAssetID:   existing.OutputAssetID,
			OutputVersionID: existing.OutputVersionID,
			RowCount:        existing.RowCount,
			NoNewVersion:    existing.NoNewVersion,
			BizDate:         existing.BizDate,
			BatchID:         existing.BatchID,
			DurationMs:      existing.DurationMs,
			LogText:         existing.LogText + "\n[idempotent] 检测到该执行键已正式提交，直接返回已有产出，未重复写入。",
		}
	}

	// Test fault hook (only active when ADS_ENABLE_TEST_FAULTS=1 in isolated test environments — D15)
	if req.TestFault != "" && o.AllowTestFaults && (req.TestFault == "fail_node:"+req.TaskID || req.TestFault == "fail_all") {
		msg := "受控测试故障注入：节点执行失败（未推进正式水位）"
		_ = o.Store.UpsertDagsterExecution(ctx, store.DagsterExecution{
			ExecKey: execKey, WorkspaceID: req.WorkspaceID, ReleaseID: req.ReleaseID,
			TaskID: req.TaskID, TaskRevision: req.TaskRevision, DagsterRunID: req.DagsterRunID,
			LogicalPeriod: req.LogicalPeriod, BizDate: req.BizDate, Timezone: req.Timezone,
			TriggerKind: req.TriggerKind, SourceExecKey: req.SourceExecKey, Attempt: req.Attempt,
			Status: "failed", Error: msg, StartedAt: model.NowISO(), FinishedAt: model.NowISO(),
			DurationMs: time.Since(start).Milliseconds(),
		})
		return ExecuteResponse{OK: false, ExecKey: execKey, ReleaseID: req.ReleaseID, TaskID: req.TaskID, Error: msg}
	}

	// D2: Re-check live enabled state right before executing scheduled (non-manual) runs!
	if req.TriggerKind == "schedule" {
		if liveTask, lerr := o.Store.GetScheduledTask(ctx, req.WorkspaceID, req.TaskID); lerr == nil && !liveTask.Enabled {
			msg := fmt.Sprintf("任务「%s」已暂停，跳过已排队的自动执行（未写入正式数据）", liveTask.Name)
			_ = o.Store.UpsertDagsterExecution(ctx, store.DagsterExecution{
				ExecKey: execKey, WorkspaceID: req.WorkspaceID, ReleaseID: req.ReleaseID,
				TaskID: req.TaskID, TaskName: liveTask.Name, TaskKind: liveTask.Kind,
				TaskRevision: req.TaskRevision, DagsterRunID: req.DagsterRunID,
				LogicalPeriod: req.LogicalPeriod, BizDate: req.BizDate, Timezone: req.Timezone,
				TriggerKind: req.TriggerKind, SourceExecKey: req.SourceExecKey, Attempt: req.Attempt,
				Status: "failed", Error: msg, StartedAt: model.NowISO(), FinishedAt: model.NowISO(),
				DurationMs: time.Since(start).Milliseconds(),
			})
			return ExecuteResponse{OK: false, ExecKey: execKey, ReleaseID: req.ReleaseID, TaskID: req.TaskID, Error: msg}
		}
	}

	// Load FROZEN task definition from the immutable dagster_releases snapshot (NEVER draft!).
	var frozenSnap *ReleaseSnapshot
	var frozenTask *ReleaseTask
	if req.ReleaseID != "" {
		rel, rerr := o.Store.GetDagsterRelease(ctx, req.ReleaseID)
		if rerr != nil {
			return ExecuteResponse{OK: false, ExecKey: execKey, Error: fmt.Sprintf("找不到发布快照 %s: %v", req.ReleaseID, rerr)}
		}
		var snap ReleaseSnapshot
		if uerr := json.Unmarshal(rel.Snapshot, &snap); uerr != nil {
			return ExecuteResponse{OK: false, ExecKey: execKey, Error: "发布快照 JSON 损坏: " + uerr.Error()}
		}
		frozenSnap = &snap
		for i := range snap.Tasks {
			if snap.Tasks[i].TaskID == req.TaskID {
				frozenTask = &snap.Tasks[i]
				break
			}
		}
	}
	if frozenTask == nil {
		return ExecuteResponse{OK: false, ExecKey: execKey, Error: fmt.Sprintf("发布快照 %s 中找不到任务 %s", req.ReleaseID, req.TaskID)}
	}

	// Scenario 03 gated hold hook: fires strictly AFTER resolving boundInputs and BEFORE acquiring workspace write lock!
	if o.AllowTestFaults {
		boundSnap := map[string]string{}
		for k, v := range req.BoundInputs {
			boundSnap[k] = v
		}
		o.matchAndWaitTestHook(ctx, "hold_before_write_lock", req.TaskID, req.LogicalPeriod, map[string]any{
			"boundAt":     time.Now().UTC().Format(time.RFC3339Nano),
			"runId":       req.DagsterRunID,
			"execKey":     execKey,
			"boundInputs": boundSnap,
		})
	}

	// Serialize DuckLake writes per workspace (lightweight single-node protection).
	wmu := o.workspaceWriteLock(req.WorkspaceID)
	wmu.Lock()
	defer wmu.Unlock()

	// R10: Re-check committed ledger INSIDE the workspace write lock so concurrent
	// Schedule + Sensor invocations on the same exec_key commit at most once.
	if again, aerr := o.Store.GetDagsterExecution(ctx, execKey); aerr == nil && again.Status == "success" {
		return ExecuteResponse{
			OK:              true,
			Reused:          true,
			ExecKey:         execKey,
			ReleaseID:       again.ReleaseID,
			TaskID:          again.TaskID,
			OutputAssetID:   again.OutputAssetID,
			OutputVersionID: again.OutputVersionID,
			RowCount:        again.RowCount,
			NoNewVersion:    again.NoNewVersion,
			BizDate:         again.BizDate,
			BatchID:         again.BatchID,
			DurationMs:      again.DurationMs,
			LogText:         again.LogText + "\n[idempotent] 并发执行键已完成正式提交，直接复用已有产出。",
		}
	}

	// Resolve bound inputs (exact upstream assetId -> versionId) + explicit read_existing assets.
	boundInputs := map[string]string{}
	for k, v := range req.BoundInputs {
		if k != "" && v != "" {
			boundInputs[k] = v
		}
	}
	for _, aid := range req.ReadExistingAssetIDs {
		if aid == "" {
			continue
		}
		if _, already := boundInputs[aid]; already {
			continue
		}
		a, aerr := o.Store.GetAsset(ctx, req.WorkspaceID, aid)
		if aerr != nil || a.CurrentVersionID == "" {
			return ExecuteResponse{OK: false, ExecKey: execKey, Error: fmt.Sprintf("读取已有依赖资产 %s 失败或尚无可用版本", aid)}
		}
		boundInputs[aid] = a.CurrentVersionID
	}
	// Resolve same_cycle/read_existing dependencies whose upstreamAssetId was empty at publish time
	// (e.g., A -> B published before A's first materialization) when running in use_existing mode.
	if req.ManualMode == "use_existing" && frozenTask != nil && len(frozenTask.Dependencies) > 0 {
		var allAssets []model.Asset
		loadedAssets := false
		for _, d := range frozenTask.Dependencies {
			if d.Ignored || (d.DepType != "same_cycle" && d.DepType != "read_existing") {
				continue
			}
			aid := strings.TrimSpace(d.UpstreamAssetID)
			if aid != "" {
				if _, already := boundInputs[aid]; already {
					continue
				}
				if a, aerr := o.Store.GetAsset(ctx, req.WorkspaceID, aid); aerr == nil && a.CurrentVersionID != "" {
					boundInputs[aid] = a.CurrentVersionID
					continue
				}
			}
			if !loadedAssets {
				allAssets, _ = o.Store.ListAssets(ctx, req.WorkspaceID)
				loadedAssets = true
			}
			var upTask *ReleaseTask
			if frozenSnap != nil && d.UpstreamTaskID != "" {
				for i := range frozenSnap.Tasks {
					if frozenSnap.Tasks[i].TaskID == d.UpstreamTaskID {
						upTask = &frozenSnap.Tasks[i]
						break
					}
				}
			}
			wantName := strings.TrimSpace(d.UpstreamOutputName)
			if idx := strings.LastIndex(wantName, "."); idx >= 0 {
				wantName = wantName[idx+1:]
			}
			matched := false
			for _, a := range allAssets {
				if a.CurrentVersionID == "" {
					continue
				}
				if (upTask != nil && upTask.Kind == "sync" && upTask.RefID != "" && a.SourceJobID == upTask.RefID) ||
					(upTask != nil && upTask.Kind == "model" && upTask.RefID != "" && a.ModelID == upTask.RefID) ||
					(wantName != "" && a.Name == wantName) {
					if _, already := boundInputs[a.ID]; !already {
						boundInputs[a.ID] = a.CurrentVersionID
					}
					matched = true
					break
				}
			}
			if !matched {
				label := d.UpstreamOutputName
				if label == "" {
					label = d.UpstreamTaskID
				}
				return ExecuteResponse{OK: false, ExecKey: execKey, Error: fmt.Sprintf("读取已有依赖资产「%s」失败或尚无可用版本", label)}
			}
		}
	}

	// Pin starting watermark/assetId on first attempt (preserved across retries!).
	hasStart := gerr == nil && existing.HasStartState
	startWM := ""
	startAsset := ""
	if hasStart {
		startWM = existing.StartWatermark
		startAsset = existing.StartAssetID
	} else if frozenTask.Kind == "sync" {
		if live, lerr := o.Store.GetSyncJob(ctx, req.WorkspaceID, frozenTask.RefID); lerr == nil {
			startWM = live.ConfirmedWatermark
			startAsset = live.CurrentAssetID
			hasStart = true
		}
	}

	boundJSON, _ := json.Marshal(boundInputs)
	rec := store.DagsterExecution{
		ExecKey: execKey, WorkspaceID: req.WorkspaceID, ReleaseID: req.ReleaseID,
		TaskID: frozenTask.TaskID, TaskName: frozenTask.Name, TaskKind: frozenTask.Kind,
		TaskRevision: frozenTask.PublishedRevision, DagsterRunID: req.DagsterRunID,
		LogicalPeriod: req.LogicalPeriod, BizDate: req.BizDate, Timezone: frozenTask.Timezone,
		TriggerKind: req.TriggerKind, SourceExecKey: req.SourceExecKey, Attempt: req.Attempt,
		Status: "running", HasStartState: hasStart, StartWatermark: startWM, StartAssetID: startAsset,
		BoundInputs: boundJSON, StartedAt: enteredAt,
	}
	// P1-05: preserve every real Dagster run attempt separately. The business
	// execution row (exec_key) stays unique; a reexecution/new run increments
	// the attempt chain and never masquerades as a second business execution.
	if attempt, aerr := o.Store.StartDagsterExecutionAttempt(ctx, store.DagsterExecutionAttempt{
		ExecKey: execKey, DagsterRunID: req.DagsterRunID, WorkspaceID: req.WorkspaceID,
		TaskID: frozenTask.TaskID, StartedAt: enteredAt,
	}, req.Attempt); aerr == nil && attempt > 0 {
		rec.Attempt = attempt
		req.Attempt = attempt
	}
	_ = o.Store.UpsertDagsterExecution(ctx, rec)

	// Build RunContext strictly from logicalPeriod/bizDate/timezone (never wall clock!).
	plannedUTC := time.Now().UTC().Truncate(time.Minute)
	if req.LogicalPeriod != "" {
		tzName := frozenTask.Timezone
		if tzName == "" {
			tzName = "Asia/Shanghai"
		}
		loc, lerr := time.LoadLocation(tzName)
		if lerr != nil {
			loc = time.UTC
		}
		if t, perr := time.ParseInLocation("2006-01-02-15:04", req.LogicalPeriod, loc); perr == nil {
			plannedUTC = t.UTC()
		} else if t, perr := time.ParseInLocation("2006-01-02", req.LogicalPeriod, loc); perr == nil {
			plannedUTC = t.UTC()
		}
	}
	rc, _ := syncfilter.BuildRunContextWithPeriod(plannedUTC, frozenTask.Timezone, req.BizDate, frozenTask.BizDateOffsetDays, req.LogicalPeriod)

	// One business execution keeps one stable staging/publication run key across
	// all real Dagster attempts. Attempts are recorded separately in
	// dagster_execution_attempts; changing runKey here would create a second
	// pending publication instead of resuming the interrupted one.
	runKey := fmt.Sprintf("dg-%s", SanitizeIdent(execKey))
	if len(runKey) > 90 {
		sum := sha256.Sum256([]byte(execKey))
		runKey = fmt.Sprintf("dg-%s", hex.EncodeToString(sum[:12]))
	}

	var outAssetID, outVerID, batchID, logText string
	var rowCount int64
	var noNew bool
	var execErr error

	secretDir := o.SecretDir
	if secretDir == "" {
		secretDir = o.DataDir
	}

	switch frozenTask.Kind {
	case "sync":
		var frozenJob model.SyncJob
		if err := json.Unmarshal(frozenTask.FrozenDef, &frozenJob); err != nil {
			execErr = fmt.Errorf("已发布同步定义损坏: %w", err)
			break
		}
		if hasStart {
			frozenJob.ConfirmedWatermark = startWM
			frozenJob.CurrentAssetID = startAsset
		}
		r := &syncpkg.Runner{
			Store: o.Store, Engine: o.SQLEngine, DataDir: o.DataDir, SecretDir: secretDir, DuckLake: o.DuckLake,
			Snapshot: &frozenJob, PinRuntimeState: hasStart, RunContext: &rc, LogicalPeriod: req.LogicalPeriod,
		}
		if o.AllowTestFaults {
			r.BeforeCommitHook = func(stage string) {
				o.matchAndWaitTestHook(ctx, stage, req.TaskID, req.LogicalPeriod, map[string]any{
					"runId":   req.DagsterRunID,
					"execKey": execKey,
					"phase":   stage,
				})
			}
		}
		runCtx := ctx
		// Fault injection is a one-time first-attempt action. A Dagster
		// reexecution inherits the original run tags, but must not be held
		// again; otherwise recovery would never be able to resume the pending
		// DuckLake publication.
		if o.AllowTestFaults && req.TestFault == "hold_sync_writing" && gerr != nil {
			holdDir := filepath.Join(o.DataDir, "test-faults", SanitizeIdent(execKey))
			if mkerr := os.MkdirAll(holdDir, 0o700); mkerr == nil {
				runCtx = ducklake.WithTestHold(runCtx, "sync_writing", holdDir)
			}
		}
		outcome, err := r.Run(runCtx, req.WorkspaceID, frozenTask.RefID, runKey)
		batchID = outcome.Batch.ID
		logText = outcome.Batch.LogText
		if err != nil {
			execErr = err
			break
		}
		if outcome.Asset != nil {
			outAssetID = outcome.Asset.ID
		}
		if outcome.Version != nil {
			outVerID = outcome.Version.ID
			rowCount = outcome.Version.RowCount
		} else if outcome.Batch.RowCount > 0 {
			rowCount = outcome.Batch.RowCount
		}
		noNew = outcome.NoNewVersion

	case "model":
		var frozenModel model.SqlModel
		if err := json.Unmarshal(frozenTask.FrozenDef, &frozenModel); err != nil {
			execErr = fmt.Errorf("已发布模型定义损坏: %w", err)
			break
		}
		allModels, _ := o.Store.ListModels(ctx, req.WorkspaceID)
		r := &models.Runner{
			Store: o.Store, Engine: o.SQLEngine, DataDir: o.DataDir, DuckLake: o.DuckLake,
			InputVersions: boundInputs, BizDate: rc.BizDate, LogicalPeriod: req.LogicalPeriod,
			Timezone: rc.Timezone, PeriodStart: rc.PeriodStart, PeriodEnd: rc.PeriodEnd,
		}
		if o.AllowTestFaults {
			r.BeforeCommitHook = func(stage string) {
				o.matchAndWaitTestHook(ctx, stage, req.TaskID, req.LogicalPeriod, map[string]any{
					"runId":   req.DagsterRunID,
					"execKey": execKey,
					"phase":   stage,
				})
			}
		}
		build, err := r.BuildWithModels(ctx, req.WorkspaceID, frozenModel, allModels, runKey)
		logText = build.LogText
		if err != nil {
			execErr = err
			break
		}
		if a, aerr := o.Store.FindAssetByModelID(ctx, req.WorkspaceID, frozenModel.ID); aerr == nil {
			outAssetID = a.ID
			if v, ok := build.PublishedVersionIDs["asset:"+a.ID]; ok {
				outVerID = v
			} else if v, ok := build.PublishedVersionIDs[a.ID]; ok {
				outVerID = v
			} else {
				outVerID = a.CurrentVersionID
			}
			if outVerID != "" {
				if ver, verr := o.Store.GetAssetVersion(ctx, outVerID); verr == nil {
					rowCount = ver.RowCount
				}
			} else {
				rowCount = a.RowCount
			}
		}

	default:
		execErr = fmt.Errorf("不支持的任务类型 %q", frozenTask.Kind)
	}

	dur := time.Since(start).Milliseconds()
	rec.DurationMs = dur
	rec.FinishedAt = model.NowISO()
	rec.BatchID = batchID
	rec.LogText = logText
	rec.OutputAssetID = outAssetID
	rec.OutputVersionID = outVerID
	rec.RowCount = rowCount
	rec.NoNewVersion = noNew

	if execErr != nil {
		rec.Status = "failed"
		rec.Error = execErr.Error()
		_ = o.Store.FinishDagsterExecutionAttempt(context.Background(), execKey, req.DagsterRunID, "failed", rec.Error, outVerID, rowCount)
		_ = o.Store.UpsertDagsterExecution(context.Background(), rec)
		if o.Notify != nil {
			o.Notify(req.WorkspaceID, "dagster_execution", rec)
		}
		return ExecuteResponse{
			OK: false, ExecKey: execKey, ReleaseID: req.ReleaseID, TaskID: frozenTask.TaskID,
			BatchID: batchID, DurationMs: dur, LogText: logText, Error: execErr.Error(),
		}
	}

	// D1: Mark historical execution accurately when target asset already has a newer formal logical period.
	if outAssetID != "" && req.LogicalPeriod != "" {
		curP := o.Store.GetAssetCurrentLogicalPeriod(ctx, req.WorkspaceID, outAssetID)
		if curP != "" && req.LogicalPeriod < curP {
			rec.IsHistorical = true
		}
	}
	outs, _ := json.Marshal([]map[string]any{{
		"outputId": frozenTask.OutputID, "assetId": outAssetID, "versionId": outVerID,
		"rowCount": rowCount, "noNewVersion": noNew, "isHistorical": rec.IsHistorical,
	}})
	rec.Outputs = outs
	rec.Status = "success"
	rec.Error = ""
	_ = o.Store.FinishDagsterExecutionAttempt(context.Background(), execKey, req.DagsterRunID, "success", "", outVerID, rowCount)
	_ = o.Store.UpsertDagsterExecution(context.Background(), rec)
	if o.Notify != nil {
		o.Notify(req.WorkspaceID, "dagster_execution", rec)
	}

	// Simulate response lost AFTER formal commit for Scenario 06 idempotency verification (D15 gated)
	if o.AllowTestFaults && req.TestFault == "drop_response_after_commit:"+req.TaskID {
		return ExecuteResponse{
			OK: false, ExecKey: execKey, ReleaseID: req.ReleaseID, TaskID: frozenTask.TaskID,
			Error: "受控测试故障：正式数据已提交但响应丢失（重试必须复用已提交产出）",
		}
	}

	return ExecuteResponse{
		OK:              true,
		ExecKey:         execKey,
		ReleaseID:       req.ReleaseID,
		TaskID:          frozenTask.TaskID,
		OutputAssetID:   outAssetID,
		OutputVersionID: outVerID,
		Outputs: []map[string]any{{
			"outputId": frozenTask.OutputID, "assetId": outAssetID, "versionId": outVerID,
			"rowCount": rowCount, "noNewVersion": noNew,
		}},
		RowCount:     rowCount,
		NoNewVersion: noNew,
		BizDate:      rc.BizDate,
		BatchID:      batchID,
		DurationMs:   dur,
		LogText:      logText,
	}
}

// ResolveLogicalPeriod resolves canonical (logicalPeriod, bizDate, frequency, timezone, plannedAtUtc, plannedAtLocal)
// for a task. Implements Rule 1 & R05:
//   - Hourly default (neither logicalPeriod nor bizDate supplied): most recent due firing window <= now in task timezone.
//   - Hourly date-only (bizDate set, logicalPeriod empty): REJECTED with 422 (never silently folds to 00:00!).
//   - Daily default: now + bizDateOffsetDays (no double T-1 subtraction).
func ResolveLogicalPeriod(task model.ScheduledTask, bizDate, logicalPeriod string, now time.Time) (pk, bd, freq, tzName, plannedUTC, plannedLocal string, err error) {
	freq = InferFrequency(task.ScheduleMode, task.Cron)
	tzName = strings.TrimSpace(task.Timezone)
	if tzName == "" {
		tzName = "Asia/Shanghai"
	}
	loc, lerr := time.LoadLocation(tzName)
	if lerr != nil || loc == nil {
		loc = time.UTC
		tzName = "UTC"
	}
	pk = strings.TrimSpace(logicalPeriod)
	bd = strings.TrimSpace(bizDate)
	nowLocal := now.In(loc)

	if freq == "hourly" {
		if pk == "" && bd != "" {
			return "", "", freq, tzName, "", "", &scheduler.PublishError{
				HTTPStatus: http.StatusUnprocessableEntity,
				Code:       "logical_period_required",
				Message:    fmt.Sprintf("小时任务「%s」必须显式指定小时分区 logicalPeriod（例如 %s-08:00），禁止仅指定日期避免静默落到 00:00", task.Name, bd),
			}
		}
		if pk == "" {
			// Default to most recent due firing window <= nowLocal (R05: 08:10 for :15 -> 07:00; 08:16 -> 08:00; 00:10 -> prev day 23:00).
			var chosen time.Time
			if sched, serr := wfspec.ParseCron(task.Cron); serr == nil {
				cursor := nowLocal.Add(-2 * time.Hour).Truncate(time.Minute)
				for i := 0; i < 200; i++ {
					next := sched.Next(cursor)
					if next.IsZero() || next.After(nowLocal) {
						break
					}
					chosen = next
					cursor = next
				}
			}
			if chosen.IsZero() {
				chosen = nowLocal.Add(-1 * time.Hour)
			}
			pk = chosen.In(loc).Format("2006-01-02-15:00")
			plannedUTC = chosen.UTC().Truncate(time.Minute).Format(time.RFC3339)
			plannedLocal = chosen.In(loc).Format("2006-01-02 15:04")
		} else {
			tParsed, perr := time.ParseInLocation("2006-01-02-15:04", pk, loc)
			if perr != nil {
				return "", "", freq, tzName, "", "", &scheduler.PublishError{
					HTTPStatus: http.StatusUnprocessableEntity,
					Code:       "invalid_logical_period",
					Message:    fmt.Sprintf("小时分区格式无效：%q，应为 YYYY-MM-DD-HH:00", pk),
				}
			}
			// N03: Reject non-zero minutes (NEVER silently truncate :37 to :00!).
			if tParsed.Minute() != 0 {
				return "", "", freq, tzName, "", "", &scheduler.PublishError{
					HTTPStatus: http.StatusUnprocessableEntity,
					Code:       "invalid_logical_period",
					Message:    fmt.Sprintf("小时分区分钟必须为 00（收到 %q），请勿传入非整点小时键", pk),
				}
			}
			pk = tParsed.Format("2006-01-02-15:00")
			// N03: Compute actual cron firing minute inside that hour (e.g. :55 -> 08:55, NOT 08:00!).
			fireTime := tParsed
			if sched, serr := wfspec.ParseCron(task.Cron); serr == nil {
				cand := sched.Next(tParsed.Add(-time.Second))
				if !cand.IsZero() && cand.Before(tParsed.Add(time.Hour)) {
					fireTime = cand
				}
			}
			plannedUTC = fireTime.UTC().Truncate(time.Minute).Format(time.RFC3339)
			plannedLocal = fireTime.In(loc).Format("2006-01-02 15:04")
		}
		// N03: Reject bizDate conflicting with logicalPeriod + bizDateOffsetDays (while allowing valid T-1 offsets!).
		hourBase, _ := time.ParseInLocation("2006-01-02-15:04", pk, loc)
		expectedBD := hourBase.AddDate(0, 0, task.BizDateOffsetDays).Format("2006-01-02")
		if bd != "" && bd != expectedBD {
			return "", "", freq, tzName, "", "", &scheduler.PublishError{
				HTTPStatus: http.StatusUnprocessableEntity,
				Code:       "biz_date_conflict",
				Message:    fmt.Sprintf("业务日 %s 与小时分区 %s（偏移 %d 天，应为 %s）冲突", bd, pk, task.BizDateOffsetDays, expectedBD),
			}
		}
		if bd == "" {
			bd = expectedBD
		}
		return pk, bd, freq, tzName, plannedUTC, plannedLocal, nil
	}

	if freq == "daily" {
		if pk == "" && bd != "" {
			pk = bd
		} else if pk == "" {
			pk = nowLocal.AddDate(0, 0, task.BizDateOffsetDays).Format("2006-01-02")
		}
		if bd == "" {
			bd = pk
		}
		if tParsed, perr := time.ParseInLocation("2006-01-02", pk, loc); perr == nil {
			plannedUTC = tParsed.UTC().Format(time.RFC3339)
			plannedLocal = tParsed.Format("2006-01-02")
		} else {
			return "", "", freq, tzName, "", "", &scheduler.PublishError{
				HTTPStatus: http.StatusUnprocessableEntity,
				Code:       "invalid_logical_period",
				Message:    fmt.Sprintf("日分区格式无效：%q，应为 YYYY-MM-DD", pk),
			}
		}
		return pk, bd, freq, tzName, plannedUTC, plannedLocal, nil
	}

	// manual frequency
	if bd == "" {
		bd = nowLocal.Format("2006-01-02")
	}
	if pk == "" {
		pk = bd
	}
	return pk, bd, freq, tzName, "", "", nil
}

// The manual API carries one logicalPeriod for the whole selection. Never
// infer a daily and hourly partition independently when the period is empty.
func validateManualSelection(byID map[string]model.ScheduledTask, inSet map[string]bool) error {
	var hourly, daily bool
	for id := range inSet {
		t := byID[id]
		switch InferFrequency(t.ScheduleMode, t.Cron) {
		case "hourly":
			hourly = true
		case "daily":
			daily = true
		}
	}
	if hourly && daily {
		return &scheduler.PublishError{HTTPStatus: http.StatusUnprocessableEntity, Code: "mixed_frequency", Message: "日任务和小时任务的分区不同，请分别运行"}
	}
	return nil
}

// PreviewManualRun computes a Dagster-consistent manual run preview (R05/R07),
// sharing the exact logicalPeriod validation, deduplication, and upstream binding warnings as LaunchManualRun.
func (o *Orchestrator) PreviewManualRun(ctx context.Context, wsID string, taskIDs []string, bizDate, logicalPeriod, mode string) (map[string]any, error) {
	allTasks, err := o.Store.ListScheduledTasks(ctx, wsID)
	if err != nil {
		return nil, err
	}
	byID := map[string]model.ScheduledTask{}
	for _, t := range allTasks {
		byID[t.ID] = t
	}
	if mode == "" {
		mode = "default"
	}
	includeUp := mode == "with_upstream"

	inSet := map[string]bool{}
	order := []string{}
	var mark func(id string) error
	mark = func(id string) error {
		tk, ok := byID[id]
		if !ok {
			return fmt.Errorf("任务 %s 不存在", id)
		}
		if tk.PublishedRevision <= 0 {
			return fmt.Errorf("任务「%s」尚未发布", tk.Name)
		}
		if inSet[id] {
			return nil
		}
		inSet[id] = true
		if includeUp {
			for _, d := range tk.Dependencies {
				if !d.Ignored && d.DepType == "same_cycle" && d.UpstreamTaskID != "" {
					if err := mark(d.UpstreamTaskID); err != nil {
						return err
					}
				}
			}
		}
		order = append(order, id)
		return nil
	}
	targetSet := map[string]bool{}
	for _, raw := range taskIDs {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		targetSet[id] = true
		if err := mark(id); err != nil {
			return nil, err
		}
	}
	if len(order) == 0 {
		return nil, fmt.Errorf("taskIds 不能为空")
	}

	if err := validateManualSelection(byID, inSet); err != nil {
		return nil, err
	}
	now := time.Now()
	firstTask := byID[order[0]]
	pk, bd, freq, tzName, plannedUTC, plannedLocal, rerr := ResolveLogicalPeriod(firstTask, bizDate, logicalPeriod, now)
	if rerr != nil {
		return nil, rerr
	}

	items := make([]map[string]any, 0, len(order))
	sharedUpstreams := []string{}
	warnings := []string{}
	missing := []map[string]any{}

	for _, id := range order {
		tk := byID[id]
		role := "target"
		if !targetSet[id] {
			role = "upstream"
			sharedUpstreams = append(sharedUpstreams, id)
		}
		// N06: Never silently swallow ResolveLogicalPeriod errors for secondary tasks!
		tpk, tbd, _, ttz, tPlannedUTC, tPlannedLocal, terr := ResolveLogicalPeriod(tk, bd, pk, now)
		if terr != nil {
			return nil, terr
		}
		waitReason := ""
		boundVer := ""
		if mode == "default" || mode == "use_existing" {
			for _, d := range tk.Dependencies {
				if d.Ignored || d.DepType != "same_cycle" || d.UpstreamTaskID == "" || inSet[d.UpstreamTaskID] {
					continue
				}
				// N04: Exact SQL lookup preferring formal schedule over ANY number of manual M rows!
				matched, found, _ := o.Store.GetBestUpstreamExecution(ctx, wsID, d.UpstreamTaskID, tpk, "")
				if !found {
					msg := fmt.Sprintf("上游「%s」在周期 %s 尚无成功产出；可改选“连同上游运行”或“使用已有数据”。", d.UpstreamOutputName, tpk)
					waitReason = msg
					if mode == "default" {
						warnings = append(warnings, msg)
						missing = append(missing, map[string]any{"taskId": tk.ID, "upstreamTaskId": d.UpstreamTaskID, "upstreamOutputName": d.UpstreamOutputName, "logicalPeriod": tpk})
					}
				} else if boundVer == "" {
					boundVer = matched.OutputVersionID
				}
			}
		}
		items = append(items, map[string]any{
			"taskId":         tk.ID,
			"name":           tk.Name,
			"kind":           tk.Kind,
			"outputName":     tk.OutputName,
			"role":           role,
			"enabled":        tk.Enabled,
			"hasDraft":       tk.HasUnpublishedDraft,
			"publishedRev":   tk.PublishedRevision,
			"manualMode":     mode,
			"logicalPeriod":  tpk,
			"bizDate":        tbd,
			"timezone":       ttz,
			"plannedAtUtc":   tPlannedUTC,
			"plannedAtLocal": tPlannedLocal,
			"boundVersionId": boundVer,
			"waitReason":     waitReason,
		})
	}

	return map[string]any{
		"engine":          "dagster",
		"taskIds":         taskIDs,
		"executionOrder":  order,
		"sharedUpstreams": sharedUpstreams,
		"mode":            mode,
		"logicalPeriod":   pk,
		"bizDate":         bd,
		"frequency":       freq,
		"timezone":        tzName,
		"plannedAtUtc":    plannedUTC,
		"plannedAtLocal":  plannedLocal,
		"items":           items,
		"missing":         missing,
		"warnings":        warnings,
		"trial":           false,
	}, nil
}

// PreviewPublish validates candidate tasks using the same Dagster rules enforced by PublishRelease (R07/05).
func (o *Orchestrator) PreviewPublish(ctx context.Context, req scheduler.PublishRequest) (map[string]any, error) {
	allTasks, err := o.Store.ListScheduledTasks(ctx, req.WorkspaceID)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	taskIDs := []string{}
	for _, raw := range req.TaskIDs {
		id := strings.TrimSpace(raw)
		if id != "" && !seen[id] {
			seen[id] = true
			taskIDs = append(taskIDs, id)
		}
	}
	if len(taskIDs) == 0 {
		return nil, &scheduler.PublishError{HTTPStatus: http.StatusBadRequest, Code: "bad_request", Message: "需要至少选择一个任务 taskIds"}
	}
	liveByID, candByID, _, conflicts := candidateGraph(allTasks, taskIDs, seen, req, true)
	items := []map[string]any{}
	for _, id := range taskIDs {
		live, ok := liveByID[id]
		if !ok {
			continue
		}
		cand := candByID[id]
		baselineLabel := fmt.Sprintf("线上 r%d", live.PublishedRevision)
		if live.PublishedRevision == 0 {
			baselineLabel = "首次发布（未上线）"
		}
		items = append(items, map[string]any{
			"taskId":            live.ID,
			"name":              cand.Name,
			"outputName":        cand.OutputName,
			"scheduleRevision":  live.ScheduleRevision,
			"draftRevision":     live.DraftRevision,
			"publishedRevision": live.PublishedRevision,
			"baselineLabel":     baselineLabel,
			"cron":              cand.Cron,
			"previousCron":      live.Cron,
			"timezone":          cand.Timezone,
			"scheduleMode":      cand.ScheduleMode,
			"dependencies":      cand.Dependencies,
			"previousDeps":      live.Dependencies,
		})
	}
	return map[string]any{
		"engine":     "dagster",
		"taskIds":    taskIDs,
		"items":      items,
		"conflicts":  conflicts,
		"canPublish": len(conflicts) == 0,
	}, nil
}

// LaunchManualRun expands target tasks topologically, deduplicates shared ancestors
// so selecting A & B with upstream executes A EXACTLY ONCE inside one Dagster Run (Scenario 07),
// and rejects/warns on missing historical upstream partitions.
func (o *Orchestrator) LaunchManualRun(ctx context.Context, wsID string, taskIDs []string, bizDate, logicalPeriod, mode, idempotencyKey, testFault string) (map[string]any, error) {
	ws, err := o.Store.GetWorkspace(ctx, wsID)
	if err != nil {
		return nil, err
	}
	st, err := o.Store.GetDagsterState(ctx, wsID)
	if err != nil || st.ActiveReleaseID == "" {
		return nil, fmt.Errorf("当前工作空间尚未发布任何 Dagster 版本，请先发布任务")
	}
	allTasks, err := o.Store.ListScheduledTasks(ctx, wsID)
	if err != nil {
		return nil, err
	}
	byID := map[string]model.ScheduledTask{}
	for _, t := range allTasks {
		byID[t.ID] = t
	}
	if mode == "" {
		mode = "default"
	}
	includeUp := mode == "with_upstream"

	// Deduplicated topological expansion
	inSet := map[string]bool{}
	var mark func(id string) error
	mark = func(id string) error {
		tk, ok := byID[id]
		if !ok {
			return fmt.Errorf("任务 %s 不存在", id)
		}
		if tk.PublishedRevision <= 0 {
			return fmt.Errorf("任务「%s」尚未发布", tk.Name)
		}
		if inSet[id] {
			return nil
		}
		inSet[id] = true
		if includeUp {
			for _, d := range tk.Dependencies {
				if !d.Ignored && d.DepType == "same_cycle" && d.UpstreamTaskID != "" {
					if err := mark(d.UpstreamTaskID); err != nil {
						return err
					}
				}
			}
		}
		return nil
	}
	for _, id := range taskIDs {
		if err := mark(strings.TrimSpace(id)); err != nil {
			return nil, err
		}
	}
	if len(inSet) == 0 {
		return nil, fmt.Errorf("taskIds 不能为空")
	}

	reqID := strings.TrimSpace(idempotencyKey)
	if reqID == "" {
		reqID = store.NewID("mreq")
	}
	execKey := fmt.Sprintf("manual:%s:%s", wsID, reqID)

	// D7: Compute canonical request hash and atomically reserve (wsID, reqID) BEFORE calling Dagster!
	sortedIDsForHash := make([]string, 0, len(inSet))
	for id := range inSet {
		sortedIDsForHash = append(sortedIDsForHash, id)
	}
	sort.Strings(sortedIDsForHash)
	hashBytes, _ := json.Marshal(struct {
		WS            string   `json:"ws"`
		Tasks         []string `json:"tasks"`
		LogicalPeriod string   `json:"logicalPeriod"`
		BizDate       string   `json:"bizDate"`
		Mode          string   `json:"mode"`
	}{WS: wsID, Tasks: sortedIDsForHash, LogicalPeriod: strings.TrimSpace(logicalPeriod), BizDate: strings.TrimSpace(bizDate), Mode: mode})
	hashSum := sha256.Sum256(hashBytes)
	reqHash := hex.EncodeToString(hashSum[:])

	// Build and validate the complete immutable plan BEFORE reserving or
	// launching anything. This preserves N06's zero-half-batch rule and gives
	// restart recovery an exact per-group launch plan.
	plan, perr := o.buildManualRequestPlan(ctx, ws, st, byID, inSet, bizDate, logicalPeriod, mode, reqID, execKey, testFault)
	if perr != nil {
		return nil, perr
	}

	// Serialize every request with the same workspace/key. A losing concurrent
	// caller waits for the winner (or for recovery) instead of spinning 15s and
	// then returning a permanent 422.
	unlock := o.lockManualRequest(wsID, reqID)
	defer unlock()

	reserved, won, rerr := o.Store.ReserveDagsterManualRequest(ctx, wsID, reqID, reqHash)
	if rerr != nil {
		return nil, rerr
	}
	if !won {
		if reserved.RequestHash != reqHash {
			return nil, &scheduler.PublishError{
				HTTPStatus: http.StatusConflict,
				Code:       "idempotency_conflict",
				Message:    fmt.Sprintf("幂等键 %q 已被不同参数的手动运行请求占用，请使用新的请求键", reqID),
			}
		}
		if reserved.Status == "launched" && reserved.ResponseJSON != "" {
			var obj map[string]any
			if json.Unmarshal([]byte(reserved.ResponseJSON), &obj) == nil {
				obj["reused"] = true
				return obj, nil
			}
		}
		if reserved.Status == "failed" {
			return nil, fmt.Errorf("此前相同幂等键请求启动失败: %s", reserved.Error)
		}
		// The original owner died (or a concurrent recovery is needed). Use the
		// durable plan and Dagster's raw Run tags to recover instead of
		// re-launching blindly or returning a permanent 422.
		return o.recoverLaunchingManualRequestLocked(ctx, reserved)
	}

	planBytes, merr := json.Marshal(plan)
	if merr != nil {
		_ = o.Store.FailDagsterManualRequest(ctx, wsID, reqID, "持久化启动计划失败: "+merr.Error())
		return nil, merr
	}
	if serr := o.Store.SetDagsterManualRequestPlan(ctx, wsID, reqID, st.ActiveReleaseID, string(planBytes)); serr != nil {
		_ = o.Store.FailDagsterManualRequest(ctx, wsID, reqID, "持久化启动计划失败: "+serr.Error())
		return nil, serr
	}
	return o.launchManualRequestLocked(ctx, ws, reserved, plan, testFault)
}

// buildManualRequestPlan validates every selected/expanded task and every job
// group up front. No Dagster mutation happens before this returns success.
func (o *Orchestrator) buildManualRequestPlan(ctx context.Context, ws model.Workspace, st store.DagsterState, byID map[string]model.ScheduledTask, inSet map[string]bool, bizDate, logicalPeriod, mode, reqID, execKey, testFault string) (manualRequestPlan, error) {
	if err := validateManualSelection(byID, inSet); err != nil {
		return manualRequestPlan{}, err
	}
	groups := map[string][]model.ScheduledTask{}
	for id := range inSet {
		tk := byID[id]
		groups[o.JobNameFor(ws.Slug, tk)] = append(groups[o.JobNameFor(ws.Slug, tk)], tk)
	}
	now := time.Now()
	plan := manualRequestPlan{ReleaseID: st.ActiveReleaseID, RequestID: reqID, ExecKey: execKey, Mode: mode, TestFault: testFault}
	for id := range inSet {
		plan.TaskIDs = append(plan.TaskIDs, id)
	}
	sort.Strings(plan.TaskIDs)
	for jobName, list := range groups {
		firstTask := list[0]
		pk, bd, freq, _, _, _, rerr := ResolveLogicalPeriod(firstTask, bizDate, logicalPeriod, now)
		if rerr != nil {
			return plan, rerr
		}
		for _, tk := range list[1:] {
			if _, _, _, _, _, _, terr := ResolveLogicalPeriod(tk, bd, pk, now); terr != nil {
				return plan, terr
			}
		}
		taskIDs := make([]string, 0, len(list))
		assetKeys := make([][]string, 0, len(list))
		for _, tk := range list {
			taskIDs = append(taskIDs, tk.ID)
			assetKeys = append(assetKeys, o.AssetKeyPath(ws.Slug, tk.OutputID))
			if mode == "default" {
				for _, d := range tk.Dependencies {
					if d.Ignored || d.DepType != "same_cycle" || d.UpstreamTaskID == "" || inSet[d.UpstreamTaskID] {
						continue
					}
					if _, found, _ := o.Store.GetBestUpstreamExecution(ctx, ws.ID, d.UpstreamTaskID, pk, ""); !found {
						plan.Warnings = append(plan.Warnings, fmt.Sprintf("上游「%s」在周期 %s 尚无成功产出；可改选“连同上游运行”或“使用已有数据”。", d.UpstreamOutputName, pk))
					}
				}
			}
		}
		sort.Strings(taskIDs)
		groupSeed := fmt.Sprintf("%s|%s|%s|%s", execKey, jobName, pk, strings.Join(taskIDs, ","))
		groupSum := sha256.Sum256([]byte(groupSeed))
		plan.Groups = append(plan.Groups, manualGroupPlan{
			LaunchKey:     hex.EncodeToString(groupSum[:16]),
			JobName:       jobName,
			TaskIDs:       taskIDs,
			AssetKeys:     assetKeys,
			LogicalPeriod: pk,
			BizDate:       bd,
			Frequency:     freq,
		})
	}
	sort.Slice(plan.Groups, func(i, j int) bool {
		if plan.Groups[i].JobName != plan.Groups[j].JobName {
			return plan.Groups[i].JobName < plan.Groups[j].JobName
		}
		return plan.Groups[i].LaunchKey < plan.Groups[j].LaunchKey
	})
	if len(plan.Groups) == 0 {
		return plan, fmt.Errorf("taskIds 不能为空")
	}
	return plan, nil
}

func (o *Orchestrator) manualGroupTags(wsID string, plan manualRequestPlan, g manualGroupPlan, testFault string) map[string]string {
	tags := map[string]string{
		"ads/workspace_id":   wsID,
		"ads/release_id":     plan.ReleaseID,
		"ads/trigger_kind":   "manual",
		"ads/manual_mode":    plan.Mode,
		"ads/exec_key":       plan.ExecKey,
		"ads/biz_date":       g.BizDate,
		"ads/logical_period": g.LogicalPeriod,
		"ads/request_id":     plan.RequestID,
		"ads/launch_key":     g.LaunchKey,
		"ads/job_name":       g.JobName,
		"ads/task_ids":       strings.Join(g.TaskIDs, ","),
	}
	if len(g.TaskIDs) == 1 {
		tags["ads/task_id"] = g.TaskIDs[0]
	}
	if g.LogicalPeriod != "" && g.Frequency != "manual" {
		tags["dagster/partition"] = g.LogicalPeriod
	}
	if testFault != "" {
		tags["ads/test_fault"] = testFault
	}
	return tags
}

func (o *Orchestrator) saveManualRunLink(ctx context.Context, wsID string, plan manualRequestPlan, g manualGroupPlan, runID, status string) error {
	firstTask := ""
	if len(g.TaskIDs) > 0 {
		firstTask = g.TaskIDs[0]
	}
	return o.Store.SaveDagsterRunLink(ctx, store.DagsterRunLink{
		DagsterRunID:  runID,
		WorkspaceID:   wsID,
		ReleaseID:     plan.ReleaseID,
		TaskID:        firstTask,
		TaskIDs:       g.TaskIDs,
		ExecKey:       plan.ExecKey,
		LogicalPeriod: g.LogicalPeriod,
		BizDate:       g.BizDate,
		TriggerKind:   "manual",
		ManualMode:    plan.Mode,
		RequestID:     plan.RequestID,
		LaunchKey:     g.LaunchKey,
		JobName:       g.JobName,
		Status:        status,
	})
}

// findOrLaunchManualGroup is the core recovery primitive. It first consults
// Studio links, then Dagster's raw Run tags, and only launches when both
// durable sources prove that no Run exists for this immutable group.
func (o *Orchestrator) findOrLaunchManualGroup(ctx context.Context, ws model.Workspace, plan manualRequestPlan, g manualGroupPlan, testFault string) (string, error) {
	links, lerr := o.Store.ListDagsterRunLinksByLaunchKey(ctx, ws.ID, g.LaunchKey)
	if lerr != nil {
		return "", lerr
	}
	if len(links) > 0 {
		return links[0].DagsterRunID, nil
	}
	if !o.Enabled() {
		return "", fmt.Errorf("Dagster 未连接，无法恢复或启动手动运行")
	}
	findRuns := func() ([]DagsterRunSummary, error) {
		runs, err := o.Client.ListRunsByTag(ctx, map[string]string{
			"ads/workspace_id": ws.ID,
			"ads/launch_key":   g.LaunchKey,
			"ads/exec_key":     plan.ExecKey,
		}, 20)
		if err != nil {
			return nil, err
		}
		sort.Slice(runs, func(i, j int) bool {
			if runs[i].StartTime != runs[j].StartTime {
				return runs[i].StartTime < runs[j].StartTime
			}
			return runs[i].RunID < runs[j].RunID
		})
		return runs, nil
	}
	runs, rerr := findRuns()
	if rerr != nil {
		return "", rerr
	}
	if len(runs) > 0 {
		return runs[0].RunID, o.saveManualRunLink(ctx, ws.ID, plan, g, runs[0].RunID, "recovered")
	}
	runID, launchErr := o.Client.LaunchRun(ctx, LaunchRunInput{
		JobName:   g.JobName,
		AssetKeys: g.AssetKeys,
		Tags:      o.manualGroupTags(ws.ID, plan, g, testFault),
	})
	if launchErr != nil {
		// The mutation may have committed before the response was lost. Re-query
		// the exact immutable tags before declaring failure; never blindly retry.
		time.Sleep(350 * time.Millisecond)
		if recovered, qerr := findRuns(); qerr == nil && len(recovered) > 0 {
			return recovered[0].RunID, o.saveManualRunLink(ctx, ws.ID, plan, g, recovered[0].RunID, "recovered")
		}
		return "", launchErr
	}
	if o.AllowTestFaults && len(g.TaskIDs) > 0 {
		// Keep the historical hook after LaunchRun persisted the real Run and
		// before Studio saves the link. This is the exact P0-01 crash window.
		o.matchAndWaitTestHook(ctx, "launched_unacknowledged", g.TaskIDs[0], g.LogicalPeriod, map[string]any{
			"runId":   runID,
			"execKey": plan.ExecKey,
		})
	}
	return runID, o.saveManualRunLink(ctx, ws.ID, plan, g, runID, "queued")
}

func (o *Orchestrator) launchManualRequestLocked(ctx context.Context, ws model.Workspace, rec store.DagsterManualRequest, plan manualRequestPlan, testFault string) (map[string]any, error) {
	runIDs := []string{}
	for _, g := range plan.Groups {
		runID, err := o.findOrLaunchManualGroup(ctx, ws, plan, g, testFault)
		if err != nil {
			// Leave the request in launching so the next reconcile/retry can
			// finish it after transient Dagster unavailability. Already saved
			// links guarantee that no completed group is relaunched.
			return nil, err
		}
		runIDs = append(runIDs, runID)
	}
	if len(runIDs) == 0 {
		_ = o.Store.FailDagsterManualRequest(ctx, ws.ID, rec.IdempotencyKey, "启动计划没有可执行分组")
		return nil, fmt.Errorf("启动计划没有可执行分组")
	}
	resp := map[string]any{
		"runIds":        runIDs,
		"dagsterRunId":  runIDs[0],
		"requestId":     plan.RequestID,
		"execKey":       plan.ExecKey,
		"releaseId":     plan.ReleaseID,
		"executedTasks": plan.TaskIDs,
		"warnings":      plan.Warnings,
		"mode":          plan.Mode,
		"reused":        false,
	}
	respBytes, err := json.Marshal(resp)
	if err != nil {
		return nil, err
	}
	if err := o.Store.CompleteDagsterManualRequest(ctx, ws.ID, rec.IdempotencyKey, runIDs, string(respBytes)); err != nil {
		return nil, err
	}
	return resp, nil
}

func (o *Orchestrator) recoverLaunchingManualRequestLocked(ctx context.Context, rec store.DagsterManualRequest) (map[string]any, error) {
	if rec.Status == "launched" && rec.ResponseJSON != "" {
		var obj map[string]any
		if json.Unmarshal([]byte(rec.ResponseJSON), &obj) == nil {
			obj["reused"] = true
			return obj, nil
		}
	}
	if rec.Status == "failed" {
		return nil, fmt.Errorf("此前相同幂等键请求启动失败: %s", rec.Error)
	}
	if rec.Status != "launching" {
		return nil, fmt.Errorf("幂等请求状态异常: %s", rec.Status)
	}
	ws, err := o.Store.GetWorkspace(ctx, rec.WorkspaceID)
	if err != nil {
		return nil, err
	}
	var plan manualRequestPlan
	if strings.TrimSpace(rec.PlanJSON) != "" && strings.TrimSpace(rec.PlanJSON) != "{}" {
		if err := json.Unmarshal([]byte(rec.PlanJSON), &plan); err != nil {
			return nil, fmt.Errorf("启动计划损坏: %w", err)
		}
	} else {
		// Backward recovery for a launching row created by an older binary:
		// Dagster tags are authoritative. Recover every persisted Run and never
		// infer a new launch plan.
		return o.recoverLegacyManualRequestLocked(ctx, ws, rec)
	}
	if plan.ReleaseID == "" {
		plan.ReleaseID = rec.ReleaseID
	}
	if plan.RequestID == "" {
		plan.RequestID = rec.IdempotencyKey
	}
	return o.launchManualRequestLocked(ctx, ws, rec, plan, plan.TestFault)
}

func (o *Orchestrator) recoverLegacyManualRequestLocked(ctx context.Context, ws model.Workspace, rec store.DagsterManualRequest) (map[string]any, error) {
	if !o.Enabled() {
		return nil, fmt.Errorf("Dagster 未连接，无法恢复遗留 launching 请求")
	}
	execKey := fmt.Sprintf("manual:%s:%s", rec.WorkspaceID, rec.IdempotencyKey)
	runs, err := o.Client.ListRunsByTag(ctx, map[string]string{"ads/workspace_id": ws.ID, "ads/exec_key": execKey}, 50)
	if err != nil {
		return nil, err
	}
	if len(runs) == 0 {
		_ = o.Store.FailDagsterManualRequest(ctx, rec.WorkspaceID, rec.IdempotencyKey, "遗留 launching 请求没有可恢复的 Dagster Run，且缺少持久化启动计划")
		return nil, fmt.Errorf("遗留 launching 请求没有可恢复的 Dagster Run")
	}
	sort.Slice(runs, func(i, j int) bool { return runs[i].StartTime < runs[j].StartTime })
	runIDs := []string{}
	taskSet := map[string]bool{}
	for _, run := range runs {
		runIDs = append(runIDs, run.RunID)
		releaseID := run.Tags["ads/release_id"]
		period := run.Tags["ads/logical_period"]
		biz := run.Tags["ads/biz_date"]
		mode := run.Tags["ads/manual_mode"]
		taskID := run.Tags["ads/task_id"]
		taskIDs := []string{}
		if taskID != "" {
			taskIDs = append(taskIDs, taskID)
		}
		if raw := strings.TrimSpace(run.Tags["ads/task_ids"]); raw != "" {
			taskIDs = strings.Split(raw, ",")
		}
		for _, id := range taskIDs {
			if id != "" {
				taskSet[id] = true
			}
		}
		if taskID == "" && len(taskIDs) > 0 {
			taskID = taskIDs[0]
		}
		if err := o.Store.SaveDagsterRunLink(ctx, store.DagsterRunLink{
			DagsterRunID: run.RunID, WorkspaceID: ws.ID, ReleaseID: releaseID, TaskID: taskID,
			TaskIDs: taskIDs, ExecKey: execKey, LogicalPeriod: period, BizDate: biz,
			TriggerKind: "manual", ManualMode: mode, RequestID: rec.IdempotencyKey, Status: "recovered",
		}); err != nil {
			return nil, err
		}
	}
	taskIDs := make([]string, 0, len(taskSet))
	for id := range taskSet {
		taskIDs = append(taskIDs, id)
	}
	sort.Strings(taskIDs)
	resp := map[string]any{
		"runIds": runIDs, "dagsterRunId": runIDs[0], "requestId": rec.IdempotencyKey,
		"execKey": execKey, "releaseId": runs[0].Tags["ads/release_id"], "executedTasks": taskIDs,
		"warnings": []string{}, "mode": runs[0].Tags["ads/manual_mode"], "reused": false,
	}
	respBytes, err := json.Marshal(resp)
	if err != nil {
		return nil, err
	}
	if err := o.Store.CompleteDagsterManualRequest(ctx, rec.WorkspaceID, rec.IdempotencyKey, runIDs, string(respBytes)); err != nil {
		return nil, err
	}
	return resp, nil
}

// recoverLaunchingManualRequests is safe to call at startup, from the periodic
// ticker, and from an explicit /dagster/reconcile request.
func (o *Orchestrator) recoverLaunchingManualRequests(ctx context.Context) {
	if !o.Enabled() {
		return
	}
	list, err := o.Store.ListDagsterManualRequestsByStatus(ctx, "launching", 100)
	if err != nil {
		return
	}
	for _, rec := range list {
		unlock := o.lockManualRequest(rec.WorkspaceID, rec.IdempotencyKey)
		cur, gerr := o.Store.GetDagsterManualRequest(ctx, rec.WorkspaceID, rec.IdempotencyKey)
		if gerr == nil && cur.Status == "launching" {
			if _, rerr := o.recoverLaunchingManualRequestLocked(ctx, cur); rerr != nil {
				slog.Warn("dagster manual request recovery failed", "workspace", rec.WorkspaceID, "request", rec.IdempotencyKey, "err", rerr)
			}
		}
		unlock()
	}
}

// BuildSchedulePlanView computes read-only future planned ticks merged with actual Dagster execution rows
// (Rule 4: NEVER persists fake 24h rows or fake Dagster Run IDs!).
func (o *Orchestrator) BuildSchedulePlanView(ctx context.Context, wsID, taskID, bizDate string, lookbackHours, lookaheadHours int) ([]map[string]any, error) {
	if lookbackHours <= 0 {
		lookbackHours = 24
	}
	if lookaheadHours <= 0 {
		lookaheadHours = 24
	}
	tasks, err := o.Store.ListScheduledTasks(ctx, wsID)
	if err != nil {
		return nil, err
	}
	// N02: Always load executions for target task(s) AND all their same_cycle upstream tasks (NO 500-row cap!).
	neededSet := map[string]bool{}
	for _, t := range tasks {
		if taskID != "" && t.ID != taskID {
			continue
		}
		neededSet[t.ID] = true
		for _, d := range t.Dependencies {
			if !d.Ignored && d.DepType == "same_cycle" && d.UpstreamTaskID != "" {
				neededSet[d.UpstreamTaskID] = true
			}
		}
	}
	neededIDs := make([]string, 0, len(neededSet))
	for id := range neededSet {
		neededIDs = append(neededIDs, id)
	}
	execs, _ := o.Store.ListDagsterExecutionsForTasks(ctx, wsID, neededIDs)
	// R02/R06: Strictly separate formal schedule executions from manual/trial/backfill runs!
	// Formal plan rows and upstream blocking checks MUST read ONLY schedExecByTaskPeriod.
	schedExecByTaskPeriod := map[string]store.DagsterExecution{}
	manualExecsByTaskPeriod := map[string][]map[string]any{}
	for _, ex := range execs {
		k := ex.TaskID + "|" + ex.LogicalPeriod
		if ex.TriggerKind == "schedule" {
			prev, ok := schedExecByTaskPeriod[k]
			if !ok || ex.Attempt > prev.Attempt || (ex.Attempt == prev.Attempt && ex.UpdatedAt > prev.UpdatedAt) {
				schedExecByTaskPeriod[k] = ex
			}
			continue
		}
		manualExecsByTaskPeriod[k] = append(manualExecsByTaskPeriod[k], map[string]any{
			"execKey":         ex.ExecKey,
			"dagsterRunId":    ex.DagsterRunID,
			"triggerKind":     ex.TriggerKind,
			"status":          ex.Status,
			"attempt":         ex.Attempt,
			"durationMs":      ex.DurationMs,
			"outputAssetId":   ex.OutputAssetID,
			"outputVersionId": ex.OutputVersionID,
			"rowCount":        ex.RowCount,
			"isHistorical":    ex.IsHistorical,
			"error":           ex.Error,
			"finishedAt":      ex.FinishedAt,
		})
	}
	byID := map[string]model.ScheduledTask{}
	pauseWinsByID := map[string][]store.PauseWindow{}
	for _, t := range tasks {
		byID[t.ID] = t
		pauseWinsByID[t.ID] = o.Store.ListTaskPauseWindows(ctx, wsID, t.ID)
	}

	const catchupWindow = 24 * time.Hour
	nowUTC := time.Now().UTC().Truncate(time.Minute)
	fromUTC := nowUTC.Add(-time.Duration(lookbackHours) * time.Hour)
	toUTC := nowUTC.Add(time.Duration(lookaheadHours) * time.Hour)
	out := []map[string]any{}

	for _, t := range tasks {
		if taskID != "" && t.ID != taskID {
			continue
		}
		if t.PublishedRevision <= 0 || t.ScheduleMode != "cron" || strings.TrimSpace(t.Cron) == "" {
			continue
		}
		loc, lerr := time.LoadLocation(t.Timezone)
		if lerr != nil {
			loc = time.UTC
		}
		sched, serr := wfspec.ParseCron(t.Cron)
		if serr != nil {
			continue
		}
		freq := InferFrequency(t.ScheduleMode, t.Cron)
		scanStart := fromUTC.In(loc).Add(-time.Second)
		if t.FirstPlannedAt != "" {
			if fp, perr := time.Parse(time.RFC3339, t.FirstPlannedAt); perr == nil && fp.After(fromUTC) {
				scanStart = fp.In(loc).Add(-time.Second)
			}
		}
		pws := pauseWinsByID[t.ID]
		for fire := sched.Next(scanStart); !fire.IsZero() && !fire.After(toUTC); fire = sched.Next(fire) {
			fUTC := fire.UTC().Truncate(time.Minute)
			fLocal := fUTC.In(loc)
			pk := fLocal.Format("2006-01-02")
			bd := fLocal.AddDate(0, 0, t.BizDateOffsetDays).Format("2006-01-02")
			if freq == "hourly" {
				pk = fLocal.Format("2006-01-02-15:00")
				if t.BizDateOffsetDays == 0 {
					bd = fLocal.Format("2006-01-02")
				}
			} else {
				pk = bd
			}
			if bizDate != "" && bd != bizDate {
				continue
			}

			k := t.ID + "|" + pk
			ex, hasExec := schedExecByTaskPeriod[k]
			manuals := manualExecsByTaskPeriod[k]
			if manuals == nil {
				manuals = []map[string]any{}
			}
			inPauseWindow := false
			for _, pw := range pws {
				pa, _ := time.Parse(time.RFC3339, pw.PausedAt)
				if pa.IsZero() {
					continue
				}
				if pw.ResumedAt == "" {
					if !fUTC.Before(pa) {
						inPauseWindow = true
						break
					}
					continue
				}
				ra, _ := time.Parse(time.RFC3339, pw.ResumedAt)
				if !ra.IsZero() && !fUTC.Before(pa) && fUTC.Before(ra) {
					inPauseWindow = true
					break
				}
			}
			status := "planned"
			waitReason := ""
			blockingTask := ""
			if hasExec {
				status = ex.Status
				if ex.Error != "" {
					waitReason = ex.Error
				}
			} else if !t.Enabled {
				status = "paused"
				waitReason = "任务已暂停（未派发）"
			} else if inPauseWindow {
				status = "paused"
				waitReason = "该计划点处于暂停期间（不自动补发，可按周期手动补跑）"
			} else if fUTC.After(nowUTC) {
				status = "waiting_time"
				waitReason = "等待计划时间 " + fLocal.Format("2006-01-02 15:04")
			} else if nowUTC.Sub(fUTC) > catchupWindow {
				status = "missed"
				waitReason = "已超出 24 小时自动追赶窗口，请按周期手动补跑"
			} else {
				// R06: Derive blocking strictly from formal scheduled upstream executions!
				for _, d := range t.Dependencies {
					if d.Ignored || d.DepType != "same_cycle" || d.UpstreamTaskID == "" {
						continue
					}
					upKey := d.UpstreamTaskID + "|" + pk
					upEx, ok := schedExecByTaskPeriod[upKey]
					upName := d.UpstreamOutputName
					if upT, tok := byID[d.UpstreamTaskID]; tok && upT.Name != "" {
						upName = upT.Name
					}
					if !ok {
						status = "waiting_upstream"
						blockingTask = d.UpstreamTaskID
						waitReason = fmt.Sprintf("等待正式上游「%s」（周期 %s）产出", upName, pk)
						break
					}
					if upEx.Status != "success" {
						status = "waiting_upstream"
						blockingTask = d.UpstreamTaskID
						waitReason = fmt.Sprintf("被正式上游「%s」（周期 %s）阻塞：%s", upName, pk, upEx.Status)
						break
					}
				}
				if status == "planned" {
					status = "pending_dispatch"
					waitReason = "已到点，等待 Dagster 触发"
				}
			}
			out = append(out, map[string]any{
				"taskId":           t.ID,
				"taskName":         t.Name,
				"taskKind":         t.Kind,
				"outputName":       t.OutputName,
				"plannedAtUtc":     fUTC.Format(time.RFC3339),
				"plannedAtLocal":   fLocal.Format("2006-01-02 15:04"),
				"logicalPeriod":    pk,
				"bizDate":          bd,
				"timezone":         t.Timezone,
				"frequency":        freq,
				"status":           status,
				"waitReason":       waitReason,
				"blockingTaskId":   blockingTask,
				"dagsterRunId":     ex.DagsterRunID,
				"execKey":          ex.ExecKey,
				"attempt":          ex.Attempt,
				"durationMs":       ex.DurationMs,
				"outputAssetId":    ex.OutputAssetID,
				"outputVersionId":  ex.OutputVersionID,
				"rowCount":         ex.RowCount,
				"error":            ex.Error,
				"releaseId":        ex.ReleaseID,
				"triggerKind":      ex.TriggerKind,
				"isHistorical":     ex.IsHistorical,
				"manualCount":      len(manuals),
				"manualExecutions": manuals,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i]["plannedAtUtc"].(string) > out[j]["plannedAtUtc"].(string)
	})
	return out, nil
}

// MigrationInventory audits legacy workflows/tasks and clearly flags anything requiring manual review.
func (o *Orchestrator) MigrationInventory(ctx context.Context, wsID string) (map[string]any, error) {
	wfs, err := o.Store.ListWorkflows(ctx, wsID)
	if err != nil {
		return nil, err
	}
	tasks, err := o.Store.ListScheduledTasks(ctx, wsID)
	if err != nil {
		return nil, err
	}
	cutovers, _ := o.Store.ListWorkflowCutovers(ctx, wsID)
	cutByWF := map[string]model.WorkflowCutover{}
	for _, c := range cutovers {
		cutByWF[c.WorkflowID] = c
	}
	items := []map[string]any{}
	for _, wf := range wfs {
		reasons := []string{}
		for _, st := range wf.Steps {
			if st.Kind != "sync" && st.Kind != "model" {
				reasons = append(reasons, fmt.Sprintf("节点「%s」类型为 %s（首版自动调度聚焦 sync / model）", st.Label, st.Kind))
			}
			if st.TaskID == "" && (st.Kind == "sync" || st.Kind == "model") {
				reasons = append(reasons, fmt.Sprintf("节点「%s」尚未绑定稳定 taskId", st.Label))
			}
		}
		mode := "legacy"
		if c, ok := cutByWF[wf.ID]; ok && c.Mode != "" {
			mode = c.Mode
		}
		items = append(items, map[string]any{
			"workflowId": wf.ID, "name": wf.Name, "enabled": wf.Enabled, "mode": mode,
			"steps": len(wf.Steps), "canAutoMigrate": len(reasons) == 0, "reasons": reasons,
		})
	}
	taskItems := []map[string]any{}
	for _, t := range tasks {
		reasons := []string{}
		freq := InferFrequency(t.ScheduleMode, t.Cron)
		if t.ScheduleMode == "cron" && strings.TrimSpace(t.Cron) != "" {
			parts := strings.Fields(t.Cron)
			if len(parts) == 5 && parts[4] != "*" {
				reasons = append(reasons, fmt.Sprintf("包含周几限制（%s），首版聚焦手动/每小时/每天", t.Cron))
			}
		}
		taskItems = append(taskItems, map[string]any{
			"taskId": t.ID, "name": t.Name, "kind": t.Kind, "frequency": freq,
			"cron": t.Cron, "timezone": t.Timezone, "publishedRevision": t.PublishedRevision,
			"enabled": t.Enabled, "migratable": len(reasons) == 0, "reasons": reasons,
		})
	}
	return map[string]any{
		"workflows": items,
		"tasks":     taskItems,
	}, nil
}
