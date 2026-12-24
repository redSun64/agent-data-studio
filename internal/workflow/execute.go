package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/models"
	"github.com/redSun64/agent-data-studio/internal/store"
	syncpkg "github.com/redSun64/agent-data-studio/internal/sync"
)

type runSnapshot struct {
	Models        []model.SqlModel
	SyncJobs      []model.SyncJob
	AssetVersions map[string]string
}

func decodeSnapshot(run model.Run) runSnapshot {
	out := runSnapshot{AssetVersions: map[string]string{}}
	if len(run.InputSnapshot) > 0 {
		var snap model.InputSnapshot
		if json.Unmarshal(run.InputSnapshot, &snap) == nil {
			out.Models = snap.Models
			out.SyncJobs = snap.SyncJobs
			if snap.AssetVersions != nil {
				out.AssetVersions = snap.AssetVersions
			}
		}
	}
	return out
}

type stepOutcome struct {
	Detail      string
	RowsRead    int64
	RowsWritten int64
	Output      map[string]any
}

func stepTimeout(kind string, def model.WorkflowStep) time.Duration {
	if def.TimeoutSec > 0 {
		return time.Duration(def.TimeoutSec) * time.Second
	}
	switch kind {
	case "model":
		return 5 * time.Minute
	case "sync":
		return 3 * time.Minute
	case "query":
		return 30 * time.Second
	default:
		return 60 * time.Second
	}
}

func (m *Manager) executeRun(runCtx context.Context, run model.Run) {
	// Use a context for persistence that is independent from cancellation so a
	// canceled run can still record terminal state and logs.
	bg := context.Background()
	steps, err := m.Store.ListRunSteps(bg, run.ID)
	if err != nil {
		return
	}
	var def model.Workflow
	_ = json.Unmarshal(run.Definition, &def)
	stepDefs := map[string]model.WorkflowStep{}
	for _, s := range def.Steps {
		stepDefs[s.ID] = s
	}
	snap := decodeSnapshot(run)
	executor := m
	if run.Trigger == "backfill" {
		isolated, err := m.backfill(runCtx, run)
		if err != nil {
			run.Status = "failed"
			run.Error = err.Error()
			_ = m.Store.FinishRun(bg, run)
			return
		}
		defer isolated.Store.Close()
		executor = isolated
		_ = m.appendLog(bg, run.WorkspaceID, run.ID, "info", "", "补跑结果单独保存于 "+isolated.DataDir)
	}
	statusByStep := map[string]string{}
	for _, rs := range steps {
		statusByStep[rs.StepID] = rs.Status
	}
	if m.Store.IsRunCancelRequested(bg, run.ID) {
		_ = m.finalizeCanceled(bg, run, "运行在开始前被取消")
		m.notifyRun(run.WorkspaceID, run.ID)
		return
	}
	_ = m.appendLog(bg, run.WorkspaceID, run.ID, "info", "", fmt.Sprintf("开始执行工作流 %s r%d，业务日 %s，时区 %s", run.TargetName, run.WorkflowRevision, run.BizDate, run.Timezone))
	started := time.Now()
	if t, perr := time.Parse(time.RFC3339, run.StartedAt); perr == nil {
		started = t
	}
	rowsRead, rowsWritten := run.RowsRead, run.RowsWritten
	logLines := []string{}
	failedMsgs := []string{}
	canceled := false

	for _, rs := range steps {
		if rs.Status == "success" || rs.Status == "reused" {
			applyOutputs(snap, rs)
			statusByStep[rs.StepID] = rs.Status
			continue
		}
		if canceled || m.Store.IsRunCancelRequested(bg, run.ID) || runCtx.Err() != nil {
			if m.Store.IsRunCancelRequested(bg, run.ID) || (runCtx.Err() != nil && m.runCancelRequested(run.ID)) {
				canceled = true
				_ = m.finalizeCanceled(bg, run, "执行中收到取消请求，已终止子进程")
				m.notifyRun(run.WorkspaceID, run.ID)
				return
			}
			if m.shuttingDown() {
				return
			}
		}
		defStep := stepDefs[rs.StepID]
		blocked := ""
		for _, p := range defStep.Parents {
			ps := statusByStep[p]
			if ps != "success" && ps != "reused" {
				blocked = p
				break
			}
		}
		if blocked != "" {
			rs.Status = "waiting"
			rs.Detail = "等待上游节点成功（" + blocked + "）"
			rs.Error = ""
			rs.UpdatedAt = ""
			_ = m.Store.UpdateRunStep(bg, rs)
			statusByStep[rs.StepID] = "waiting"
			_ = m.appendLog(bg, run.WorkspaceID, run.ID, "warn", rs.StepID, "跳过节点 "+rs.Label+"：等待上游 "+blocked+" 成功")
			logLines = append(logLines, rs.Label+" · 等待上游")
			continue
		}
		maxAttempts := rs.MaxAttempts
		if maxAttempts <= 0 {
			maxAttempts = 1
		}
		if rs.Attempt >= maxAttempts {
			// Recovered or reused record: allow at least one fresh recovery attempt.
			maxAttempts = rs.Attempt + 1
			rs.MaxAttempts = maxAttempts
		}
		success := false
		var finalErr error
		var outcome stepOutcome
		attempt := rs.Attempt
		for attempt < maxAttempts {
			if m.Store.IsRunCancelRequested(bg, run.ID) || m.runCancelRequested(run.ID) {
				rs.Status = "canceled"
				rs.Detail = "已取消"
				rs.FinishedAt = model.NowISO()
				rs.UpdatedAt = ""
				_ = m.Store.UpdateRunStep(bg, rs)
				_ = m.finalizeCanceled(bg, run, "执行中收到取消请求，已终止子进程")
				m.notifyRun(run.WorkspaceID, run.ID)
				return
			}
			if m.shuttingDown() {
				return
			}
			attempt++
			rs.Status = "running"
			rs.Attempt = attempt
			rs.StartedAt = model.NowISO()
			rs.FinishedAt = ""
			rs.Error = ""
			rs.Detail = ""
			rs.UpdatedAt = ""
			_ = m.Store.UpdateRunStep(bg, rs)
			_ = m.Store.UpdateRunProgress(bg, run.ID, rs.StepID, rowsRead, rowsWritten)
			_ = m.appendLog(bg, run.WorkspaceID, run.ID, "info", rs.StepID, fmt.Sprintf("节点开始 [%s] 第 %d/%d 次尝试", rs.Label, attempt, maxAttempts))

			timeout := stepTimeout(rs.Kind, defStep)
			stepStart := time.Now()
			stepCtx, cancel := context.WithTimeout(runCtx, timeout)
			out, stepErr := executor.executeStep(stepCtx, run, rs, defStep, snap, m)
			cancel()
			stepMs := time.Since(stepStart).Milliseconds()
			// Detect process shutdown separately from user cancellation.
			if m.shuttingDown() && !m.Store.IsRunCancelRequested(bg, run.ID) {
				// Leave the step pending so the next startup re-executes it.
				rs.Status = "pending"
				rs.Attempt--
				rs.Error = ""
				rs.FinishedAt = ""
				rs.UpdatedAt = ""
				_ = m.Store.UpdateRunStep(bg, rs)
				return
			}
			if m.Store.IsRunCancelRequested(bg, run.ID) || (stepErr != nil && errors.Is(stepErr, context.Canceled) && m.runCancelRequested(run.ID)) {
				rs.Status = "canceled"
				rs.Error = ""
				rs.Detail = "执行中收到取消请求"
				rs.FinishedAt = model.NowISO()
				rs.UpdatedAt = ""
				_ = m.Store.UpdateRunStep(bg, rs)
				_ = m.finalizeCanceled(bg, run, "执行中收到取消请求，已终止子进程")
				m.notifyRun(run.WorkspaceID, run.ID)
				return
			}
			if stepErr != nil {
				finalErr = stepErr
				rs.Error = stepErr.Error()
				rs.Detail = stepErr.Error()
				rs.DurationMs = stepMs
				rs.FinishedAt = model.NowISO()
				rs.UpdatedAt = ""
				if attempt >= maxAttempts {
					rs.Status = "failed"
				}
				_ = m.Store.UpdateRunStep(bg, rs)
				_ = m.appendLog(bg, run.WorkspaceID, run.ID, "error", rs.StepID, fmt.Sprintf("节点失败 [%s] 第 %d/%d 次：%v", rs.Label, attempt, maxAttempts, stepErr))
				if attempt < maxAttempts {
					backoff := time.Duration(attempt) * 500 * time.Millisecond
					select {
					case <-time.After(backoff):
						continue
					case <-runCtx.Done():
						if m.shuttingDown() && !m.Store.IsRunCancelRequested(bg, run.ID) {
							return
						}
					}
				}
				break
			}
			success = true
			outcome = out
			rs.Status = "success"
			rs.Detail = out.Detail
			rs.Error = ""
			rs.FinishedAt = model.NowISO()
			rs.DurationMs = stepMs
			rs.UpdatedAt = ""
			if len(out.Output) > 0 {
				if b, merr := json.Marshal(out.Output); merr == nil {
					rs.Output = b
					applyOutputs(snap, rs)
				}
			}
			_ = m.Store.UpdateRunStep(bg, rs)
			_ = m.appendLog(bg, run.WorkspaceID, run.ID, "info", rs.StepID, fmt.Sprintf("节点完成 [%s]：%s", rs.Label, out.Detail))
			break
		}
		if success {
			rowsRead += outcome.RowsRead
			rowsWritten += outcome.RowsWritten
			statusByStep[rs.StepID] = "success"
			logLines = append(logLines, rs.Label+" · "+outcome.Detail)
		} else {
			statusByStep[rs.StepID] = "failed"
			msg := rs.Label + " 失败"
			if finalErr != nil {
				msg += "：" + finalErr.Error()
			}
			failedMsgs = append(failedMsgs, msg)
			logLines = append(logLines, rs.Label+" · 失败")
		}
		_ = m.Store.UpdateRunProgress(bg, run.ID, rs.StepID, rowsRead, rowsWritten)
	}

	// Recompute final terminal status from persisted step states.
	finalSteps, _ := m.Store.ListRunSteps(bg, run.ID)
	anyFailed := false
	anyWaiting := false
	for _, rs := range finalSteps {
		if rs.Status == "failed" {
			anyFailed = true
		}
		if rs.Status == "waiting" {
			anyWaiting = true
		}
	}
	run.Status = "success"
	run.Error = ""
	if canceled {
		run.Status = "canceled"
		run.Error = "已取消"
	} else if anyFailed || anyWaiting || len(failedMsgs) > 0 {
		run.Status = "failed"
		run.Error = strings.Join(failedMsgs, "；")
		if run.Error == "" && anyWaiting {
			run.Error = "存在等待上游成功的节点"
		}
	}
	run.FinishedAt = model.NowISO()
	run.DurationMs = time.Since(started).Milliseconds()
	run.RowsRead, run.RowsWritten = rowsRead, rowsWritten
	run.CurrentStepID = ""
	excerpt := strings.Join(logLines, "\n")
	if len(excerpt) > 8000 {
		excerpt = excerpt[len(excerpt)-8000:]
	}
	run.LogExcerpt = RedactLog(excerpt)
	if err := m.Store.FinishRun(bg, run); err != nil {
		return
	}
	endLevel := "info"
	if run.Status != "success" {
		endLevel = "error"
	}
	_ = m.appendLog(bg, run.WorkspaceID, run.ID, endLevel, "", fmt.Sprintf("运行结束：%s，耗时 %d ms，读取 %d 行，写入 %d 行", run.Status, run.DurationMs, run.RowsRead, run.RowsWritten))
	if m.Audit != nil {
		m.Audit(run.WorkspaceID, "run", endLevel, "worker", "finish_workflow_run", run.TargetName, run.DurationMs,
			fmt.Sprintf("run=%s status=%s bizDate=%s", run.ID, run.Status, run.BizDate))
	}
	m.notifyRun(run.WorkspaceID, run.ID)
}

func (m *Manager) notifyRun(wsID, runID string) {
	if m.Notify == nil {
		return
	}
	if r, err := m.Store.GetRun(context.Background(), wsID, runID); err == nil {
		m.Notify(wsID, "run", r)
	}
}

func (m *Manager) shuttingDown() bool {
	m.mu.Lock()
	ctx := m.ctx
	m.mu.Unlock()
	return ctx != nil && ctx.Err() != nil
}

func (m *Manager) runCancelRequested(runID string) bool {
	return m.Store.IsRunCancelRequested(context.Background(), runID)
}

func (m *Manager) executeStep(ctx context.Context, run model.Run, rs model.RunStep, def model.WorkflowStep, snap runSnapshot, owner *Manager) (stepOutcome, error) {
	start := time.Now()
	switch rs.Kind {
	case "sync":
		r := &syncpkg.Runner{Store: m.Store, Engine: m.Engine, DataDir: m.DataDir, SecretDir: owner.DataDir, DuckLake: m.DuckLake}
		for _, job := range snap.SyncJobs {
			if job.ID == rs.Ref {
				if run.Trigger == "backfill" {
					job.Mode = "full"
					job.ConfirmedWatermark = ""
				}
				r.Snapshot = &job
				break
			}
		}
		if r.Snapshot == nil {
			return stepOutcome{}, fmt.Errorf("同步任务不在运行快照中")
		}
		outcome, err := r.Run(ctx, run.WorkspaceID, rs.Ref, stepRunKey(run.ID, rs.StepID, "sync"))
		if err != nil {
			if outcome.Batch.ID != "" {
				return stepOutcome{Detail: outcome.Batch.Error, RowsWritten: outcome.Batch.RowCount}, err
			}
			return stepOutcome{}, err
		}
		if outcome.Asset == nil || outcome.Version == nil {
			return stepOutcome{}, fmt.Errorf("同步缺少已发布版本")
		}
		detail := fmt.Sprintf("同步批次 %s 状态 %s，%d 行", outcome.Batch.RunKey, outcome.Batch.Status, outcome.Batch.RowCount)
		return stepOutcome{
			Detail: detail, RowsWritten: outcome.Batch.RowCount,
			Output: map[string]any{"assetId": outcome.Asset.ID, "versionId": outcome.Version.ID, "jobId": rs.Ref, "runKey": outcome.Batch.RunKey, "batchId": outcome.Batch.ID, "rowCount": outcome.Batch.RowCount, "reused": outcome.Reused},
		}, nil

	case "model":
		var target model.SqlModel
		found := false
		for _, mdl := range snap.Models {
			if mdl.ID == rs.Ref || strings.EqualFold(mdl.Name, rs.Ref) {
				target = mdl
				found = true
				break
			}
		}
		if !found {
			if mdl, err := m.Store.GetModel(ctx, run.WorkspaceID, rs.Ref); err == nil {
				target = mdl
				found = true
			}
		}
		if !found {
			return stepOutcome{}, fmt.Errorf("模型 %s 不存在或输入快照缺失", rs.Ref)
		}
		r := &models.Runner{Store: m.Store, Engine: m.Engine, DataDir: m.DataDir, DuckLake: m.DuckLake, InputVersions: snap.AssetVersions, BizDate: run.BizDate}
		build, err := r.BuildWithModels(ctx, run.WorkspaceID, target, snap.Models, stepRunKey(run.ID, rs.StepID, "model"))
		output := map[string]any{"modelId": target.ID, "buildId": build.ID, "runKey": build.RunKey}
		if build.ID != "" {
			output["buildStatus"] = build.Status
			output["publishedVersionIds"] = build.PublishedVersionIDs
			if strings.TrimSpace(build.LogText) != "" {
				tail := build.LogText
				if len(tail) > 2000 {
					tail = tail[len(tail)-2000:]
				}
				_ = m.appendLog(context.Background(), run.WorkspaceID, run.ID, "info", rs.StepID, "dbt 日志:\n"+tail)
			}
		}
		if err != nil {
			return stepOutcome{Detail: err.Error(), Output: output}, err
		}
		var rows int64
		assetID := ""
		if a, aerr := m.Store.FindAssetByModelID(ctx, run.WorkspaceID, target.ID); aerr == nil {
			rows = a.RowCount
			assetID = a.ID
		}
		output["assetId"] = assetID
		detail := fmt.Sprintf("模型 %s 构建完成，发布 %d 个版本，%d 行", target.Name, len(build.PublishedVersionIDs), rows)
		return stepOutcome{Detail: detail, RowsWritten: rows, Output: output}, nil

	case "ready":
		a, err := m.pinnedAsset(ctx, run.WorkspaceID, rs.Ref, snap)
		if err != nil {
			return stepOutcome{}, fmt.Errorf("资产就绪检查失败: %w", err)
		}
		if a.CurrentVersionID == "" {
			return stepOutcome{}, fmt.Errorf("资产 %s 尚无已发布版本", a.Name)
		}
		return stepOutcome{Detail: fmt.Sprintf("资产 %s 已就绪，当前 v%d，%d 行", a.Name, a.CurrentVersion, a.RowCount), RowsRead: a.RowCount, Output: map[string]any{"assetId": a.ID, "versionId": a.CurrentVersionID}}, nil

	case "check":
		a, err := m.pinnedAsset(ctx, run.WorkspaceID, rs.Ref, snap)
		if err != nil {
			return stepOutcome{}, fmt.Errorf("行数检查失败: %w", err)
		}
		minRows := def.Min
		if minRows < 1 {
			minRows = 1
		}
		if a.RowCount < int64(minRows) {
			return stepOutcome{}, fmt.Errorf("资产 %s 行数 %d 低于阈值 %d", a.Name, a.RowCount, minRows)
		}
		return stepOutcome{Detail: fmt.Sprintf("检查通过：%s %d 行 ≥ 阈值 %d", a.Name, a.RowCount, minRows), RowsRead: a.RowCount, Output: map[string]any{"assetId": a.ID, "rowCount": a.RowCount, "min": minRows}}, nil

	case "query":
		if err := engine.ValidateSQL(def.SQL); err != nil {
			return stepOutcome{}, err
		}
		pins, err := m.Store.PinnedInputs(ctx, run.WorkspaceID, snap.AssetVersions)
		if err != nil {
			return stepOutcome{}, err
		}
		bindings := map[string]any{"bizdate": run.BizDate}
		res, err := m.Engine.ExecuteSQL(ctx, pins, def.SQL, bindings, engine.QueryOptions{MaxRows: 1000, Truncate: true, Timeout: 15 * time.Second})
		if err != nil {
			return stepOutcome{}, err
		}
		return stepOutcome{
			Detail:   fmt.Sprintf("只读查询返回 %d 行（%d ms）", res.RowCount, time.Since(start).Milliseconds()),
			RowsRead: int64(res.RowCount),
			Output:   map[string]any{"rowCount": res.RowCount, "columns": res.Columns},
		}, nil
	default:
		return stepOutcome{}, fmt.Errorf("不支持的节点类型 %s", rs.Kind)
	}
}

func (m *Manager) resolveAsset(ctx context.Context, wsID, ref string) (model.Asset, error) {
	a, err := m.Store.GetAsset(ctx, wsID, ref)
	if err == nil {
		return a, nil
	}
	if !errors.Is(err, store.ErrNotFound) {
		return a, err
	}
	a, err = m.Store.FindAssetByName(ctx, wsID, "main", ref)
	if err != nil {
		return a, fmt.Errorf("资产 %s 不存在", ref)
	}
	return a, nil
}

func (m *Manager) scheduleStandaloneModel(ctx context.Context, wsID string, mdl model.SqlModel, bizDate string) {
	runKey := fmt.Sprintf("model-cron-%s-%s", mdl.ID, bizDate)
	if _, err := m.Store.GetModelBuildByRunKey(ctx, mdl.ID, runKey); err == nil {
		return
	}
	run, err := m.Store.CreateRun(ctx, model.Run{
		WorkspaceID: wsID, TargetType: "sql_model", TargetID: mdl.ID, TargetName: mdl.Name,
		Trigger: "schedule", BizDate: bizDate, Status: "running", StartedAt: model.NowISO(),
		IdempotencyKey: runKey, Timezone: mdl.Timezone,
	})
	if err != nil {
		return
	}
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		bg := context.Background()
		_ = m.appendLog(bg, wsID, run.ID, "info", "", fmt.Sprintf("独立模型定时触发：%s，业务日 %s", mdl.Name, bizDate))
		r := &models.Runner{Store: m.Store, Engine: m.Engine, DataDir: m.DataDir, DuckLake: m.DuckLake}
		build, berr := r.Build(ctx, wsID, mdl.ID, runKey)
		run.FinishedAt = model.NowISO()
		run.DurationMs = 0
		if berr != nil {
			run.Status = "failed"
			run.Error = berr.Error()
			run.LogExcerpt = RedactLog(build.LogText)
		} else {
			run.Status = "success"
			run.RowsWritten = mdl.RowCount
			run.LogExcerpt = fmt.Sprintf("模型 %s 构建完成 build=%s", mdl.Name, build.ID)
		}
		_ = m.Store.FinishRun(bg, run)
		_ = m.appendLog(bg, wsID, run.ID, "info", "", "独立模型运行结束："+run.Status)
		if m.Audit != nil {
			m.Audit(wsID, "run", "info", "scheduler", "finish_model_schedule", mdl.Name, run.DurationMs, "status="+run.Status)
		}
		m.notifyRun(wsID, run.ID)
	}()
}

var _ = errors.Is
var _ = context.Background
var _ = time.Second
