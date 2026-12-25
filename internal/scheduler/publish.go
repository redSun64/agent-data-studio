package scheduler

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/store"
	"github.com/redSun64/agent-data-studio/internal/syncfilter"
	"github.com/redSun64/agent-data-studio/internal/wfspec"
)

// PublishRequest is the single canonical input for both single-task and batch publish.
// Single-task publish is literally a BatchPublish with len(TaskIDs) == 1.
type PublishRequest struct {
	WorkspaceID               string
	TaskIDs                   []string
	ExpectedScheduleRevisions map[string]int
	ExpectedDraftRevisions    map[string]int
	IdempotencyKey            string
	Actor                     string
}

// PublishConflict pinpoints one blocking issue to a specific task (or batch).
type PublishConflict struct {
	TaskID   string `json:"taskId,omitempty"`
	TaskName string `json:"taskName,omitempty"`
	Code     string `json:"code,omitempty"`
	Message  string `json:"message"`
}

// PublishError carries the HTTP status, machine-readable error code, per-task conflicts,
// and latest preview snapshot when validation/concurrency/idempotency blocks publication.
type PublishError struct {
	HTTPStatus int
	Code       string
	Message    string
	Conflicts  []PublishConflict
	Preview    map[string]any
}

func (e *PublishError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	if len(e.Conflicts) > 0 {
		return e.Conflicts[0].Message
	}
	return e.Code
}

type depDiffEntry struct {
	TaskID     string `json:"taskId,omitempty"`
	Name       string `json:"name,omitempty"`
	OutputName string `json:"outputName"`
	DepType    string `json:"depType"`
}

type depReplaceEntry struct {
	From depDiffEntry `json:"from"`
	To   depDiffEntry `json:"to"`
}

type publishPlanItem struct {
	taskID              string
	live                model.ScheduledTask
	candidate           model.ScheduledTask
	scheduleChanged     bool
	depsChanged         bool
	willReplan          bool
	cancelInstIDs       []string
	replaceInstIDs      []string
	keepInstIDs         []string
	previewItem         map[string]any
	effectiveFrom       string
	nextRuns            []string
}

type publishPlan struct {
	taskIDs       []string
	selected      map[string]bool
	liveByID      map[string]model.ScheduledTask
	candidateByID map[string]model.ScheduledTask
	items         []publishPlanItem
	conflicts     []PublishConflict
	preview       map[string]any
}

func dedupeTaskIDs(rawIDs []string) []string {
	out := []string{}
	seen := map[string]bool{}
	for _, raw := range rawIDs {
		id := strings.TrimSpace(raw)
		if id != "" && !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out
}

func computePublishRequestHash(req PublishRequest, taskIDs []string) string {
	sorted := append([]string(nil), taskIDs...)
	sort.Strings(sorted)
	type pair struct {
		ID       string `json:"id"`
		SchedRev int    `json:"schedRev"`
		DraftRev int    `json:"draftRev"`
	}
	pairs := make([]pair, 0, len(sorted))
	for _, id := range sorted {
		pairs = append(pairs, pair{
			ID:       id,
			SchedRev: req.ExpectedScheduleRevisions[id],
			DraftRev: req.ExpectedDraftRevisions[id],
		})
	}
	payload := struct {
		WorkspaceID string `json:"workspaceId"`
		Tasks       []pair `json:"tasks"`
	}{
		WorkspaceID: req.WorkspaceID,
		Tasks:       pairs,
	}
	b, _ := json.Marshal(payload)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func depKey(d model.TaskDependency) string {
	id := strings.TrimSpace(d.UpstreamTaskID)
	if id == "" {
		id = strings.ToLower(strings.TrimSpace(d.UpstreamOutputName))
	}
	if id == "" {
		id = strings.TrimSpace(d.UpstreamAssetID)
	}
	return strings.ToLower(d.DepType) + ":" + id
}

func activeDeps(deps []model.TaskDependency) []model.TaskDependency {
	out := []model.TaskDependency{}
	for _, d := range deps {
		if !d.Ignored {
			out = append(out, d)
		}
	}
	return out
}

func depsEqual(a, b []model.TaskDependency) bool {
	aa := activeDeps(a)
	bb := activeDeps(b)
	if len(aa) != len(bb) {
		return false
	}
	ma := map[string]int{}
	for _, d := range aa {
		ma[depKey(d)]++
	}
	for _, d := range bb {
		k := depKey(d)
		ma[k]--
		if ma[k] < 0 {
			return false
		}
	}
	return true
}

func depEntryFrom(d model.TaskDependency, byID map[string]model.ScheduledTask) depDiffEntry {
	name := d.UpstreamOutputName
	if d.UpstreamTaskID != "" {
		if up, ok := byID[d.UpstreamTaskID]; ok && up.Name != "" {
			name = up.Name
		}
	}
	return depDiffEntry{
		TaskID:     d.UpstreamTaskID,
		Name:       name,
		OutputName: d.UpstreamOutputName,
		DepType:    d.DepType,
	}
}

func buildDepDiff(oldDeps, newDeps []model.TaskDependency, byID map[string]model.ScheduledTask) map[string]any {
	oldAct := activeDeps(oldDeps)
	newAct := activeDeps(newDeps)
	oldMap := map[string]model.TaskDependency{}
	newMap := map[string]model.TaskDependency{}
	for _, d := range oldAct {
		oldMap[depKey(d)] = d
	}
	for _, d := range newAct {
		newMap[depKey(d)] = d
	}
	removed := []depDiffEntry{}
	added := []depDiffEntry{}
	for k, d := range oldMap {
		if _, ok := newMap[k]; !ok {
			removed = append(removed, depEntryFrom(d, byID))
		}
	}
	for k, d := range newMap {
		if _, ok := oldMap[k]; !ok {
			added = append(added, depEntryFrom(d, byID))
		}
	}
	sort.Slice(removed, func(i, j int) bool { return removed[i].OutputName < removed[j].OutputName })
	sort.Slice(added, func(i, j int) bool { return added[i].OutputName < added[j].OutputName })

	// Pair same-type removals and additions as replacements so changing A -> D is crystal clear.
	replaced := []depReplaceEntry{}
	usedRem := map[int]bool{}
	usedAdd := map[int]bool{}
	for ri, r := range removed {
		for ai, a := range added {
			if usedAdd[ai] || a.DepType != r.DepType {
				continue
			}
			replaced = append(replaced, depReplaceEntry{From: r, To: a})
			usedRem[ri] = true
			usedAdd[ai] = true
			break
		}
	}
	pureRem := []depDiffEntry{}
	for i, r := range removed {
		if !usedRem[i] {
			pureRem = append(pureRem, r)
		}
	}
	pureAdd := []depDiffEntry{}
	for i, a := range added {
		if !usedAdd[i] {
			pureAdd = append(pureAdd, a)
		}
	}
	return map[string]any{
		"added":    pureAdd,
		"removed":  pureRem,
		"replaced": replaced,
		"changed":  len(added) > 0 || len(removed) > 0,
	}
}

func scheduleFieldsChanged(oldT, newT model.ScheduledTask) bool {
	return oldT.ScheduleMode != newT.ScheduleMode ||
		strings.TrimSpace(oldT.Cron) != strings.TrimSpace(newT.Cron) ||
		strings.TrimSpace(oldT.Time) != strings.TrimSpace(newT.Time) ||
		strings.TrimSpace(oldT.Timezone) != strings.TrimSpace(newT.Timezone) ||
		oldT.BizDateOffsetDays != newT.BizDateOffsetDays ||
		strings.TrimSpace(oldT.FirstPlannedAt) != strings.TrimSpace(newT.FirstPlannedAt) ||
		oldT.DependsOnPrev != newT.DependsOnPrev
}

func matchesNewSchedule(t model.ScheduledTask, plannedUTC time.Time) bool {
	if t.ScheduleMode != "cron" || strings.TrimSpace(t.Cron) == "" {
		return false
	}
	if fp := strings.TrimSpace(t.FirstPlannedAt); fp != "" {
		if fpTime, err := time.Parse(time.RFC3339, fp); err == nil && plannedUTC.Before(fpTime.UTC().Truncate(time.Minute)) {
			return false
		}
	}
	loc, err := time.LoadLocation(t.Timezone)
	if err != nil {
		return false
	}
	sc, err := wfspec.ParseCron(t.Cron)
	if err != nil {
		return false
	}
	target := plannedUTC.UTC().Truncate(time.Minute)
	next := sc.Next(target.In(loc).Add(-time.Second))
	if next.IsZero() {
		return false
	}
	return next.UTC().Truncate(time.Minute).Equal(target)
}

func computeNextRuns(cand model.ScheduledTask, now time.Time) []string {
	nextRuns := []string{}
	if cand.ScheduleMode != "cron" || strings.TrimSpace(cand.Cron) == "" {
		return nextRuns
	}
	sc, serr := wfspec.ParseCron(cand.Cron)
	if serr != nil {
		return nextRuns
	}
	loc, lerr := time.LoadLocation(cand.Timezone)
	if lerr != nil {
		return nextRuns
	}
	start := now.In(loc).Add(-time.Second)
	if fpRaw := strings.TrimSpace(cand.FirstPlannedAt); fpRaw != "" {
		if fp, perr := time.Parse(time.RFC3339, fpRaw); perr == nil && fp.After(now) {
			start = fp.In(loc).Add(-time.Second)
		}
	}
	for next := sc.Next(start); !next.IsZero() && len(nextRuns) < 3; next = sc.Next(next) {
		nextRuns = append(nextRuns, next.UTC().Truncate(time.Minute).Format(time.RFC3339))
	}
	return nextRuns
}

// buildPublishPlan computes the complete candidate graph, validations, diffs, and
// future instance impact inside a single consistent snapshot (tx may be a real tx).
func (e *Engine) buildPublishPlanTx(ctx context.Context, tx *sql.Tx, req PublishRequest, requireRevisions bool, freezeDefs bool) (publishPlan, error) {
	taskIDs := dedupeTaskIDs(req.TaskIDs)
	plan := publishPlan{
		taskIDs:       taskIDs,
		selected:      map[string]bool{},
		liveByID:      map[string]model.ScheduledTask{},
		candidateByID: map[string]model.ScheduledTask{},
		conflicts:     []PublishConflict{},
		items:         []publishPlanItem{},
	}
	if len(taskIDs) == 0 {
		plan.conflicts = append(plan.conflicts, PublishConflict{Code: "bad_request", Message: "需要至少选择一个任务 taskIds"})
		plan.preview = map[string]any{"taskIds": taskIDs, "taskIDs": taskIDs, "items": []map[string]any{}, "conflicts": plan.conflicts, "canPublish": false}
		return plan, nil
	}
	for _, id := range taskIDs {
		plan.selected[id] = true
	}

	allTasks, err := e.Store.ListScheduledTasksTx(ctx, tx, req.WorkspaceID)
	if err != nil {
		return plan, err
	}
	for _, tk := range allTasks {
		plan.liveByID[tk.ID] = tk
	}
	workflows, err := e.Store.ListWorkflowsTx(ctx, tx, req.WorkspaceID)
	if err != nil {
		return plan, err
	}
	cutovers, err := e.Store.ListWorkflowCutoversTx(ctx, tx, req.WorkspaceID)
	if err != nil {
		return plan, err
	}
	cutByWF := map[string]model.WorkflowCutover{}
	for _, c := range cutovers {
		cutByWF[c.WorkflowID] = c
	}

	// Build full candidate graph FIRST so final-state validation (V5/V6/V4) sees
	// all selected drafts simultaneously and never sees intermediate states!
	for id, live := range plan.liveByID {
		if !plan.selected[id] {
			plan.candidateByID[id] = live
			continue
		}
		cand := ApplyDraftToTask(live)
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
		if cand.DependsOnPrev && strings.TrimSpace(cand.FirstPlannedAt) == "" && cand.ScheduleMode == "cron" {
			if loc, lerr := time.LoadLocation(cand.Timezone); lerr == nil {
				if sched, serr := wfspec.ParseCron(cand.Cron); serr == nil {
					cand.FirstPlannedAt = sched.Next(time.Now().In(loc)).UTC().Truncate(time.Minute).Format(time.RFC3339)
				}
			}
		}
		cand.PublishedRevision = live.PublishedRevision + 1
		cand.PublishedAt = model.NowISO()
		cand.HasUnpublishedDraft = false
		cand.DraftDef = nil
		if cand.ScheduleMode == "cron" {
			cand.Enabled = true
		}
		// Normalize dependency task IDs & output names against liveByID output names early.
		if cand.Dependencies == nil {
			cand.Dependencies = []model.TaskDependency{}
		}
		for i := range cand.Dependencies {
			d := &cand.Dependencies[i]
			if d.Ignored || d.DepType != "same_cycle" {
				continue
			}
			if d.UpstreamTaskID == "" && d.UpstreamOutputName != "" {
				for _, x := range plan.liveByID {
					if strings.EqualFold(x.OutputName, d.UpstreamOutputName) {
						d.UpstreamTaskID = x.ID
						break
					}
				}
			}
		}
		plan.candidateByID[id] = cand
	}

	// Build outputName lookup over candidate graph (handles output renames inside same batch).
	candByOutput := map[string]model.ScheduledTask{}
	for _, tk := range plan.candidateByID {
		candByOutput[strings.ToLower(strings.TrimSpace(tk.OutputName))] = tk
	}
	for _, id := range taskIDs {
		cand, ok := plan.candidateByID[id]
		if !ok {
			continue
		}
		for i := range cand.Dependencies {
			d := &cand.Dependencies[i]
			if d.Ignored || d.DepType != "same_cycle" {
				continue
			}
			if d.UpstreamTaskID != "" {
				if up, uok := plan.candidateByID[d.UpstreamTaskID]; uok {
					d.UpstreamOutputName = up.OutputName
				}
			} else if d.UpstreamOutputName != "" {
				if up, uok := candByOutput[strings.ToLower(strings.TrimSpace(d.UpstreamOutputName))]; uok {
					d.UpstreamTaskID = up.ID
					d.UpstreamOutputName = up.OutputName
				}
			}
		}
		plan.candidateByID[id] = cand
	}

	now := time.Now().UTC()
	previewItems := []map[string]any{}

	for _, id := range taskIDs {
		live, ok := plan.liveByID[id]
		if !ok {
			plan.conflicts = append(plan.conflicts, PublishConflict{TaskID: id, Code: "not_found", Message: "任务不存在"})
			continue
		}
		// V7: Strictly require expectedScheduleRevision on every publish commit.
		expSched := req.ExpectedScheduleRevisions[id]
		if requireRevisions && expSched <= 0 {
			plan.conflicts = append(plan.conflicts, PublishConflict{
				TaskID: id, TaskName: live.Name, Code: "revision_required",
				Message: fmt.Sprintf("任务「%s」缺少确认的修订号 expectedScheduleRevision，请刷新预览后重新确认", live.Name),
			})
		} else if expSched > 0 && live.ScheduleRevision != expSched {
			plan.conflicts = append(plan.conflicts, PublishConflict{
				TaskID: id, TaskName: live.Name, Code: "revision_conflict",
				Message: fmt.Sprintf("任务「%s」修订已变化（期望 %d，当前 %d），请刷新后重试", live.Name, expSched, live.ScheduleRevision),
			})
		}
		if expDraft := req.ExpectedDraftRevisions[id]; expDraft > 0 && live.DraftRevision != expDraft {
			plan.conflicts = append(plan.conflicts, PublishConflict{
				TaskID: id, TaskName: live.Name, Code: "draft_conflict",
				Message: fmt.Sprintf("任务「%s」草稿修订已变化（期望 %d，当前 %d），请刷新后重试", live.Name, expDraft, live.DraftRevision),
			})
		}

		cand := plan.candidateByID[id]
		if verr := ValidateTaskCandidate(cand, plan.candidateByID); verr != nil {
			plan.conflicts = append(plan.conflicts, PublishConflict{TaskID: id, TaskName: live.Name, Code: "publish_conflict", Message: verr.Error()})
		}
		// V5: Both single and batch reject unpublished upstream tasks not included in this publish batch.
		for _, d := range cand.Dependencies {
			if d.Ignored || d.DepType != "same_cycle" {
				continue
			}
			if d.UpstreamTaskID == "" {
				continue
			}
			up, upOK := plan.candidateByID[d.UpstreamTaskID]
			if !upOK {
				plan.conflicts = append(plan.conflicts, PublishConflict{
					TaskID: id, TaskName: live.Name, Code: "publish_conflict",
					Message: fmt.Sprintf("上游任务 %s 不存在", d.UpstreamOutputName),
				})
				continue
			}
			if up.PublishedRevision == 0 && !plan.selected[up.ID] {
				plan.conflicts = append(plan.conflicts, PublishConflict{
					TaskID: id, TaskName: live.Name, Code: "publish_conflict",
					Message: fmt.Sprintf("上游任务「%s」尚未发布，请先发布上游或一并选中", up.Name),
				})
			}
		}

		// Freeze immutable runtime-stripped definition snapshot when committing.
		if freezeDefs {
			defBytes, derr := e.freezeTaskDefTx(ctx, tx, req.WorkspaceID, cand)
			if derr != nil {
				plan.conflicts = append(plan.conflicts, PublishConflict{TaskID: id, TaskName: live.Name, Code: "resource_error", Message: derr.Error()})
			} else {
				cand.PublishedDef = defBytes
				plan.candidateByID[id] = cand
			}
		}

		schedChanged := live.PublishedRevision > 0 && scheduleFieldsChanged(live, cand)
		depsChanged := live.PublishedRevision > 0 && !depsEqual(live.Dependencies, cand.Dependencies)
		willReplan := live.PublishedRevision > 0 && (schedChanged || depsChanged)

		// Compute future instance keep/replace/cancel impact from live unstarted scheduled instances.
		keepIDs := []string{}
		replaceIDs := []string{}
		cancelIDs := []string{}
		keepMeta := []map[string]string{}
		replaceMeta := []map[string]string{}
		if unstarted, uerr := e.Store.ListUnstartedScheduledInstancesTx(ctx, tx, req.WorkspaceID, id); uerr == nil {
			for _, inst := range unstarted {
				if !willReplan {
					keepIDs = append(keepIDs, inst.ID)
					keepMeta = append(keepMeta, map[string]string{"id": inst.ID, "plannedAtUtc": inst.PlannedAtUTC, "action": "keep"})
					continue
				}
				pt, perr := time.Parse(time.RFC3339, inst.PlannedAtUTC)
				if schedChanged && (perr != nil || !matchesNewSchedule(cand, pt)) {
					cancelIDs = append(cancelIDs, inst.ID)
					replaceMeta = append(replaceMeta, map[string]string{"id": inst.ID, "plannedAtUtc": inst.PlannedAtUTC, "action": "cancel"})
				} else {
					replaceIDs = append(replaceIDs, inst.ID)
					replaceMeta = append(replaceMeta, map[string]string{"id": inst.ID, "plannedAtUtc": inst.PlannedAtUTC, "action": "replace"})
				}
			}
		}

		// Affected workflows (strictly matching taskId first).
		affectedWFs := []map[string]any{}
		for _, wf := range workflows {
			for _, st := range wf.Steps {
				if (st.TaskID != "" && st.TaskID == id) || (st.TaskID == "" && st.Kind == live.Kind && st.Ref == live.RefID) {
					mode := "legacy"
					if c, cok := cutByWF[wf.ID]; cok && c.Mode != "" {
						mode = c.Mode
					}
					affectedWFs = append(affectedWFs, map[string]any{
						"workflowId": wf.ID, "workflowName": wf.Name, "mode": mode, "enabled": wf.Enabled,
					})
					break
				}
			}
		}

		// Shared consumers across candidate graph.
		sharedConsumers := []map[string]any{}
		for _, other := range plan.candidateByID {
			if other.ID == id {
				continue
			}
			for _, d := range other.Dependencies {
				if d.Ignored {
					continue
				}
				if (d.DepType == "same_cycle" && d.UpstreamTaskID == id) || (d.UpstreamTaskID == "" && d.UpstreamOutputName != "" && strings.EqualFold(d.UpstreamOutputName, live.OutputName)) {
					sharedConsumers = append(sharedConsumers, map[string]any{"taskId": other.ID, "name": other.Name, "enabled": other.Enabled, "publishedRevision": other.PublishedRevision})
					break
				}
			}
		}

		nextRuns := computeNextRuns(cand, now)
		effectiveFrom := ""
		if len(nextRuns) > 0 {
			effectiveFrom = nextRuns[0]
		}
		liveCron, liveTZ, liveOffset, liveDepsCount := "", "", 0, 0
		if live.PublishedRevision > 0 {
			liveCron = live.Cron
			liveTZ = live.Timezone
			liveOffset = live.BizDateOffsetDays
			liveDepsCount = len(activeDeps(live.Dependencies))
		}
		oldDepsForDiff := live.Dependencies
		if live.PublishedRevision == 0 {
			oldDepsForDiff = nil
		}
		depDiff := buildDepDiff(oldDepsForDiff, cand.Dependencies, plan.candidateByID)

		pItem := map[string]any{
			"taskId": id, "name": cand.Name, "kind": cand.Kind, "outputName": cand.OutputName,
			"publishedRevision": live.PublishedRevision, "draftRevision": live.DraftRevision,
			"scheduleRevision": live.ScheduleRevision, "hasDraft": live.HasUnpublishedDraft,
			"liveCron": liveCron, "draftCron": cand.Cron,
			"liveTimezone": liveTZ, "draftTimezone": cand.Timezone,
			"liveBizOffset": liveOffset, "draftBizOffset": cand.BizDateOffsetDays,
			"liveDependencies": liveDepsCount, "draftDependencies": len(activeDeps(cand.Dependencies)),
			"depDiff": depDiff,
			"scheduleChanged": schedChanged, "depsChanged": depsChanged, "willReplan": willReplan,
			"futureInstances": map[string]any{
				"keep":    keepMeta,
				"replace": replaceMeta,
				"keepCount":    len(keepIDs),
				"replaceCount": len(replaceIDs) + len(cancelIDs),
				"cancelCount":  len(cancelIDs),
			},
			"enabled": cand.Enabled, "affectedWorkflows": affectedWFs,
			"sharedConsumers": sharedConsumers, "nextRuns": nextRuns, "effectiveFrom": effectiveFrom,
		}
		previewItems = append(previewItems, pItem)
		plan.items = append(plan.items, publishPlanItem{
			taskID:          id,
			live:            live,
			candidate:       cand,
			scheduleChanged: schedChanged,
			depsChanged:     depsChanged,
			willReplan:      willReplan,
			cancelInstIDs:   cancelIDs,
			replaceInstIDs:  replaceIDs,
			keepInstIDs:     keepIDs,
			previewItem:     pItem,
			effectiveFrom:   effectiveFrom,
			nextRuns:        nextRuns,
		})
	}

	// Also enforce D5: same_cycle upstream firing offset must NOT be strictly later than downstream.
	checkOrder := func(up, dn model.ScheduledTask) error {
		if up.ScheduleMode != "cron" || dn.ScheduleMode != "cron" {
			return nil
		}
		upP := strings.Fields(strings.TrimSpace(up.Cron))
		dnP := strings.Fields(strings.TrimSpace(dn.Cron))
		if len(upP) != 5 || len(dnP) != 5 || up.Timezone != dn.Timezone {
			return nil
		}
		isNum := func(s string) (int, bool) {
			if s == "" {
				return 0, false
			}
			n := 0
			for _, ch := range s {
				if ch < '0' || ch > '9' {
					return 0, false
				}
				n = n*10 + int(ch-'0')
			}
			return n, true
		}
		upHourly := upP[1] == "*" && upP[2] == "*" && upP[3] == "*" && upP[4] == "*"
		dnHourly := dnP[1] == "*" && dnP[2] == "*" && dnP[3] == "*" && dnP[4] == "*"
		if upHourly && dnHourly {
			um, ok1 := isNum(upP[0])
			dm, ok2 := isNum(dnP[0])
			if ok1 && ok2 && um > dm {
				return fmt.Errorf("同周期依赖上游晚于下游：上游「%s」（每小时第 %02d 分）晚于下游「%s」（每小时第 %02d 分）", up.Name, um, dn.Name, dm)
			}
		}
		upDaily := upP[2] == "*" && upP[3] == "*" && upP[4] == "*" && !upHourly
		dnDaily := dnP[2] == "*" && dnP[3] == "*" && dnP[4] == "*" && !dnHourly
		if upDaily && dnDaily {
			uh, ok1 := isNum(upP[1])
			um, ok2 := isNum(upP[0])
			dh, ok3 := isNum(dnP[1])
			dm, ok4 := isNum(dnP[0])
			if ok1 && ok2 && ok3 && ok4 && uh*60+um > dh*60+dm {
				return fmt.Errorf("同周期依赖上游晚于下游：上游「%s」（每日 %02d:%02d）晚于下游「%s」（每日 %02d:%02d）", up.Name, uh, um, dn.Name, dh, dm)
			}
		}
		return nil
	}
	for _, id := range taskIDs {
		cand := plan.candidateByID[id]
		for _, d := range cand.Dependencies {
			if d.Ignored || d.DepType != "same_cycle" || d.UpstreamTaskID == "" {
				continue
			}
			if up, ok := plan.candidateByID[d.UpstreamTaskID]; ok {
				if oerr := checkOrder(up, cand); oerr != nil {
					plan.conflicts = append(plan.conflicts, PublishConflict{TaskID: id, TaskName: cand.Name, Code: "upstream_later_than_downstream", Message: oerr.Error()})
				}
			}
		}
	}

	// V4: Check ALL unselected LIVE downstream consumers that depend (same_cycle) on any selected task!
	for _, other := range plan.liveByID {
		if plan.selected[other.ID] || other.PublishedRevision <= 0 {
			continue
		}
		for _, d := range other.Dependencies {
			if d.Ignored || d.DepType != "same_cycle" || d.UpstreamTaskID == "" {
				continue
			}
			if !plan.selected[d.UpstreamTaskID] {
				continue
			}
			upCand, ok := plan.candidateByID[d.UpstreamTaskID]
			if !ok {
				continue
			}
			if other.ScheduleMode == "cron" && upCand.ScheduleMode == "manual" {
				plan.conflicts = append(plan.conflicts, PublishConflict{
					TaskID: upCand.ID, TaskName: upCand.Name, Code: "publish_conflict",
					Message: fmt.Sprintf("未选中的正式下游任务「%s」为定时同周期消费，不能将上游「%s」改为仅手动；请一并调整下游或改用读取已有依赖", other.Name, upCand.Name),
				})
				continue
			}
			if other.ScheduleMode == "cron" && upCand.ScheduleMode == "cron" {
				if cerr := validateSameCycleCompatibility(upCand, other); cerr != nil {
					plan.conflicts = append(plan.conflicts, PublishConflict{
						TaskID: upCand.ID, TaskName: upCand.Name, Code: "publish_conflict",
						Message: fmt.Sprintf("未选中的正式下游任务「%s」不兼容：%s", other.Name, cerr.Error()),
					})
				} else if oerr := checkOrder(upCand, other); oerr != nil {
					plan.conflicts = append(plan.conflicts, PublishConflict{
						TaskID: upCand.ID, TaskName: upCand.Name, Code: "upstream_later_than_downstream",
						Message: fmt.Sprintf("未选中的正式下游任务「%s」不兼容：%s", other.Name, oerr.Error()),
					})
				}
			}
		}
	}

	plan.preview = map[string]any{
		"taskIds": taskIDs, "taskIDs": taskIDs,
		"items":      previewItems,
		"conflicts":  plan.conflicts,
		"canPublish": len(plan.conflicts) == 0,
	}
	return plan, nil
}

func (e *Engine) freezeTaskDefTx(ctx context.Context, tx *sql.Tx, wsID string, t model.ScheduledTask) ([]byte, error) {
	switch t.Kind {
	case "sync":
		job, jerr := e.Store.GetSyncJobTx(ctx, tx, wsID, t.RefID)
		if jerr != nil {
			return nil, fmt.Errorf("引用的同步任务 %s 不存在: %w", t.RefID, jerr)
		}
		job.ConfirmedWatermark = ""
		job.CurrentAssetID = ""
		job.Status = ""
		job.LastRunAt = ""
		job.LastError = ""
		job.ConfirmedBatchID = ""
		job.ConfirmedBatchKey = ""
		job.ConfirmedPublicationID = ""
		return json.Marshal(job)
	case "model":
		mdl, merr := e.Store.GetModelTx(ctx, tx, wsID, t.RefID)
		if merr != nil {
			return nil, fmt.Errorf("引用的模型 %s 不存在: %w", t.RefID, merr)
		}
		mdl.LastBuildID, mdl.LastBuiltAt, mdl.LastDurationMs, mdl.RowCount, mdl.Error = "", "", 0, 0, ""
		return json.Marshal(mdl)
	default:
		return nil, fmt.Errorf("不支持的任务类型 %q（仅支持 sync / model）", t.Kind)
	}
}

// PreviewPublish computes a consistent read-only preview for single or batch publish.
func (e *Engine) PreviewPublish(ctx context.Context, req PublishRequest) (map[string]any, error) {
	var preview map[string]any
	err := e.Store.WithTx(ctx, func(tx *sql.Tx) error {
		plan, perr := e.buildPublishPlanTx(ctx, tx, req, false, false)
		if perr != nil {
			return perr
		}
		preview = plan.preview
		return nil
	})
	return preview, err
}

// BatchPublish atomically validates and publishes 1..N tasks inside a single SQLite
// transaction. Single-task publish is literally BatchPublish with len(TaskIDs)==1.
// Scheduler is woken ONLY after tx.Commit() succeeds.
func (e *Engine) BatchPublish(ctx context.Context, req PublishRequest) (map[string]any, error) {
	taskIDs := dedupeTaskIDs(req.TaskIDs)
	if len(taskIDs) == 0 {
		return nil, &PublishError{
			HTTPStatus: http.StatusBadRequest,
			Code:       "bad_request",
			Message:    "需要至少选择一个任务 taskIds",
		}
	}
	req.TaskIDs = taskIDs
	if strings.TrimSpace(req.Actor) == "" {
		req.Actor = "scheduler"
	}
	idemKey := strings.TrimSpace(req.IdempotencyKey)
	reqHash := computePublishRequestHash(req, taskIDs)
	receiptKey := ""
	if idemKey != "" {
		receiptKey = "publish:" + req.WorkspaceID + ":" + idemKey
	}

	var resp map[string]any
	var reused bool
	var publishedTasks []model.ScheduledTask

	txErr := e.Store.WithTx(ctx, func(tx *sql.Tx) error {
		if receiptKey != "" {
			rec, found, gerr := e.Store.GetPublishReceiptTx(ctx, tx, receiptKey)
			if gerr != nil {
				return gerr
			}
			if found {
				if rec.RequestHash != "" && rec.RequestHash != reqHash {
					return &PublishError{
						HTTPStatus: http.StatusConflict,
						Code:       "idempotency_conflict",
						Message:    "幂等键已被不同的发布请求占用（任务范围或修订号不一致），请刷新预览并使用新的请求键",
					}
				}
				var obj map[string]any
				if uerr := json.Unmarshal([]byte(rec.ResponseJSON), &obj); uerr != nil {
					return uerr
				}
				obj["reused"] = true
				resp = obj
				reused = true
				return nil
			}
		}

		plan, perr := e.buildPublishPlanTx(ctx, tx, req, true, true)
		if perr != nil {
			return perr
		}
		if len(plan.conflicts) > 0 {
			code := "publish_conflict"
			for _, c := range plan.conflicts {
				if c.Code == "revision_required" || c.Code == "revision_conflict" || c.Code == "draft_conflict" {
					code = c.Code
					break
				}
			}
			return &PublishError{
				HTTPStatus: http.StatusConflict,
				Code:       code,
				Message:    plan.conflicts[0].Message,
				Conflicts:  plan.conflicts,
				Preview:    plan.preview,
			}
		}

		// Step 1: Write ALL selected task rows and dependencies in the same tx.
		savedByID := map[string]model.ScheduledTask{}
		pubItems := make([]map[string]any, 0, len(plan.items))
		publishedTasks = make([]model.ScheduledTask, 0, len(plan.items))
		for _, it := range plan.items {
			saved, uerr := e.Store.UpdateScheduledTaskPublishedTx(ctx, tx, it.candidate)
			if errors.Is(uerr, store.ErrConflict) {
				return &PublishError{
					HTTPStatus: http.StatusConflict,
					Code:       "publish_conflict",
					Message:    fmt.Sprintf("任务「%s」输出名冲突", it.candidate.Name),
					Conflicts:  []PublishConflict{{TaskID: it.taskID, TaskName: it.candidate.Name, Code: "publish_conflict", Message: "输出名冲突"}},
					Preview:    plan.preview,
				}
			}
			if uerr != nil {
				return uerr
			}
			savedByID[saved.ID] = saved
			plan.candidateByID[saved.ID] = saved
			publishedTasks = append(publishedTasks, saved)
			pubItems = append(pubItems, map[string]any{
				"taskId":            saved.ID,
				"name":              saved.Name,
				"outputName":        saved.OutputName,
				"publishedRevision": saved.PublishedRevision,
				"scheduleRevision":  saved.ScheduleRevision,
				"status":            "published",
				"effectiveFrom":     it.effectiveFrom,
				"replacedInstances": len(it.replaceInstIDs),
				"canceledInstances": len(it.cancelInstIDs),
			})
			if e.PublishTxHook != nil {
				if herr := e.PublishTxHook("after_task_write", saved.ID); herr != nil {
					return herr
				}
			}
		}

		// Step 2: Replan / cancel unstarted future instances for every task with
		// schedule OR dependency changes (V1 rollback + V2 in-place dep replacement).
		canceledIDs := map[string]string{} // canceled instID -> taskID
		for _, it := range plan.items {
			if !it.willReplan {
				continue
			}
			saved := savedByID[it.taskID]
			cancelSet := map[string]bool{}
			for _, cid := range it.cancelInstIDs {
				cancelSet[cid] = true
			}
			unstarted, lerr := e.Store.ListUnstartedScheduledInstancesTx(ctx, tx, req.WorkspaceID, saved.ID)
			if lerr != nil {
				return lerr
			}
			for _, inst := range unstarted {
				if cancelSet[inst.ID] {
					reason := "计划变更：已撤销未启动的旧周期实例"
					if cerr := e.Store.CancelTaskInstanceTx(ctx, tx, inst.ID, reason); cerr != nil {
						return cerr
					}
					canceledIDs[inst.ID] = saved.ID
					continue
				}
				// Update in place (preserves UNIQUE(ws, task, planned_at_utc, trigger_kind) for V2!).
				pt, perr := time.Parse(time.RFC3339, inst.PlannedAtUTC)
				if perr != nil {
					return perr
				}
				rc, rerr := syncfilter.BuildRunContext(pt.UTC().Truncate(time.Minute), saved.Timezone, "", saved.BizDateOffsetDays)
				if rerr != nil {
					return rerr
				}
				rcBytes, _ := json.Marshal(rc)
				newDeps, anyUnsat, blockID, waitReason, derr := e.buildInstanceDepsTx(ctx, tx, req.WorkspaceID, saved, pt.UTC().Truncate(time.Minute), plan.candidateByID, cancelSet)
				if derr != nil {
					return derr
				}
				status := "waiting_time"
				if len(newDeps) > 0 && anyUnsat {
					status = "waiting_upstream"
				}
				inst.TaskName = saved.Name
				inst.OutputName = saved.OutputName
				inst.TargetTable = extractTargetTable(saved)
				inst.TaskRevision = saved.PublishedRevision
				inst.InstanceDef = saved.PublishedDef
				inst.BizDate = rc.BizDate
				inst.Timezone = saved.Timezone
				inst.RunContext = rcBytes
				inst.EmptyPolicy = saved.EmptyPolicy
				inst.MaxAttempts = 1 + saved.MaxRetries
				inst.RetryIntervalSec = saved.RetryIntervalSec
				inst.Status = status
				inst.WaitReason = waitReason
				inst.BlockingInstanceID = blockID
				if uerr := e.Store.UpdateUnstartedInstanceInPlaceTx(ctx, tx, inst, newDeps); uerr != nil {
					return uerr
				}
			}
		}

		// Step 3: Rebind active downstream instances whose upstream instance was canceled.
		if len(canceledIDs) > 0 {
			if rerr := e.rebindInvalidatedDependentsTx(ctx, tx, req.WorkspaceID, savedByID, plan.candidateByID, canceledIDs); rerr != nil {
				return rerr
			}
		}

		if e.PublishTxHook != nil {
			if herr := e.PublishTxHook("before_commit", ""); herr != nil {
				return herr
			}
		}

		nowISO := model.NowISO()
		resp = map[string]any{
			"published":   publishedTasks,
			"items":       pubItems,
			"preview":     plan.preview,
			"reused":      false,
			"idempotent":  idemKey != "",
			"publishedAt": nowISO,
		}
		if err := e.Store.RecordAuditTx(ctx, tx, model.AuditEvent{
			WorkspaceID: req.WorkspaceID,
			Category:    "admin",
			Level:       "info",
			Actor:       req.Actor,
			Action:      "batch_publish_tasks",
			Target:      strings.Join(taskIDs, ","),
			Detail:      fmt.Sprintf("published %d tasks", len(pubItems)),
			Timestamp:   nowISO,
		}); err != nil {
			return err
		}
		if receiptKey != "" {
			respBytes, merr := json.Marshal(resp)
			if merr != nil {
				return merr
			}
			if serr := e.Store.SavePublishReceiptTx(ctx, tx, store.PublishReceipt{
				IdempotencyKey: receiptKey,
				WorkspaceID:    req.WorkspaceID,
				RequestHash:    reqHash,
				ResponseJSON:   string(respBytes),
				CreatedAt:      nowISO,
			}); serr != nil {
				return serr
			}
		}
		return nil
	})

	if txErr != nil {
		var pe *PublishError
		if errors.As(txErr, &pe) {
			return nil, pe
		}
		if e.Audit != nil {
			e.Audit(req.WorkspaceID, "admin", "error", req.Actor, "batch_publish_tasks_failed", strings.Join(taskIDs, ","), 0, txErr.Error())
		}
		return nil, &PublishError{
			HTTPStatus: http.StatusInternalServerError,
			Code:       "publish_tx_error",
			Message:    txErr.Error(),
		}
	}

	if !reused {
		e.Wake()
		if e.Notify != nil {
			e.Notify(req.WorkspaceID, "tasks_published", map[string]any{"taskIds": taskIDs})
		}
	}
	return resp, nil
}

func (e *Engine) buildInstanceDepsTx(ctx context.Context, tx *sql.Tx, wsID string, t model.ScheduledTask, plannedUTC time.Time, candidateByID map[string]model.ScheduledTask, canceledSet map[string]bool) ([]model.TaskInstanceDep, bool, string, string, error) {
	deps := []model.TaskInstanceDep{}
	anyUnsat := false
	blockID := ""
	waitReason := ""

	if t.DependsOnPrev && t.ScheduleMode == "cron" && strings.TrimSpace(t.Cron) != "" {
		isFirst := false
		if strings.TrimSpace(t.FirstPlannedAt) != "" {
			if fp, perr := time.Parse(time.RFC3339, t.FirstPlannedAt); perr == nil {
				isFirst = !plannedUTC.After(fp.UTC().Truncate(time.Minute))
			}
		}
		if !isFirst {
			prevPlanned, ok := prevCronFiringUTC(t, plannedUTC)
			if ok {
				prevStr := prevPlanned.Format(time.RFC3339)
				upInstID := ""
				sat := false
				if prevInst, gerr := e.Store.GetScheduledTaskInstanceTx(ctx, tx, wsID, t.ID, prevStr); gerr == nil && !prevInst.IsShadow && prevInst.Status != "canceled" {
					upInstID = prevInst.ID
					sat = prevInst.Status == "success"
				}
				if !sat {
					anyUnsat = true
					if blockID == "" {
						blockID = upInstID
					}
					if waitReason == "" {
						waitReason = "等待上一周期实例完成：" + prevStr
					}
				}
				deps = append(deps, model.TaskInstanceDep{
					UpstreamInstanceID:   upInstID,
					UpstreamTaskID:       t.ID,
					UpstreamOutputName:   t.OutputName,
					DepType:              "prev_cycle",
					ExpectedPlannedAtUTC: prevStr,
					Satisfied:            sat,
					Reason:               "上一周期自依赖",
				})
			}
		}
	}

	for _, d := range t.Dependencies {
		if d.Ignored {
			continue
		}
		switch d.DepType {
		case "same_cycle":
			upTask, ok := candidateByID[d.UpstreamTaskID]
			if !ok {
				return nil, false, "", "", fmt.Errorf("解析同周期上游 %s 失败: 上游任务不存在", d.UpstreamOutputName)
			}
			expectedStr := plannedUTC.Format(time.RFC3339)
			if upPlanned, uok := resolveUpstreamPlannedUTC(upTask, plannedUTC); uok {
				expectedStr = upPlanned.Format(time.RFC3339)
			}
			upInstID := ""
			if existing, gerr := e.Store.GetScheduledTaskInstanceTx(ctx, tx, wsID, upTask.ID, expectedStr); gerr == nil && !existing.IsShadow && existing.Status != "canceled" && !canceledSet[existing.ID] {
				upInstID = existing.ID
			}
			anyUnsat = true
			if blockID == "" {
				blockID = upInstID
			}
			if waitReason == "" {
				waitReason = fmt.Sprintf("等待同周期上游「%s」（%s）", upTask.Name, expectedStr)
			}
			deps = append(deps, model.TaskInstanceDep{
				UpstreamInstanceID:   upInstID,
				UpstreamTaskID:       upTask.ID,
				UpstreamOutputName:   upTask.OutputName,
				DepType:              "same_cycle",
				ExpectedPlannedAtUTC: expectedStr,
				Satisfied:            false,
				Reason:               "发布更新：绑定同周期上游 " + expectedStr,
			})
		default:
			deps = append(deps, model.TaskInstanceDep{
				UpstreamAssetID:    d.UpstreamAssetID,
				UpstreamOutputName: d.UpstreamOutputName,
				DepType:            d.DepType,
				Satisfied:          false,
				Reason:             "发布更新：" + d.DepType,
			})
			anyUnsat = true
		}
	}
	return deps, anyUnsat, blockID, waitReason, nil
}

func (e *Engine) rebindInvalidatedDependentsTx(ctx context.Context, tx *sql.Tx, wsID string, savedByID, candidateByID map[string]model.ScheduledTask, canceledIDs map[string]string) error {
	active, err := e.Store.ListActiveTaskInstancesTx(ctx, tx, wsID)
	if err != nil {
		return err
	}
	for _, inst := range active {
		changed := false
		for i := range inst.Dependencies {
			dep := &inst.Dependencies[i]
			upTaskID := canceledIDs[dep.UpstreamInstanceID]
			if upTaskID == "" {
				if dep.UpstreamInstanceID == "" && dep.UpstreamTaskID != "" {
					if _, isSaved := savedByID[dep.UpstreamTaskID]; isSaved {
						upTaskID = dep.UpstreamTaskID
					}
				}
			}
			if upTaskID == "" {
				continue
			}
			upstream, ok := candidateByID[upTaskID]
			if !ok {
				continue
			}
			dep.UpstreamInstanceID = ""
			dep.Satisfied = false
			dep.BoundVersionID = ""
			if dep.DepType == "same_cycle" {
				if downPlanned, perr := time.Parse(time.RFC3339, inst.PlannedAtUTC); perr == nil {
					if expected, uok := resolveUpstreamPlannedUTC(upstream, downPlanned); uok {
						dep.ExpectedPlannedAtUTC = expected.Format(time.RFC3339)
						if existing, gerr := e.Store.GetScheduledTaskInstanceTx(ctx, tx, wsID, upstream.ID, dep.ExpectedPlannedAtUTC); gerr == nil && !existing.IsShadow && existing.TriggerKind == "schedule" && existing.Status != "canceled" {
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
			if err := e.Store.ReplaceTaskInstanceDepsTx(ctx, tx, inst.ID, inst.Dependencies); err != nil {
				return err
			}
		}
	}
	return nil
}

func prevCronFiringUTC(t model.ScheduledTask, plannedUTC time.Time) (time.Time, bool) {
	loc, err := time.LoadLocation(t.Timezone)
	if err != nil {
		return time.Time{}, false
	}
	sc, err := wfspec.ParseCron(t.Cron)
	if err != nil {
		return time.Time{}, false
	}
	target := plannedUTC.In(loc).Truncate(time.Minute)
	lookback := target.Add(-45 * 24 * time.Hour)
	var prev time.Time
	for next := sc.Next(lookback); !next.IsZero() && next.Before(target); next = sc.Next(next) {
		prev = next
	}
	if prev.IsZero() {
		return time.Time{}, false
	}
	return prev.UTC().Truncate(time.Minute), true
}
