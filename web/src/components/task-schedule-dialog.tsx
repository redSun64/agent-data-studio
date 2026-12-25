import { useEffect, useMemo, useRef, useState } from "react";
import { Pause, Play, Plus, Rocket, Search, Trash2 } from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { api } from "@/lib/api";

export interface TaskDependencyItem {
  upstreamTaskId?: string;
  upstreamAssetId?: string;
  upstreamOutputName: string;
  depType: "same_cycle" | "read_existing" | "ready_check";
  source?: string;
}

export interface TaskScheduleDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  wsId: string;
  wsSlug: string;
  kind: "sync" | "model";
  refId: string;
  defaultName: string;
  defaultOutputName: string;
  existingTaskId?: string;
  onSaved?: (task: Record<string, unknown>) => void;
}

type Preset = "hourly" | "daily" | "weekly" | "monthly" | "custom";

function inferPreset(cron: string): Preset {
  const c = cron.trim();
  if (c === "0 * * * *") return "hourly";
  if (/^\d{1,2}\s+\d{1,2}\s+\*\s+\*\s+\*$/.test(c)) return "daily";
  if (/^\d{1,2}\s+\d{1,2}\s+\*\s+\*\s+[0-6]$/.test(c)) return "weekly";
  if (/^\d{1,2}\s+\d{1,2}\s+1\s+\*\s+\*$/.test(c)) return "monthly";
  return "custom";
}

function buildCron(preset: Preset, time: string, weekday: string, monthDay: string, customCron: string): string {
  const [hh, mm] = (time || "03:00").split(":").map((x) => Number.parseInt(x, 10) || 0);
  if (preset === "hourly") return "0 * * * *";
  if (preset === "daily") return `${mm} ${hh} * * *`;
  if (preset === "weekly") return `${mm} ${hh} * * ${weekday || "1"}`;
  if (preset === "monthly") return `${mm} ${hh} ${monthDay || "1"} * *`;
  return customCron.trim();
}

export function TaskScheduleDialog({
  open,
  onOpenChange,
  wsId,
  wsSlug,
  kind,
  refId,
  defaultName,
  defaultOutputName,
  existingTaskId,
  onSaved,
}: TaskScheduleDialogProps) {
  const [loading, setLoading] = useState(false);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");
  const [taskId, setTaskId] = useState("");
  const [publishedRev, setPublishedRev] = useState(0);
  const [scheduleRev, setScheduleRev] = useState(0);
  const [hasDraft, setHasDraft] = useState(false);
  const [draftRev, setDraftRev] = useState(0);
  const [liveSummary, setLiveSummary] = useState("");
  const [enabled, setEnabled] = useState(false);
  const [preview, setPreview] = useState<Awaited<ReturnType<typeof api.getTaskPublishPreview>> | null>(null);
  const [previewing, setPreviewing] = useState(false);
  const [trialResult, setTrialResult] = useState<Awaited<ReturnType<typeof api.trialTask>> | null>(null);
  const publishKeyRef = useRef("");

  const [name, setName] = useState(defaultName);
  const [outputName, setOutputName] = useState(defaultOutputName || `${wsSlug}.${defaultName}`);
  const [scheduleMode, setScheduleMode] = useState<"cron" | "manual">("cron");
  const [preset, setPreset] = useState<Preset>("daily");
  const [time, setTime] = useState("03:00");
  const [weekday, setWeekday] = useState("1");
  const [monthDay, setMonthDay] = useState("1");
  const [customCron, setCustomCron] = useState("0 3 * * *");
  const [timezone, setTimezone] = useState("Asia/Shanghai");
  const [bizDateOffsetDays, setBizDateOffsetDays] = useState(-1);
  const [firstPlannedAt, setFirstPlannedAt] = useState("");
  const [dependsOnPrev, setDependsOnPrev] = useState(false);
  const [emptyPolicy, setEmptyPolicy] = useState<"block" | "allow_existing" | "allow_empty">("block");
  const [maxRetries, setMaxRetries] = useState(1);
  const [retryIntervalSec, setRetryIntervalSec] = useState(60);
  const [timeoutSec, setTimeoutSec] = useState(300);
  const [maxConcurrent, setMaxConcurrent] = useState(1);
  const [deps, setDeps] = useState<TaskDependencyItem[]>([]);

  const [depQuery, setDepQuery] = useState("");
  const [depCandidates, setDepCandidates] = useState<
    {
      source: "task" | "asset";
      taskId?: string;
      assetId?: string;
      outputName: string;
      name: string;
      kind: string;
      cron?: string;
      enabled?: boolean;
    }[]
  >([]);

  const effectiveCron = useMemo(
    () => (scheduleMode === "cron" ? buildCron(preset, time, weekday, monthDay, customCron) : ""),
    [scheduleMode, preset, time, weekday, monthDay, customCron],
  );

  useEffect(() => {
    if (!open) return;
    let cancelled = false;
    setError("");
    setPreview(null);
    setTrialResult(null);
    publishKeyRef.current = `pub-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
    setLoading(true);
    void (async () => {
      try {
        const res = await api.listTasks(wsId);
        const list = (res.tasks || []) as Record<string, unknown>[];
        if (existingTaskId) {
          const exact = list.find((t) => String(t.id) === existingTaskId);
          if (!exact) {
            if (!cancelled) {
              setError(`绑定的任务 ${existingTaskId} 已失效或被删除，请在流程节点中重新选择关联任务`);
              setTaskId("");
            }
            return;
          }
        }
        const matchedByResource = list.filter((t) => String(t.kind) === kind && String(t.refId) === refId);
        const found = existingTaskId
          ? list.find((t) => String(t.id) === existingTaskId)
          : matchedByResource.length === 1
            ? matchedByResource[0]
            : undefined;
        if (cancelled) return;
        if (!existingTaskId && matchedByResource.length > 1) {
          setError(`该资源存在 ${matchedByResource.length} 个调度任务，请从工作流节点或运维中心按具体任务 ID 打开`);
        }
        if (found) {
          setTaskId(String(found.id || ""));
          const pRev = Number(found.publishedRevision || 0);
          setPublishedRev(pRev);
          setScheduleRev(Number(found.scheduleRevision || 0));
          const hd = Boolean(found.hasUnpublishedDraft);
          setHasDraft(hd);
          setDraftRev(Number(found.draftRevision || 0));
          setEnabled(Boolean(found.enabled));
          const liveCron = String(found.cron || "");
          const liveTz = String(found.timezone || "Asia/Shanghai");
          setLiveSummary(pRev > 0 ? `线上 r${pRev}：${found.scheduleMode === "manual" ? "手动" : `${liveCron} (${liveTz})`}` : "");
          // F1: When an unpublished draft exists, edit the draft snapshot while preserving live banner!
          const src = (hd && found.draftDef && typeof found.draftDef === "object"
            ? (found.draftDef as Record<string, unknown>)
            : found);
          setName(String(src.name || found.name || defaultName));
          setOutputName(String(src.outputName || found.outputName || defaultOutputName));
          setScheduleMode((src.scheduleMode === "manual" ? "manual" : "cron") as "cron" | "manual");
          const c = String(src.cron || found.cron || "0 3 * * *");
          setCustomCron(c);
          const p = inferPreset(c);
          setPreset(p);
          const parts = c.trim().split(/\s+/);
          if (parts.length === 5 && p !== "hourly" && p !== "custom") {
            setTime(`${String(parts[1]).padStart(2, "0")}:${String(parts[0]).padStart(2, "0")}`);
            if (p === "weekly") setWeekday(parts[4]);
            if (p === "monthly") setMonthDay(parts[2]);
          }
          setTimezone(String(src.timezone || found.timezone || "Asia/Shanghai"));
          setBizDateOffsetDays(Number(src.bizDateOffsetDays ?? found.bizDateOffsetDays ?? -1));
          setFirstPlannedAt(String(src.firstPlannedAt || found.firstPlannedAt || ""));
          setDependsOnPrev(Boolean(src.dependsOnPrev ?? found.dependsOnPrev));
          setEmptyPolicy((src.emptyPolicy as "block" | "allow_existing" | "allow_empty") || "block");
          setMaxRetries(Number(src.maxRetries ?? found.maxRetries ?? 1));
          setRetryIntervalSec(Number(src.retryIntervalSec ?? found.retryIntervalSec ?? 60));
          setTimeoutSec(Number(src.timeoutSec ?? found.timeoutSec ?? 300));
          setMaxConcurrent(Number(src.maxConcurrent ?? found.maxConcurrent ?? 1));
          setDeps(Array.isArray(src.dependencies) ? (src.dependencies as TaskDependencyItem[]) : []);
        } else {
          setTaskId("");
          setPublishedRev(0);
          setScheduleRev(0);
          setHasDraft(false);
          setDraftRev(0);
          setLiveSummary("");
          setEnabled(false);
          setName(defaultName);
          setOutputName(defaultOutputName || `${wsSlug}.${defaultName}`);
          setScheduleMode("cron");
          setPreset("daily");
          setTime("03:00");
          setCustomCron("0 3 * * *");
          setTimezone("Asia/Shanghai");
          setBizDateOffsetDays(-1);
          setFirstPlannedAt("");
          setDependsOnPrev(false);
          setEmptyPolicy("block");
          setMaxRetries(1);
          setRetryIntervalSec(60);
          setTimeoutSec(300);
          setMaxConcurrent(1);
          setDeps([]);
        }
      } catch (e) {
        if (!cancelled) setError(e instanceof Error ? e.message : String(e));
      } finally {
        if (!cancelled) setLoading(false);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [open, wsId, wsSlug, kind, refId, defaultName, defaultOutputName, existingTaskId]);

  useEffect(() => {
    if (!open) return;
    let cancelled = false;
    void api
      .searchTaskOutputs(wsId, depQuery.trim())
      .then((res) => {
        if (!cancelled) setDepCandidates(res.outputs || []);
      })
      .catch(() => {
        if (!cancelled) setDepCandidates([]);
      });
    return () => {
      cancelled = true;
    };
  }, [open, wsId, depQuery]);

  const buildPayload = () => ({
    kind,
    refId,
    name: name.trim(),
    outputName: outputName.trim(),
    scheduleMode,
    cron: effectiveCron,
    time: scheduleMode === "cron" ? time : "",
    timezone: timezone.trim() || "Asia/Shanghai",
    bizDateOffsetDays,
    firstPlannedAt: firstPlannedAt.trim() || "",
    dependsOnPrev,
    emptyPolicy,
    maxRetries: Math.max(0, maxRetries),
    retryIntervalSec: Math.max(5, retryIntervalSec),
    timeoutSec: Math.max(10, timeoutSec),
    maxConcurrent: Math.max(1, maxConcurrent),
    expectedScheduleRevision: scheduleRev > 0 ? scheduleRev : undefined,
    dependencies: deps.map((d) => ({
      upstreamTaskId: d.upstreamTaskId || "",
      upstreamAssetId: d.upstreamAssetId || "",
      upstreamOutputName: d.upstreamOutputName,
      depType: d.depType,
      source: d.source || "manual",
    })),
  });

  const saveDraftRequest = async (): Promise<Record<string, unknown>> => {
    const payload = buildPayload();
    const saved = taskId
      ? await api.updateTask(wsId, taskId, payload)
      : await api.createTask(wsId, payload);
    const id = String(saved.id || taskId);
    setTaskId(id);
    if (saved.scheduleRevision) setScheduleRev(Number(saved.scheduleRevision));
    if (saved.draftRevision) setDraftRev(Number(saved.draftRevision));
    if (saved.publishedRevision !== undefined) setPublishedRev(Number(saved.publishedRevision || 0));
    if (saved.hasUnpublishedDraft !== undefined) setHasDraft(Boolean(saved.hasUnpublishedDraft));
    if (saved.enabled !== undefined) setEnabled(Boolean(saved.enabled));
    return saved;
  };

  const validateForm = () => {
    setError("");
    if (existingTaskId && !taskId) {
      setError(`绑定的任务 ${existingTaskId} 已失效或不存在，请先在流程节点中重新绑定`);
      return false;
    }
    if (!existingTaskId && !taskId && error.includes("个调度任务")) {
      return false;
    }
    if (!name.trim() || !outputName.trim()) {
      setError("任务名称与输出名不能为空");
      return false;
    }
    if (scheduleMode === "cron" && !effectiveCron) {
      setError("定时调度必须填写有效的 Cron 表达式");
      return false;
    }
    return true;
  };

  const handleSave = async (andPublish: boolean) => {
    if (!validateForm()) return;
    if (andPublish) {
      await handleOpenPublishPreview();
      return;
    }
    setSaving(true);
    try {
      const saved = await saveDraftRequest();
      toast.success(`已保存调度草稿「${name.trim()}」（线上版本未变更）`);
      onSaved?.(saved);
      onOpenChange(false);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setSaving(false);
    }
  };

  const handleOpenPublishPreview = async () => {
    if (!validateForm() || saving) return;
    setSaving(true);
    setPreviewing(true);
    setPreview(null);
    try {
      const saved = await saveDraftRequest();
      const id = String(saved.id || taskId);
      const prev = await api.getTaskPublishPreview(wsId, [id]);
      publishKeyRef.current = `pub-${id}-${prev.items[0]?.scheduleRevision || 0}-${prev.items[0]?.draftRevision || 0}-${Date.now()}`;
      setPreview(prev);
      if (!prev.canPublish) {
        setError(prev.conflicts.map((c) => c.message).join("；") || "发布预检未通过");
      } else {
        setError("");
      }
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setSaving(false);
      setPreviewing(false);
    }
  };

  const confirmPublish = async () => {
    if (!taskId || !preview?.canPublish || saving) return;
    setSaving(true);
    setError("");
    try {
      const item = preview.items[0];
      if (!publishKeyRef.current) {
        publishKeyRef.current = `pub-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
      }
      const finalTask = await api.publishTask(wsId, taskId, {
        expectedScheduleRevision: item?.scheduleRevision || scheduleRev || undefined,
        expectedDraftRevision: item?.draftRevision || draftRev || undefined,
        idempotencyKey: publishKeyRef.current,
      });
      const syncStatus = String(finalTask.dagsterSyncStatus || "");
      const loadedId = String(finalTask.dagsterLoadedReleaseId || "");
      const releaseId = String(finalTask.releaseId || "");
      const warns = Array.isArray(finalTask.scheduleSyncWarnings) ? finalTask.scheduleSyncWarnings : [];
      if ((syncStatus && syncStatus !== "synced") || (releaseId && loadedId && loadedId !== releaseId) || warns.length > 0) {
        toast.warning(
          `已提交但待同步（${String(finalTask.dagsterSyncError || warns[0] || "Dagster 尚未加载目标版本")}），请在「调度管理」点击「对账同步」`,
        );
      } else {
        toast.success(`已发布节点调度「${name.trim()}」（r${String(finalTask.publishedRevision || 1)}）`);
      }
      onSaved?.(finalTask);
      onOpenChange(false);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setSaving(false);
    }
  };

  const handleTrial = async () => {
    if (!taskId || saving) return;
    setSaving(true);
    setError("");
    setTrialResult(null);
    try {
      const res = await api.trialTask(wsId, { taskId });
      setTrialResult(res);
      toast.success(
        res.status === "success"
          ? `隔离试跑成功（${(res.durationMs / 1000).toFixed(2)}s，未影响正式资产与水位）`
          : `隔离试跑失败：${res.error || "未知错误"}`,
      );
      onSaved?.({ id: taskId } as Record<string, unknown>);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setSaving(false);
    }
  };

  const handlePause = async () => {
    if (!taskId) return;
    setSaving(true);
    setError("");
    try {
      const res = await api.pauseTask(wsId, taskId, scheduleRev || undefined);
      setEnabled(false);
      toast.success(`已暂停任务「${name.trim()}」（保留草稿与发布版本）`);
      onSaved?.(res);
      onOpenChange(false);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setSaving(false);
    }
  };

  const handleResume = async () => {
    if (!taskId) return;
    setSaving(true);
    setError("");
    try {
      const res = await api.resumeTask(wsId, taskId, scheduleRev || undefined);
      setEnabled(true);
      toast.success(`已恢复任务「${name.trim()}」（沿用线上 r${publishedRev}，未激活草稿）`);
      onSaved?.(res);
      onOpenChange(false);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setSaving(false);
    }
  };

  const addDependency = (cand: (typeof depCandidates)[number]) => {
    if (deps.some((d) => d.upstreamOutputName === cand.outputName)) return;
    setDeps((prev) => [
      ...prev,
      {
        upstreamTaskId: cand.taskId || "",
        upstreamAssetId: cand.assetId || "",
        upstreamOutputName: cand.outputName,
        depType: cand.source === "task" ? "same_cycle" : "read_existing",
        source: "manual",
      },
    ]);
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="flex max-h-[86dvh] max-w-2xl flex-col gap-0 overflow-hidden p-0">
        <DialogHeader className="shrink-0 border-b px-6 pt-5 pb-3.5">
          <DialogTitle className="flex flex-wrap items-center gap-2">
            <span className="whitespace-nowrap">{taskId ? "编辑节点调度" : "配置独立节点调度"}</span>
            <Badge variant="outline" className="text-[11px]">
              {kind === "sync" ? "数据同步" : "SQL 模型"}
            </Badge>
            {publishedRev > 0 && (
              <Badge variant="secondary" className="font-mono text-[11px]">
                r{publishedRev} · {enabled ? "运行中" : "已暂停"}
              </Badge>
            )}
            {hasDraft && (
              <Badge variant="outline" className="border-amber-500/50 text-[11px] text-amber-700 dark:text-amber-300">
                有未发布草稿 d{draftRev}
              </Badge>
            )}
          </DialogTitle>
          <DialogDescription>
            保存草稿不会改变线上调度或启停状态；点击「发布并启用」后才会切换新周期版本。
          </DialogDescription>
        </DialogHeader>

        <div className="flex-1 overflow-y-auto px-6 py-4">
        {loading ? (
          <div className="py-8 text-center text-[12.5px] text-muted-foreground">正在加载调度配置…</div>
        ) : (
          <div className="space-y-4 text-[12.5px]">
            {hasDraft && liveSummary && (
              <div className="rounded-lg border border-amber-500/40 bg-amber-500/10 px-3 py-2 text-[12px] text-amber-900 dark:text-amber-200">
                当前编辑的是未发布草稿（d{draftRev}）；{liveSummary} 仍按原定义运行。
              </div>
            )}
            {error && (
              <div className="rounded-lg border border-destructive/40 bg-destructive/10 px-3 py-2 text-[12px] text-destructive">
                {error}
              </div>
            )}

            {preview && (
              <div className="space-y-2 rounded-lg border border-teal-600/40 bg-teal-600/5 p-3 text-[12px]">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <span className="font-semibold text-foreground">发布预览与生效确认</span>
                  <Badge variant={preview.canPublish ? "default" : "destructive"} className="text-[11px]">
                    {preview.canPublish ? "预检通过" : `存在 ${preview.conflicts.length} 项阻断`}
                  </Badge>
                </div>
                {preview.items.map((it) => (
                  <div key={it.taskId} className="space-y-1 rounded border bg-background/80 p-2 font-mono text-[11px]">
                    <div>
                      {it.publishedRevision > 0 ? `线上 r${it.publishedRevision} → 新版本` : "首次发布（未上线）"} · 草稿 d{it.draftRevision} · 修订 #{it.scheduleRevision}
                    </div>
                    <div>
                      计划：{it.publishedRevision > 0 ? `${it.liveCron || "manual"} (${it.liveTimezone})` : "无（未上线）"} → {it.draftCron || "manual"} ({it.draftTimezone}) · 依赖 {it.liveDependencies} → {it.draftDependencies}
                    </div>
                    <div>
                      生效时刻：{it.effectiveFrom || "手动触发"}
                      {it.nextRuns.length > 0 ? ` · 后续：${it.nextRuns.join(", ")}` : ""}
                    </div>
                    {it.depDiff && ((it.depDiff.added?.length ?? 0) > 0 || (it.depDiff.removed?.length ?? 0) > 0 || (it.depDiff.replaced?.length ?? 0) > 0) && (
                      <div className="space-y-0.5 rounded bg-muted/40 px-2 py-1 text-[11px] text-foreground">
                        {it.depDiff.replaced?.map((r, ri) => (
                          <div key={`rep-${ri}`}>
                            替换依赖：{r.from.name || r.from.outputName} → {r.to.name || r.to.outputName}
                          </div>
                        ))}
                        {(it.depDiff.added?.length ?? 0) > 0 && (
                          <div>
                            新增依赖：{it.depDiff.added!.map((d) => d.name || d.outputName).join("、")}
                          </div>
                        )}
                        {(it.depDiff.removed?.length ?? 0) > 0 && (
                          <div>
                            移除依赖：{it.depDiff.removed!.map((d) => d.name || d.outputName).join("、")}
                          </div>
                        )}
                      </div>
                    )}
                    {it.futureInstances && (
                      <div className="text-[11px] text-muted-foreground tabular-nums">
                        未来实例：保留 {it.futureInstances.keepCount ?? 0} / 替换 {it.futureInstances.replaceCount ?? 0}
                        {(it.futureInstances.cancelCount ?? 0) > 0 ? `（含取消 ${it.futureInstances.cancelCount}）` : ""}
                      </div>
                    )}
                    {it.affectedWorkflows.length > 0 && (
                      <div className="text-muted-foreground">
                        受影响流程：{it.affectedWorkflows.map((w) => `${w.workflowName}(${w.mode})`).join("、")}
                      </div>
                    )}
                    {it.sharedConsumers.length > 0 && (
                      <div className="text-muted-foreground">
                        共享下游任务：{it.sharedConsumers.map((c) => c.name).join("、")}
                      </div>
                    )}
                  </div>
                ))}
                {preview.conflicts.length > 0 && (
                  <div className="space-y-1 rounded border border-destructive/40 bg-destructive/10 p-2 text-[11.5px] text-destructive">
                    {preview.conflicts.map((c, i) => (
                      <div key={i}>• {c.taskName ? `${c.taskName}：` : ""}{c.message}</div>
                    ))}
                  </div>
                )}
              </div>
            )}

            {trialResult && (
              <div className="space-y-1 rounded-lg border bg-muted/30 p-3 text-[11.5px]">
                <div className="font-medium">
                  隔离试跑结果：{trialResult.status === "success" ? "成功" : "失败"} · 业务日 {trialResult.bizDate} · {trialResult.durationMs}ms（不写入正式资产/水位）
                </div>
                {(trialResult.error || trialResult.logText) && (
                  <pre className="max-h-24 overflow-auto rounded border bg-background p-2 font-mono text-[10.5px] whitespace-pre-wrap">
                    {trialResult.error || trialResult.logText}
                  </pre>
                )}
              </div>
            )}

            <div className="grid gap-3 sm:grid-cols-2">
              <div className="space-y-1">
                <Label className="text-[12px]">任务名称</Label>
                <Input value={name} onChange={(e) => setName(e.target.value)} placeholder="如 orders_hourly" />
              </div>
              <div className="space-y-1">
                <Label className="text-[12px]">输出名（工作空间内唯一）</Label>
                <Input
                  className="font-mono text-[12px]"
                  value={outputName}
                  onChange={(e) => setOutputName(e.target.value)}
                  placeholder={`${wsSlug}.raw_orders`}
                />
              </div>
            </div>

            <div className="grid gap-3 rounded-lg border bg-muted/20 p-3 sm:grid-cols-3">
              <div className="space-y-1">
                <Label className="text-[12px]">调度模式</Label>
                <Select value={scheduleMode} onValueChange={(v) => setScheduleMode(v as "cron" | "manual")}>
                  <SelectTrigger className="h-8 text-[12px]">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="cron">定时调度</SelectItem>
                    <SelectItem value="manual">仅手动触发</SelectItem>
                  </SelectContent>
                </Select>
              </div>
              {scheduleMode === "cron" && (
                <>
                  <div className="space-y-1">
                    <Label className="text-[12px]">频率</Label>
                    <Select value={preset} onValueChange={(v) => setPreset(v as Preset)}>
                      <SelectTrigger className="h-8 text-[12px]">
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        <SelectItem value="hourly">每小时</SelectItem>
                        <SelectItem value="daily">每天</SelectItem>
                        <SelectItem value="weekly">每周</SelectItem>
                        <SelectItem value="monthly">每月</SelectItem>
                        <SelectItem value="custom">自定义 Cron</SelectItem>
                      </SelectContent>
                    </Select>
                  </div>
                  {(preset === "daily" || preset === "weekly" || preset === "monthly") && (
                    <div className="space-y-1">
                      <Label className="text-[12px]">执行时间</Label>
                      <Input
                        type="time"
                        className="h-8 font-mono text-[12px]"
                        value={time}
                        onChange={(e) => setTime(e.target.value)}
                      />
                    </div>
                  )}
                  {preset === "weekly" && (
                    <div className="space-y-1">
                      <Label className="text-[12px]">星期</Label>
                      <Select value={weekday} onValueChange={setWeekday}>
                        <SelectTrigger className="h-8 text-[12px]">
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          <SelectItem value="1">周一</SelectItem>
                          <SelectItem value="2">周二</SelectItem>
                          <SelectItem value="3">周三</SelectItem>
                          <SelectItem value="4">周四</SelectItem>
                          <SelectItem value="5">周五</SelectItem>
                          <SelectItem value="6">周六</SelectItem>
                          <SelectItem value="0">周日</SelectItem>
                        </SelectContent>
                      </Select>
                    </div>
                  )}
                  {preset === "monthly" && (
                    <div className="space-y-1">
                      <Label className="text-[12px]">每月几号</Label>
                      <Input
                        className="h-8 font-mono text-[12px]"
                        value={monthDay}
                        onChange={(e) => setMonthDay(e.target.value)}
                        placeholder="1"
                      />
                    </div>
                  )}
                  {preset === "custom" && (
                    <div className="space-y-1 sm:col-span-2">
                      <Label className="text-[12px]">Cron 表达式（5 段）</Label>
                      <Input
                        className="h-8 font-mono text-[12px]"
                        value={customCron}
                        onChange={(e) => setCustomCron(e.target.value)}
                        placeholder="0 3 * * *"
                      />
                    </div>
                  )}
                </>
              )}
              <div className="space-y-1">
                <Label className="text-[12px]">时区</Label>
                <Input
                  className="h-8 font-mono text-[12px]"
                  value={timezone}
                  onChange={(e) => setTimezone(e.target.value)}
                  placeholder="Asia/Shanghai"
                />
              </div>
              <div className="space-y-1">
                <Label className="text-[12px]">业务日偏移</Label>
                <Select value={String(bizDateOffsetDays)} onValueChange={(v) => setBizDateOffsetDays(Number(v))}>
                  <SelectTrigger className="h-8 text-[12px]">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="-1">T-1（前一日）</SelectItem>
                    <SelectItem value="0">T（当日）</SelectItem>
                    <SelectItem value="-2">T-2</SelectItem>
                  </SelectContent>
                </Select>
              </div>
              <div className="space-y-1 sm:col-span-2">
                <Label className="text-[12px]">首周期时间（可选，UTC RFC3339）</Label>
                <Input
                  className="h-8 font-mono text-[11.5px]"
                  value={firstPlannedAt}
                  onChange={(e) => setFirstPlannedAt(e.target.value)}
                  placeholder="如 2026-12-25T01:00:00Z"
                />
              </div>
            </div>

            <div className="grid gap-3 sm:grid-cols-4">
              <div className="min-w-0 space-y-1 sm:col-span-2">
                <Label className="text-[12px]">空产出策略</Label>
                <Select value={emptyPolicy} onValueChange={(v) => setEmptyPolicy(v as "block" | "allow_existing" | "allow_empty")}>
                  <SelectTrigger className="h-8 w-full min-w-0 text-[12px]">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="block">阻断下游（默认）</SelectItem>
                    <SelectItem value="allow_existing">沿用旧版本</SelectItem>
                    <SelectItem value="allow_empty">允许空产出</SelectItem>
                  </SelectContent>
                </Select>
              </div>
              <div className="min-w-0 space-y-1">
                <Label className="text-[12px] whitespace-nowrap">重试次数</Label>
                <Input
                  type="number"
                  min={0}
                  max={10}
                  className="h-8 w-full font-mono text-[12px] tabular-nums"
                  value={maxRetries}
                  onChange={(e) => setMaxRetries(Number(e.target.value) || 0)}
                />
              </div>
              <div className="min-w-0 space-y-1">
                <Label className="text-[12px] whitespace-nowrap">重试间隔（秒）</Label>
                <Input
                  type="number"
                  min={5}
                  className="h-8 w-full font-mono text-[12px] tabular-nums"
                  value={retryIntervalSec}
                  onChange={(e) => setRetryIntervalSec(Number(e.target.value) || 60)}
                />
              </div>
            </div>
            <div className="grid gap-3 sm:grid-cols-2">
              <div className="min-w-0 space-y-1">
                <Label className="text-[12px]">执行超时（秒）</Label>
                <Input
                  type="number"
                  min={10}
                  className="h-8 w-full font-mono text-[12px] tabular-nums"
                  value={timeoutSec}
                  onChange={(e) => setTimeoutSec(Number(e.target.value) || 300)}
                />
              </div>
              <div className="min-w-0 space-y-1">
                <Label className="text-[12px]">单任务并发上限</Label>
                <Input
                  type="number"
                  min={1}
                  max={10}
                  className="h-8 w-full font-mono text-[12px] tabular-nums"
                  value={maxConcurrent}
                  onChange={(e) => setMaxConcurrent(Number(e.target.value) || 1)}
                />
              </div>
            </div>

            <div className="flex flex-wrap items-center justify-between gap-3 rounded-lg border px-3 py-2">
              <label className="flex cursor-pointer items-center gap-2 text-[12px]">
                <Checkbox checked={dependsOnPrev} onCheckedChange={(v) => setDependsOnPrev(v === true)} />
                <span>依赖上一周期（自依赖）</span>
              </label>
              <span className="font-mono text-[11px] text-muted-foreground">
                {scheduleMode === "cron" ? `Cron: ${effectiveCron}` : "手动模式"}
              </span>
            </div>

            <div className="space-y-2 rounded-lg border p-3">
              <div className="flex items-center justify-between">
                <Label className="text-[12px] font-semibold">上游依赖（可跨工作流引用同空间产出）</Label>
                <span className="font-mono text-[11px] text-muted-foreground">{effectiveCron || "manual"}</span>
              </div>
              {deps.length > 0 && (
                <div className="space-y-1.5">
                  {deps.map((d, idx) => (
                    <div
                      key={`${d.upstreamOutputName}-${idx}`}
                      className="flex flex-wrap items-center justify-between gap-2 rounded border bg-muted/20 px-2.5 py-1.5"
                    >
                      <span className="font-mono text-[11.5px]">{d.upstreamOutputName}</span>
                      <div className="flex items-center gap-1.5">
                        <Select
                          value={d.depType}
                          onValueChange={(v) =>
                            setDeps((prev) =>
                              prev.map((x, i) =>
                                i === idx
                                  ? { ...x, depType: v as "same_cycle" | "read_existing" | "ready_check" }
                                  : x,
                              ),
                            )
                          }
                        >
                          <SelectTrigger className="h-7 w-28 text-[11px]">
                            <SelectValue />
                          </SelectTrigger>
                          <SelectContent>
                            <SelectItem value="same_cycle">同周期等待</SelectItem>
                            <SelectItem value="read_existing">读取已有</SelectItem>
                            <SelectItem value="ready_check">就绪检查</SelectItem>
                          </SelectContent>
                        </Select>
                        <Button
                          size="xs"
                          variant="ghost"
                          onClick={() => setDeps((prev) => prev.filter((_, i) => i !== idx))}
                        >
                          <Trash2 className="h-3.5 w-3.5 text-muted-foreground" />
                        </Button>
                      </div>
                    </div>
                  ))}
                </div>
              )}

              <div className="relative">
                <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />
                <Input
                  className="h-8 pl-8 text-[12px]"
                  placeholder="搜索同空间任务产出或数据资产…"
                  value={depQuery}
                  onChange={(e) => setDepQuery(e.target.value)}
                />
              </div>
              <div className="max-h-32 space-y-1 overflow-y-auto">
                {depCandidates
                  .filter((c) => c.outputName !== outputName && !deps.some((d) => d.upstreamOutputName === c.outputName))
                  .slice(0, 8)
                  .map((c) => (
                    <button
                      key={`${c.source}:${c.taskId || c.assetId || c.outputName}`}
                      type="button"
                      onClick={() => addDependency(c)}
                      className="flex w-full items-center justify-between rounded border border-transparent px-2 py-1 text-left text-[11.5px] hover:border-border hover:bg-muted/40"
                    >
                      <span className="truncate font-mono">{c.outputName}</span>
                      <span className="flex shrink-0 items-center gap-1.5 text-muted-foreground">
                        <Badge variant="outline" className="text-[10px]">
                          {c.source === "task" ? (c.enabled ? "任务" : "任务·暂停") : "资产"}
                        </Badge>
                        <Plus className="h-3 w-3" />
                      </span>
                    </button>
                  ))}
              </div>
            </div>
          </div>
        )}

        </div>

        <DialogFooter className="shrink-0 flex-wrap justify-between gap-2 border-t bg-muted/10 px-6 py-3 sm:justify-between">
          <div className="flex flex-wrap items-center gap-2">
            {taskId && (
              <Button variant="outline" size="sm" disabled={saving} onClick={() => void handleTrial()}>
                <Play className="h-3.5 w-3.5" /> 隔离试跑
              </Button>
            )}
            {taskId && enabled && (
              <Button variant="outline" size="sm" disabled={saving} onClick={() => void handlePause()}>
                <Pause className="h-3.5 w-3.5" /> 暂停
              </Button>
            )}
            {taskId && !enabled && publishedRev > 0 && (
              <Button variant="outline" size="sm" disabled={saving} onClick={() => void handleResume()}>
                恢复线上 r{publishedRev}
              </Button>
            )}
          </div>
          <div className="flex items-center gap-2">
            <Button variant="outline" size="sm" onClick={() => onOpenChange(false)}>
              取消
            </Button>
            <Button variant="outline" size="sm" disabled={saving || loading} onClick={() => void handleSave(false)}>
              保存草稿
            </Button>
            {preview?.canPublish ? (
              <Button size="sm" disabled={saving || loading} onClick={() => void confirmPublish()}>
                <Rocket className="h-3.5 w-3.5" /> 确认发布
              </Button>
            ) : (
              <Button size="sm" disabled={saving || previewing || loading} onClick={() => void handleOpenPublishPreview()}>
                <Rocket className="h-3.5 w-3.5" /> {previewing ? "预检中…" : "发布预览"}
              </Button>
            )}
          </div>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
