import { useCallback, useEffect, useState } from "react";
import { ArrowRight, GitFork, Pause, Play, RefreshCw, RotateCcw, Settings2, Terminal } from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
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
import { StatusDot } from "@/components/studio-bits";
import { DagsterPlanCard } from "@/components/dagster-plan-card";
import { PeriodPicker, defaultPeriodForTask, inferPeriodFrequency, buildLogicalPeriod } from "@/components/period-picker";
import { TaskScheduleDialog } from "@/components/task-schedule-dialog";
import { WorkflowCutoverDialog } from "@/components/workflow-cutover-dialog";
import { api } from "@/lib/api";

interface ScheduledTaskRow {
  id: string;
  name: string;
  kind: string;
  refId: string;
  outputName: string;
  cron: string;
  timezone: string;
  scheduleMode: string;
  enabled: boolean;
  publishedRevision: number;
  scheduleRevision?: number;
  hasUnpublishedDraft?: boolean;
  draftRevision?: number;
  dependsOnPrev?: boolean;
  emptyPolicy?: string;
  maxRetries?: number;
  retryIntervalSec?: number;
}

interface TaskInstanceRow {
  id: string;
  taskId: string;
  taskName: string;
  taskKind: string;
  taskRevision?: number;
  outputName: string;
  triggerKind: string;
  manualMode?: string;
  emptyPolicy?: string;
  plannedAtUtc: string;
  bizDate: string;
  status: string;
  waitReason?: string;
  blockingInstanceId?: string;
  nextRetryAt?: string;
  attempt: number;
  maxAttempts?: number;
  outputAssetId?: string;
  outputVersionId?: string;
  noNewVersion?: boolean;
  isShadow?: boolean;
  error?: string;
  logText?: string;
  durationMs: number;
}

interface DagEdge {
  direction?: "upstream" | "downstream";
  fromInstanceId?: string;
  fromTaskId?: string;
  fromOutputName: string;
  toInstanceId: string;
  depType: string;
  expectedPlannedAtUtc?: string;
  satisfied: boolean;
  boundVersionId?: string;
  reason?: string;
}

const STATUS_META: Record<string, { label: string; dot: string }> = {
  waiting_time: { label: "等待时间", dot: "standby" },
  waiting_upstream: { label: "等待上游", dot: "modified" },
  waiting_resource: { label: "等待资源", dot: "modified" },
  running: { label: "运行中", dot: "running" },
  success: { label: "成功", dot: "published" },
  failed: { label: "失败", dot: "error" },
  canceled: { label: "已取消", dot: "draft" },
};

const MANUAL_MODE_LABELS: Record<string, string> = {
  default: "按依赖等待（默认）",
  use_existing: "使用上游既有版本",
  with_upstream: "联动拉起同周期上游",
};

export function TaskInstancesPanel({
  wsId,
  wsSlug = "default",
  workflows = [],
  onWorkflowChanged,
}: {
  wsId: string;
  wsSlug?: string;
  workflows?: { id: string; name: string; enabled: boolean }[];
  onWorkflowChanged?: () => void;
}) {
  const [tasks, setTasks] = useState<ScheduledTaskRow[]>([]);
  const [instances, setInstances] = useState<TaskInstanceRow[]>([]);
  const [statusFilter, setStatusFilter] = useState("all");
  const [bizDate, setBizDate] = useState("");
  const [highlightId, setHighlightId] = useState("");
  const [loading, setLoading] = useState(false);

  // Edit task dialog
  const [editTask, setEditTask] = useState<ScheduledTaskRow | null>(null);

  // Manual run dialog
  const [manualTask, setManualTask] = useState<ScheduledTaskRow | null>(null);
  const [manualBizDate, setManualBizDate] = useState("");
  const [manualHour, setManualHour] = useState("00");
  const [manualMode, setManualMode] = useState<"default" | "use_existing" | "with_upstream">("default");
  const [manualIdemKey, setManualIdemKey] = useState("");
  const [runningManual, setRunningManual] = useState(false);
  const [runPreview, setRunPreview] = useState<Awaited<ReturnType<typeof api.previewTaskRun>> | null>(null);
  const [runPreviewLoading, setRunPreviewLoading] = useState(false);

  // Instance DAG dialog (bidirectional: upstream + downstream + truncation load-more)
  const [dagOpen, setDagOpen] = useState(false);
  const [dagLoading, setDagLoading] = useState(false);
  const [dagInstId, setDagInstId] = useState("");
  const [dagLimit, setDagLimit] = useState(50);
  const [dagData, setDagData] = useState<{
    rootId: string;
    nodes: TaskInstanceRow[];
    edges: DagEdge[];
    upstreamCount?: number;
    downstreamCount?: number;
    truncated?: boolean;
  } | null>(null);

  // Logs dialog
  const [logInst, setLogInst] = useState<TaskInstanceRow | null>(null);

  // Cutover dialog
  const [cutoverWf, setCutoverWf] = useState<{ id: string; name: string } | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const [tr, ir] = await Promise.all([
        api.listTasks(wsId),
        api.listTaskInstances(wsId, { status: statusFilter, bizDate: bizDate.trim() || undefined }),
      ]);
      setTasks((tr.tasks || []) as unknown as ScheduledTaskRow[]);
      setInstances((ir.instances || []) as unknown as TaskInstanceRow[]);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setLoading(false);
    }
  }, [wsId, statusFilter, bizDate]);

  useEffect(() => {
    void load();
  }, [load]);

  const toggleTask = async (t: ScheduledTaskRow) => {
    try {
      if (t.enabled) {
        await api.pauseTask(wsId, t.id, t.scheduleRevision);
        toast.success(`已暂停任务「${t.name}」`);
      } else if (t.publishedRevision > 0) {
        // F1 / T29: Resume NEVER re-publishes or activates unpublished drafts!
        await api.resumeTask(wsId, t.id, t.scheduleRevision);
        toast.success(`已恢复任务「${t.name}」（沿用线上 r${t.publishedRevision}，未激活草稿）`);
      } else {
        // V7 / T42: NEVER publish without explicit preview + confirmed revision!
        setEditTask(t);
        toast.info(`请在弹窗中先点击「发布预览」并确认修订后再发布「${t.name}」`);
        return;
      }
      await load();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    }
  };

  const confirmManualRun = async () => {
    if (!manualTask || runningManual) return;
    setRunningManual(true);
    try {
      const key = manualIdemKey || `tm-${Date.now()}`;
      const freq = inferPeriodFrequency((manualTask as unknown as { scheduleMode?: string }).scheduleMode, manualTask.cron);
      const lp = buildLogicalPeriod(freq, manualBizDate, manualHour);
      const res = await api.runTask(wsId, manualTask.id, manualBizDate.trim() || undefined, key, manualMode, lp || undefined);
      const warn = res.warnings?.[0];
      if (warn) {
        toast.warning(`已提交手动运行「${manualTask.name}」（${lp || manualBizDate}），注意：${warn}`);
      } else {
        toast.success(`已提交手动运行「${manualTask.name}」（${lp || manualBizDate} · ${MANUAL_MODE_LABELS[manualMode]}）`);
      }
      setManualTask(null);
      await load();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setRunningManual(false);
    }
  };

  useEffect(() => {
    if (!manualTask) {
      setRunPreview(null);
      return;
    }
    let cancelled = false;
    const freq = inferPeriodFrequency((manualTask as unknown as { scheduleMode?: string }).scheduleMode, manualTask.cron);
    const lp = buildLogicalPeriod(freq, manualBizDate, manualHour);
    setRunPreviewLoading(true);
    void api
      .previewTaskRun(wsId, [manualTask.id], manualBizDate.trim() || undefined, manualMode, lp || undefined)
      .then((res) => {
        if (!cancelled) setRunPreview(res);
      })
      .catch(() => {
        if (!cancelled) setRunPreview(null);
      })
      .finally(() => {
        if (!cancelled) setRunPreviewLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [wsId, manualTask, manualBizDate, manualHour, manualMode]);

  const openDag = async (instId: string, limit = 50) => {
    setDagOpen(true);
    setDagInstId(instId);
    setDagLimit(limit);
    setDagLoading(true);
    try {
      const res = await api.getTaskInstanceDAG(wsId, instId, limit);
      setDagData({
        rootId: res.rootId,
        nodes: (res.nodes || []) as unknown as TaskInstanceRow[],
        edges: res.edges || [],
        upstreamCount: res.upstreamCount,
        downstreamCount: res.downstreamCount,
        truncated: res.truncated,
      });
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setDagLoading(false);
    }
  };

  const retry = async (instId: string) => {
    try {
      await api.retryTaskInstance(wsId, instId);
      toast.success("已提交重试，恢复后将自动唤醒下游实例");
      await load();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    }
  };

  const dagNodeById = new Map((dagData?.nodes || []).map((n) => [n.id, n]));

  return (
    <div className="mt-6 space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div>
          <h2 className="text-[14px] font-semibold">独立任务与周期实例（节点级调度）</h2>
          <p className="text-[12px] text-muted-foreground">
            支持单任务发布、同空间跨流程共享产出、实例 DAG 与版本绑定核对、手动模式选择及新旧调度切流。
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <Input
            type="date"
            className="h-8 w-36 text-[12px]"
            value={bizDate}
            onChange={(e) => setBizDate(e.target.value)}
            aria-label="按业务日筛选"
          />
          <Select value={statusFilter} onValueChange={setStatusFilter}>
            <SelectTrigger className="h-8 w-32 text-[12px]">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value="all">全部状态</SelectItem>
              <SelectItem value="waiting_time">等待时间</SelectItem>
              <SelectItem value="waiting_upstream">等待上游</SelectItem>
              <SelectItem value="waiting_resource">等待资源</SelectItem>
              <SelectItem value="running">运行中</SelectItem>
              <SelectItem value="success">成功</SelectItem>
              <SelectItem value="failed">失败</SelectItem>
            </SelectContent>
          </Select>
          <Button size="sm" variant="outline" disabled={loading} onClick={() => void load()}>
            <RefreshCw className="h-3.5 w-3.5" /> 刷新
          </Button>
        </div>
      </div>

      <DagsterPlanCard wsId={wsId} bizDate={bizDate.trim() || undefined} />

      {workflows.length > 0 && (
        <div className="rounded-xl border bg-card">
          <div className="border-b px-4 py-2 text-[12px] font-medium text-muted-foreground">
            旧工作流 → 节点级调度切流与影子对比 ({workflows.length})
          </div>
          <div className="divide-y">
            {workflows.map((wf) => (
              <div key={wf.id} className="flex flex-wrap items-center justify-between gap-2 px-4 py-2 text-[12.5px]">
                <div className="flex items-center gap-2">
                  <span className="font-medium">{wf.name}</span>
                  <Badge variant={wf.enabled ? "secondary" : "outline"} className="text-[10.5px]">
                    {wf.enabled ? "旧工作流启用中" : "已停用/已切流"}
                  </Badge>
                </div>
                <Button size="xs" variant="outline" onClick={() => setCutoverWf({ id: wf.id, name: wf.name })}>
                  <GitFork className="h-3 w-3" /> 影子对比 / 切流
                </Button>
              </div>
            ))}
          </div>
        </div>
      )}

      {tasks.length > 0 && (
        <div className="rounded-xl border bg-card">
          <div className="border-b px-4 py-2 text-[12px] font-medium text-muted-foreground">
            已登记节点任务 ({tasks.length})
          </div>
          <div className="divide-y">
            {tasks.map((t) => (
              <div key={t.id} className="flex flex-wrap items-center justify-between gap-3 px-4 py-2.5 text-[12.5px]">
                <div className="min-w-0 flex-1">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="font-medium">{t.name}</span>
                    <Badge variant="outline" className="text-[10.5px]">{t.kind}</Badge>
                    <Badge variant="secondary" className="font-mono text-[10.5px]">r{t.publishedRevision}</Badge>
                    {t.hasUnpublishedDraft && (
                      <Badge variant="outline" className="border-amber-500/50 text-[10.5px] text-amber-700 dark:text-amber-300">
                        有草稿 d{t.draftRevision ?? 1}
                      </Badge>
                    )}
                    <Badge variant={t.enabled ? "default" : "outline"} className="text-[10.5px]">
                      {t.enabled ? "启用" : "已暂停"}
                    </Badge>
                    {t.dependsOnPrev && <Badge variant="outline" className="text-[10.5px]">上一周期自依赖</Badge>}
                    {t.emptyPolicy && t.emptyPolicy !== "block" && (
                      <Badge variant="outline" className="text-[10.5px]">空策略: {t.emptyPolicy}</Badge>
                    )}
                  </div>
                  <div className="mt-0.5 font-mono text-[11px] text-muted-foreground">
                    输出：{t.outputName} · {t.scheduleMode === "cron" ? `${t.cron} (${t.timezone})` : "手动"}
                    {t.maxRetries ? ` · 自动重试 ${t.maxRetries} 次/${t.retryIntervalSec ?? 60}s` : ""}
                  </div>
                </div>
                <div className="flex flex-wrap items-center gap-1.5">
                  <Button size="xs" variant="outline" onClick={() => setEditTask(t)}>
                    <Settings2 className="h-3 w-3" /> 配置
                  </Button>
                  <Button size="xs" variant="outline" onClick={() => void toggleTask(t)}>
                    {t.enabled ? (
                      <><Pause className="h-3 w-3" /> 暂停</>
                    ) : t.publishedRevision > 0 ? (
                      <><Play className="h-3 w-3" /> 恢复</>
                    ) : (
                      <><Play className="h-3 w-3" /> 发布启用</>
                    )}
                  </Button>
                  <Button
                    size="xs"
                    variant="outline"
                    disabled={t.publishedRevision <= 0}
                    onClick={() => {
                      const def = defaultPeriodForTask({
                        scheduleMode: (t as unknown as { scheduleMode?: string }).scheduleMode,
                        cron: t.cron,
                        timezone: t.timezone,
                        bizDateOffsetDays: (t as unknown as { bizDateOffsetDays?: number }).bizDateOffsetDays,
                      });
                      setManualTask(t);
                      setManualBizDate(def.bizDate);
                      setManualHour(def.hour);
                      setManualMode("default");
                      setManualIdemKey(`tm-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`);
                    }}
                  >
                    手动触发
                  </Button>
                </div>
              </div>
            ))}
          </div>
        </div>
      )}

      <div className="rounded-xl border bg-card">
        <div className="border-b px-4 py-2 text-[12px] font-medium text-muted-foreground">
          周期 / 手动实例 ({instances.length})
        </div>
        {instances.length === 0 ? (
          <div className="px-4 py-8 text-center text-[12.5px] text-muted-foreground">
            暂无节点实例（可在「数据集成」或「SQL 模型」点击「独立调度」配置并发布任务）
          </div>
        ) : (
          <div className="divide-y">
            {instances.map((inst) => {
              const meta = STATUS_META[inst.status] ?? { label: inst.status, dot: "standby" };
              const highlighted = highlightId === inst.id;
              return (
                <div
                  key={inst.id}
                  id={`tinst-${inst.id}`}
                  className={`flex flex-wrap items-start justify-between gap-3 px-4 py-3 text-[12px] ${highlighted ? "bg-teal-600/10" : ""}`}
                >
                  <div className="min-w-0 flex-1 space-y-1">
                    <div className="flex flex-wrap items-center gap-2">
                      <StatusDot status={meta.dot as any} label={meta.label} />
                      <span className="font-semibold text-foreground">{inst.taskName}</span>
                      <span className="font-mono text-[11px] text-muted-foreground">
                        {inst.plannedAtUtc} · 业务日 {inst.bizDate}
                      </span>
                      <Badge variant="outline" className="text-[10.5px]">
                        {inst.triggerKind}
                        {inst.manualMode && inst.manualMode !== "default" ? ` · ${inst.manualMode}` : ""}
                      </Badge>
                      {inst.taskRevision ? (
                        <Badge variant="secondary" className="font-mono text-[10px]">r{inst.taskRevision}</Badge>
                      ) : null}
                      {inst.noNewVersion && <Badge variant="secondary" className="text-[10.5px]">空批次(无新版本)</Badge>}
                      {inst.isShadow && <Badge variant="outline" className="border-amber-500/50 text-[10.5px] text-amber-700 dark:text-amber-300">影子记录</Badge>}
                    </div>
                    <div className="font-mono text-[11px] text-muted-foreground tabular-nums">
                      ID: {inst.id} · 产出资产: {inst.outputAssetId || "—"} · 版本: {inst.outputVersionId || "—"} · 尝试 #{inst.attempt}
                      {inst.maxAttempts ? `/${inst.maxAttempts}` : ""}
                      {inst.durationMs > 0 ? ` · ${(inst.durationMs / 1000).toFixed(2)}s` : ""}
                      {inst.nextRetryAt ? ` · 下次自动重试: ${inst.nextRetryAt}` : ""}
                    </div>
                    {(inst.waitReason || inst.error) && (
                      <div className="text-[11.5px] text-amber-800 dark:text-amber-300">
                        {inst.error || inst.waitReason}
                        {inst.blockingInstanceId && (
                          <button
                            type="button"
                            className="ml-2 underline hover:text-foreground"
                            onClick={() => {
                              setHighlightId(inst.blockingInstanceId || "");
                              document
                                .getElementById(`tinst-${inst.blockingInstanceId}`)
                                ?.scrollIntoView({ behavior: "smooth", block: "center" });
                            }}
                          >
                            定位阻塞实例 →
                          </button>
                        )}
                      </div>
                    )}
                  </div>
                  <div className="flex flex-wrap items-center gap-1.5">
                    <Button size="xs" variant="outline" onClick={() => void openDag(inst.id)}>
                      <GitFork className="h-3 w-3" /> DAG
                    </Button>
                    <Button size="xs" variant="outline" onClick={() => setLogInst(inst)}>
                      <Terminal className="h-3 w-3" /> 日志
                    </Button>
                    {(inst.status === "failed" || inst.status === "canceled") && (
                      <Button size="xs" variant="outline" onClick={() => void retry(inst.id)}>
                        <RotateCcw className="h-3 w-3" /> 重试
                      </Button>
                    )}
                  </div>
                </div>
              );
            })}
          </div>
        )}
      </div>

      {/* Edit Task Schedule Dialog */}
      {editTask && (
        <TaskScheduleDialog
          open={Boolean(editTask)}
          onOpenChange={(v) => {
            if (!v) setEditTask(null);
          }}
          wsId={wsId}
          wsSlug={wsSlug}
          kind={editTask.kind === "sync" ? "sync" : "model"}
          refId={editTask.refId}
          defaultName={editTask.name}
          defaultOutputName={editTask.outputName}
          existingTaskId={editTask.id}
          onSaved={() => void load()}
        />
      )}

      {/* Manual Trigger Mode Dialog */}
      <Dialog open={Boolean(manualTask)} onOpenChange={(v) => !v && setManualTask(null)}>
        <DialogContent className="max-w-md">
          <DialogHeader>
            <DialogTitle>手动触发 · {manualTask?.name}</DialogTitle>
            <DialogDescription>
              选择业务日与上游依赖处理方式；默认模式严格等待同周期上游实例完成。
            </DialogDescription>
          </DialogHeader>
          <div className="space-y-3 text-[12.5px]">
            {manualTask && (
              <PeriodPicker
                frequency={inferPeriodFrequency((manualTask as unknown as { scheduleMode?: string }).scheduleMode, manualTask.cron)}
                timezone={manualTask.timezone || "Asia/Shanghai"}
                bizDate={manualBizDate}
                hour={manualHour}
                onChange={(next) => {
                  setManualBizDate(next.bizDate);
                  setManualHour(next.hour);
                }}
              />
            )}
            <div className="space-y-1">
              <Label className="text-[12px]">上游处理模式</Label>
              <Select value={manualMode} onValueChange={(v) => setManualMode(v as "default" | "use_existing" | "with_upstream")}>
                <SelectTrigger>
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="default">按依赖等待（默认）</SelectItem>
                  <SelectItem value="use_existing">使用上游既有版本（不重跑上游）</SelectItem>
                  <SelectItem value="with_upstream">联动拉起同周期上游</SelectItem>
                </SelectContent>
              </Select>
            </div>
            <div className="rounded-lg border bg-muted/20 p-2.5 text-[11.5px]">
              <div className="mb-1 font-medium text-muted-foreground">执行范围预览（与提交一致）</div>
              {runPreviewLoading ? (
                <div className="text-muted-foreground">正在解析计划点与依赖实例…</div>
              ) : runPreview ? (
                <div className="space-y-1.5">
                  {runPreview.items.map((it) => (
                    <div key={it.taskId} className="rounded border bg-background/80 p-1.5">
                      <div className="flex items-center justify-between gap-2">
                        <span className="font-medium">{it.name}</span>
                        <Badge variant="outline" className="text-[10px]">
                          {it.role === "upstream" ? "联动/共享上游" : "目标"}
                        </Badge>
                      </div>
                      <div className="mt-0.5 font-mono text-[10.5px] text-muted-foreground">
                        计划：{it.plannedAtUtc} · 业务日 {it.bizDate}
                        {it.existingInstanceId ? ` · 复用实例 ${it.existingInstanceId}` : ""}
                        {it.boundVersionId ? ` · 版本 ${it.boundVersionId}` : ""}
                      </div>
                      {it.waitReason && <div className="mt-0.5 text-[11px] text-amber-700 dark:text-amber-300">{it.waitReason}</div>}
                    </div>
                  ))}
                  {runPreview.sharedUpstreams.length > 0 && (
                    <div className="text-[11px] text-muted-foreground">共享上游只执行一次：{runPreview.sharedUpstreams.length} 个</div>
                  )}
                </div>
              ) : (
                <div className="text-muted-foreground">暂无预览</div>
              )}
            </div>
          </div>
          <DialogFooter>
            <Button variant="outline" size="sm" onClick={() => setManualTask(null)}>取消</Button>
            <Button size="sm" disabled={runningManual} onClick={() => void confirmManualRun()}>
              {runningManual ? "提交中…" : "提交运行"}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Instance DAG Dialog */}
      <Dialog open={dagOpen} onOpenChange={setDagOpen}>
        <DialogContent className="max-h-[85dvh] max-w-2xl overflow-y-auto">
          <DialogHeader>
            <DialogTitle>实例依赖 DAG</DialogTitle>
            <DialogDescription>
              展示该实例上下游链路、状态及已绑定的资产版本；点击上游节点可定位至列表。
            </DialogDescription>
          </DialogHeader>
          {dagLoading ? (
            <div className="py-8 text-center text-[12.5px] text-muted-foreground">正在加载实例拓扑…</div>
          ) : dagData ? (
            <div className="space-y-4 text-[12px]">
              <div className="flex flex-wrap items-center justify-between gap-2 text-[11.5px] text-muted-foreground">
                <span className="tabular-nums">
                  上游节点 {dagData.upstreamCount ?? 0} · 下游受阻/消费 {dagData.downstreamCount ?? 0} · 合计 {dagData.nodes.length}
                </span>
                {dagData.truncated && (
                  <Button size="xs" variant="outline" onClick={() => void openDag(dagInstId, Math.min(200, dagLimit + 50))}>
                    已达上限，继续加载 (+50)
                  </Button>
                )}
              </div>
              <div className="space-y-2">
                <div className="font-medium text-muted-foreground">节点 ({dagData.nodes.length})</div>
                <div className="grid gap-2 sm:grid-cols-2">
                  {dagData.nodes.map((n) => {
                    const meta = STATUS_META[n.status] ?? { label: n.status, dot: "standby" };
                    const isRoot = n.id === dagData.rootId;
                    return (
                      <button
                        key={n.id}
                        type="button"
                        onClick={() => {
                          setHighlightId(n.id);
                          setDagOpen(false);
                          document.getElementById(`tinst-${n.id}`)?.scrollIntoView({ behavior: "smooth", block: "center" });
                        }}
                        className={`rounded-lg border p-2.5 text-left transition-colors hover:bg-muted/40 ${isRoot ? "border-teal-600/60 bg-teal-600/5" : ""}`}
                      >
                        <div className="flex items-center justify-between gap-2">
                          <StatusDot status={meta.dot as any} label={meta.label} />
                          {isRoot && <Badge variant="secondary" className="text-[10px]">当前实例</Badge>}
                        </div>
                        <div className="mt-1 font-semibold">{n.taskName}</div>
                        <div className="mt-0.5 font-mono text-[10.5px] text-muted-foreground">
                          {n.plannedAtUtc} · ver: {n.outputVersionId || "—"}
                        </div>
                      </button>
                    );
                  })}
                </div>
              </div>

              <div className="space-y-2">
                <div className="font-medium text-muted-foreground">依赖边与绑定版本 ({dagData.edges.length})</div>
                {dagData.edges.length === 0 ? (
                  <div className="rounded border bg-muted/15 px-3 py-4 text-center text-muted-foreground">
                    该实例无上游依赖边
                  </div>
                ) : (
                  <div className="space-y-1.5">
                    {dagData.edges.map((e, idx) => {
                      const fromNode = e.fromInstanceId ? dagNodeById.get(e.fromInstanceId) : undefined;
                      const toNode = dagNodeById.get(e.toInstanceId);
                      return (
                        <div key={idx} className="rounded border bg-muted/15 px-3 py-2 font-mono text-[11px]">
                          <div className="flex flex-wrap items-center gap-1.5">
                            <Badge variant="secondary" className="text-[10px]">
                              {e.direction === "downstream" ? "下游" : "上游"}
                            </Badge>
                            <span>{fromNode?.taskName || e.fromOutputName}</span>
                            <ArrowRight className="h-3 w-3 text-muted-foreground" />
                            <span>{toNode?.taskName || e.toInstanceId}</span>
                            <Badge variant="outline" className="text-[10px]">{e.depType}</Badge>
                            <Badge variant={e.satisfied ? "default" : "outline"} className="text-[10px]">
                              {e.satisfied ? "已满足" : "未满足"}
                            </Badge>
                          </div>
                          <div className="mt-1 text-muted-foreground">
                            绑定版本: {e.boundVersionId || "—"}
                            {e.expectedPlannedAtUtc ? ` · 预期上游: ${e.expectedPlannedAtUtc}` : ""}
                            {e.reason ? ` · ${e.reason}` : ""}
                          </div>
                        </div>
                      );
                    })}
                  </div>
                )}
              </div>
            </div>
          ) : null}
        </DialogContent>
      </Dialog>

      {/* Instance Log Dialog */}
      <Dialog open={Boolean(logInst)} onOpenChange={(v) => !v && setLogInst(null)}>
        <DialogContent className="max-w-2xl">
          <DialogHeader>
            <DialogTitle>实例执行日志 · {logInst?.taskName}</DialogTitle>
            <DialogDescription className="font-mono text-[11px]">
              {logInst?.id} · {logInst?.plannedAtUtc} · 状态: {logInst?.status}
            </DialogDescription>
          </DialogHeader>
          <pre className="max-h-[55dvh] overflow-auto rounded-lg border bg-muted/30 p-3 font-mono text-[11.5px] whitespace-pre-wrap">
            {logInst?.logText || logInst?.error || logInst?.waitReason || "暂无日志输出"}
          </pre>
        </DialogContent>
      </Dialog>

      {/* Workflow Shadow Diff & Cutover Dialog */}
      {cutoverWf && (
        <WorkflowCutoverDialog
          open={Boolean(cutoverWf)}
          onOpenChange={(v) => !v && setCutoverWf(null)}
          wsId={wsId}
          workflowId={cutoverWf.id}
          workflowName={cutoverWf.name}
          onChanged={() => {
            onWorkflowChanged?.();
            void load();
          }}
        />
      )}
    </div>
  );
}
