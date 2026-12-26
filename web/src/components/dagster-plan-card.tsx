import { useCallback, useEffect, useState } from "react";
import { Activity, ChevronDown, ChevronRight, ExternalLink, RefreshCw, RotateCcw, Terminal } from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { StatusDot } from "@/components/studio-bits";
import { api } from "@/lib/api";

interface PlanRow {
  taskId: string;
  taskName: string;
  taskKind: string;
  outputName: string;
  plannedAtUtc: string;
  plannedAtLocal: string;
  logicalPeriod: string;
  bizDate: string;
  timezone: string;
  frequency: string;
  status: string;
  waitReason?: string;
  blockingTaskId?: string;
  dagsterRunId?: string;
  execKey?: string;
  attempt?: number;
  durationMs?: number;
  outputAssetId?: string;
  outputVersionId?: string;
  rowCount?: number;
  error?: string;
  releaseId?: string;
  triggerKind?: string;
  isHistorical?: boolean;
  manualCount?: number;
  manualExecutions?: {
    execKey: string;
    dagsterRunId: string;
    triggerKind: string;
    status: string;
    attempt?: number;
    durationMs?: number;
    outputAssetId?: string;
    outputVersionId?: string;
    rowCount?: number;
    isHistorical?: boolean;
    error?: string;
    finishedAt?: string;
  }[];
}

type DotStatus = "connected" | "warning" | "error" | "standby" | "running" | "idle" | "paused" | "draft" | "published" | "modified";

const PLAN_STATUS_META: Record<string, { label: string; dot: DotStatus }> = {
  waiting_time: { label: "未到点", dot: "standby" },
  waiting_upstream: { label: "等待上游", dot: "modified" },
  pending_dispatch: { label: "待触发", dot: "modified" },
  missed: { label: "已超窗", dot: "warning" },
  paused: { label: "已暂停", dot: "paused" },
  canceled: { label: "已取消", dot: "paused" },
  running: { label: "运行中", dot: "running" },
  success: { label: "成功", dot: "published" },
  failed: { label: "失败", dot: "error" },
};

function stripAnsi(s: string): string {
  return s.replace(/\u001b\[[0-9;]*[a-zA-Z]/g, "");
}

export function DagsterPlanCard({ wsId, bizDate }: { wsId: string; bizDate?: string }) {
  const [status, setStatus] = useState<{
    enabled: boolean;
    healthy: boolean;
    healthError?: string;
    state?: { activeReleaseId?: string; loadedReleaseId?: string; lastSyncError?: string };
  } | null>(null);
  const [plans, setPlans] = useState<PlanRow[]>([]);
  const [loading, setLoading] = useState(false);
  const [logOpen, setLogOpen] = useState(false);
  const [logRunId, setLogRunId] = useState("");
  const [logEvents, setLogEvents] = useState<{ type: string; message: string; level: string; timestamp: string; stepKey: string }[]>([]);
  const [logLoading, setLogLoading] = useState(false);
  const [expandedManual, setExpandedManual] = useState<Record<string, boolean>>({});
  const [reconciling, setReconciling] = useState(false);

  const computeLookbackHours = (bd?: string): number => {
    if (!bd) return 24;
    const d = Date.parse(bd + "T00:00:00Z");
    if (Number.isNaN(d)) return 24;
    const diffH = Math.ceil((Date.now() - d) / 3600000) + 48;
    return Math.min(24 * 30, Math.max(24, diffH));
  };

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const [st, pl] = await Promise.all([
        api.getDagsterStatus(wsId),
        api.getDagsterPlan(wsId, {
          bizDate: bizDate || undefined,
          lookbackHours: computeLookbackHours(bizDate),
          lookaheadHours: 24,
        }),
      ]);
      setStatus(st);
      const rawPlans = (pl.plans || []) as unknown as PlanRow[];
      // Sort real executions & blocked/due items before future "waiting_time" placeholders.
      rawPlans.sort((a, b) => {
        const aReal = a.dagsterRunId || (a.manualCount ?? 0) > 0 ? 0 : a.status === "waiting_time" ? 2 : 1;
        const bReal = b.dagsterRunId || (b.manualCount ?? 0) > 0 ? 0 : b.status === "waiting_time" ? 2 : 1;
        if (aReal !== bReal) return aReal - bReal;
        return b.plannedAtUtc.localeCompare(a.plannedAtUtc);
      });
      setPlans(rawPlans);
    } catch {
      setStatus(null);
    } finally {
      setLoading(false);
    }
  }, [wsId, bizDate]);

  useEffect(() => {
    void load();
  }, [load]);

  const openLogs = async (runId: string) => {
    setLogRunId(runId);
    setLogOpen(true);
    setLogLoading(true);
    try {
      const res = await api.getDagsterRunLogs(wsId, runId);
      setLogEvents(res.events || []);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
      setLogEvents([]);
    } finally {
      setLogLoading(false);
    }
  };

  const retryRun = async (runId: string) => {
    try {
      const res = await api.retryDagsterRun(wsId, runId);
      toast.success(`已通过 Dagster 提交重试：${res.dagsterRunId.slice(0, 8)}`);
      await load();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    }
  };

  const reconcileNow = async () => {
    setReconciling(true);
    try {
      const res = await fetch(`/api/workspaces/${encodeURIComponent(wsId)}/dagster/reconcile`, { method: "POST" });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      toast.success("已触发 Dagster 对账同步");
      await load();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setReconciling(false);
    }
  };

  const backfillMissed = async (p: PlanRow) => {
    try {
      const key = `backfill-${p.taskId}-${p.logicalPeriod}-${Date.now()}`;
      const res = await api.runTask(wsId, p.taskId, p.bizDate || undefined, key, "default", p.logicalPeriod || undefined);
      const warn = res.warnings?.[0];
      if (warn) {
        toast.warning(`已提交补跑「${p.taskName}」（${p.logicalPeriod}），注意：${warn}`);
      } else {
        toast.success(`已提交补跑「${p.taskName}」（${p.logicalPeriod}）`);
      }
      await load();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    }
  };

  if (!status?.enabled) {
    return null;
  }
  const syncPending = Boolean(
    status.state?.activeReleaseId &&
      (status.state.loadedReleaseId !== status.state.activeReleaseId || status.state.lastSyncError),
  );

  return (
    <div className="rounded-xl border bg-card">
      <div className="flex flex-wrap items-center justify-between gap-2 border-b px-4 py-2.5">
        <div className="flex flex-wrap items-center gap-2 text-[12.5px]">
          <Activity className="h-3.5 w-3.5 text-emerald-600 dark:text-emerald-400" />
          <span className="font-medium">Dagster OSS 编排引擎</span>
          <Badge variant={status.healthy ? "default" : "destructive"} className="text-[10.5px]">
            {status.healthy ? "在线" : "未连接"}
          </Badge>
          {status.state?.activeReleaseId && (
            <span className="font-mono text-[11px] text-muted-foreground">
              {syncPending ? "目标版本" : "生效版本"} {status.state.activeReleaseId}
              {syncPending && status.state.loadedReleaseId && (
                <> · 已加载 {status.state.loadedReleaseId}</>
              )}
            </span>
          )}
          {syncPending && (
            <Badge variant="outline" className="border-amber-500/50 text-[10.5px] text-amber-700 dark:text-amber-300">
              待同步
            </Badge>
          )}
        </div>
        <div className="flex items-center gap-1.5">
          {syncPending && (
            <Button size="xs" variant="outline" disabled={reconciling} onClick={() => void reconcileNow()}>
              <RefreshCw className="h-3 w-3" /> {reconciling ? "对账中…" : "对账同步"}
            </Button>
          )}
          <Button size="xs" variant="outline" disabled={loading} onClick={() => void load()}>
            <RefreshCw className="h-3 w-3" /> 刷新计划
          </Button>
        </div>
      </div>
      {status.healthError && (
        <div className="border-b bg-destructive/5 px-4 py-1.5 text-[11.5px] text-destructive">
          {status.healthError}
        </div>
      )}
      {status.state?.lastSyncError && (
        <div className="border-b bg-amber-500/5 px-4 py-1.5 text-[11.5px] text-amber-700 dark:text-amber-300">
          尚未完全生效：{status.state.lastSyncError}
        </div>
      )}
      {plans.length === 0 ? (
        <div className="px-4 py-4 text-[12px] text-muted-foreground">
          未来 24 小时及过去 24 小时暂无已发布的周期计划点（计划为只读推算，不提前落可执行实例）。
        </div>
      ) : (
        <div className="overflow-x-auto">
          <table className="w-full text-left text-[12px]">
            <thead className="border-b bg-muted/40 text-[11.5px] text-muted-foreground">
              <tr>
                <th className="px-3 py-2 font-medium">计划时刻</th>
                <th className="px-3 py-2 font-medium">任务</th>
                <th className="px-3 py-2 font-medium">逻辑周期 / 业务日</th>
                <th className="px-3 py-2 font-medium">状态</th>
                <th className="px-3 py-2 font-medium">Dagster Run</th>
                <th className="px-3 py-2 font-medium">产出版本 / 行数</th>
                <th className="px-3 py-2 font-medium">操作</th>
              </tr>
            </thead>
            <tbody className="divide-y">
              {plans.slice(0, 40).map((p, idx) => {
                const sm = PLAN_STATUS_META[p.status] || { label: p.status, dot: "standby" };
                const rowKey = `${p.taskId}|${p.logicalPeriod}`;
                const manuals = p.manualExecutions || [];
                const isExp = !!expandedManual[rowKey];
                return (
                  <tr key={`${rowKey}-${idx}`} className="align-top">
                    <td className="whitespace-nowrap px-3 py-2 font-mono text-[11.5px] tabular-nums">
                      <div>{p.plannedAtLocal}</div>
                      <div className="text-[10.5px] text-muted-foreground">{p.timezone}</div>
                    </td>
                    <td className="px-3 py-2">
                      <div className="font-medium">{p.taskName}</div>
                      <div className="font-mono text-[10.5px] text-muted-foreground">{p.outputName}</div>
                    </td>
                    <td className="whitespace-nowrap px-3 py-2 font-mono text-[11px] tabular-nums">
                      <div>{p.logicalPeriod || "—"}</div>
                      <div className="text-[10.5px] text-muted-foreground">biz: {p.bizDate || "—"}</div>
                    </td>
                    <td className="max-w-[300px] px-3 py-2">
                      <div className="flex flex-wrap items-center gap-1.5">
                        <StatusDot status={sm.dot} />
                        <span>{sm.label}</span>
                        {p.attempt ? <span className="font-mono text-[10.5px] text-muted-foreground">#{p.attempt}</span> : null}
                        {p.isHistorical && (
                          <Badge variant="outline" className="border-amber-500/50 px-1 py-0 text-[10px] text-amber-700 dark:text-amber-300">历史</Badge>
                        )}
                        {manuals.length > 0 && (
                          <button
                            type="button"
                            className="inline-flex items-center gap-0.5 rounded border px-1.5 py-0 text-[10px] text-muted-foreground hover:bg-muted"
                            onClick={() => setExpandedManual((prev) => ({ ...prev, [rowKey]: !prev[rowKey] }))}
                          >
                            {isExp ? <ChevronDown className="h-2.5 w-2.5" /> : <ChevronRight className="h-2.5 w-2.5" />}
                            手动记录 {manuals.length}
                          </button>
                        )}
                      </div>
                      {p.waitReason && (
                        <div className="mt-0.5 text-[11px] text-muted-foreground">{p.waitReason}</div>
                      )}
                      {isExp && manuals.length > 0 && (
                        <div className="mt-1.5 space-y-1 rounded-md border bg-muted/30 p-2 text-[10.5px]">
                          {manuals.map((m) => (
                            <div key={m.execKey} className="flex flex-wrap items-center justify-between gap-2 font-mono">
                              <div className="flex flex-wrap items-center gap-1.5">
                                <Badge variant="outline" className="px-1 py-0 text-[9.5px]">{m.triggerKind}</Badge>
                                <span>{m.status}</span>
                                <span className="text-muted-foreground">{m.dagsterRunId ? m.dagsterRunId.slice(0, 8) : "—"}</span>
                                {m.outputVersionId && <span className="text-muted-foreground">{m.outputVersionId.slice(0, 14)}</span>}
                                {m.isHistorical && <Badge variant="outline" className="border-amber-500/50 px-1 py-0 text-[9.5px] text-amber-700">历史</Badge>}
                              </div>
                              {m.dagsterRunId && (
                                <button
                                  type="button"
                                  className="text-primary hover:underline"
                                  onClick={() => void openLogs(m.dagsterRunId)}
                                >
                                  日志
                                </button>
                              )}
                            </div>
                          ))}
                        </div>
                      )}
                    </td>
                    <td className="px-3 py-2 font-mono text-[11px]">
                      {p.dagsterRunId ? (
                        <span className="tabular-nums">{p.dagsterRunId.slice(0, 12)}</span>
                      ) : (
                        <span className="text-muted-foreground">—</span>
                      )}
                    </td>
                    <td className="px-3 py-2 font-mono text-[11px] tabular-nums">
                      {p.outputVersionId ? (
                        <div>
                          <div>{p.outputVersionId.slice(0, 16)}</div>
                          <div className="text-[10.5px] text-muted-foreground">{(p.rowCount ?? 0).toLocaleString()} 行</div>
                        </div>
                      ) : (
                        <span className="text-muted-foreground">—</span>
                      )}
                    </td>
                    <td className="px-3 py-2">
                      <div className="flex items-center gap-1">
                        {p.dagsterRunId && (
                          <Button size="xs" variant="outline" onClick={() => void openLogs(p.dagsterRunId!)}>
                            <Terminal className="h-3 w-3" /> 日志
                          </Button>
                        )}
                        {p.dagsterRunId && p.status === "failed" && (
                          <Button size="xs" variant="outline" onClick={() => void retryRun(p.dagsterRunId!)}>
                            <RotateCcw className="h-3 w-3" /> 重试
                          </Button>
                        )}
                        {p.status === "missed" && (
                          <Button size="xs" variant="outline" onClick={() => void backfillMissed(p)}>
                            补跑
                          </Button>
                        )}
                      </div>
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}

      <Dialog open={logOpen} onOpenChange={setLogOpen}>
        <DialogContent className="sm:max-w-4xl">
          <DialogHeader>
            <DialogTitle className="flex items-center gap-2 font-mono text-[14px]">
              <ExternalLink className="h-4 w-4" /> Dagster Run 日志 · {logRunId}
            </DialogTitle>
            <DialogDescription>来自 Dagster OSS GraphQL 事件流的实时日志</DialogDescription>
          </DialogHeader>
          <div className="max-h-[420px] overflow-auto rounded-lg border bg-muted/30 p-3 font-mono text-[11.5px] leading-relaxed">
            {logLoading ? (
              <div className="text-muted-foreground">正在加载事件日志…</div>
            ) : logEvents.length === 0 ? (
              <div className="text-muted-foreground">暂无事件日志</div>
            ) : (
              logEvents.map((ev, i) => (
                <div key={i} className="mb-1 flex gap-2">
                  <span className="shrink-0 text-muted-foreground">[{ev.level || ev.type}]</span>
                  <span className="whitespace-pre-wrap break-all">{stripAnsi(ev.message || ev.stepKey || ev.type)}</span>
                </div>
              ))
            )}
          </div>
        </DialogContent>
      </Dialog>
    </div>
  );
}
