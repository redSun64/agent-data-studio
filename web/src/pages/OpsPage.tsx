import { useEffect, useState } from "react";
import { CalendarClock, Play, Plus, Workflow } from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Switch } from "@/components/ui/switch";
import { Head, useDesk, Pick } from "@/components/workbench";
import { Graph, statuses } from "@/components/flow-graph";
import { TaskInstancesPanel } from "@/components/task-instances-panel";
import { TimePicker } from "@/components/time-picker";
import { execute, shiftIsoDate, suggest } from "@/lib/flows";
import { today, demoDate } from "@/lib/query";
import {
  cronFromTime,
  dailyTimeFromCron,
  formatScheduleSummary,
  formatTimestamp,
  isDailyCron,
  todayInTimezone,
} from "@/lib/schedule";
import { api } from "@/lib/api";
import { mapRunInstance } from "@/lib/store";
import type { Flow, RunInstance } from "@/types/studio";

const PAGE_SIZE = 50;

export function OpsPage() {
  const { w, dispatch, state, patch, go, production, refreshWorkspace } = useDesk(),
    flows = w.flows ?? [],
    schedules = w.schedules ?? {},
    syncJobs = w.syncJobs ?? [];
  const [current, set] = useState(state.focus),
    [filter, show] = useState("all"),
    [busy, wait] = useState(false),
    [savingIds, setSavingIds] = useState<Record<string, boolean>>({}),
    [date, pick] = useState(() => todayInTimezone()),
    [serverRuns, setServerRuns] = useState<RunInstance[] | null>(null),
    [serverTotal, setServerTotal] = useState(0),
    [hasMore, setHasMore] = useState(false),
    [loadingMore, setLoadingMore] = useState(false),
    [deepRun, setDeepRun] = useState<RunInstance | null>(null),
    [deepNotFound, setDeepNotFound] = useState(false);

  useEffect(() => {
    if (state.focus) {
      set(state.focus);
      setDeepNotFound(false);
    }
  }, [state.focus]);

  // Server-side filtered & paginated run history in production (avoids clipping >100 runs).
  useEffect(() => {
    if (!production || state.activePage !== "runs") return;
    let cancelled = false;
    void api
      .listRuns(w.id, { status: filter, limit: PAGE_SIZE, offset: 0 })
      .then((res) => {
        if (cancelled) return;
        setServerRuns((res.runs || []).map((x) => mapRunInstance(x)));
        setServerTotal(Number(res.total || 0));
        setHasMore(Boolean(res.hasMore));
      })
      .catch(() => {
        if (!cancelled) setServerRuns(null);
      });
    return () => {
      cancelled = true;
    };
  }, [production, state.activePage, w.id, filter, w.runInstances.length]);

  const loadMoreRuns = async () => {
    if (!production || loadingMore || !hasMore) return;
    setLoadingMore(true);
    try {
      const offset = serverRuns?.length ?? 0;
      const res = await api.listRuns(w.id, { status: filter, limit: PAGE_SIZE, offset });
      const next = (res.runs || []).map((x) => mapRunInstance(x));
      setServerRuns((prev) => {
        const seen = new Set((prev || []).map((x) => x.id));
        return [...(prev || []), ...next.filter((x) => !seen.has(x.id))];
      });
      setServerTotal(Number(res.total || 0));
      setHasMore(Boolean(res.hasMore));
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setLoadingMore(false);
    }
  };

  const baseRuns = production && serverRuns !== null ? serverRuns : w.runInstances;
  const runs = production && serverRuns !== null ? serverRuns : baseRuns.filter((r) => filter === "all" || r.status === filter);

  // If a deep-linked run ID is outside the loaded page, fetch it directly before showing not-found.
  useEffect(() => {
    if (!production || state.activePage !== "runs" || !current) {
      setDeepRun(null);
      setDeepNotFound(false);
      return;
    }
    if (runs.some((x) => x.id === current) || w.runInstances.some((x) => x.id === current)) {
      setDeepRun(null);
      setDeepNotFound(false);
      return;
    }
    let cancelled = false;
    void api
      .getRun(w.id, current)
      .then((res) => {
        if (cancelled) return;
        setDeepRun(mapRunInstance(res.run));
        setDeepNotFound(false);
      })
      .catch(() => {
        if (!cancelled) {
          setDeepRun(null);
          setDeepNotFound(true);
        }
      });
    return () => {
      cancelled = true;
    };
  }, [production, state.activePage, w.id, current, runs, w.runInstances]);

  const allRunsCount = production && serverRuns !== null && filter === "all" ? serverTotal : w.runInstances.length;
  const missingTarget = Boolean(
    current &&
      !runs.some((x) => x.id === current) &&
      !w.runInstances.some((x) => x.id === current) &&
      !deepRun &&
      (!production || deepNotFound),
  );
  const r = current
    ? runs.find((x) => x.id === current) ?? deepRun ?? (missingTarget ? undefined : runs[0])
    : runs[0];

  async function updateFlowProd(
    f: Flow,
    changes: { cron?: string; time?: string; timezone?: string; bizDateOffsetDays?: number; enabled?: boolean },
  ) {
    if (savingIds[f.id]) return;
    setSavingIds((prev) => ({ ...prev, [f.id]: true }));
    try {
      // T12/A1: Send ONLY the explicitly changed fields + scheduleRevision!
      // Never echo draft properties back into the published schedule.
      await api.updateWorkflowSchedule(w.id, f.id, {
        ...changes,
        scheduleRevision: f.scheduleRevision,
      });
      await refreshWorkspace(w.id);
      toast.success(`已更新「${f.name}」线上调度设置`);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
      await refreshWorkspace(w.id).catch(() => undefined);
    } finally {
      setSavingIds((prev) => {
        const next = { ...prev };
        delete next[f.id];
        return next;
      });
    }
  }

  async function start(f: Flow, day: string, retry?: RunInstance, backfill = false) {
    wait(true);
    try {
      if (production) {
        let runId = "";
        if (retry) {
          const res = await api.retryRun(w.id, retry.id);
          runId = String((res.run as { id?: string })?.id || "");
        } else {
          const reqId = `${backfill ? "bf" : "mn"}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
          const res = await api.runWorkflow(w.id, f.id, {
            bizDate: day,
            trigger: backfill ? "backfill" : "manual",
            idempotencyKey: reqId,
          });
          runId = String((res.run as { id?: string })?.id || "");
          if (res.reused) toast.info("同一请求已提交，已打开既有实例");
          else toast.success("已提交持久运行");
        }
        await refreshWorkspace(w.id);
        show("all");
        set(runId);
        go("runs", runId);
        return;
      }
      const { assets, run } = await execute(w, f, day, backfill ? "backfill" : "manual", retry);
      patch({ assets, runInstances: [run, ...w.runInstances] });
      show("all");
      set(run.id);
      go("runs", run.id);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      wait(false);
    }
  }

  async function cancelRun(runId: string) {
    wait(true);
    try {
      await api.cancelRun(w.id, runId);
      await refreshWorkspace(w.id);
      toast.info("已发送取消请求，子进程将被终止");
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      wait(false);
    }
  }

  if (state.activePage === "schedule") {
    const hasProdItems = flows.length > 0;
    const hasDemoItems = !production && (w.pipelines.length > 0 || w.models.length > 0);
    return (
      <>
        <Head
          title="调度管理"
          description={
            production
              ? "工作流周期调度：启用后由服务端按工作流时区触发，关闭浏览器不影响运行。"
              : "本地模拟调度管理：保存计划后可立即执行，浏览器不会在后台定时运行。"
          }
        >
          <Button size="sm" variant="outline" onClick={() => go("flows")}>
            <Plus />
            新建工作流
          </Button>
          <Button size="sm" variant="outline" onClick={() => go("runs")}>
            运行实例
          </Button>
        </Head>

        {!hasProdItems && !hasDemoItems ? (
          <div className="flex min-h-[220px] flex-col items-center justify-center rounded-xl border bg-card px-6 py-10 text-center">
            <div className="mb-3 flex h-10 w-10 items-center justify-center rounded-xl bg-muted text-muted-foreground">
              <CalendarClock className="h-5 w-5" />
            </div>
            <h2 className="text-[15px] font-semibold text-foreground">还没有工作流调度</h2>
            <p className="mt-1 max-w-md text-[13px] leading-[20px] text-muted-foreground">
              先创建工作流，再设置运行时间和时区。
              {syncJobs.length > 0 ? ` 当前空间有 ${syncJobs.length} 个独立同步任务，可在「数据集成」中手动触发或编排进工作流。` : ""}
            </p>
            <div className="mt-4 flex flex-wrap items-center justify-center gap-2">
              <Button size="sm" onClick={() => go("flows")}>
                <Workflow />
                创建工作流
              </Button>
              {syncJobs.length > 0 && (
                <Button size="sm" variant="outline" onClick={() => go("pipelines")}>
                  查看同步任务 ({syncJobs.length})
                </Button>
              )}
            </div>
          </div>
        ) : (
          <div className="overflow-hidden rounded-xl border bg-card px-4 py-1">
            {flows.map((f) => {
              // T12/A1: OpsPage ALWAYS displays published schedule metadata, never draft edits.
              const pubCron = f.publishedCron ?? f.cron;
              const pubTime = f.publishedTime ?? f.time;
              const pubTZ = f.publishedTimezone ?? f.timezone;
              const pubOffset = f.publishedBizDateOffsetDays ?? f.bizDateOffsetDays ?? 0;
              const expr = (pubCron || "").trim() || cronFromTime(pubTime || "03:00");
              const complex = !isDailyCron(expr);
              const isSaving = Boolean(savingIds[f.id]);
              return (
                <div key={f.id} className="line flex-wrap gap-3">
                  <div className="min-w-0 flex-1">
                    <Button variant="link" className="h-auto p-0 font-medium" onClick={() => go("flows", f.id)}>
                      {f.name}
                    </Button>
                    <div className="font-mono text-[11.5px] text-muted-foreground">
                      工作流 · {f.publishedRevision ? `线上 r${f.publishedRevision}` : `草稿 r${f.revision}`}
                      {f.hasUnpublishedDraft ? "（含未发布草稿）" : ""} · {formatScheduleSummary(pubCron, pubTime, pubTZ)} ·{" "}
                      {pubOffset === 0 ? "当天" : `T${pubOffset}`}
                    </div>
                  </div>
                  {complex ? (
                    <Badge variant="outline" className="font-mono text-[11.5px]" title="复杂 Cron 请进入工作流编辑">
                      {expr}
                    </Badge>
                  ) : (
                    <TimePicker
                      className="w-32"
                      disabled={isSaving}
                      value={dailyTimeFromCron(expr) || pubTime || "03:00"}
                      onChange={(t) => {
                        const nextCron = cronFromTime(t);
                        if (production) void updateFlowProd(f, { time: t, cron: nextCron });
                        else
                          patch({
                            flows: flows.map((z) => (z === f ? { ...z, time: t, cron: nextCron } : z)),
                          });
                      }}
                    />
                  )}
                  <Switch
                    disabled={isSaving}
                    checked={f.enabled}
                    aria-label={`启用或停用 ${f.name}`}
                    onCheckedChange={(enabled) => {
                      if (production) void updateFlowProd(f, { enabled });
                      else patch({ flows: flows.map((z) => (z === f ? { ...z, enabled } : z)) });
                    }}
                  />
                  <Button
                    size="sm"
                    variant="outline"
                    disabled={busy || isSaving}
                    onClick={() =>
                      start(
                        f,
                        production
                          ? shiftIsoDate(todayInTimezone(pubTZ || "Asia/Shanghai"), pubOffset)
                          : f.steps.some((s) => s.ref.startsWith("mdl-"))
                            ? "2026-12-21"
                            : today(),
                      )
                    }
                  >
                    <Play className="h-3.5 w-3.5" />
                    {isSaving ? "保存中…" : "立即运行"}
                  </Button>
                </div>
              );
            })}
            {!production &&
              [...w.pipelines, ...w.models].map((t) => {
                const pipe = "streams" in t,
                  cdc = pipe && t.modeSummary === "cdc";
                const plan = schedules[t.id] ?? {
                  enabled: pipe ? t.status !== "paused" : t.triggerMode === "cron",
                  time: pipe ? (t.schedule.match(/\d\d:\d\d/)?.[0] ?? "02:00") : "03:00",
                };
                function update(v: Partial<typeof plan>) {
                  const next = { ...plan, ...v };
                  if (pipe) {
                    patch({
                      pipelines: w.pipelines.map((p) =>
                        p.id === t.id
                          ? { ...p, status: next.enabled ? "idle" : "paused", schedule: "每日 " + next.time }
                          : p,
                      ),
                    });
                  } else {
                    const [h, m] = next.time.split(":");
                    patch({
                      models: w.models.map((x) =>
                        x.id === t.id
                          ? { ...x, triggerMode: next.enabled ? "cron" : "manual", cron: +m + " " + +h + " * * *" }
                          : x,
                      ),
                      schedules: { ...schedules, [t.id]: next },
                    });
                  }
                }
                return (
                  <div className="line" key={t.id}>
                    <Button
                      variant="link"
                      onClick={() => {
                        if (pipe) dispatch({ type: "SELECT_PIPELINE", id: t.id });
                        go(pipe ? "pipelines" : "models", t.id);
                      }}
                    >
                      {t.name}
                    </Button>
                    <span>{cdc ? "持续 CDC" : pipe ? "数据同步" : "SQL 模型"}</span>
                    {!cdc && (
                      <TimePicker
                        className="w-32"
                        value={plan.time}
                        onChange={(t) => update({ time: t })}
                      />
                    )}
                    <Switch
                      checked={cdc ? t.status === "running" : plan.enabled}
                      onCheckedChange={(enabled) =>
                        cdc ? dispatch({ type: "TOGGLE_PIPELINE_STATUS", id: t.id }) : update({ enabled })
                      }
                    />
                    <Button
                      size="sm"
                      variant="outline"
                      disabled={busy}
                      onClick={() => {
                        if (pipe) {
                          dispatch({ type: "RUN_PIPELINE_SYNC", id: t.id });
                          go("runs");
                        } else start({ ...suggest(w, t.id), name: t.name }, demoDate(t.id));
                      }}
                    >
                      立即运行
                    </Button>
                  </div>
                );
              })}
          </div>
        )}
        {production && (
          <TaskInstancesPanel
            wsId={w.id}
            wsSlug={w.slug}
            workflows={(w.flows ?? []).map((x) => ({ id: x.id, name: x.name, enabled: x.enabled }))}
            onWorkflowChanged={() => void refreshWorkspace(w.id).catch(() => undefined)}
          />
        )}
      </>
    );
  }

  return (
    <>
      <Head
        title="运行实例"
        description="查看工作流 DAG 执行诊断，支持失败续跑与按日补数据；独立同步批次请前往「数据集成」。"
      >
        <div>
          <Pick
            label="状态"
            value={filter}
            options={[
              ["all", "全部状态"],
              ["queued", "排队中"],
              ["running", "运行中"],
              ["success", "成功"],
              ["failed", "失败"],
              ["canceled", "已取消"],
              ["unknown", "未知"],
            ]}
            onChange={show}
          />
        </div>
      </Head>

      {allRunsCount === 0 && !missingTarget && filter === "all" ? (
        <div className="flex min-h-[220px] flex-col items-center justify-center rounded-xl border bg-card px-6 py-10 text-center">
          <div className="mb-3 flex h-10 w-10 items-center justify-center rounded-xl bg-muted text-muted-foreground">
            <Workflow className="h-5 w-5" />
          </div>
          <h2 className="text-[15px] font-semibold text-foreground">暂无工作流运行记录</h2>
          <p className="mt-1 max-w-md text-[13px] leading-[20px] text-muted-foreground">
            {syncJobs.length > 0
              ? `当前空间有 ${syncJobs.length} 个独立同步任务，其执行批次与日志在「数据集成」中查看。`
              : "创建并试运行工作流后，这里会展示 DAG 执行拓扑、节点耗时与日志。"}
          </p>
          <div className="mt-4 flex flex-wrap items-center justify-center gap-2">
            {syncJobs.length > 0 && (
              <Button size="sm" onClick={() => go("pipelines")}>
                查看同步批次 ({syncJobs.length})
              </Button>
            )}
            <Button size="sm" variant={syncJobs.length > 0 ? "outline" : "default"} onClick={() => go("flows")}>
              去工作流
            </Button>
          </div>
        </div>
      ) : missingTarget ? (
        <div className="flex min-h-[200px] flex-col items-center justify-center rounded-xl border bg-card px-6 py-10 text-center">
          <h2 className="text-[15px] font-semibold text-foreground">找不到指定的运行实例</h2>
          <p className="mt-1 font-mono text-[12px] text-muted-foreground">ID：{current}</p>
          <div className="mt-4">
            <Button size="sm" variant="outline" onClick={() => { set(undefined); go("runs"); }}>
              返回全部实例
            </Button>
          </div>
        </div>
      ) : runs.length === 0 ? (
        <div className="flex min-h-[180px] flex-col items-center justify-center rounded-xl border bg-card px-6 py-8 text-center">
          <h2 className="text-[14px] font-semibold text-foreground">没有符合当前条件的实例</h2>
          <p className="mt-1 text-[12.5px] text-muted-foreground">
            当前筛选：{statuses[filter] || filter}
          </p>
          <div className="mt-3">
            <Button size="sm" variant="outline" onClick={() => show("all")}>
              清除筛选
            </Button>
          </div>
        </div>
      ) : (
        <div className="desk">
          <aside>
            {runs.map((x) => (
              <button
                key={x.id}
                onClick={() => {
                  set(x.id);
                  go("runs", x.id);
                }}
                className={"w-full rounded-lg p-2 text-left hover:bg-muted " + (x === r ? "bg-muted" : "")}
              >
                <div className="truncate">{x.targetName}</div>
                <div className="sub">
                  {x.bizDate} ·{" "}
                  <span className={x.status === "failed" ? "text-red-500" : ""}>
                    {statuses[x.status] || x.status}
                  </span>
                </div>
              </button>
            ))}
            {production && serverRuns !== null && serverTotal > 0 && (
              <div className="space-y-1.5 border-t pt-2 text-center">
                <div className="text-[11.5px] text-muted-foreground tabular-nums">
                  已加载 {runs.length} / {serverTotal}
                </div>
                {hasMore && (
                  <Button size="xs" variant="outline" className="w-full" disabled={loadingMore} onClick={() => void loadMoreRuns()}>
                    {loadingMore ? "加载中…" : "加载更多"}
                  </Button>
                )}
              </div>
            )}
          </aside>
          {r && (
            <article className="space-y-4">
              <Head title={r.targetName}>
                {r.flow ? (
                  <>
                    <Button
                      size="sm"
                      variant="outline"
                      onClick={() => go("flows", flows.some((f) => f.id === r.flow?.id) ? r.flow!.id : r.id)}
                    >
                      查看定义
                    </Button>
                    {!production && (
                      <Button size="sm" disabled={busy} onClick={() => start(r.flow!, r.bizDate)}>
                        重跑
                      </Button>
                    )}
                    {r.status === "failed" && (
                      <Button size="sm" disabled={busy} onClick={() => start(r.flow!, r.bizDate, r)}>
                        从失败节点继续
                      </Button>
                    )}
                    {(r.status === "running" || r.status === "queued") && production && (
                      <Button size="sm" variant="destructive" disabled={busy} onClick={() => cancelRun(r.id)}>
                        取消运行
                      </Button>
                    )}
                  </>
                ) : production ? null : (
                  <Button
                    size="sm"
                    onClick={() => {
                      dispatch({ type: "RERUN_INSTANCE", instanceId: r.id });
                      set(undefined);
                      show("all");
                    }}
                  >
                    模拟重跑
                  </Button>
                )}
              </Head>
              <p className="sub" title={r.startedAt}>
                {statuses[r.status] || r.status} · {formatTimestamp(r.startedAt)} · {r.durationMs} ms · 写入 {r.rowsWritten} 行 · 业务日 {r.bizDate}
                {r.error ? ` · ${r.error}` : ""}
              </p>
              {r.flow && (
                <>
                  <div className="h-72">
                    <Graph slug={w.slug} steps={r.flow.steps} results={r.results} />
                  </div>
                  <div className="flex flex-wrap items-center gap-3">
                    <Input className="w-44" type="date" value={date} onChange={(e) => pick(e.target.value)} />
                    <Button
                      size="sm"
                      variant="outline"
                      disabled={!date || busy}
                      onClick={() => start(r.flow!, date, undefined, true)}
                    >
                      按日补数据
                    </Button>
                    <span className="sub">沿用实例拓扑，使用当前资源与样本</span>
                  </div>
                  {r.results?.map((x) => {
                    const s = r.flow?.steps.find((n) => n.id === x.id);
                    const a = s ? w.assets.find((a) => a.modelId === s.ref || a.id === s.ref) : undefined;
                    return (
                      <div className="line" key={x.id}>
                        <span>{s?.label || x.id}</span>
                        <span>
                          {statuses[x.status] || x.status} · {x.ms} ms
                        </span>
                        <span className="text-muted-foreground">{x.detail}</span>
                        {a && (
                          <Button variant="link" onClick={() => go("catalog", a.id)}>
                            查看资产
                          </Button>
                        )}
                      </div>
                    );
                  })}
                </>
              )}
              <pre className="rounded-lg bg-muted p-4 text-2xs whitespace-pre-wrap">{r.logExcerpt || "暂无日志摘要"}</pre>
            </article>
          )}
        </div>
      )}
    </>
  );
}
