import { useState } from "react";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Switch } from "@/components/ui/switch";
import { Head, ListItem, useDesk, Pick } from "@/components/workbench";
import { Graph, statuses } from "@/components/flow-graph";
import { execute, suggest } from "@/lib/flows";
import { today, demoDate } from "@/lib/query";
import { api } from "@/lib/api";
import type { Flow, RunInstance } from "@/types/studio";
export function OpsPage() {
  const { w, dispatch, state, patch, go, production, refreshWorkspace } = useDesk(),
    flows = w.flows ?? [],
    schedules = w.schedules ?? {};
  const [current, set] = useState(state.focus),
    [filter, show] = useState("all"),
    [busy, wait] = useState(false),
    [date, pick] = useState(today());
  const runs = w.runInstances.filter((r) => filter === "all" || r.status === filter);
  const r = runs.find((x) => x.id === current) ?? runs[0];
  async function updateFlowProd(f: Flow, changes: Partial<Flow>) {
    try {
      const next = { ...f, ...changes };
      await api.updateWorkflow(w.id, f.id, {
        id: f.id,
        name: next.name,
        description: next.description || "",
        steps: next.steps,
        cron: next.cron || "",
        time: next.time,
        timezone: next.timezone || "Asia/Shanghai",
        enabled: next.enabled,
        revision: f.revision,
      });
      await refreshWorkspace(w.id);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
      await refreshWorkspace(w.id).catch(() => undefined);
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
          const res = await api.runWorkflow(w.id, f.id, { bizDate: day, trigger: backfill ? "backfill" : "manual" });
          runId = String((res.run as { id?: string })?.id || "");
          if (res.reused) toast.info("同一业务日与定义版本的运行已存在，已打开既有实例");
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
  if (state.activePage === "schedule")
    return (
      <>
        <Head
          title="调度任务"
          description={production ? "启用后由服务端按工作流时区运行，关闭浏览器不影响调度。" : "本地模拟调度管理：保存计划后可立即执行，浏览器不会在后台定时运行。"}
        >
          <Button size="sm" variant="outline" onClick={() => go("runs")}>
            运行实例
          </Button>
        </Head>
        <div className="overflow-hidden rounded-xl border bg-card px-4 py-1">
        {flows.map((f) => (
          <div key={f.id} className="line">
            <Button variant="link" onClick={() => go("flows", f.id)}>
              {f.name}
            </Button>
            <span>工作流 · r{f.revision}</span>
            <Input
              className="w-32"
              type="time"
              value={f.time}
              onChange={(e) => {
                if (!e.target.value) return;
                if (production) void updateFlowProd(f, { time: e.target.value, cron: "" });
                else patch({ flows: flows.map((z) => (z === f ? { ...z, time: e.target.value } : z)) });
              }}
            />
            <Switch
              checked={f.enabled}
              onCheckedChange={(enabled) => {
                if (production) void updateFlowProd(f, { enabled });
                else patch({ flows: flows.map((z) => (z === f ? { ...z, enabled } : z)) });
              }}
            />
            <Button
              size="sm"
              variant="outline"
              disabled={busy}
              onClick={() => start(f, f.steps.some((s) => s.ref.startsWith("mdl-")) ? "2026-12-21" : today())}
            >
              立即运行
            </Button>
          </div>
        ))}
        {!production && [...w.pipelines, ...w.models].map((t) => {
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
                  go(pipe ? "pipelines" : "sql", t.id);
                }}
              >
                {t.name}
              </Button>
              <span>{cdc ? "持续 CDC" : pipe ? "数据同步" : "SQL 模型"}</span>
              {!cdc && (
                <Input
                  className="w-32"
                  type="time"
                  value={plan.time}
                  onChange={(e) => e.target.value && update({ time: e.target.value })}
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
      </>
    );
  return (
    <>
      <Head title="运行实例" description="查看同步、模型与工作流 DAG 的执行诊断，支持失败续跑与按日补数据。">
        <div>
          <Pick
            label="状态"
            value={filter}
            options={[
              ["all", "全部状态"],
              ["failed", "失败"],
              ["success", "成功"],
              ["running", "运行中"],
            ]}
            onChange={show}
          />
        </div>
      </Head>
      <div className="desk">
        <aside>
          {runs.map((x) => (
            <button
              key={x.id}
              onClick={() => set(x.id)}
              className={"text-left w-full p-2 rounded-lg hover:bg-muted " + (x === r ? "bg-muted" : "")}
            >
              <div className="truncate">{x.targetName}</div>
              <div className="sub">
                {x.bizDate} ·{" "}
                <span className={x.status === "failed" ? "text-red-500" : ""}>{statuses[x.status]}</span>
              </div>
            </button>
          ))}
        </aside>
        {r ? (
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
                  {!production && <Button size="sm" disabled={busy} onClick={() => start(r.flow!, r.bizDate)}>重跑</Button>}
                  {r.status === "failed" && (
                    <Button size="sm" disabled={busy} onClick={() => start(r.flow!, r.bizDate, r)}>
                    从失败节点继续
                  </Button>
                  )}
                  {(r.status === "running" || (r.status as string) === "queued") && production && (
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
            <p className="sub">
              {statuses[r.status] || r.status} · {r.startedAt} · {r.durationMs} ms · 写入 {r.rowsWritten} 行 · 业务日{" "}
              {r.bizDate}
              {r.error ? ` · ${r.error}` : ""}
            </p>
            {r.flow && (
              <>
                <div className="h-72">
                  <Graph slug={w.slug} steps={r.flow.steps} results={r.results} />
                </div>
                <div className="flex items-center gap-3">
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
                  const s = r.flow!.steps.find((n) => n.id === x.id)!;
                  const a = w.assets.find((a) => a.modelId === s.ref || a.id === s.ref);
                  return (
                    <div className="line" key={x.id}>
                      {s.label}
                      <span>
                        {statuses[x.status]} · {x.ms} ms
                      </span>
                      {x.detail}
                      {a && (
                        <Button variant="link" onClick={() => go("assets", a.id)}>
                          查看资产
                        </Button>
                      )}
                    </div>
                  );
                })}
              </>
            )}
            <pre className="rounded-lg bg-muted p-4 whitespace-pre-wrap text-2xs">{r.logExcerpt}</pre>
          </article>
        ) : (
          <article>暂无匹配实例</article>
        )}
      </div>
    </>
  );
}
