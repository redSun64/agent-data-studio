import { useEffect, useMemo, useState } from "react";
import {
  Calendar,
  ChevronDown,
  ChevronRight,
  Clock,
  Copy,
  LayoutGrid,
  Play,
  Plus,
  RefreshCw,
  Search,
  Sparkles,
  SquareTerminal,
  Trash2,
  Workflow,
  X,
} from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Switch } from "@/components/ui/switch";
import { Textarea } from "@/components/ui/textarea";
import { Graph, NODE_META } from "@/components/flow-graph";
import { StatusDot } from "@/components/studio-bits";
import { Head, useDesk } from "@/components/workbench";
import {
  allOutputCandidates,
  execute,
  labels,
  layout,
  options,
  outputNameOf,
  resolveSqlOutputs,
  suggest,
  validate,
} from "@/lib/flows";
import { id, today } from "@/lib/query";
import { cronFromTime, dailyTimeFromCron, isDailyCron, todayInTimezone } from "@/lib/schedule";
import { api } from "@/lib/api";
import { useStudio } from "@/lib/store";
import { cn } from "@/lib/utils";
import type { Flow, Step, StepKind } from "@/types/studio";

export function FlowPage() {
  const { w, state, go, patch, production, refreshWorkspace } = useDesk();
  const { registerLeaveGuard } = useStudio();
  const flows = w.flows ?? [];
  const [f, set] = useState<Flow>(
    () =>
      w.runInstances.find((x) => x.id === state.focus)?.flow ??
      flows.find((x) => x.id === state.focus) ??
      flows.find((x) => x.steps.some((s) => s.kind === "model" && s.ref === state.focus)) ??
      ((!state.focus && flows[0]) || suggest(w, state.focus ?? w.models[0]?.id)),
  );
  const [active, select] = useState("");
  const [leftTab, setLeftTab] = useState<"nodes" | "flows">("nodes");
  const [paletteSearch, setPaletteSearch] = useState("");
  const [openKinds, setOpenKinds] = useState<StepKind[]>(["sync", "model"]);
  const [extDepQuery, setExtDepQuery] = useState("");
  const [busy, wait] = useState(false);
  const defaultBizDate = (flow: Flow) =>
    production ? todayInTimezone(flow.timezone || "Asia/Shanghai") : flow.steps.some((s) => s.ref.startsWith("mdl-")) ? "2026-12-21" : today();
  const [date, pick] = useState(() => defaultBizDate(f));
  const [dirty, mark] = useState(false);

  useEffect(() => {
    registerLeaveGuard(() => {
      if (!dirty) return true;
      return confirm("当前工作流有未保存修改，确定离开并放弃改动？");
    });
    const onBeforeUnload = (e: BeforeUnloadEvent) => {
      if (!dirty) return;
      e.preventDefault();
      e.returnValue = "";
    };
    window.addEventListener("beforeunload", onBeforeUnload);
    return () => {
      registerLeaveGuard(null);
      window.removeEventListener("beforeunload", onBeforeUnload);
    };
  }, [dirty, registerLeaveGuard]);

  const node = f.steps.find((s) => s.id === active);
  const children = node ? f.steps.filter((s) => s.parents.includes(node.id)) : [];
  const choices = useMemo(() => options(w), [w]);
  const outputCandidates = useMemo(() => allOutputCandidates(w, f.id), [w, f.id]);
  const sqlParsed = useMemo(
    () => (node ? resolveSqlOutputs(w, f.steps, node) : { outputNames: [], matchedNodeIds: [] }),
    [w, f.steps, node],
  );
  const currentOutputName = node ? outputNameOf(w.slug, node) : "";
  const filteredOutputCandidates = useMemo(() => {
    const q = extDepQuery.trim().toLowerCase();
    const existing = new Set(node?.externalDeps ?? []);
    return outputCandidates
      .filter((c) => c.outputName !== currentOutputName && !existing.has(c.outputName))
      .filter((c) => !q || `${c.outputName} ${c.source}`.toLowerCase().includes(q))
      .slice(0, 6);
  }, [outputCandidates, extDepQuery, node?.externalDeps, currentOutputName]);

  const filteredChoices = useMemo(() => {
    const q = paletteSearch.trim().toLowerCase();
    if (!q) return choices;
    return choices.filter((x) => `${labels[x.kind]} ${x.label}`.toLowerCase().includes(q));
  }, [choices, paletteSearch]);

  const filteredFlows = useMemo(() => {
    const q = paletteSearch.trim().toLowerCase();
    if (!q) return flows;
    return flows.filter((x) => x.name.toLowerCase().includes(q));
  }, [flows, paletteSearch]);

  function update(v: Partial<Flow>) {
    set({ ...f, ...v });
    mark(true);
  }
  function change(steps: Step[]) {
    try {
      layout(steps);
      update({ steps });
    } catch (e) {
      toast.error(String(e));
    }
  }
  function modify(v: Partial<Step>) {
    change(f.steps.map((s) => (s === node ? { ...s, ...v } : s)));
  }
  function switchFlow(next: Flow) {
    if (dirty && !confirm("放弃未保存的工作流修改？")) return;
    set(next);
    pick(defaultBizDate(next));
    select("");
    mark(false);
  }
  async function saveProduction(publish: boolean): Promise<Flow> {
    validate(w, f);
    if (flows.some((x) => x.id !== f.id && x.name === f.name))
      throw Error("已存在同名工作流，请更名或打开已有工作流");
    if (!f.time && !f.cron) throw Error("请选择调度时间");
    const exists = flows.some((x) => x.id === f.id);
    const canonicalCron = (f.cron || "").trim() || cronFromTime(f.time || "03:00");
    const canonicalTime = dailyTimeFromCron(canonicalCron) || f.time || "03:00";
    const payload = {
      id: exists ? f.id : undefined,
      name: f.name,
      description: f.description || "",
      steps: f.steps,
      cron: canonicalCron,
      time: canonicalTime,
      timezone: f.timezone || "Asia/Shanghai",
      enabled: publish,
      revision: exists ? f.revision : 0,
    };
    const saved = exists
      ? await api.updateWorkflow(w.id, f.id, payload)
      : await api.createWorkflow(w.id, payload);
    const mapped = await refreshWorkspace(w.id);
    const next = (mapped?.flows ?? []).find((x) => x.id === saved.id) || {
      ...f,
      id: String(saved.id),
      revision: Number(saved.revision || 1),
      enabled: publish,
      cron: String(saved.cron || ""),
      timezone: String(saved.timezone || "Asia/Shanghai"),
    };
    set(next);
    mark(false);
    return next;
  }
  function save(publish = false) {
    if (production) {
      void saveProduction(publish)
        .then(() => toast.success(publish ? "已保存并启用真实调度" : "已保存工作流草稿，调度未启用"))
        .catch((e) => toast.error(e instanceof Error ? e.message : String(e)));
      return;
    }
    try {
      validate(w, f);
      if (flows.some((x) => x.id !== f.id && x.name === f.name))
        throw Error("已存在同名工作流，请更名或打开已有工作流");
      if (!f.time) throw Error("请选择调度时间");
      const next = { ...f, revision: f.revision + 1, enabled: publish };
      patch({ flows: [next, ...flows.filter((x) => x.id !== f.id)] });
      set(next);
      mark(false);
      toast.success(publish ? "已启用模拟调度" : "已保存，调度未启用");
    } catch (e) {
      toast.error(String(e));
    }
  }
  async function test() {
    if (production) {
      const persisted = flows.some((x) => x.id === f.id);
      if (persisted && dirty && f.enabled) {
        if (
          !confirm(
            `工作流「${f.name}」当前已启用调度。试运行需要先保存修改并更新在线版本（r${f.revision} → r${f.revision + 1}），且会真实执行节点任务。是否继续？\n\n如不想影响线上调度，请先点击「保存并停调」或新建副本。`,
          )
        ) {
          return;
        }
      } else if (!persisted && f.enabled) {
        if (
          !confirm(
            `新工作流尚未保存，试运行将先保存为「未启用调度」草稿并立即执行一次真实任务。确认继续？`,
          )
        ) {
          return;
        }
      }
      wait(true);
      try {
        // Brand-new flows are always saved as disabled draft before trial run.
        const current = !persisted
          ? await saveProduction(false)
          : dirty
            ? await saveProduction(f.enabled)
            : f;
        const res = await api.runWorkflow(w.id, current.id, { bizDate: date, trigger: "manual" });
        await refreshWorkspace(w.id).catch(() => undefined);
        const runId = String((res.run as { id?: string })?.id || "");
        if (res.reused) toast.info("该业务日已有相同幂等键运行，已打开既有实例");
        else toast.success("已提交持久工作流运行");
        go("runs", runId);
      } catch (e) {
        toast.error(e instanceof Error ? e.message : String(e));
      } finally {
        wait(false);
      }
      return;
    }
    wait(true);
    try {
      const { run, assets } = await execute(w, f, date);
      patch({ assets, runInstances: [run, ...w.runInstances] });
      go("runs", run.id);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      wait(false);
    }
  }

  const addNode = (item: (typeof choices)[number]) => {
    const key = id();
    const draft: Step = {
      ...item,
      id: key,
      parents: node ? [node.id] : [],
      outputName: outputNameOf(w.slug, item),
      autoParseDeps: item.kind === "model" ? true : undefined,
      autoParents: [],
      ignoredAutoDeps: item.kind === "model" ? [] : undefined,
      externalDeps: [],
      x: 0,
      y: 0,
      min: 1,
      sql: item.kind === "query" ? "SELECT 1" : undefined,
    };
    const nextSteps = [...f.steps, draft];
    if (draft.kind === "model") {
      const parsed = resolveSqlOutputs(w, nextSteps, draft);
      draft.autoParents = parsed.matchedNodeIds;
      draft.parents = [...new Set([...draft.parents, ...parsed.matchedNodeIds])];
    }
    change(layout(nextSteps));
    select(key);
  };

  const reparseNode = (target: Step, ignoredList = target.ignoredAutoDeps ?? [], enabled = target.autoParseDeps !== false) => {
    const updatedTarget: Step = {
      ...target,
      autoParseDeps: enabled,
      ignoredAutoDeps: ignoredList,
    };
    const parsed = resolveSqlOutputs(w, f.steps, updatedTarget);
    const prevAuto = new Set(target.autoParents ?? []);
    const manualParents = target.parents.filter((p) => !prevAuto.has(p));
    const nextParents = enabled
      ? [...new Set([...manualParents, ...parsed.matchedNodeIds])]
      : manualParents;
    change(
      f.steps.map((s) =>
        s.id === target.id
          ? {
              ...updatedTarget,
              autoParents: enabled ? parsed.matchedNodeIds : [],
              parents: nextParents,
            }
          : s,
      ),
    );
  };

  const cronExpr = (f.cron || "").trim() || cronFromTime(f.time || "03:00");
  const isComplexCron = !isDailyCron(cronExpr);
  const rootCount = f.steps.filter((s) => s.parents.length === 0).length;
  const leafCount = f.steps.filter((s) => !f.steps.some((o) => o.parents.includes(s.id))).length;

  return (
    <>
      <Head
        title="工作流"
        description="按任务 DAG 编排数据同步、就绪检查、SQL 加工与质量校验，支持右侧配置依赖与调度。"
      >
        <Button size="sm" variant="outline" onClick={() => switchFlow(suggest(w))}>
          <Plus />
          新建
        </Button>
        <Button size="sm" variant="outline" disabled={busy || !date} onClick={test}>
          <Play />
          试运行
        </Button>
        <Button size="sm" variant="outline" onClick={() => save()}>
          {f.enabled ? "保存并停调" : "保存草稿"}
        </Button>
        <Button size="sm" onClick={() => save(true)}>
          发布调度
        </Button>
      </Head>

      {/* 3-Column DataWorks DAG Workbench */}
      <div className="grid min-h-[580px] overflow-hidden rounded-xl border bg-card xl:h-[calc(100dvh-210px)] xl:grid-cols-[248px_minmax(0,1fr)_292px]">
        {/* Left: Node Palette & Saved Flows */}
        <aside className="flex min-h-0 flex-col border-b bg-muted/15 xl:border-r xl:border-b-0">
          <div className="border-b p-2.5 space-y-2">
            <div className="grid grid-cols-2 rounded-lg border bg-background p-0.5">
              <button
                onClick={() => setLeftTab("nodes")}
                className={cn(
                  "rounded-md py-1 text-[12px] font-medium transition-colors",
                  leftTab === "nodes"
                    ? "bg-muted text-foreground"
                    : "text-muted-foreground hover:text-foreground",
                )}
              >
                节点库
              </button>
              <button
                onClick={() => setLeftTab("flows")}
                className={cn(
                  "rounded-md py-1 text-[12px] font-medium transition-colors",
                  leftTab === "flows"
                    ? "bg-muted text-foreground"
                    : "text-muted-foreground hover:text-foreground",
                )}
              >
                工作流 ({flows.length})
              </button>
            </div>
            <div className="relative">
              <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />
              <Input
                className="pl-8"
                placeholder={leftTab === "nodes" ? "搜索节点" : "搜索工作流"}
                value={paletteSearch}
                onChange={(e) => setPaletteSearch(e.target.value)}
              />
            </div>
          </div>

          <div className="flex-1 overflow-y-auto p-2 space-y-1">
            {leftTab === "nodes" ? (
              (Object.keys(labels) as StepKind[]).map((kind) => {
                const items = filteredChoices.filter((x) => x.kind === kind);
                if (!items.length) return null;
                const meta = NODE_META[kind];
                const Icon = meta.icon;
                const isExpanded = paletteSearch.trim().length > 0 || openKinds.includes(kind);
                return (
                  <section key={kind}>
                    <button
                      type="button"
                      aria-expanded={isExpanded}
                      onClick={() =>
                        setOpenKinds((prev) =>
                          prev.includes(kind) ? prev.filter((k) => k !== kind) : [...prev, kind],
                        )
                      }
                      className="flex h-8 w-full items-center gap-1.5 rounded-md px-1.5 text-left transition-colors hover:bg-muted"
                    >
                      {isExpanded ? (
                        <ChevronDown className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                      ) : (
                        <ChevronRight className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                      )}
                      <Icon className={cn("h-3.5 w-3.5 shrink-0", meta.iconTone)} />
                      <span className="flex-1 truncate text-[12px] font-semibold text-foreground/85">
                        {labels[kind]}
                      </span>
                      <span className="pr-1 text-[12px] text-muted-foreground tabular-nums">
                        {items.length}
                      </span>
                    </button>
                    {isExpanded && (
                      <div className="mt-0.5 mb-2 ml-3 space-y-0.5 border-l pl-1.5">
                        {items.map((x) => (
                          <button
                            key={`${x.kind}:${x.ref}`}
                            onClick={() => addNode(x)}
                            title="点击添加至画布（默认接在选中节点后）"
                            className="group flex h-8 w-full items-center gap-2 rounded-md border border-transparent px-2 text-left text-[13px] leading-5 text-foreground transition-colors hover:border-border hover:bg-background"
                          >
                            <span className="min-w-0 flex-1 truncate">{x.label}</span>
                            <Plus className="h-3.5 w-3.5 shrink-0 text-muted-foreground opacity-60 transition-opacity group-hover:opacity-100" />
                          </button>
                        ))}
                      </div>
                    )}
                  </section>
                );
              })
            ) : (
              <div className="space-y-1">
                {filteredFlows.map((x) => (
                  <button
                    key={x.id}
                    onClick={() => switchFlow(x)}
                    className={cn(
                      "w-full rounded-lg border px-2.5 py-2 text-left transition-colors",
                      x.id === f.id
                        ? "border-teal-600/40 bg-teal-600/8"
                        : "border-transparent hover:bg-muted",
                    )}
                  >
                    <div className="flex items-center gap-2">
                      <Workflow className="h-3.5 w-3.5 shrink-0 text-teal-600" />
                      <span className="min-w-0 flex-1 truncate text-[12px] font-medium">{x.name}</span>
                    </div>
                    <div className="mt-1 flex items-center justify-between text-[12px] text-muted-foreground tabular-nums">
                      <span>{x.steps.length} 节点 · r{x.revision}</span>
                      <span>{x.enabled ? x.time : "草稿"}</span>
                    </div>
                  </button>
                ))}
                {!filteredFlows.length && (
                  <p className="px-2 py-6 text-center text-[12px] text-muted-foreground">暂无保存的工作流</p>
                )}
              </div>
            )}
          </div>
        </aside>

        {/* Center: Canvas */}
        <div className="flex min-h-0 min-w-0 flex-col bg-muted/10">
          {/* Canvas Toolbar */}
          <div className="flex flex-wrap items-center justify-between gap-2 border-b bg-card px-3.5 py-2.5">
            <div className="flex min-w-0 flex-1 items-center gap-2">
              <Input
                aria-label="工作流名称"
                className="h-7 max-w-xs border-transparent bg-muted/50 font-semibold hover:border-border focus-visible:bg-background"
                value={f.name}
                onChange={(e) => update({ name: e.target.value })}
              />
              <StatusDot
                status={dirty ? "modified" : f.enabled ? "published" : "draft"}
                label={dirty ? "未保存" : f.enabled ? "已启用" : "草稿"}
              />
              <Badge variant="outline" className="tabular-nums">
                r{f.revision}
              </Badge>
            </div>
            <div className="flex items-center gap-1.5">
              <Button size="xs" variant="outline" onClick={() => change(layout(f.steps))}>
                <LayoutGrid />
                自动布局
              </Button>
            </div>
          </div>

          {/* React Flow Surface */}
          <div className="relative flex-1 p-3">
            <div className="h-[500px] w-full xl:h-full">
              <Graph
                steps={f.steps}
                slug={w.slug}
                active={active}
                select={(key) => select(key)}
                change={change}
              />
            </div>

            {!f.steps.length && (
              <div className="pointer-events-none absolute inset-0 flex items-center justify-center">
                <div className="rounded-lg border bg-card/95 px-5 py-4 text-center shadow-xs">
                  <div className="text-[13px] font-medium">画布为空</div>
                  <p className="mt-1 text-[12px] text-muted-foreground">
                    从左侧节点库点击添加任务节点，支持拖拽圆点建立依赖。
                  </p>
                </div>
              </div>
            )}

            <div className="pointer-events-none absolute right-5 bottom-5 hidden rounded-md border bg-card/90 px-2.5 py-1 text-[12px] text-muted-foreground sm:block">
              点击空白处查看调度 · 拖圆点连线 · 双击连线移除
            </div>
          </div>
        </div>

        {/* Right: Contextual Inspector (Node Config OR Workflow Schedule) */}
        <aside className="flex min-h-0 flex-col border-t bg-card xl:border-t-0 xl:border-l">
          <div className="flex items-center justify-between border-b px-4 py-3">
            <span className="text-[13px] font-semibold">
              {node ? "节点配置" : "工作流调度"}
            </span>
            {node ? (
              <button
                onClick={() => select("")}
                className="text-[12px] text-muted-foreground hover:text-foreground"
              >
                返回调度
              </button>
            ) : null}
          </div>

          <div className="flex-1 overflow-y-auto p-4">
            {node ? (
              <div className="space-y-4">
                <div className="space-y-1.5 rounded-lg border bg-muted/20 p-3">
                  <div className="flex items-center gap-1.5 text-[12px] font-medium text-muted-foreground">
                    {(() => {
                      const meta = NODE_META[node.kind];
                      const Icon = meta.icon;
                      return (
                        <>
                          <Icon className={cn("h-3.5 w-3.5", meta.iconTone)} />
                          {labels[node.kind]}
                        </>
                      );
                    })()}
                  </div>
                  <div className="text-[14px] font-semibold text-foreground">{node.label}</div>
                  <button
                    type="button"
                    onClick={async () => {
                      try {
                        await navigator.clipboard.writeText(currentOutputName);
                      } catch {
                        // ignore clipboard restriction
                      }
                      toast.success(`已复制输出名 ${currentOutputName}`);
                    }}
                    className="mt-1 inline-flex max-w-full items-center gap-1 rounded border bg-background px-1.5 py-0.5 text-[12px] text-muted-foreground transition-colors hover:text-foreground"
                    title="点击复制节点输出名（用于跨流程手动依赖）"
                  >
                    <span className="truncate">输出：{currentOutputName}</span>
                    <Copy className="h-2.5 w-2.5 shrink-0" />
                  </button>
                </div>

                {node.kind === "model" && (
                  <Button
                    size="sm"
                    variant="outline"
                    className="w-full"
                    onClick={() => go("models", node.ref)}
                  >
                    <SquareTerminal />
                    在数据建模中编辑模型
                  </Button>
                )}

                {node.kind === "ready" && (
                  <div className="rounded-lg border bg-muted/25 px-3 py-2.5 text-[12px] leading-[18px] text-muted-foreground">
                    就绪检查条件：资产已存在；若上游为持续 CDC，要求运行中且延迟 ≤ 60 秒。
                  </div>
                )}

                {node.kind === "check" && (
                  <div className="space-y-1.5">
                    <Label className="text-[12px]">最少行数阈值</Label>
                    <Input
                      type="number"
                      min={0}
                      value={node.min ?? 1}
                      onChange={(e) => modify({ min: Math.max(0, +e.target.value) })}
                    />
                    <p className="text-[12px] text-muted-foreground">
                      低于阈值时该节点判为失败，阻断下游执行。
                    </p>
                  </div>
                )}

                {node.kind === "query" && (
                  <div className="space-y-1.5">
                    <Label className="text-[12px]">只读查询 SQL</Label>
                    <Textarea
                      rows={5}
                      className="font-mono text-[12px]"
                      value={node.sql}
                      onChange={(e) => modify({ sql: e.target.value })}
                    />
                  </div>
                )}

                {/* 1. SQL Auto-Parse Dependencies (DataWorks default for SQL nodes) */}
                {node.kind === "model" && (
                  <div className="space-y-2.5 border-t pt-3.5">
                    <div className="flex items-center justify-between gap-2">
                      <div className="space-y-0.5">
                        <div className="inline-flex items-center gap-1.5 text-[12px] font-medium text-foreground">
                          <Sparkles className="h-3.5 w-3.5 text-teal-600" />
                          SQL 自动解析依赖
                        </div>
                        <div className="text-[12px] text-muted-foreground">
                          解析 FROM / JOIN 表血缘，可单独忽略静态表
                        </div>
                      </div>
                      <Switch
                        checked={node.autoParseDeps !== false}
                        onCheckedChange={(enabled) => {
                          reparseNode(node, node.ignoredAutoDeps ?? [], enabled);
                          toast.info(enabled ? "已开启 SQL 自动解析" : "已切换为手动维护依赖");
                        }}
                      />
                    </div>

                    {node.autoParseDeps !== false && (
                      <div className="space-y-1.5">
                        <div className="flex items-center justify-between">
                          <span className="text-[12px] text-muted-foreground">
                            解析出的上游输出（{sqlParsed.outputNames.length}）
                          </span>
                          <Button
                            size="xs"
                            variant="ghost"
                            onClick={() => {
                              reparseNode(node);
                              toast.success("已按 SQL 重新解析上游依赖");
                            }}
                          >
                            <RefreshCw />
                            重解析
                          </Button>
                        </div>

                        {sqlParsed.outputNames.map((outName) => {
                          const ignored = (node.ignoredAutoDeps ?? []).includes(outName);
                          return (
                            <div
                              key={outName}
                              className={cn(
                                "flex items-center justify-between gap-2 rounded-md border px-2 py-1 text-[12px]",
                                ignored
                                  ? "border-dashed bg-muted/20 text-muted-foreground line-through"
                                  : "bg-teal-600/5 border-teal-600/20 text-foreground",
                              )}
                            >
                              <span className="min-w-0 flex-1 truncate">{outName}</span>
                              <button
                                type="button"
                                onClick={() => {
                                  const nextIgnored = ignored
                                    ? (node.ignoredAutoDeps ?? []).filter((x) => x !== outName)
                                    : [...(node.ignoredAutoDeps ?? []), outName];
                                  reparseNode(node, nextIgnored, true);
                                }}
                                className="shrink-0 text-[12px] font-medium text-muted-foreground hover:text-foreground"
                              >
                                {ignored ? "恢复" : "忽略"}
                              </button>
                            </div>
                          );
                        })}
                        {!sqlParsed.outputNames.length && (
                          <p className="text-[12px] text-muted-foreground">未在 SQL 中识别到上游表引用。</p>
                        )}
                      </div>
                    )}
                  </div>
                )}

                {/* 2. Canvas / Current-Flow Upstream Dependencies */}
                <div className="space-y-2 border-t pt-3.5">
                  <div className="text-[12px] font-medium text-foreground">
                    本画布上游 ({node.parents.length})
                  </div>
                  <div className="space-y-1.5">
                    {f.steps
                      .filter((x) => x !== node)
                      .map((x) => {
                        const isAuto = Boolean(
                          node.autoParseDeps !== false && node.autoParents?.includes(x.id),
                        );
                        return (
                          <label
                            key={x.id}
                            className="flex cursor-pointer items-center gap-2 rounded-md border px-2.5 py-1.5 text-[12px] transition-colors hover:bg-muted/40"
                          >
                            <Checkbox
                              checked={node.parents.includes(x.id)}
                              onCheckedChange={(v) =>
                                modify({
                                  parents: v
                                    ? [...node.parents, x.id]
                                    : node.parents.filter((k) => k !== x.id),
                                  autoParents: v
                                    ? node.autoParents
                                    : node.autoParents?.filter((k) => k !== x.id),
                                })
                              }
                            />
                            <span className="min-w-0 flex-1 truncate">{x.label}</span>
                            <span className="shrink-0 text-[12px] text-muted-foreground">
                              {isAuto ? "SQL 解析" : labels[x.kind]}
                            </span>
                          </label>
                        );
                      })}
                    {f.steps.length <= 1 && (
                      <p className="text-[12px] text-muted-foreground">暂无其他画布节点。</p>
                    )}
                  </div>
                </div>

                {/* 3. Manual / Cross-Workflow Output Name Dependencies */}
                {!production && (
                <div className="space-y-2 border-t pt-3.5">
                  <div className="text-[12px] font-medium text-foreground">
                    手动添加上游输出名 ({node.externalDeps?.length ?? 0})
                  </div>
                  <div className="flex flex-wrap gap-1.5">
                    {(node.externalDeps ?? []).map((outName) => (
                      <Badge key={outName} variant="secondary" className="gap-1 pr-1 font-normal">
                        <span className="max-w-44 truncate">{outName}</span>
                        <button
                          type="button"
                          onClick={() =>
                            modify({
                              externalDeps: (node.externalDeps ?? []).filter((x) => x !== outName),
                            })
                          }
                          className="rounded p-0.5 hover:bg-muted"
                          aria-label={`移除 ${outName}`}
                        >
                          <X className="h-2.5 w-2.5" />
                        </button>
                      </Badge>
                    ))}
                  </div>
                  <div className="relative">
                    <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3 w-3 -translate-y-1/2 text-muted-foreground" />
                    <Input
                      className="h-7 pl-7 text-[12px]"
                      placeholder="搜索输出名（支持跨流程）"
                      value={extDepQuery}
                      onChange={(e) => setExtDepQuery(e.target.value)}
                    />
                  </div>
                  {extDepQuery.trim() && (
                    <div className="max-h-36 space-y-0.5 overflow-y-auto rounded-md border bg-muted/15 p-1">
                      {filteredOutputCandidates.map((cand) => (
                        <button
                          key={cand.outputName}
                          type="button"
                          onClick={() => {
                            modify({
                              externalDeps: [...(node.externalDeps ?? []), cand.outputName],
                            });
                            setExtDepQuery("");
                            toast.success(`已添加上游输出 ${cand.outputName}`);
                          }}
                          className="flex w-full items-center justify-between gap-2 rounded px-2 py-1 text-left text-[12px] hover:bg-background"
                        >
                          <span className="truncate font-mono text-[12px] font-medium">{cand.outputName}</span>
                          <span className="shrink-0 text-[12px] text-muted-foreground">{cand.source}</span>
                        </button>
                      ))}
                      {!filteredOutputCandidates.length && (
                        <div className="px-2 py-1.5 text-[12px] text-muted-foreground">无匹配输出名</div>
                      )}
                    </div>
                  )}
                </div>
                )}

                {/* Cross-cycle self-dependency */}
                {!production && (
                <div className="flex items-center justify-between border-t pt-3.5">
                  <div className="space-y-0.5">
                    <div className="text-[12px] font-medium text-foreground">跨周期自依赖</div>
                    <div className="text-[12px] text-muted-foreground">等待上一周期自身成功后再运行</div>
                  </div>
                  <Switch
                    checked={Boolean(node.dependsOnPrev)}
                    onCheckedChange={(dependsOnPrev) => modify({ dependsOnPrev })}
                  />
                </div>
                )}

                {children.length > 0 && (
                  <div className="space-y-1.5 border-t pt-3.5">
                    <div className="text-[12px] font-medium text-foreground">
                      下游节点 ({children.length})
                    </div>
                    <div className="flex flex-wrap gap-1.5">
                      {children.map((c) => (
                        <Badge
                          key={c.id}
                          variant="secondary"
                          className="cursor-pointer"
                          onClick={() => select(c.id)}
                        >
                          {c.label}
                        </Badge>
                      ))}
                    </div>
                  </div>
                )}

                <div className="border-t pt-3.5">
                  <Button
                    size="sm"
                    variant="destructive"
                    className="w-full"
                    onClick={() => {
                      change(
                        f.steps
                          .filter((x) => x !== node)
                          .map((x) => ({
                            ...x,
                            parents: x.parents.filter((k) => k !== node.id),
                          })),
                      );
                      select("");
                    }}
                  >
                    <Trash2 />
                    移除节点
                  </Button>
                </div>
              </div>
            ) : (
              <div className="space-y-4">
                <div className="flex items-center justify-between rounded-lg border bg-muted/20 px-3 py-2.5">
                  <div className="space-y-0.5">
                    <div className="text-[12px] font-medium">启用周期调度</div>
                    <div className="text-[12px] text-muted-foreground">{production ? "服务端调度 · " + (f.timezone || "Asia/Shanghai") : "本地原型为模拟状态"}</div>
                  </div>
                  <Switch
                    checked={f.enabled}
                    onCheckedChange={(enabled) => update({ enabled })}
                  />
                </div>

                <div className="space-y-1.5">
                  <Label className="inline-flex items-center gap-1.5 text-[12px]">
                    <Clock className="h-3.5 w-3.5 text-muted-foreground" />
                    {isComplexCron ? "调度规则（自定义 Cron）" : "每日调度时间"}
                  </Label>
                  {isComplexCron ? (
                    <div className="space-y-1.5">
                      <Input
                        className="font-mono text-[12px]"
                        value={f.cron || ""}
                        onChange={(e) => update({ cron: e.target.value })}
                        placeholder="0 9 * * 1-5"
                      />
                      <div className="flex items-center justify-between text-[11.5px] text-muted-foreground">
                        <span>当前为非每日表达式，已锁定避免被时间选择器覆盖</span>
                        <button
                          type="button"
                          className="shrink-0 text-teal-600 hover:underline"
                          onClick={() => update({ time: "03:00", cron: cronFromTime("03:00") })}
                        >
                          改为每日
                        </button>
                      </div>
                    </div>
                  ) : (
                    <Input
                      type="time"
                      value={dailyTimeFromCron(cronExpr) || f.time || "03:00"}
                      onChange={(e) => {
                        const t = e.target.value;
                        if (!t) return;
                        update({ time: t, cron: cronFromTime(t) });
                      }}
                    />
                  )}
                  <div className="rounded-md border bg-muted/30 px-2.5 py-1.5 font-mono text-[12px] text-muted-foreground">
                    {cronExpr} · {f.timezone || "Asia/Shanghai"}
                  </div>
                </div>

                <div className="space-y-1.5">
                  <Label className="inline-flex items-center gap-1.5 text-[12px]">
                    <Calendar className="h-3.5 w-3.5 text-muted-foreground" />
                    试跑业务日
                  </Label>
                  <Input type="date" value={date} onChange={(e) => pick(e.target.value)} />
                </div>

                <div className="grid grid-cols-3 gap-2 border-t pt-3.5 text-center">
                  <div className="rounded-lg border bg-muted/15 p-2">
                    <div className="text-[15px] font-semibold tabular-nums">{f.steps.length}</div>
                    <div className="text-[12px] text-muted-foreground">总节点</div>
                  </div>
                  <div className="rounded-lg border bg-muted/15 p-2">
                    <div className="text-[15px] font-semibold tabular-nums">{rootCount}</div>
                    <div className="text-[12px] text-muted-foreground">入口</div>
                  </div>
                  <div className="rounded-lg border bg-muted/15 p-2">
                    <div className="text-[15px] font-semibold tabular-nums">{leafCount}</div>
                    <div className="text-[12px] text-muted-foreground">出口</div>
                  </div>
                </div>

                <Button size="sm" variant="outline" className="w-full" onClick={() => go("schedule")}>
                  查看全部调度任务 →
                </Button>
              </div>
            )}
          </div>
        </aside>
      </div>
    </>
  );
}
