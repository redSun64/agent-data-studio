import { useEffect, useMemo, useRef, useState } from "react";
import {
  AlertTriangle,
  Calendar,
  ChevronDown,
  ChevronRight,
  Clock,
  Copy,
  Database,
  LayoutGrid,
  List,
  Pause,
  Play,
  Plus,
  RefreshCw,
  Rocket,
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
import { PeriodPicker, defaultPeriodForTask, inferPeriodFrequency, buildLogicalPeriod } from "@/components/period-picker";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Switch } from "@/components/ui/switch";
import { Textarea } from "@/components/ui/textarea";
import { Graph, NODE_META } from "@/components/flow-graph";
import { TimePicker } from "@/components/time-picker";
import { StatusDot } from "@/components/studio-bits";
import { TaskScheduleDialog } from "@/components/task-schedule-dialog";
import { WorkflowCutoverDialog } from "@/components/workflow-cutover-dialog";
import { Head, useDesk } from "@/components/workbench";
import {
  allOutputCandidates,
  execute,
  labels,
  layout,
  options,
  outputNameOf,
  resolveSqlOutputs,
  shiftIsoDate,
  suggest,
  validate,
} from "@/lib/flows";
import { id, today } from "@/lib/query";
import { cronFromTime, dailyTimeFromCron, isDailyCron, todayInTimezone } from "@/lib/schedule";
import { api } from "@/lib/api";
import { useStudio } from "@/lib/store";
import { cn } from "@/lib/utils";
import type { Flow, Step, StepKind } from "@/types/studio";

type PublishPreview = Awaited<ReturnType<typeof api.getWorkflowPublishPreview>>;
type TaskPublishPreview = Awaited<ReturnType<typeof api.getTaskPublishPreview>>;
type TaskRunPreview = Awaited<ReturnType<typeof api.previewTaskRun>>;
type TrialResponse = Awaited<ReturnType<typeof api.trialTask>>;

interface NodeTaskDep {
  upstreamTaskId?: string;
  upstreamAssetId?: string;
  upstreamOutputName: string;
  depType: "same_cycle" | "read_existing" | "ready_check";
  source?: string;
  ignored?: boolean;
}

interface NodeTask {
  id: string;
  kind: string;
  refId: string;
  name: string;
  outputName: string;
  cron: string;
  time?: string;
  timezone: string;
  scheduleMode: string;
  enabled: boolean;
  publishedRevision: number;
  scheduleRevision: number;
  draftRevision?: number;
  hasUnpublishedDraft?: boolean;
  dependsOnPrev?: boolean;
  bizDateOffsetDays?: number;
  firstPlannedAt?: string;
  emptyPolicy?: string;
  maxRetries?: number;
  retryIntervalSec?: number;
  timeoutSec?: number;
  maxConcurrent?: number;
  dependencies?: NodeTaskDep[];
  draftDependencies?: NodeTaskDep[];
  draftDef?: Record<string, unknown> | null;
}

function normalizeFlowLayout(flow: Flow): Flow {
  if (!flow.steps?.length) return flow;
  const allZero = flow.steps.length > 1 && flow.steps.every((s) => !s.x && !s.y);
  if (!allZero) return flow;
  try {
    return { ...flow, steps: layout(flow.steps) };
  } catch {
    return flow;
  }
}

export function FlowPage() {
  const { w, state, go, patch, production, refreshWorkspace } = useDesk();
  const { registerLeaveGuard } = useStudio();
  const flows = w.flows ?? [];

  const [f, set] = useState<Flow>(() =>
    normalizeFlowLayout(
      w.runInstances.find((x) => x.id === state.focus)?.flow ??
        flows.find((x) => x.id === state.focus) ??
        flows.find((x) => x.steps.some((s) => s.kind === "model" && s.ref === state.focus)) ??
        (state.focus ? suggest(w, state.focus) : flows[0] ?? suggest(w)),
    ),
  );
  const [active, select] = useState("");
  const [leftTab, setLeftTab] = useState<"flows" | "tasks">("flows");
  const [viewMode, setViewMode] = useState<"graph" | "list">("graph");
  const [rightTab, setRightTab] = useState<"task" | "schedule" | "runs">("schedule");
  const [paletteSearch, setPaletteSearch] = useState("");
  const [targetSearch, setTargetSearch] = useState("");
  const [openKinds, setOpenKinds] = useState<StepKind[]>(["sync", "model"]);
  const [extDepQuery, setExtDepQuery] = useState("");
  const [busy, wait] = useState(false);
  const [publishOpen, setPublishOpen] = useState(false);
  const [publishPreview, setPublishPreview] = useState<PublishPreview | null>(null);
  const [taskPreview, setTaskPreview] = useState<TaskPublishPreview | null>(null);
  const [workflowPublishItems, setWorkflowPublishItems] = useState<TaskPublishPreview["items"]>([]);
  const [selectedPublishIds, setSelectedPublishIds] = useState<string[]>([]);
  const [publishLoading, setPublishLoading] = useState(false);
  const [publishError, setPublishError] = useState("");
  const [publishMode, setPublishMode] = useState<"unified" | "legacy">("legacy");
  const batchPublishKeyRef = useRef("");
  const batchPublishScopeRef = useRef("");
  const [runOpen, setRunOpen] = useState(false);
  const [runScope, setRunScope] = useState<"node" | "flow">("flow");
  const [runMode, setRunMode] = useState<"default" | "use_existing" | "with_upstream">("default");
  const [runBizDate, setRunBizDate] = useState("");
  const [runHour, setRunHour] = useState("00");
  const [runPreview, setRunPreview] = useState<TaskRunPreview | null>(null);
  const [runLoading, setRunLoading] = useState(false);
  const [runError, setRunError] = useState("");
  const runIdemKeyRef = useRef("");
  const [trialOpen, setTrialOpen] = useState(false);
  const [trialScope, setTrialScope] = useState<"single" | "with_upstream" | "flow">("flow");
  const [trialBizDate, setTrialBizDate] = useState("");
  const [trialHour, setTrialHour] = useState("00");
  const [trialResult, setTrialResult] = useState<TrialResponse | null>(null);
  const [trialError, setTrialError] = useState("");
  const [pauseOpen, setPauseOpen] = useState(false);
  const [pausePreview, setPausePreview] = useState<TaskPublishPreview | null>(null);
  const [pauseSelectedIds, setPauseSelectedIds] = useState<string[]>([]);
  const [pauseError, setPauseError] = useState("");
  const [cutoverOpen, setCutoverOpen] = useState(false);
  const [nodeTasks, setNodeTasks] = useState<NodeTask[]>([]);
  const [cutovers, setCutovers] = useState<Record<string, string>>({});
  const [nodeSchedOpen, setNodeSchedOpen] = useState(false);
  const [trialLog, setTrialLog] = useState("");

  const reloadNodeTasks = async () => {
    if (!production) return;
    try {
      const [tr, cr] = await Promise.all([
        api.listTasks(w.id),
        api.listCutovers(w.id).catch(() => ({ cutovers: [] })),
      ]);
      setNodeTasks((tr.tasks || []) as unknown as NodeTask[]);
      const cm: Record<string, string> = {};
      for (const c of cr.cutovers || []) cm[c.workflowId] = c.mode || "legacy";
      setCutovers(cm);
    } catch {
      // keep existing
    }
  };

  useEffect(() => {
    void reloadNodeTasks();
  }, [production, w.id]);

  const defaultBizDate = (flow: Flow) =>
    production
      ? shiftIsoDate(todayInTimezone(flow.timezone || "Asia/Shanghai"), flow.bizDateOffsetDays ?? -1)
      : flow.steps.some((s) => s.ref.startsWith("mdl-"))
        ? "2026-12-21"
        : shiftIsoDate(today(), flow.bizDateOffsetDays ?? -1);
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

  const cutoverMode = cutovers[f.id] || "legacy";
  const isUnified =
    !flows.some((x) => x.id === f.id) || cutoverMode === "node" || cutoverMode === "shadow" || (f.publishedRevision ?? 0) === 0;

  // Strict taskId matching: if st.taskId is set, NEVER fall back to kind+refId.
  // Only when st.taskId is empty, match by kind+refId, and require explicit selection if >1 candidate.
  const { stepTasks, stepTaskBroken, stepTaskById } = useMemo(() => {
    const map: Record<string, NodeTask[]> = {};
    const broken: Record<string, string> = {};
    const out: Record<string, NodeTask> = {};
    for (const st of f.steps) {
      if (st.kind !== "sync" && st.kind !== "model") continue;
      if (st.taskId) {
        const exact = nodeTasks.find((t) => t.id === st.taskId);
        if (exact) {
          map[st.id] = [exact];
          out[st.id] = exact;
        } else {
          map[st.id] = [];
          broken[st.id] = st.taskId;
        }
      } else {
        const cands = nodeTasks.filter((t) => t.kind === st.kind && t.refId === st.ref);
        map[st.id] = cands;
        if (cands.length === 1) {
          out[st.id] = cands[0];
        }
      }
    }
    return { stepTasks: map, stepTaskBroken: broken, stepTaskById: out };
  }, [f.steps, nodeTasks]);

  const taskDeps = (t?: NodeTask): NodeTaskDep[] =>
    t ? (t.hasUnpublishedDraft && Array.isArray(t.draftDependencies) ? t.draftDependencies : t.dependencies || []) : [];

  const effectiveSteps = useMemo(() => {
    if (!isUnified) return f.steps;
    const stepForTask: Record<string, string> = {};
    for (const st of f.steps) {
      const t = stepTaskById[st.id];
      if (t) stepForTask[t.id] = st.id;
    }
    return f.steps.map((st) => {
      const t = stepTaskById[st.id];
      if (!t) return st;
      const parents = taskDeps(t)
        .filter((d) => !d.ignored && d.depType === "same_cycle" && d.upstreamTaskId && stepForTask[d.upstreamTaskId])
        .map((d) => stepForTask[d.upstreamTaskId!]);
      return {
        ...st,
        taskId: t.id,
        label: t.name || st.label,
        outputName: t.outputName || outputNameOf(w.slug, st),
        parents: [...new Set(parents)],
      };
    });
  }, [f.steps, isUnified, stepTaskById, w.slug]);

  const node = effectiveSteps.find((s) => s.id === active);
  const nodeTask = node ? stepTaskById[node.id] : undefined;
  const nodeDeps = nodeTask ? taskDeps(nodeTask).filter((d) => !d.ignored) : [];
  const stepByTaskId = useMemo(() => {
    const m: Record<string, string> = {};
    for (const st of f.steps) {
      const t = stepTaskById[st.id];
      if (t) m[t.id] = st.id;
    }
    return m;
  }, [f.steps, stepTaskById]);
  const children = node ? f.steps.filter((s) => effectiveSteps.find((e) => e.id === s.id)?.parents.includes(node.id)) : [];
  const choices = useMemo(() => options(w), [w]);
  const outputCandidates = useMemo(() => allOutputCandidates(w, f.id), [w, f.id]);
  const sqlParsed = useMemo(
    () => (node ? resolveSqlOutputs(w, f.steps, node) : { outputNames: [], matchedNodeIds: [] }),
    [w, f.steps, node],
  );
  const currentOutputName = node ? (stepTaskById[node.id]?.outputName || outputNameOf(w.slug, node)) : "";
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

  const targetCandidates = useMemo(() => {
    const q = targetSearch.trim().toLowerCase();
    const items = [
      ...w.models.map((m) => ({ key: m.id, label: m.name, kind: "model" as const })),
      ...w.assets.map((a) => ({ key: a.id, label: a.name, kind: "asset" as const })),
    ];
    return items.filter((it) => !q || it.label.toLowerCase().includes(q)).slice(0, 8);
  }, [w.models, w.assets, targetSearch]);

  const relatedRuns = useMemo(
    () => w.runInstances.filter((r) => r.targetType === "workflow" && r.targetId === f.id).slice(0, 12),
    [w.runInstances, f.id],
  );

  const modelCronConflicts = useMemo(() => {
    const hits: string[] = [];
    for (const st of f.steps) {
      if (st.kind === "model") {
        const m = w.models.find((x) => x.id === st.ref);
        if (m?.triggerMode === "cron" && m.cron?.trim()) {
          hits.push(
            isUnified
              ? `模型「${m.name}」另有独立 Cron（${m.cron}），节点模式下请在对应共享任务中统一维护，避免重复调度`
              : `模型「${m.name}」另有独立 Cron（${m.cron}），工作流启用后以工作流调度为准`,
          );
        }
      }
    }
    return hits;
  }, [f.steps, w.models]);

  function selectNode(idVal: string) {
    select(idVal);
    if (idVal) setRightTab("task");
  }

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
  function handleGraphChange(newSteps: Step[]) {
    if (isUnified) {
      const posById = new Map(newSteps.map((s) => [s.id, { x: s.x, y: s.y }]));
      set({
        ...f,
        steps: f.steps.map((s) => {
          const p = posById.get(s.id);
          return p ? { ...s, x: p.x, y: p.y } : s;
        }),
      });
      mark(true);
      return;
    }
    change(newSteps);
  }
  function modify(v: Partial<Step>) {
    if (!node) return;
    change(f.steps.map((s) => (s.id === node.id ? { ...s, ...v } : s)));
  }
  function switchFlow(next: Flow) {
    if (dirty && !confirm("放弃未保存的工作流修改？")) return;
    const normalized = normalizeFlowLayout(next);
    set(normalized);
    pick(defaultBizDate(normalized));
    select("");
    setRightTab("schedule");
    setTrialLog("");
    mark(false);
  }

  function wouldCreateCycle(sourceTaskId: string, targetTaskId: string): boolean {
    const seen = new Set<string>();
    const stack = [sourceTaskId];
    while (stack.length) {
      const cur = stack.pop()!;
      if (cur === targetTaskId) return true;
      if (seen.has(cur)) continue;
      seen.add(cur);
      const tk = nodeTasks.find((t) => t.id === cur);
      for (const d of taskDeps(tk)) {
        if (!d.ignored && d.depType === "same_cycle" && d.upstreamTaskId) stack.push(d.upstreamTaskId);
      }
    }
    return false;
  }

  async function saveTaskDraftDeps(task: NodeTask, nextDeps: NodeTaskDep[]) {
    const src = (task.hasUnpublishedDraft && task.draftDef && typeof task.draftDef === "object"
      ? task.draftDef
      : task) as Record<string, unknown>;
    const payload = {
      kind: task.kind,
      refId: task.refId,
      name: String(src.name || task.name),
      outputName: String(src.outputName || task.outputName),
      scheduleMode: String(src.scheduleMode || task.scheduleMode || "cron"),
      cron: String(src.cron ?? task.cron ?? ""),
      time: String(src.time ?? task.time ?? ""),
      timezone: String(src.timezone || task.timezone || "Asia/Shanghai"),
      bizDateOffsetDays: Number(src.bizDateOffsetDays ?? task.bizDateOffsetDays ?? 0),
      firstPlannedAt: String(src.firstPlannedAt ?? task.firstPlannedAt ?? ""),
      dependsOnPrev: Boolean(src.dependsOnPrev ?? task.dependsOnPrev),
      emptyPolicy: String(src.emptyPolicy || task.emptyPolicy || "block"),
      maxRetries: Number(src.maxRetries ?? task.maxRetries ?? 1),
      retryIntervalSec: Number(src.retryIntervalSec ?? task.retryIntervalSec ?? 60),
      timeoutSec: Number(src.timeoutSec ?? task.timeoutSec ?? 300),
      maxConcurrent: Number(src.maxConcurrent ?? task.maxConcurrent ?? 1),
      expectedScheduleRevision: task.scheduleRevision,
      dependencies: nextDeps.map((d) => ({
        upstreamTaskId: d.upstreamTaskId || "",
        upstreamAssetId: d.upstreamAssetId || "",
        upstreamOutputName: d.upstreamOutputName,
        depType: d.depType,
        source: d.source || "manual",
      })),
    };
    await api.updateTask(w.id, task.id, payload);
    await reloadNodeTasks();
    await refreshWorkspace(w.id).catch(() => undefined);
  }

  async function handleConnectEdge(sourceStepId: string, targetStepId: string) {
    if (!isUnified) return;
    const srcTask = stepTaskById[sourceStepId];
    const dstTask = stepTaskById[targetStepId];
    if (!srcTask || !dstTask) {
      toast.error("请先为上下游节点绑定独立的调度任务");
      return;
    }
    const deps = taskDeps(dstTask);
    if (deps.some((d) => !d.ignored && d.depType === "same_cycle" && (d.upstreamTaskId === srcTask.id || d.upstreamOutputName === srcTask.outputName))) {
      toast.info("该同周期依赖边已存在");
      return;
    }
    if (wouldCreateCycle(srcTask.id, dstTask.id)) {
      toast.error("拒绝形成同周期循环依赖");
      return;
    }
    try {
      await saveTaskDraftDeps(dstTask, [
        ...deps,
        { upstreamTaskId: srcTask.id, upstreamOutputName: srcTask.outputName, depType: "same_cycle", source: "manual" },
      ]);
      toast.success(`已写入共享草稿依赖 ${srcTask.name} → ${dstTask.name}（其他入口刷新可见，发布后生效）`);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    }
  }

  async function removeTaskDependency(task: NodeTask, upstreamTaskId: string, upstreamOutputName: string) {
    const deps = taskDeps(task);
    const next = deps.filter(
      (d) => !(!d.ignored && d.depType === "same_cycle" && (d.upstreamTaskId === upstreamTaskId || d.upstreamOutputName === upstreamOutputName)),
    );
    if (next.length === deps.length) {
      toast.info("未找到对应的同周期依赖边");
      return;
    }
    try {
      await saveTaskDraftDeps(task, next);
      toast.success(`已移除草稿依赖 ${upstreamOutputName} → ${task.name}（下游将不再等待该上游；线上需发布后生效）`);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    }
  }

  async function handleDisconnectEdge(sourceStepId: string, targetStepId: string) {
    if (!isUnified) return;
    const srcTask = stepTaskById[sourceStepId];
    const dstTask = stepTaskById[targetStepId];
    if (!srcTask || !dstTask) return;
    await removeTaskDependency(dstTask, srcTask.id, srcTask.outputName);
  }

  async function saveDraftProduction(): Promise<Flow> {
    validate(w, f);
    if (flows.some((x) => x.id !== f.id && x.name === f.name))
      throw Error("已存在同名工作流，请更名或打开已有工作流");
    if (!isUnified && !f.time && !f.cron) throw Error("请选择调度时间");
    const exists = flows.some((x) => x.id === f.id);
    const canonicalCron = (f.cron || "").trim() || cronFromTime(f.time || "03:00");
    const canonicalTime = dailyTimeFromCron(canonicalCron) || f.time || "03:00";
    const stepsWithTasks = f.steps.map((s) => {
      const t = stepTaskById[s.id];
      return t ? { ...s, taskId: t.id, label: t.name || s.label, outputName: t.outputName || s.outputName } : s;
    });
    const payload = {
      id: exists ? f.id : undefined,
      name: f.name,
      description: f.description || "",
      steps: stepsWithTasks,
      cron: canonicalCron,
      time: canonicalTime,
      timezone: f.timezone || "Asia/Shanghai",
      bizDateOffsetDays: f.bizDateOffsetDays ?? 0,
      enabled: false,
      revision: exists ? f.revision : 0,
    };
    const saved = exists
      ? await api.saveWorkflowDraft(w.id, f.id, payload)
      : await api.createWorkflow(w.id, payload);
    const mapped = await refreshWorkspace(w.id);
    await reloadNodeTasks();
    const next = normalizeFlowLayout(
      (mapped?.flows ?? []).find((x) => x.id === String(saved.id)) || {
        ...f,
        steps: stepsWithTasks,
        id: String(saved.id),
        revision: Number(saved.revision || 1),
        draftRevision: Number(saved.draftRevision || saved.revision || 1),
        publishedRevision: Number(saved.publishedRevision || 0) || undefined,
        hasUnpublishedDraft: Boolean(saved.hasUnpublishedDraft),
        enabled: Boolean(saved.enabled),
        cron: String(saved.cron || canonicalCron),
        timezone: String(saved.timezone || "Asia/Shanghai"),
      },
    );
    set(next);
    mark(false);
    return next;
  }

  async function saveDraft() {
    if (production) {
      wait(true);
      try {
        const next = await saveDraftProduction();
        toast.success(
          next.publishedRevision
            ? `已保存草稿 d${next.draftRevision || next.revision}（线上调度仍执行 r${next.publishedRevision}）`
            : "已保存工作流草稿，调度未启用",
        );
      } catch (e) {
        toast.error(e instanceof Error ? e.message : String(e));
      } finally {
        wait(false);
      }
      return;
    }
    try {
      validate(w, f);
      if (flows.some((x) => x.id !== f.id && x.name === f.name))
        throw Error("已存在同名工作流，请更名或打开已有工作流");
      const next = { ...f, revision: f.revision + 1 };
      patch({ flows: [next, ...flows.filter((x) => x.id !== f.id)] });
      set(next);
      mark(false);
      toast.success("已保存本地草稿");
    } catch (e) {
      toast.error(String(e));
    }
  }

  function buildBatchScopeKey(prev: TaskPublishPreview | null, ids: string[]): string {
    if (!prev || ids.length === 0) return "";
    const sorted = [...new Set(ids)].sort();
    const parts = sorted.map((tid) => {
      const it = prev.items.find((x) => x.taskId === tid);
      return `${tid}@s${it?.scheduleRevision ?? 0}:d${it?.draftRevision ?? 0}`;
    });
    return `${f.id}|${parts.join(",")}`;
  }

  async function refreshUnifiedPublishPreview(ids: string[], forceNewKey = false) {
    if (ids.length === 0) {
      setTaskPreview(null);
      setPublishError("");
      batchPublishScopeRef.current = "";
      batchPublishKeyRef.current = "";
      return;
    }
    setPublishLoading(true);
    try {
      const prev = await api.getTaskPublishPreview(w.id, ids);
      setTaskPreview(prev);
      setPublishError(
        prev.canPublish
          ? ""
          : prev.conflicts.map((c) => `${c.taskName ? `${c.taskName}：` : ""}${c.message}`).join("；") || "发布预检未通过",
      );
      const nextScope = buildBatchScopeKey(prev, ids);
      if (forceNewKey || !batchPublishKeyRef.current || batchPublishScopeRef.current !== nextScope) {
        batchPublishScopeRef.current = nextScope;
        batchPublishKeyRef.current = `flow-pub-${f.id}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
      }
    } catch (e) {
      setPublishError(e instanceof Error ? e.message : String(e));
    } finally {
      setPublishLoading(false);
    }
  }

  async function openPublishDialog() {
    if (!production) {
      try {
        validate(w, f);
        const next = { ...f, revision: f.revision + 1, enabled: true, publishedRevision: f.revision + 1, hasUnpublishedDraft: false };
        patch({ flows: [next, ...flows.filter((x) => x.id !== f.id)] });
        set(next);
        mark(false);
        toast.success("已启用本地模拟调度");
      } catch (e) {
        toast.error(String(e));
      }
      return;
    }
    setPublishLoading(true);
    setPublishError("");
    wait(true);
    try {
      const current = dirty || !flows.some((x) => x.id === f.id) ? await saveDraftProduction() : f;
      if (isUnified) {
        setPublishMode("unified");
        const tr = await api.listTasks(w.id);
        const freshTasks = (tr.tasks || []) as unknown as NodeTask[];
        const brokenNodes: string[] = [];
        const ambiguousNodes: string[] = [];
        const ids: string[] = [];
        for (const s of current.steps) {
          if (s.kind !== "sync" && s.kind !== "model") continue;
          if (s.taskId) {
            const exact = freshTasks.find((t) => t.id === s.taskId);
            if (!exact) {
              brokenNodes.push(`${s.label}(${s.taskId})`);
            } else if (!ids.includes(exact.id)) {
              ids.push(exact.id);
            }
          } else {
            const cands = freshTasks.filter((t) => t.kind === s.kind && t.refId === s.ref);
            if (cands.length === 1) {
              if (!ids.includes(cands[0].id)) ids.push(cands[0].id);
            } else if (cands.length > 1) {
              ambiguousNodes.push(s.label);
            }
          }
        }
        if (brokenNodes.length > 0) {
          throw Error(`以下节点绑定的任务已失效，请重新绑定：${brokenNodes.join("、")}`);
        }
        if (ambiguousNodes.length > 0) {
          throw Error(`以下节点对应多个调度任务，请先在右侧「任务」面板明确选择：${ambiguousNodes.join("、")}`);
        }
        if (ids.length === 0) throw Error("当前流程尚未绑定任何独立调度任务，请先配置或保存草稿");
        const allPrev = await api.getTaskPublishPreview(w.id, ids);
        setWorkflowPublishItems(allPrev.items);
        const defaultSelected = allPrev.items.filter((it) => it.hasDraft || it.publishedRevision <= 0).map((it) => it.taskId);
        setSelectedPublishIds(defaultSelected);
        if (defaultSelected.length > 0) {
          const selPrev =
            defaultSelected.length === ids.length ? allPrev : await api.getTaskPublishPreview(w.id, defaultSelected);
          setTaskPreview(selPrev);
          batchPublishScopeRef.current = buildBatchScopeKey(selPrev, defaultSelected);
          batchPublishKeyRef.current = `flow-pub-${f.id}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
          setPublishError(
            selPrev.canPublish
              ? ""
              : selPrev.conflicts.map((c) => `${c.taskName ? `${c.taskName}：` : ""}${c.message}`).join("；") || "发布预检未通过",
          );
        } else {
          setTaskPreview(null);
          batchPublishScopeRef.current = "";
          batchPublishKeyRef.current = "";
        }
        setPublishPreview(null);
        setPublishOpen(true);
      } else {
        setPublishMode("legacy");
        setTaskPreview(null);
        setWorkflowPublishItems([]);
        const prev = await api.getWorkflowPublishPreview(w.id, current.id);
        setPublishPreview(prev);
        setPublishOpen(true);
      }
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setPublishLoading(false);
      wait(false);
    }
  }

  async function togglePublishTaskId(taskId: string, checked: boolean) {
    const nextIds = checked
      ? [...new Set([...selectedPublishIds, taskId])]
      : selectedPublishIds.filter((x) => x !== taskId);
    setSelectedPublishIds(nextIds);
    await refreshUnifiedPublishPreview(nextIds, true);
  }

  async function confirmPublish() {
    if (publishMode === "unified") {
      if (!taskPreview || selectedPublishIds.length === 0) {
        setPublishError("请至少勾选一个要发布的任务");
        return;
      }
      if (!taskPreview.canPublish) {
        setPublishError(
          taskPreview.conflicts.map((c) => `${c.taskName ? `${c.taskName}：` : ""}${c.message}`).join("；") || "存在阻断项",
        );
        return;
      }
      const expectedSched: Record<string, number> = {};
      const expectedDraft: Record<string, number> = {};
      for (const tid of selectedPublishIds) {
        const it = taskPreview.items.find((x) => x.taskId === tid);
        if (!it || !it.scheduleRevision) {
          setPublishError(`任务 ${tid} 缺少已确认修订号，请刷新预检后再发布`);
          return;
        }
        expectedSched[tid] = it.scheduleRevision;
        expectedDraft[tid] = it.draftRevision;
      }
      if (!batchPublishKeyRef.current) {
        batchPublishScopeRef.current = buildBatchScopeKey(taskPreview, selectedPublishIds);
        batchPublishKeyRef.current = `flow-pub-${f.id}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
      }
      wait(true);
      setPublishError("");
      try {
        const res = await api.batchPublishTasks(w.id, {
          taskIds: selectedPublishIds,
          expectedScheduleRevisions: expectedSched,
          expectedDraftRevisions: expectedDraft,
          idempotencyKey: batchPublishKeyRef.current,
        });
        await refreshWorkspace(w.id);
        await reloadNodeTasks();
        setPublishOpen(false);
        mark(false);
        const notSynced =
          (res.dagsterSyncStatus && res.dagsterSyncStatus !== "synced") ||
          (res.releaseId && res.dagsterLoadedReleaseId && res.dagsterLoadedReleaseId !== res.releaseId) ||
          (res.scheduleSyncWarnings && res.scheduleSyncWarnings.length > 0);
        if (notSynced) {
          toast.warning(
            `已提交但待同步（${res.dagsterSyncError || res.scheduleSyncWarnings?.[0] || "Dagster 尚未加载目标版本"}），请在「调度管理」点击「对账同步」`,
          );
        } else {
          toast.success(
            `${res.reused ? "幂等复用：" : ""}已批量发布 ${res.items?.length || selectedPublishIds.length} 个任务：${(res.items || []).map((i) => `${i.name} r${i.publishedRevision}`).join("、")}`,
          );
        }
      } catch (e) {
        const msg = e instanceof Error ? e.message : String(e);
        setPublishError(msg);
        toast.error(msg);
        // Keep dialog open & preserve user selection.
        // Only auto-refresh preview on conflict/validation errors; keep same idempotencyKey for network/5xx retries.
        if (/冲突|修订|revision|conflict|阻断|环|未发布|409|422/i.test(msg)) {
          await refreshUnifiedPublishPreview(selectedPublishIds, false);
        }
      } finally {
        wait(false);
      }
      return;
    }
    wait(true);
    try {
      const saved = await api.publishWorkflow(w.id, f.id, {
        name: f.name,
        description: f.description || "",
        steps: f.steps,
        cron: (f.cron || "").trim() || cronFromTime(f.time || "03:00"),
        time: dailyTimeFromCron((f.cron || "").trim() || cronFromTime(f.time || "03:00")) || f.time || "03:00",
        timezone: f.timezone || "Asia/Shanghai",
        bizDateOffsetDays: f.bizDateOffsetDays ?? 0,
      });
      const mapped = await refreshWorkspace(w.id);
      const next = (mapped?.flows ?? []).find((x) => x.id === String(saved.id));
      if (next) set(next);
      mark(false);
      setPublishOpen(false);
      toast.success(`已发布线上调度 r${String(saved.publishedRevision || saved.revision)}`);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      wait(false);
    }
  }

  async function openBatchPauseDialog() {
    if (!production) {
      const next = { ...f, enabled: false };
      patch({ flows: [next, ...flows.filter((x) => x.id !== f.id)] });
      set(next);
      toast.success("已暂停本地模拟调度");
      return;
    }
    if (!isUnified) {
      wait(true);
      try {
        await api.pauseWorkflow(w.id, f.id);
        const mapped = await refreshWorkspace(w.id);
        const next = (mapped?.flows ?? []).find((x) => x.id === f.id);
        if (next) set(next);
        toast.success("已暂停调度（草稿与已发布版本已保留）");
      } catch (e) {
        toast.error(e instanceof Error ? e.message : String(e));
      } finally {
        wait(false);
      }
      return;
    }
    const enabledIds = [
      ...new Set(
        f.steps
          .map((s) => stepTaskById[s.id])
          .filter((t): t is NodeTask => Boolean(t && t.enabled))
          .map((t) => t.id),
      ),
    ];
    if (enabledIds.length === 0) {
      toast.info("当前流程没有运行中的共享调度任务");
      return;
    }
    wait(true);
    setPauseError("");
    try {
      const prev = await api.getTaskPublishPreview(w.id, enabledIds);
      setPausePreview(prev);
      setPauseSelectedIds(enabledIds);
      setPauseOpen(true);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      wait(false);
    }
  }

  async function confirmBatchPause() {
    if (!pausePreview || pauseSelectedIds.length === 0) return;
    wait(true);
    setPauseError("");
    const paused: string[] = [];
    const failed: string[] = [];
    try {
      for (const tid of pauseSelectedIds) {
        const it = pausePreview.items.find((x) => x.taskId === tid);
        try {
          await api.pauseTask(w.id, tid, it?.scheduleRevision || undefined);
          paused.push(it?.name || tid);
        } catch (e) {
          failed.push(`${it?.name || tid}：${e instanceof Error ? e.message : String(e)}`);
        }
      }
      await reloadNodeTasks();
      await refreshWorkspace(w.id).catch(() => undefined);
      if (failed.length > 0) {
        setPauseError(`部分暂停失败：${failed.join("；")}`);
        toast.error(`已暂停 ${paused.length} 个，失败 ${failed.length} 个`);
      } else {
        setPauseOpen(false);
        toast.success(`已暂停 ${paused.length} 个共享任务（草稿与发布版本保留）：${paused.join("、")}`);
      }
    } finally {
      wait(false);
    }
  }

  function getRunTargets(scope: "node" | "flow"): string[] {
    if (scope === "node" && active && stepTaskById[active]) {
      return [stepTaskById[active].id];
    }
    return [...new Set(f.steps.map((s) => stepTaskById[s.id]?.id).filter(Boolean) as string[])];
  }

  function getRunPrimaryTask(scope: "node" | "flow") {
    const ids = getRunTargets(scope);
    if (ids.length === 0) return null;
    return nodeTasks.find((t) => t.id === ids[0]) || null;
  }

  async function fetchRunPreview(
    scope: "node" | "flow",
    mode: "default" | "use_existing" | "with_upstream",
    bizDateVal: string,
    hourVal?: string,
  ) {
    const ids = getRunTargets(scope);
    if (ids.length === 0) {
      setRunPreview(null);
      setRunError("未找到可执行的已绑定任务");
      return;
    }
    const primary = getRunPrimaryTask(scope);
    const freq = inferPeriodFrequency(primary?.scheduleMode, primary?.cron);
    const lp = buildLogicalPeriod(freq, bizDateVal, hourVal ?? runHour);
    setRunLoading(true);
    setRunError("");
    try {
      const prev = await api.previewTaskRun(w.id, ids, bizDateVal, mode, lp || undefined);
      setRunPreview(prev);
      runIdemKeyRef.current = `flow-run-${f.id}-${scope}-${mode}-${lp || bizDateVal}-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`;
    } catch (e) {
      setRunPreview(null);
      setRunError(e instanceof Error ? e.message : String(e));
    } finally {
      setRunLoading(false);
    }
  }

  async function openFormalRunDialog() {
    const initScope: "node" | "flow" = active && stepTaskById[active] ? "node" : "flow";
    const primary = getRunPrimaryTask(initScope);
    const def = defaultPeriodForTask({
      scheduleMode: primary?.scheduleMode,
      cron: primary?.cron,
      timezone: primary?.timezone,
      bizDateOffsetDays: primary?.bizDateOffsetDays,
    });
    setRunScope(initScope);
    setRunMode("default");
    setRunBizDate(def.bizDate);
    setRunHour(def.hour);
    setRunOpen(true);
    await fetchRunPreview(initScope, "default", def.bizDate, def.hour);
  }

  async function confirmFormalRun() {
    const ids = getRunTargets(runScope);
    if (ids.length === 0) return;
    if (!runIdemKeyRef.current) {
      runIdemKeyRef.current = `flow-run-${f.id}-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`;
    }
    const primary = getRunPrimaryTask(runScope);
    const freq = inferPeriodFrequency(primary?.scheduleMode, primary?.cron);
    const lp = buildLogicalPeriod(freq, runBizDate, runHour);
    wait(true);
    setRunError("");
    try {
      const res = await api.batchRunTasks(w.id, {
        taskIds: ids,
        bizDate: runBizDate,
        logicalPeriod: lp || undefined,
        mode: runMode,
        idempotencyKey: runIdemKeyRef.current,
      }) as Record<string, unknown>;
      await reloadNodeTasks();
      await refreshWorkspace(w.id).catch(() => undefined);
      setRunOpen(false);
      const execTasks = Array.isArray(res.executedTasks) ? res.executedTasks.length : 0;
      const runIds = Array.isArray(res.runIds) ? res.runIds.length : 0;
      const insts = Array.isArray(res.instances) ? res.instances.length : 0;
      const shownCount = execTasks || (typeof res.count === "number" ? res.count : insts) || ids.length;
      const warnings = Array.isArray(res.warnings) ? res.warnings : [];
      if (warnings.length > 0) {
        toast.warning(`已提交 ${shownCount} 个任务（${runIds || 1} 个 Dagster Run），注意：${String(warnings[0])}`);
      } else {
        toast.success(`已提交正式运行 ${shownCount} 个任务${runIds ? `（${runIds} 个 Dagster Run）` : ""}`);
      }
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      setRunError(msg);
      toast.error(msg);
    } finally {
      wait(false);
    }
  }

  function openTrialDialog() {
    if (!production || !isUnified) {
      void trialRunLegacyOrDemo();
      return;
    }
    setTrialScope(active && stepTaskById[active] ? "with_upstream" : "flow");
    const primary =
      active && stepTaskById[active]
        ? stepTaskById[active]
        : (f.steps.map((s) => stepTaskById[s.id]).find(Boolean) ?? null);
    const def = defaultPeriodForTask({
      scheduleMode: primary?.scheduleMode,
      cron: primary?.cron,
      timezone: primary?.timezone,
      bizDateOffsetDays: primary?.bizDateOffsetDays,
    });
    setTrialBizDate(def.bizDate);
    setTrialHour(def.hour);
    setTrialResult(null);
    setTrialError("");
    setTrialOpen(true);
  }

  async function executeUnifiedTrial() {
    const targetIds =
      trialScope === "flow"
        ? ([...new Set(f.steps.map((s) => stepTaskById[s.id]?.id).filter(Boolean) as string[])])
        : active && stepTaskById[active]
          ? [stepTaskById[active].id]
          : ([...new Set(f.steps.map((s) => stepTaskById[s.id]?.id).filter(Boolean) as string[])]);
    if (targetIds.length === 0) {
      setTrialError("当前流程尚未绑定已登记节点任务");
      return;
    }
    wait(true);
    setTrialError("");
    setTrialResult(null);
    try {
      const primary =
        trialScope !== "flow" && active && stepTaskById[active]
          ? stepTaskById[active]
          : (f.steps.map((s) => stepTaskById[s.id]).find(Boolean) ?? null);
      const frequency = inferPeriodFrequency(primary?.scheduleMode, primary?.cron);
      const logicalPeriod = buildLogicalPeriod(frequency, trialBizDate, trialHour);
      const res = await api.trialTask(w.id, {
        taskIds: targetIds,
        bizDate: trialBizDate,
        logicalPeriod: logicalPeriod || undefined,
        mode: trialScope,
      });
      setTrialResult(res);
      const itemList = res.items || [];
      const summary =
        itemList.length > 0
          ? itemList
              .map(
                (it) =>
                  `${it.taskName}：${it.status === "success" ? "成功" : it.status === "blocked" ? `被阻塞(${it.blockedBy || "上游失败"})` : `失败(${it.error || "未知错误"})`}（${it.durationMs}ms）`,
              )
              .join("；")
          : `${res.taskName}：${res.status === "success" ? "成功" : `失败(${res.error || "未知错误"})`}（${res.durationMs}ms）`;
      setTrialLog(summary);
      toast[res.status === "success" ? "success" : "error"](
        res.status === "success"
          ? `隔离 DAG 试跑完成（共 ${itemList.length || 1} 个节点，不影响正式资产与水位）`
          : `隔离 DAG 试跑存在失败或阻塞节点（${res.error || "请查看明细"}）`,
      );
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      setTrialError(msg);
      toast.error(msg);
    } finally {
      wait(false);
    }
  }

  async function trialRunLegacyOrDemo() {
    if (production) {
      wait(true);
      try {
        const current = dirty || !flows.some((x) => x.id === f.id) ? await saveDraftProduction() : f;
        const res = await api.runWorkflow(w.id, current.id, {
          bizDate: date,
          timezone: current.timezone || "Asia/Shanghai",
          trigger: "manual",
          isTrial: true,
        });
        await refreshWorkspace(w.id).catch(() => undefined);
        const runId = String((res.run as { id?: string })?.id || "");
        toast.success("已提交隔离试跑（不影响线上定义、水位或正式资产）");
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
      toast.error(String(e));
    } finally {
      wait(false);
    }
  }

  // IMPORTANT: Adding a task NEVER implicitly connects it to the currently selected node!
  // Manual edges are only created by explicitly dragging on canvas or clicking "添加下游".
  const addNode = (item: (typeof choices)[number]) => {
    const key = id();
    let boundTaskId: string | undefined;
    if (isUnified && (item.kind === "sync" || item.kind === "model")) {
      const matches = nodeTasks.filter((t) => t.kind === item.kind && t.refId === item.ref);
      if (matches.length === 1) {
        boundTaskId = matches[0].id;
      } else if (matches.length > 1) {
        const expectedOut = outputNameOf(w.slug, item).toLowerCase();
        const byOut = matches.filter((t) => t.outputName.toLowerCase() === expectedOut);
        if (byOut.length === 1) boundTaskId = byOut[0].id;
        else toast.info(`资源「${item.label}」存在多个调度任务，请在右侧节点面板明确选择关联任务`);
      }
    }
    const draft: Step = {
      ...item,
      id: key,
      taskId: boundTaskId,
      parents: [],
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
    if (!isUnified && draft.kind === "model") {
      const parsed = resolveSqlOutputs(w, nextSteps, draft);
      draft.autoParents = parsed.matchedNodeIds;
      draft.parents = [...new Set(parsed.matchedNodeIds)];
    }
    change(layout(nextSteps));
    selectNode(key);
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

  const removeManualParent = (target: Step, parentId: string) => {
    const isAuto = target.autoParseDeps !== false && (target.autoParents ?? []).includes(parentId);
    if (isAuto) {
      toast.info("该依赖同时来自 SQL 解析，如需断开请在自动解析项中点击「忽略」");
      return;
    }
    modify({ parents: target.parents.filter((p) => p !== parentId) });
  };

  const cronExpr = (f.cron || "").trim() || cronFromTime(f.time || "03:00");
  const isComplexCron = !isDailyCron(cronExpr);
  const rootCount = effectiveSteps.filter((s) => s.parents.length === 0).length;
  const leafCount = effectiveSteps.filter((s) => !effectiveSteps.some((o) => o.parents.includes(s.id))).length;
  const primaryKinds: StepKind[] = ["sync", "model"];
  const advancedKinds: StepKind[] = ["ready", "check", "query"];

  const bizDateCompact = date.replaceAll("-", "");
  const selectedModel = node?.kind === "model" ? w.models.find((m) => m.id === node.ref) : undefined;
  const selectedSync = node?.kind === "sync" ? (w.syncJobs ?? []).find((j) => j.id === node.ref) : undefined;

  return (
    <>
      <Head
        title="工作流"
        description="统一任务编排视图：流程保存分组与布局，调度、依赖与发布版本由共享任务定义维护；试跑在隔离目录执行。"
      >
        <Badge variant={isUnified ? "default" : "outline"} className="text-[11px]">
          {isUnified ? "节点模式（统一任务）" : "兼容模式（旧整流）"}
        </Badge>
        <Button size="sm" variant="outline" onClick={() => switchFlow(suggest(w))}>
          <Plus />
          新建
        </Button>
        <Button size="sm" variant="outline" disabled={busy || !date || !f.steps.length} onClick={() => openTrialDialog()}>
          <Play />
          试跑（隔离）
        </Button>
        {production && isUnified && (
          <Button size="sm" variant="outline" disabled={busy || !date || !f.steps.length} onClick={() => void openFormalRunDialog()}>
            <Rocket />
            正式运行
          </Button>
        )}
        <Button size="sm" variant="outline" disabled={busy || !f.steps.length} onClick={() => void saveDraft()}>
          保存草稿
        </Button>
        {((isUnified && f.steps.some((s) => stepTaskById[s.id]?.enabled)) || (!isUnified && f.enabled)) && flows.some((x) => x.id === f.id) && (
          <Button size="sm" variant="outline" disabled={busy} onClick={() => void openBatchPauseDialog()}>
            <Pause />
            {isUnified ? "批量暂停" : "暂停调度"}
          </Button>
        )}
        {production && flows.some((x) => x.id === f.id) && (
          <Button size="sm" variant="outline" disabled={busy} onClick={() => setCutoverOpen(true)}>
            切流 / 影子对比
          </Button>
        )}
        <Button size="sm" disabled={busy || publishLoading || !f.steps.length} onClick={() => void openPublishDialog()}>
          <Rocket />
          {isUnified ? "发布预览 / 批量发布" : "发布调度"}
        </Button>
      </Head>

      {/* 3-Column DataWorks DAG Workbench */}
      <div className="grid min-h-[580px] overflow-hidden rounded-xl border bg-card min-[1100px]:h-[calc(100dvh-210px)] min-[1100px]:grid-cols-[232px_minmax(0,1fr)_300px]">
        {/* Left: Flows & Task Tree */}
        <aside className="flex min-h-0 flex-col border-b bg-muted/15 min-[1100px]:border-r min-[1100px]:border-b-0">
          <div className="space-y-2 border-b p-2.5">
            <div className="grid grid-cols-2 rounded-lg border bg-background p-0.5">
              <button
                onClick={() => setLeftTab("flows")}
                className={cn(
                  "rounded-md py-1 text-[12px] font-medium transition-colors",
                  leftTab === "flows" ? "bg-muted text-foreground" : "text-muted-foreground hover:text-foreground",
                )}
              >
                业务流程 ({flows.length})
              </button>
              <button
                onClick={() => setLeftTab("tasks")}
                className={cn(
                  "rounded-md py-1 text-[12px] font-medium transition-colors",
                  leftTab === "tasks" ? "bg-muted text-foreground" : "text-muted-foreground hover:text-foreground",
                )}
              >
                已有任务
              </button>
            </div>
            <div className="relative">
              <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />
              <Input
                className="pl-8"
                placeholder={leftTab === "flows" ? "搜索流程" : "搜索同步 / 模型 / 资产"}
                value={paletteSearch}
                onChange={(e) => setPaletteSearch(e.target.value)}
              />
            </div>
          </div>

          <div className="flex-1 space-y-1 overflow-y-auto p-2">
            {leftTab === "flows" ? (
              <div className="space-y-1">
                {filteredFlows.map((x) => (
                  <button
                    key={x.id}
                    onClick={() => switchFlow(x)}
                    className={cn(
                      "w-full rounded-lg border px-2.5 py-2 text-left transition-colors",
                      x.id === f.id ? "border-teal-600/40 bg-teal-600/8" : "border-transparent hover:bg-muted",
                    )}
                  >
                    <div className="flex items-center gap-2">
                      <Workflow className="h-3.5 w-3.5 shrink-0 text-teal-600" />
                      <span className="min-w-0 flex-1 truncate text-[12px] font-medium">{x.name}</span>
                    </div>
                    {(() => {
                      const cm = cutovers[x.id] || "legacy";
                      const unified = !flows.some((y) => y.id === x.id) || cm === "node" || cm === "shadow" || (x.publishedRevision ?? 0) === 0;
                      return (
                        <div className="mt-1 flex items-center justify-between text-[11.5px] text-muted-foreground tabular-nums">
                          <span>
                            {unified
                              ? `节点模式 · ${x.steps.length} 节点`
                              : `${x.steps.length} 节点 · ${x.publishedRevision ? `r${x.publishedRevision}` : "未发布"}${x.hasUnpublishedDraft ? " · 有草稿" : ""}`}
                          </span>
                          <span>{unified ? (cm === "shadow" ? "影子对比" : "统一任务") : x.enabled ? x.time : "已暂停"}</span>
                        </div>
                      );
                    })()}
                  </button>
                ))}
                {!filteredFlows.length && (
                  <div className="space-y-2 px-2 py-6 text-center text-[12px] text-muted-foreground">
                    <p>暂无业务流程</p>
                    <Button size="xs" variant="outline" onClick={() => setLeftTab("tasks")}>
                      从已有任务添加
                    </Button>
                  </div>
                )}
              </div>
            ) : (
              <>
                {primaryKinds.map((kind) => {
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
                        {isExpanded ? <ChevronDown className="h-3.5 w-3.5 text-muted-foreground" /> : <ChevronRight className="h-3.5 w-3.5 text-muted-foreground" />}
                        <Icon className={cn("h-3.5 w-3.5 shrink-0", meta.iconTone)} />
                        <span className="flex-1 truncate text-[12px] font-semibold text-foreground/85">{labels[kind]}</span>
                        <span className="pr-1 text-[11.5px] text-muted-foreground tabular-nums">{items.length}</span>
                      </button>
                      {isExpanded && (
                        <div className="mt-0.5 mb-2 ml-3 space-y-0.5 border-l pl-1.5">
                          {items.map((x) => (
                            <button
                              key={`${x.kind}:${x.ref}`}
                              onClick={() => addNode(x)}
                              title="添加到画布（不自动连接当前选中节点）"
                              className="group flex h-8 w-full items-center gap-2 rounded-md border border-transparent px-2 text-left text-[12.5px] text-foreground transition-colors hover:border-border hover:bg-background"
                            >
                              <span className="min-w-0 flex-1 truncate">{x.label}</span>
                              <Plus className="h-3.5 w-3.5 shrink-0 text-muted-foreground opacity-60 group-hover:opacity-100" />
                            </button>
                          ))}
                        </div>
                      )}
                    </section>
                  );
                })}
                <div className="border-t pt-2">
                  <div className="px-1.5 pb-1 text-[11px] font-medium text-muted-foreground">检查与探索（高级）</div>
                  {advancedKinds.map((kind) => {
                    const items = filteredChoices.filter((x) => x.kind === kind);
                    if (!items.length) return null;
                    const meta = NODE_META[kind];
                    const Icon = meta.icon;
                    const isExpanded = paletteSearch.trim().length > 0 || openKinds.includes(kind);
                    return (
                      <section key={kind}>
                        <button
                          type="button"
                          onClick={() =>
                            setOpenKinds((prev) =>
                              prev.includes(kind) ? prev.filter((k) => k !== kind) : [...prev, kind],
                            )
                          }
                          className="flex h-7 w-full items-center gap-1.5 rounded-md px-1.5 text-left hover:bg-muted"
                        >
                          {isExpanded ? <ChevronDown className="h-3 w-3 text-muted-foreground" /> : <ChevronRight className="h-3 w-3 text-muted-foreground" />}
                          <Icon className={cn("h-3 w-3 shrink-0", meta.iconTone)} />
                          <span className="flex-1 truncate text-[11.5px] text-muted-foreground">{labels[kind]}</span>
                          <span className="text-[11px] text-muted-foreground tabular-nums">{items.length}</span>
                        </button>
                        {isExpanded && (
                          <div className="mt-0.5 mb-1.5 ml-3 space-y-0.5 border-l pl-1.5">
                            {items.map((x) => (
                              <button
                                key={`${x.kind}:${x.ref}`}
                                onClick={() => addNode(x)}
                                className="group flex h-7 w-full items-center gap-2 rounded-md px-2 text-left text-[12px] hover:bg-background"
                              >
                                <span className="min-w-0 flex-1 truncate">{x.label}</span>
                                <Plus className="h-3 w-3 shrink-0 text-muted-foreground opacity-60 group-hover:opacity-100" />
                              </button>
                            ))}
                          </div>
                        )}
                      </section>
                    );
                  })}
                </div>
              </>
            )}
          </div>
        </aside>

        {/* Center: DAG Graph or List View */}
        <div className="flex min-h-0 min-w-0 flex-col bg-muted/10">
          <div className="flex flex-wrap items-center justify-between gap-2 border-b bg-card px-3.5 py-2.5">
            <div className="flex min-w-0 flex-1 items-center gap-2">
              <Input
                aria-label="工作流名称"
                className="h-7 max-w-xs border-transparent bg-muted/50 font-semibold hover:border-border focus-visible:bg-background"
                value={f.name}
                onChange={(e) => update({ name: e.target.value })}
              />
              <StatusDot
                status={dirty || f.hasUnpublishedDraft ? "modified" : f.enabled ? "published" : "draft"}
                label={dirty ? "未保存" : f.hasUnpublishedDraft ? "有未发布草稿" : f.enabled ? "调度中" : "草稿"}
              />
              {f.publishedRevision ? (
                <Badge variant="outline" className="tabular-nums text-[11px]">
                  线上 r{f.publishedRevision}
                </Badge>
              ) : null}
              {f.hasUnpublishedDraft && f.draftRevision ? (
                <Badge variant="secondary" className="tabular-nums text-[11px]">
                  草稿 d{f.draftRevision}
                </Badge>
              ) : null}
            </div>
            <div className="flex items-center gap-1.5">
              <div className="inline-flex rounded-md border bg-background p-0.5">
                <button
                  type="button"
                  onClick={() => setViewMode("graph")}
                  className={cn(
                    "inline-flex items-center gap-1 rounded px-2 py-0.5 text-[11.5px]",
                    viewMode === "graph" ? "bg-muted font-medium text-foreground" : "text-muted-foreground",
                  )}
                >
                  <LayoutGrid className="h-3 w-3" /> 图
                </button>
                <button
                  type="button"
                  onClick={() => setViewMode("list")}
                  className={cn(
                    "inline-flex items-center gap-1 rounded px-2 py-0.5 text-[11.5px]",
                    viewMode === "list" ? "bg-muted font-medium text-foreground" : "text-muted-foreground",
                  )}
                >
                  <List className="h-3 w-3" /> 列表
                </button>
              </div>
              {viewMode === "graph" && f.steps.length > 0 && (
                <Button size="xs" variant="outline" onClick={() => change(layout(f.steps))}>
                  自动布局
                </Button>
              )}
            </div>
          </div>

          <div className="relative flex-1 overflow-auto p-3">
            {viewMode === "graph" ? (
              <div className="h-[500px] w-full min-[1100px]:h-full">
                <Graph
                  steps={effectiveSteps}
                  slug={w.slug}
                  active={active}
                  select={(key) => selectNode(key)}
                  change={handleGraphChange}
                  onConnectEdge={isUnified ? (source, target) => void handleConnectEdge(source, target) : undefined}
                  onDisconnectEdge={isUnified ? (source, target) => void handleDisconnectEdge(source, target) : undefined}
                />
              </div>
            ) : (
              <div className="rounded-lg border bg-card">
                <table className="w-full text-left text-[12px]">
                  <thead className="border-b bg-muted/40 text-muted-foreground">
                    <tr>
                      <th className="px-3 py-2 font-medium">任务</th>
                      <th className="px-3 py-2 font-medium">类型</th>
                      <th className="px-3 py-2 font-medium">输出名</th>
                      <th className="px-3 py-2 font-medium">上游数</th>
                      <th className="px-3 py-2 font-medium">操作</th>
                    </tr>
                  </thead>
                  <tbody>
                    {effectiveSteps.map((s) => (
                      <tr
                        key={s.id}
                        className={cn("cursor-pointer border-b last:border-b-0 hover:bg-muted/30", active === s.id && "bg-teal-600/8")}
                        onClick={() => selectNode(s.id)}
                      >
                        <td className="px-3 py-2 font-medium">{s.label}</td>
                        <td className="px-3 py-2">{labels[s.kind]}</td>
                        <td className="px-3 py-2 font-mono text-[11.5px] text-muted-foreground">{s.outputName || outputNameOf(w.slug, s)}</td>
                        <td className="px-3 py-2 tabular-nums">{s.parents.length}</td>
                        <td className="px-3 py-2">
                          <Button size="xs" variant="ghost" onClick={(e) => { e.stopPropagation(); selectNode(s.id); }}>
                            配置
                          </Button>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
                {!f.steps.length && <div className="p-8 text-center text-[12.5px] text-muted-foreground">当前流程暂无任务</div>}
              </div>
            )}

            {!f.steps.length && viewMode === "graph" && (
              <div className="absolute inset-0 flex items-center justify-center p-4">
                <div className="w-full max-w-md space-y-3 rounded-xl border bg-card p-5 shadow-sm">
                  <div className="text-[14px] font-semibold">从目标表生成上游图，或添加已有任务</div>
                  <p className="text-[12px] text-muted-foreground">
                    不会自动选中或默认连接其他节点；也可直接前往「数据建模」或「数据集成」新建任务。
                  </p>
                  <div className="relative">
                    <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />
                    <Input
                      className="pl-8 text-[12.5px]"
                      placeholder="搜索目标模型或资产表…"
                      value={targetSearch}
                      onChange={(e) => setTargetSearch(e.target.value)}
                    />
                  </div>
                  {targetCandidates.length > 0 && (
                    <div className="max-h-40 space-y-1 overflow-y-auto rounded-lg border bg-muted/20 p-1.5">
                      {targetCandidates.map((it) => (
                        <button
                          key={it.key}
                          type="button"
                          onClick={() => switchFlow(suggest(w, it.key))}
                          className="flex w-full items-center justify-between rounded-md px-2.5 py-1.5 text-left text-[12px] hover:bg-background"
                        >
                          <span className="font-medium">{it.label}</span>
                          <span className="text-[11px] text-muted-foreground">{it.kind === "model" ? "SQL 模型" : "数据资产"}</span>
                        </button>
                      ))}
                    </div>
                  )}
                  <div className="flex flex-wrap gap-2 pt-1">
                    <Button size="xs" variant="outline" onClick={() => setLeftTab("tasks")}>
                      选已有任务
                    </Button>
                    <Button size="xs" variant="outline" onClick={() => go("pipelines")}>
                      <Database className="h-3 w-3" /> 新建同步
                    </Button>
                    <Button size="xs" variant="outline" onClick={() => go("models")}>
                      <SquareTerminal className="h-3 w-3" /> 新建 SQL 模型
                    </Button>
                  </div>
                </div>
              </div>
            )}

            {f.steps.length > 0 && viewMode === "graph" && (
              <div className="pointer-events-none absolute right-5 bottom-5 hidden rounded-md border bg-card/90 px-2.5 py-1 text-[11.5px] text-muted-foreground sm:block">
                仅拖圆点连线 · 选中后添加新任务不会自动连边
              </div>
            )}
          </div>
        </div>

        {/* Right: Contextual Tabs (任务 / 调度 / 最近实例) */}
        <aside className="flex min-h-0 flex-col border-t bg-card min-[1100px]:border-t-0 min-[1100px]:border-l">
          <div className="grid grid-cols-3 border-b p-1 text-[12px]">
            {(
              [
                ["task", "任务"],
                ["schedule", "调度"],
                ["runs", "最近实例"],
              ] as const
            ).map(([k, lbl]) => (
              <button
                key={k}
                type="button"
                onClick={() => setRightTab(k)}
                className={cn(
                  "rounded-md py-1.5 font-medium transition-colors",
                  rightTab === k ? "bg-muted text-foreground" : "text-muted-foreground hover:text-foreground",
                )}
              >
                {lbl}
              </button>
            ))}
          </div>

          <div className="flex-1 overflow-y-auto p-4">
            {rightTab === "task" && node ? (
              <div className="space-y-4">
                <div className="space-y-1.5 rounded-lg border bg-muted/20 p-3">
                  <div className="flex items-center gap-1.5 text-[11.5px] font-medium text-muted-foreground">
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
                  {selectedSync && (
                    <div className="font-mono text-[11px] text-muted-foreground">
                      {selectedSync.sourceSchema}.{selectedSync.sourceTable} → main.{selectedSync.targetTable} ({selectedSync.mode === "full" ? "全量" : "增量"})
                      {selectedSync.filterStatus === "active" && selectedSync.whereClause ? ` · 过滤: ${selectedSync.whereClause}` : ""}
                    </div>
                  )}
                  {selectedModel && (
                    <div className="line-clamp-2 rounded bg-background px-2 py-1 font-mono text-[11px] text-muted-foreground">
                      {selectedModel.sql}
                    </div>
                  )}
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
                    className="inline-flex max-w-full items-center gap-1 rounded border bg-background px-1.5 py-0.5 text-[11.5px] text-muted-foreground hover:text-foreground"
                  >
                    <span className="truncate font-mono">{currentOutputName}</span>
                    <Copy className="h-2.5 w-2.5 shrink-0" />
                  </button>
                </div>

                {node.kind === "model" && (
                  <Button size="sm" variant="outline" className="w-full" onClick={() => go("models", node.ref)}>
                    <SquareTerminal /> 在数据建模中编辑
                  </Button>
                )}
                {node.kind === "sync" && (
                  <Button size="sm" variant="outline" className="w-full" onClick={() => go("pipelines", `sync/${node.ref}`)}>
                    <Database /> 在数据集成中编辑
                  </Button>
                )}
                {production && (node.kind === "sync" || node.kind === "model") && (() => {
                  const cands = stepTasks[node.id] || [];
                  const brokenId = stepTaskBroken[node.id];
                  const resCands = brokenId
                    ? nodeTasks.filter((t) => t.kind === node.kind && t.refId === node.ref)
                    : cands;
                  const linked = nodeTask;
                  const rev = Number(linked?.publishedRevision || 0);
                  const hasDraft = Boolean(linked?.hasUnpublishedDraft);
                  const en = Boolean(linked?.enabled);
                  return (
                    <div className="space-y-2 rounded-lg border bg-muted/15 p-2.5 text-[12px]">
                      <div className="flex flex-wrap items-center justify-between gap-1.5">
                        <span className="font-medium text-foreground">统一调度任务</span>
                        <div className="flex items-center gap-1">
                          {linked ? (
                            <>
                              <Badge variant="secondary" className="font-mono text-[10px]">
                                r{rev} · {en ? "启用" : "已暂停"}
                              </Badge>
                              {hasDraft && (
                                <Badge variant="outline" className="border-amber-500/50 text-[10px] text-amber-700 dark:text-amber-300">
                                  有草稿 d{linked.draftRevision ?? 1}
                                </Badge>
                              )}
                            </>
                          ) : brokenId ? (
                            <Badge variant="destructive" className="text-[10px]">绑定已失效</Badge>
                          ) : (
                            <Badge variant="outline" className="text-[10px]">{resCands.length > 1 ? "待明确选择" : "未独立登记"}</Badge>
                          )}
                        </div>
                      </div>
                      {brokenId && (
                        <div className="space-y-1 rounded border border-destructive/40 bg-destructive/10 p-2 text-[11px] text-destructive">
                          <div>原绑定任务 <span className="font-mono">{brokenId}</span> 已不存在或被删除，请重新绑定后再编辑或发布。</div>
                          {resCands.length > 0 && (
                            <Select value="" onValueChange={(v) => { modify({ taskId: v }); setNodeSchedOpen(false); }}>
                              <SelectTrigger className="h-7 w-full bg-background text-[11.5px] text-foreground">
                                <SelectValue placeholder="重新选择同资源任务" />
                              </SelectTrigger>
                              <SelectContent>
                                {resCands.map((c) => (
                                  <SelectItem key={c.id} value={c.id} className="text-[11.5px]">
                                    {c.name} · {c.outputName} (r{c.publishedRevision})
                                  </SelectItem>
                                ))}
                              </SelectContent>
                            </Select>
                          )}
                          <Button size="xs" variant="outline" onClick={() => modify({ taskId: undefined })}>
                            清除失效绑定
                          </Button>
                        </div>
                      )}
                      {!brokenId && resCands.length > 1 && (
                        <div className="space-y-1">
                          <div className="text-[11px] text-amber-700 dark:text-amber-300">
                            同一资源存在 {resCands.length} 个调度任务，请明确选择：
                          </div>
                          <Select value={linked?.id || ""} onValueChange={(v) => { modify({ taskId: v }); setNodeSchedOpen(false); }}>
                            <SelectTrigger className="h-7 w-full text-[11.5px]">
                              <SelectValue placeholder="选择关联任务" />
                            </SelectTrigger>
                            <SelectContent>
                              {resCands.map((c) => (
                                <SelectItem key={c.id} value={c.id} className="text-[11.5px]">
                                  {c.name} · {c.outputName} (r{c.publishedRevision})
                                </SelectItem>
                              ))}
                            </SelectContent>
                          </Select>
                        </div>
                      )}
                      {linked && (
                        <div className="font-mono text-[11px] text-muted-foreground">
                          ID: {linked.id} · {String(linked.cron || "manual")} ({String(linked.timezone || "UTC")})
                          {linked.dependsOnPrev ? " · 上一周期自依赖" : ""}
                        </div>
                      )}
                      <Button
                        size="xs"
                        variant="outline"
                        className="w-full"
                        disabled={Boolean(brokenId) || (!linked && resCands.length > 1)}
                        onClick={() => setNodeSchedOpen(true)}
                      >
                        {linked ? "编辑统一调度" : brokenId ? "请先重新绑定任务" : resCands.length > 1 ? "请先选择具体任务" : "配置并登记调度任务"}
                      </Button>
                    </div>
                  );
                })()}

                {isUnified && nodeTask && (
                  <div className="space-y-2 rounded-lg border bg-muted/10 p-2.5 text-[11.5px]">
                    <div className="flex items-center justify-between">
                      <span className="font-semibold text-foreground">共享任务依赖（{nodeDeps.length}）</span>
                      <Button size="xs" variant="outline" onClick={() => setNodeSchedOpen(true)}>
                        编辑依赖
                      </Button>
                    </div>
                    {nodeDeps.length === 0 ? (
                      <div className="text-muted-foreground">暂无上游依赖（可直接在画布拖线或点击「编辑依赖」添加）</div>
                    ) : (
                      <div className="space-y-1.5">
                        {nodeDeps.map((d, idx) => {
                          const upTask = d.upstreamTaskId ? nodeTasks.find((t) => t.id === d.upstreamTaskId) : undefined;
                          const inFlow = upTask ? Boolean(stepByTaskId[upTask.id]) : false;
                          return (
                            <div key={`${d.upstreamOutputName}-${idx}`} className="rounded border bg-background/80 p-2">
                              <div className="flex items-center justify-between gap-2">
                                <div className="min-w-0">
                                  <div className="flex flex-wrap items-center gap-1">
                                    <span className="font-mono text-[11px]">{upTask?.name || d.upstreamOutputName}</span>
                                    <Badge variant={inFlow ? "secondary" : "outline"} className="text-[10px]">
                                      {inFlow ? "组内流程" : "跨流程/组外"}
                                    </Badge>
                                    <Badge variant="outline" className="text-[10px]">
                                      {d.depType === "same_cycle" ? "同周期等待" : d.depType === "read_existing" ? "读取已有" : "就绪检查"}
                                    </Badge>
                                  </div>
                                  <div className="mt-0.5 font-mono text-[10px] text-muted-foreground">
                                    {d.upstreamOutputName} · 来源: {d.source || "manual"}
                                  </div>
                                </div>
                                <div className="flex shrink-0 items-center gap-1">
                                  {upTask && (
                                    <Button
                                      size="xs"
                                      variant="outline"
                                      onClick={() => {
                                        if (inFlow) {
                                          selectNode(stepByTaskId[upTask.id]);
                                        } else if (upTask.kind === "model") {
                                          go("models", upTask.refId);
                                        } else {
                                          go("pipelines", `sync/${upTask.refId}`);
                                        }
                                      }}
                                    >
                                      定位
                                    </Button>
                                  )}
                                  {d.depType === "same_cycle" && (
                                    <Button
                                      size="xs"
                                      variant="ghost"
                                      title="移除该共享草稿依赖边（说明：下游将不再等待该上游；线上发布前不变更）"
                                      onClick={() => void removeTaskDependency(nodeTask, d.upstreamTaskId || "", d.upstreamOutputName)}
                                    >
                                      <Trash2 className="h-3 w-3 text-destructive" />
                                    </Button>
                                  )}
                                </div>
                              </div>
                            </div>
                          );
                        })}
                      </div>
                    )}
                  </div>
                )}

                {node.kind === "ready" && (
                  <div className="rounded-lg border bg-muted/25 px-3 py-2 text-[12px] text-muted-foreground">
                    读取已有版本 / 就绪检查：不会重新拉取源表；若上游为持续 CDC，要求运行中且延迟 ≤ 60 秒。
                  </div>
                )}
                {node.kind === "check" && (
                  <div className="space-y-1.5">
                    <Label className="text-[12px]">最少行数阈值</Label>
                    <Input type="number" min={0} value={node.min ?? 1} onChange={(e) => modify({ min: Math.max(0, +e.target.value) })} />
                    <p className="text-[11.5px] text-muted-foreground">低于阈值时失败，并阻断下游执行。</p>
                  </div>
                )}
                {node.kind === "query" && (
                  <div className="space-y-1.5">
                    <Label className="text-[12px]">只读查询 SQL</Label>
                    <Textarea rows={4} className="font-mono text-[12px]" value={node.sql} onChange={(e) => modify({ sql: e.target.value })} />
                  </div>
                )}

                {/* Legacy Dependency Table (compatibility workflows only) */}
                {!isUnified && (
                <div className="space-y-2 border-t pt-3">
                  <div className="flex items-center justify-between">
                    <span className="text-[12px] font-semibold">依赖关系</span>
                    {node.kind === "model" && (
                      <Button size="xs" variant="ghost" onClick={() => { reparseNode(node); toast.success("已按 SQL 重新解析"); }}>
                        <RefreshCw className="h-3 w-3" /> 重解析
                      </Button>
                    )}
                  </div>

                  {node.kind === "model" && (
                    <div className="flex items-center justify-between text-[11.5px] text-muted-foreground">
                      <span className="inline-flex items-center gap-1">
                        <Sparkles className="h-3 w-3 text-teal-600" /> SQL 自动解析
                      </span>
                      <Switch
                        checked={node.autoParseDeps !== false}
                        onCheckedChange={(enabled) => reparseNode(node, node.ignoredAutoDeps ?? [], enabled)}
                      />
                    </div>
                  )}

                  <div className="space-y-1">
                    {node.parents.map((pid) => {
                      const ps = f.steps.find((x) => x.id === pid);
                      if (!ps) return null;
                      const isAuto = Boolean(node.autoParseDeps !== false && node.autoParents?.includes(pid));
                      return (
                        <div key={pid} className="flex items-center justify-between gap-2 rounded-md border px-2 py-1.5 text-[11.5px]">
                          <div className="min-w-0 flex-1">
                            <div className="truncate font-medium">{ps.label}</div>
                            <div className="text-[10.5px] text-muted-foreground">
                              {ps.kind === "ready" ? "读取已有版本" : "等待本周期"} · {isAuto ? "SQL 解析" : "手工连线"}
                            </div>
                          </div>
                          <button
                            type="button"
                            className="text-[11px] text-muted-foreground hover:text-destructive"
                            onClick={() => removeManualParent(node, pid)}
                          >
                            移除
                          </button>
                        </div>
                      );
                    })}
                    {node.kind === "model" &&
                      sqlParsed.outputNames.map((outName) => {
                        const ignored = (node.ignoredAutoDeps ?? []).includes(outName);
                        return (
                          <div
                            key={outName}
                            className={cn(
                              "flex items-center justify-between gap-2 rounded-md border px-2 py-1 text-[11.5px]",
                              ignored ? "border-dashed text-muted-foreground line-through" : "border-teal-600/20 bg-teal-600/5",
                            )}
                          >
                            <span className="min-w-0 flex-1 truncate font-mono">{outName}</span>
                            <button
                              type="button"
                              className="shrink-0 text-[11px] text-muted-foreground hover:text-foreground"
                              onClick={() => {
                                const nextIgnored = ignored
                                  ? (node.ignoredAutoDeps ?? []).filter((x) => x !== outName)
                                  : [...(node.ignoredAutoDeps ?? []), outName];
                                reparseNode(node, nextIgnored, true);
                              }}
                            >
                              {ignored ? "恢复" : "忽略"}
                            </button>
                          </div>
                        );
                      })}
                    {node.parents.length === 0 && sqlParsed.outputNames.length === 0 && (
                      <div className="text-[11.5px] text-muted-foreground">暂无上游依赖</div>
                    )}
                  </div>

                  {/* Manual current-flow parent toggle */}
                  {f.steps.length > 1 && (
                    <details className="rounded-md border bg-muted/15 p-2 text-[11.5px]">
                      <summary className="cursor-pointer font-medium text-muted-foreground">手工勾选本画布上游</summary>
                      <div className="mt-2 space-y-1">
                        {f.steps
                          .filter((x) => x.id !== node.id)
                          .map((x) => (
                            <label key={x.id} className="flex cursor-pointer items-center gap-2">
                              <Checkbox
                                checked={node.parents.includes(x.id)}
                                onCheckedChange={(v) =>
                                  modify({
                                    parents: v
                                      ? [...new Set([...node.parents, x.id])]
                                      : node.parents.filter((k) => k !== x.id),
                                  })
                                }
                              />
                              <span className="truncate">{x.label}</span>
                            </label>
                          ))}
                      </div>
                    </details>
                  )}

                  {/* Legacy externalDeps warning if present */}
                  {(node.externalDeps?.length ?? 0) > 0 && (
                    <div className="space-y-1.5 rounded-md border border-amber-500/40 bg-amber-500/10 p-2 text-[11.5px]">
                      <div className="font-medium text-amber-800 dark:text-amber-200">
                        兼容模式：外部依赖（旧整流发布受阻断，请切流至节点模式后使用共享任务依赖）
                      </div>
                      <div className="flex flex-wrap gap-1">
                        {(node.externalDeps ?? []).map((outName) => (
                          <Badge key={outName} variant="secondary" className="gap-1 pr-1 font-mono text-[10.5px]">
                            {outName}
                            <button
                              type="button"
                              onClick={() => modify({ externalDeps: (node.externalDeps ?? []).filter((x) => x !== outName) })}
                            >
                              <X className="h-2.5 w-2.5" />
                            </button>
                          </Badge>
                        ))}
                      </div>
                    </div>
                  )}
                </div>
                )}

                {children.length > 0 && (
                  <div className="space-y-1 border-t pt-3">
                    <div className="text-[12px] font-medium">下游 ({children.length})</div>
                    <div className="flex flex-wrap gap-1">
                      {children.map((c) => (
                        <Badge key={c.id} variant="secondary" className="cursor-pointer" onClick={() => selectNode(c.id)}>
                          {c.label}
                        </Badge>
                      ))}
                    </div>
                  </div>
                )}

                <div className="border-t pt-3">
                  <Button
                    size="sm"
                    variant="destructive"
                    className="w-full"
                    onClick={() => {
                      if (isUnified) {
                        set({
                          ...f,
                          steps: f.steps.filter((x) => x.id !== node.id),
                        });
                        mark(true);
                      } else {
                        change(
                          f.steps
                            .filter((x) => x !== node)
                            .map((x) => ({
                              ...x,
                              parents: x.parents.filter((k) => k !== node.id),
                              autoParents: x.autoParents?.filter((k) => k !== node.id),
                            })),
                        );
                      }
                      select("");
                      setRightTab("schedule");
                    }}
                  >
                    <Trash2 /> 移除节点
                  </Button>
                </div>
              </div>
            ) : rightTab === "task" ? (
              <div className="py-10 text-center text-[12px] text-muted-foreground">
                在画布或列表中选择一个任务查看详情与依赖
              </div>
            ) : rightTab === "schedule" ? (
              <div className="space-y-4">
                <div className="rounded-lg border bg-muted/20 p-3 text-[11.5px] leading-relaxed text-muted-foreground">
                  {isUnified
                    ? "节点模式（统一任务）：各节点使用共享任务的独立调度时间、依赖与发布版本；本流程仅保存分组、布局与批量发布批次。保存草稿不会影响正在运行的线上版本。"
                    : "兼容模式（旧整流）：当前为整流程调度范围，由工作流统一承载执行。保存草稿不会影响正在运行的线上版本；可点击顶部「切流 / 影子对比」迁移到节点模式。"}
                </div>

                {modelCronConflicts.length > 0 && (
                  <div className="space-y-1 rounded-lg border border-amber-500/40 bg-amber-500/10 p-2.5 text-[11.5px] text-amber-800 dark:text-amber-200">
                    {modelCronConflicts.map((c) => (
                      <div key={c} className="flex items-start gap-1.5">
                        <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
                        <span>{c}</span>
                      </div>
                    ))}
                  </div>
                )}

                {isUnified ? (
                  <div className="space-y-1.5 rounded-lg border bg-card p-3 text-[11.5px]">
                    <div className="font-medium text-foreground">节点独立调度（共享任务）</div>
                    <div className="text-muted-foreground">
                      选中画布节点后，在「任务」页签或节点调度弹窗中编辑该节点的 Cron、时区、依赖与并发；各入口共用同一任务定义、发布版本与调度引擎。
                    </div>
                    <div className="flex flex-wrap gap-1.5 pt-1">
                      {f.steps
                        .filter((s) => s.kind === "sync" || s.kind === "model")
                        .map((s) => {
                          const t = stepTaskById[s.id];
                          return (
                            <Badge key={s.id} variant="outline" className="font-mono text-[10.5px]">
                              {s.label}：{t ? `${t.cron || "manual"}${t.enabled ? "" : " · 暂停"}` : "未登记任务"}
                            </Badge>
                          );
                        })}
                    </div>
                  </div>
                ) : (
                <div className="space-y-1.5">
                  <Label className="inline-flex items-center gap-1.5 text-[12px]">
                    <Clock className="h-3.5 w-3.5 text-muted-foreground" />
                    {isComplexCron ? "调度 Cron" : "每日运行时间"}
                  </Label>
                  {isComplexCron ? (
                    <div className="space-y-1.5">
                      <Input className="font-mono text-[12px]" value={f.cron || ""} onChange={(e) => update({ cron: e.target.value })} placeholder="0 9 * * 1-5" />
                      <button
                        type="button"
                        className="text-[11px] text-teal-600 hover:underline"
                        onClick={() => update({ time: "03:00", cron: cronFromTime("03:00") })}
                      >
                        改为每日
                      </button>
                    </div>
                  ) : (
                    <TimePicker
                      value={dailyTimeFromCron(cronExpr) || f.time || "03:00"}
                      onChange={(t) => update({ time: t, cron: cronFromTime(t) })}
                    />
                  )}
                  <div className="rounded-md border bg-muted/30 px-2.5 py-1.5 font-mono text-[11.5px] text-muted-foreground">
                    {cronExpr} · {f.timezone || "Asia/Shanghai"}
                  </div>
                </div>
                )}

                <div className="space-y-1.5">
                  <Label className="inline-flex items-center gap-1.5 text-[12px]">
                    <Calendar className="h-3.5 w-3.5 text-muted-foreground" />
                    业务日规则与试跑日期
                  </Label>
                  <div className="grid grid-cols-2 gap-1.5">
                    <button
                      type="button"
                      onClick={() => {
                        update({ bizDateOffsetDays: -1 });
                        pick(shiftIsoDate(todayInTimezone(f.timezone || "Asia/Shanghai"), -1));
                      }}
                      className={cn(
                        "rounded-md border px-2 py-1 text-[11.5px]",
                        (f.bizDateOffsetDays ?? 0) === -1 ? "border-teal-600/50 bg-teal-600/10 font-medium text-foreground" : "text-muted-foreground hover:bg-muted",
                      )}
                    >
                      T-1（前一日）
                    </button>
                    <button
                      type="button"
                      onClick={() => {
                        update({ bizDateOffsetDays: 0 });
                        pick(todayInTimezone(f.timezone || "Asia/Shanghai"));
                      }}
                      className={cn(
                        "rounded-md border px-2 py-1 text-[11.5px]",
                        (f.bizDateOffsetDays ?? 0) === 0 ? "border-teal-600/50 bg-teal-600/10 font-medium text-foreground" : "text-muted-foreground hover:bg-muted",
                      )}
                    >
                      T（当天）
                    </button>
                  </div>
                  <Input type="date" value={date} onChange={(e) => pick(e.target.value)} />
                  <div className="space-y-0.5 rounded-md border bg-muted/20 px-2.5 py-1.5 font-mono text-[11px] text-muted-foreground">
                    <div>bizdate: {date} / {bizDateCompact}</div>
                    <div>窗口: [{date} 00:00:00, 次日 00:00:00) · {f.timezone || "Asia/Shanghai"}</div>
                  </div>
                </div>

                <div className="grid grid-cols-3 gap-2 border-t pt-3 text-center">
                  <div className="rounded-lg border bg-muted/15 p-2">
                    <div className="text-[15px] font-semibold tabular-nums">{f.steps.length}</div>
                    <div className="text-[11px] text-muted-foreground">总节点</div>
                  </div>
                  <div className="rounded-lg border bg-muted/15 p-2">
                    <div className="text-[15px] font-semibold tabular-nums">{rootCount}</div>
                    <div className="text-[11px] text-muted-foreground">入口</div>
                  </div>
                  <div className="rounded-lg border bg-muted/15 p-2">
                    <div className="text-[15px] font-semibold tabular-nums">{leafCount}</div>
                    <div className="text-[11px] text-muted-foreground">出口</div>
                  </div>
                </div>

                <Button size="sm" variant="outline" className="w-full" onClick={() => go("schedule")}>
                  查看全部调度任务 →
                </Button>
                {trialLog && (
                  <div className="rounded-md border bg-muted/20 p-2 text-[11px] text-muted-foreground">
                    <div className="font-medium text-foreground">最近隔离试跑</div>
                    <div className="mt-0.5 break-words">{trialLog}</div>
                  </div>
                )}
              </div>
            ) : (
              <div className="space-y-2">
                {relatedRuns.map((run) => (
                  <button
                    key={run.id}
                    type="button"
                    onClick={() => go("runs", run.id)}
                    className="w-full rounded-lg border p-2.5 text-left hover:bg-muted/30"
                  >
                    <div className="flex items-center justify-between gap-2">
                      <StatusDot
                        status={run.status === "success" ? "published" : run.status === "failed" ? "error" : "running"}
                        label={run.status}
                      />
                      <span className="font-mono text-[11px] text-muted-foreground">{run.bizDate}</span>
                    </div>
                    <div className="mt-1 flex items-center justify-between text-[11px] text-muted-foreground tabular-nums">
                      <span>{run.trigger}</span>
                      <span>{run.durationMs ? `${(run.durationMs / 1000).toFixed(1)}s` : "—"}</span>
                    </div>
                  </button>
                ))}
                {!relatedRuns.length && (
                  <div className="py-10 text-center text-[12px] text-muted-foreground">暂无运行实例</div>
                )}
              </div>
            )}
          </div>
        </aside>
      </div>

      {/* Publish Preview Dialog */}
      <Dialog open={publishOpen} onOpenChange={setPublishOpen}>
        <DialogContent className="max-h-[88dvh] max-w-xl overflow-y-auto">
          <DialogHeader>
            <DialogTitle>{publishMode === "unified" ? "批量发布预览与确认" : "发布调度确认"} · {f.name}</DialogTitle>
            <DialogDescription>
              {publishMode === "unified"
                ? "仅发布下方勾选的修订；未勾选任务（含组外草稿）保留不变；任一冲突整批不生效。"
                : "确认后将切换线上定时调度版本；已在途运行实例继续使用启动时的快照。"}
            </DialogDescription>
          </DialogHeader>
          {publishMode === "unified" ? (
            <div className="space-y-3 text-[12.5px]">
              {publishError && (
                <div className="space-y-1 rounded-md border border-destructive/40 bg-destructive/10 p-3 text-[12px] text-destructive">
                  <div className="font-semibold">存在阻断或冲突，整批未生效：</div>
                  <div>{publishError}</div>
                </div>
              )}
              {taskPreview && taskPreview.conflicts.length > 0 && (
                <div className="space-y-1 rounded-md border border-destructive/40 bg-destructive/10 p-3 text-[12px] text-destructive">
                  <div className="font-semibold">预检阻断明细：</div>
                  {taskPreview.conflicts.map((c, i) => (
                    <div key={i}>• {c.taskName ? `${c.taskName}：` : ""}{c.message}</div>
                  ))}
                </div>
              )}
              {publishLoading && (
                <div className="text-[11.5px] text-muted-foreground">正在按当前勾选集合重新计算预览…</div>
              )}
              <div className="space-y-2">
                {workflowPublishItems.map((baseItem) => {
                  const checked = selectedPublishIds.includes(baseItem.taskId);
                  const it = (checked && taskPreview?.items.find((x) => x.taskId === baseItem.taskId)) || baseItem;
                  return (
                    <label key={baseItem.taskId} className="flex cursor-pointer items-start gap-2 rounded-md border p-2.5">
                      <Checkbox
                        checked={checked}
                        disabled={busy || publishLoading}
                        onCheckedChange={(v) => void togglePublishTaskId(baseItem.taskId, v === true)}
                      />
                      <div className="min-w-0 flex-1 space-y-1 text-[11.5px]">
                        <div className="flex flex-wrap items-center gap-1.5">
                          <span className="font-semibold text-foreground">{it.name}</span>
                          <Badge variant="secondary" className="font-mono text-[10px]">{it.publishedRevision > 0 ? `线上 r${it.publishedRevision}` : "未上线"}</Badge>
                          {it.hasDraft && <Badge variant="outline" className="border-amber-500/50 text-[10px] text-amber-700 dark:text-amber-300">草稿 d{it.draftRevision}</Badge>}
                          <Badge variant="outline" className="font-mono text-[10px]">rev #{it.scheduleRevision}</Badge>
                        </div>
                        <div className="font-mono text-[11px] text-muted-foreground">
                          {it.publishedRevision > 0 ? `${it.liveCron || "manual"} (${it.liveTimezone})` : "无（首次发布）"} → {it.draftCron || "manual"} ({it.draftTimezone}) · 依赖 {it.liveDependencies} → {it.draftDependencies}
                        </div>
                        {it.depDiff && ((it.depDiff.added?.length ?? 0) > 0 || (it.depDiff.removed?.length ?? 0) > 0 || (it.depDiff.replaced?.length ?? 0) > 0) && (
                          <div className="space-y-0.5 rounded bg-muted/40 px-2 py-1 font-mono text-[10.5px] text-foreground">
                            {it.depDiff.replaced?.map((r, ri) => (
                              <div key={`rep-${ri}`}>替换：{r.from.name || r.from.outputName} → {r.to.name || r.to.outputName}</div>
                            ))}
                            {(it.depDiff.added?.length ?? 0) > 0 && (
                              <div>新增：{it.depDiff.added!.map((d) => d.name || d.outputName).join("、")}</div>
                            )}
                            {(it.depDiff.removed?.length ?? 0) > 0 && (
                              <div>移除：{it.depDiff.removed!.map((d) => d.name || d.outputName).join("、")}</div>
                            )}
                          </div>
                        )}
                        <div className="font-mono text-[11px] text-muted-foreground">
                          生效点：{it.effectiveFrom || "手动触发"}
                          {it.nextRuns.length > 0 ? ` · 后续：${it.nextRuns.join(", ")}` : ""}
                        </div>
                        {it.futureInstances && (
                          <div className="font-mono text-[10.5px] text-muted-foreground tabular-nums">
                            未来实例：保留 {it.futureInstances.keepCount ?? 0} / 替换 {it.futureInstances.replaceCount ?? 0}
                            {(it.futureInstances.cancelCount ?? 0) > 0 ? `（含取消 ${it.futureInstances.cancelCount}）` : ""}
                          </div>
                        )}
                        {it.affectedWorkflows.length > 0 && (
                          <div className="text-[11px] text-muted-foreground">
                            受影响流程：{it.affectedWorkflows.map((w) => `${w.workflowName}(${w.mode})`).join("、")}
                          </div>
                        )}
                        {it.sharedConsumers.length > 0 && (
                          <div className="text-[11px] text-muted-foreground">
                            共享消费者：{it.sharedConsumers.map((c) => c.name).join("、")}
                          </div>
                        )}
                      </div>
                    </label>
                  );
                })}
              </div>
            </div>
          ) : publishPreview ? (
            <div className="space-y-3 text-[12.5px]">
              <div className="flex items-center justify-between rounded-md border bg-muted/25 px-3 py-2 font-mono text-[11.5px]">
                <span>线上 r{publishPreview.publishedRevision} → r{publishPreview.publishedRevision + 1}</span>
                <span>{publishPreview.newCron} · {publishPreview.timezone}</span>
              </div>

              {(publishPreview.blockers ?? []).length > 0 && (
                <div className="space-y-1 rounded-md border border-destructive/40 bg-destructive/10 p-3 text-[12px] text-destructive">
                  <div className="font-semibold">存在阻断项，无法发布：</div>
                  {(publishPreview.blockers ?? []).map((b) => (
                    <div key={b}>• {b}</div>
                  ))}
                </div>
              )}

              {(publishPreview.conflicts ?? []).length > 0 && (
                <div className="space-y-1 rounded-md border border-amber-500/40 bg-amber-500/10 p-3 text-[12px] text-amber-800 dark:text-amber-200">
                  <div className="font-semibold">潜在重复调度提醒：</div>
                  {(publishPreview.conflicts ?? []).map((c) => (
                    <div key={c}>• {c}</div>
                  ))}
                </div>
              )}

              <div className="grid grid-cols-3 gap-2 text-center text-[12px]">
                <div className="rounded border p-2">
                  <div className="font-semibold tabular-nums">+{(publishPreview.addedSteps ?? []).length}</div>
                  <div className="text-[11px] text-muted-foreground">新增节点</div>
                </div>
                <div className="rounded border p-2">
                  <div className="font-semibold tabular-nums">~{(publishPreview.modifiedSteps ?? []).length}</div>
                  <div className="text-[11px] text-muted-foreground">变更节点</div>
                </div>
                <div className="rounded border p-2">
                  <div className="font-semibold tabular-nums">-{(publishPreview.removedSteps ?? []).length}</div>
                  <div className="text-[11px] text-muted-foreground">移除节点</div>
                </div>
              </div>

              {(publishPreview.nextRuns ?? []).length > 0 && (
                <div className="space-y-1 rounded-md border bg-muted/15 p-2.5">
                  <div className="text-[11.5px] font-medium text-muted-foreground">接下来 3 次计划触发时间</div>
                  {(publishPreview.nextRuns ?? []).map((t) => (
                    <div key={t} className="font-mono text-[11.5px]">{t}</div>
                  ))}
                </div>
              )}
            </div>
          ) : null}
          <DialogFooter>
            {publishMode === "unified" && selectedPublishIds.length > 0 && (
              <Button
                variant="outline"
                size="sm"
                disabled={busy || publishLoading}
                onClick={() => void refreshUnifiedPublishPreview(selectedPublishIds, false)}
              >
                刷新预检
              </Button>
            )}
            <Button variant="outline" size="sm" onClick={() => setPublishOpen(false)}>
              取消
            </Button>
            {publishMode === "unified" ? (
              <Button
                size="sm"
                disabled={busy || publishLoading || !taskPreview?.canPublish || selectedPublishIds.length === 0}
                onClick={() => void confirmPublish()}
              >
                确认发布所选（{selectedPublishIds.length}）
              </Button>
            ) : (
              <Button
                size="sm"
                disabled={busy || !publishPreview?.canPublish}
                onClick={() => void confirmPublish()}
              >
                确认发布并启用
              </Button>
            )}
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Formal Batch Run Preview Dialog */}
      <Dialog open={runOpen} onOpenChange={setRunOpen}>
        <DialogContent className="max-h-[88dvh] max-w-2xl overflow-y-auto">
          <DialogHeader>
            <DialogTitle>正式运行预览 · {f.name}</DialogTitle>
            <DialogDescription>
              仅执行已发布定义；预览与提交共用同一 DAG 去重与上游绑定规则，共享上游只执行一次。
            </DialogDescription>
          </DialogHeader>
          <div className="space-y-3 text-[12.5px]">
            <div className="grid gap-3 sm:grid-cols-2">
              <div className="space-y-1">
                <Label className="text-[12px]">执行范围</Label>
                <Select
                  value={runScope}
                  onValueChange={(v) => {
                    const sc = v as "node" | "flow";
                    const p = getRunPrimaryTask(sc);
                    const def = defaultPeriodForTask({
                      scheduleMode: p?.scheduleMode,
                      cron: p?.cron,
                      timezone: p?.timezone,
                      bizDateOffsetDays: p?.bizDateOffsetDays,
                    });
                    setRunScope(sc);
                    setRunBizDate(def.bizDate);
                    setRunHour(def.hour);
                    void fetchRunPreview(sc, runMode, def.bizDate, def.hour);
                  }}
                >
                  <SelectTrigger className="h-8 text-[12px]">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="node" disabled={!active || !stepTaskById[active]}>
                      当前节点{active && stepTaskById[active] ? `（${stepTaskById[active].name}）` : ""}
                    </SelectItem>
                    <SelectItem value="flow">整个流程</SelectItem>
                  </SelectContent>
                </Select>
              </div>
              <div className="space-y-1">
                <Label className="text-[12px]">上游策略</Label>
                <Select
                  value={runMode}
                  onValueChange={(v) => {
                    const m = v as "default" | "use_existing" | "with_upstream";
                    setRunMode(m);
                    void fetchRunPreview(runScope, m, runBizDate, runHour);
                  }}
                >
                  <SelectTrigger className="h-8 text-[12px]">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="default">默认（等待当期上游）</SelectItem>
                    <SelectItem value="with_upstream">连同上游一起跑</SelectItem>
                    <SelectItem value="use_existing">允许使用已有版本</SelectItem>
                  </SelectContent>
                </Select>
              </div>
            </div>
            {(() => {
              const p = getRunPrimaryTask(runScope);
              return (
                <PeriodPicker
                  frequency={inferPeriodFrequency(p?.scheduleMode, p?.cron)}
                  timezone={p?.timezone || "Asia/Shanghai"}
                  bizDate={runBizDate}
                  hour={runHour}
                  onChange={(next) => {
                    setRunBizDate(next.bizDate);
                    setRunHour(next.hour);
                    pick(next.bizDate);
                    void fetchRunPreview(runScope, runMode, next.bizDate, next.hour);
                  }}
                />
              );
            })()}

            {runError && (
              <div className="rounded-md border border-destructive/40 bg-destructive/10 p-2.5 text-[12px] text-destructive">
                {runError}
              </div>
            )}
            {runLoading ? (
              <div className="py-6 text-center text-[12px] text-muted-foreground">正在计算执行拓扑与上游绑定…</div>
            ) : runPreview ? (
              <div className="space-y-2">
                <div className="rounded-md border bg-muted/20 px-3 py-2 font-mono text-[11px] text-muted-foreground">
                  业务日：{runPreview.bizDate} · 模式：{runPreview.mode}
                  {runPreview.sharedUpstreams?.length > 0 ? ` · 共享上游去重：${runPreview.sharedUpstreams.join(", ")}` : ""}
                </div>
                <div className="space-y-1.5">
                  {runPreview.items.map((it) => (
                    <div key={it.taskId} className="rounded-md border p-2.5 text-[11.5px]">
                      <div className="flex flex-wrap items-center justify-between gap-2">
                        <div className="flex flex-wrap items-center gap-1.5">
                          <span className="font-semibold text-foreground">{it.name}</span>
                          <Badge variant={it.role === "target" ? "default" : "secondary"} className="text-[10px]">
                            {it.role === "target" ? "目标" : it.role === "upstream" ? "上游" : it.role}
                          </Badge>
                          <Badge variant="outline" className="font-mono text-[10px]">r{it.publishedRev}</Badge>
                          {it.hasDraft && <Badge variant="outline" className="border-amber-500/50 text-[10px] text-amber-700 dark:text-amber-300">未生效草稿保留</Badge>}
                        </div>
                        <span className="font-mono text-[10.5px] text-muted-foreground">{it.plannedAtUtc || it.bizDate}</span>
                      </div>
                      <div className="mt-1 flex flex-wrap gap-x-3 gap-y-0.5 font-mono text-[10.5px] text-muted-foreground">
                        <span>输出：{it.outputName}</span>
                        {it.existingInstanceId && <span>复用实例：{it.existingInstanceId}</span>}
                        {it.boundVersionId && <span>绑定版本：{it.boundVersionId}</span>}
                        {it.waitReason && <span className="text-amber-700 dark:text-amber-300">等待：{it.waitReason}</span>}
                      </div>
                    </div>
                  ))}
                </div>
              </div>
            ) : null}
          </div>
          <DialogFooter>
            <Button variant="outline" size="sm" onClick={() => setRunOpen(false)}>取消</Button>
            <Button
              size="sm"
              disabled={busy || runLoading || !runPreview || runPreview.items.length === 0}
              onClick={() => void confirmFormalRun()}
            >
              确认提交正式运行
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Full-DAG Isolated Trial Dialog */}
      <Dialog open={trialOpen} onOpenChange={setTrialOpen}>
        <DialogContent className="max-h-[88dvh] max-w-2xl overflow-y-auto">
          <DialogHeader>
            <DialogTitle>隔离 DAG 试跑 · {f.name}</DialogTitle>
            <DialogDescription>
              完整 DAG 在同一隔离沙箱目录内按拓扑顺序执行并传递本次产出，失败自动阻断下游；绝不写入正式资产或水位。
            </DialogDescription>
          </DialogHeader>
          <div className="space-y-3 text-[12.5px]">
            <div className="space-y-1">
              <Label className="text-[12px]">试跑范围</Label>
              <Select value={trialScope} onValueChange={(v) => setTrialScope(v as "single" | "with_upstream" | "flow")}>
                <SelectTrigger className="h-8 text-[12px]">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="single" disabled={!active || !stepTaskById[active]}>
                    当前节点{active && stepTaskById[active] ? `（${stepTaskById[active].name}）` : ""}
                  </SelectItem>
                  <SelectItem value="with_upstream" disabled={!active || !stepTaskById[active]}>
                    当前节点连同上游
                  </SelectItem>
                  <SelectItem value="flow">完整流程（全部节点）</SelectItem>
                </SelectContent>
              </Select>
            </div>
            {(() => {
              const primary =
                trialScope !== "flow" && active && stepTaskById[active]
                  ? stepTaskById[active]
                  : (f.steps.map((s) => stepTaskById[s.id]).find(Boolean) ?? null);
              return (
                <PeriodPicker
                  frequency={inferPeriodFrequency(primary?.scheduleMode, primary?.cron)}
                  timezone={primary?.timezone || "Asia/Shanghai"}
                  bizDate={trialBizDate}
                  hour={trialHour}
                  onChange={(next) => {
                    setTrialBizDate(next.bizDate);
                    setTrialHour(next.hour);
                  }}
                />
              );
            })()}

            {trialError && (
              <div className="rounded-md border border-destructive/40 bg-destructive/10 p-2.5 text-[12px] text-destructive">
                {trialError}
              </div>
            )}

            {trialResult && (
              <div className="space-y-2 rounded-md border bg-muted/15 p-3">
                <div className="flex flex-wrap items-center justify-between gap-2 text-[12px]">
                  <span className="font-semibold">
                    试跑 ID：<span className="font-mono">{trialResult.trialId}</span> · {trialResult.status === "success" ? "全部成功" : "存在失败/阻塞"}
                  </span>
                  <span className="font-mono text-[11px] text-muted-foreground tabular-nums">
                    总耗时 {trialResult.durationMs}ms · 已隔离
                  </span>
                </div>
                {(trialResult.items || []).map((it) => (
                  <div key={it.taskId} className="space-y-1 rounded border bg-background p-2 text-[11.5px]">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex items-center gap-1.5">
                        <span className="font-semibold">{it.taskName}</span>
                        <Badge
                          variant={it.status === "success" ? "default" : it.status === "blocked" ? "secondary" : "destructive"}
                          className="text-[10px]"
                        >
                          {it.status === "success" ? "成功" : it.status === "blocked" ? "被阻塞" : "失败"}
                        </Badge>
                      </div>
                      <span className="font-mono text-[10.5px] text-muted-foreground tabular-nums">{it.durationMs}ms</span>
                    </div>
                    {it.outputVersionId && (
                      <div className="font-mono text-[10.5px] text-muted-foreground">隔离版本：{it.outputVersionId}</div>
                    )}
                    {it.blockedBy && (
                      <div className="text-[11px] text-amber-700 dark:text-amber-300">阻塞原因：{it.blockedBy}</div>
                    )}
                    {it.error && (
                      <pre className="max-h-24 overflow-auto rounded border bg-destructive/5 p-1.5 font-mono text-[10.5px] text-destructive whitespace-pre-wrap">
                        {it.error}
                      </pre>
                    )}
                  </div>
                ))}
              </div>
            )}
          </div>
          <DialogFooter>
            <Button variant="outline" size="sm" onClick={() => setTrialOpen(false)}>关闭</Button>
            <Button size="sm" disabled={busy || !trialBizDate} onClick={() => void executeUnifiedTrial()}>
              <Play className="h-3.5 w-3.5" /> {busy ? "试跑中…" : "开始隔离试跑"}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Batch Pause Preview Dialog (Unified Mode) */}
      <Dialog open={pauseOpen} onOpenChange={setPauseOpen}>
        <DialogContent className="max-h-[86dvh] max-w-xl overflow-y-auto">
          <DialogHeader>
            <DialogTitle>批量暂停共享任务预览 · {f.name}</DialogTitle>
            <DialogDescription>
              节点模式下暂停作用于共享任务本身，可能影响引用同一任务的其他工作流或下游消费者。已发布版本与草稿均会保留。
            </DialogDescription>
          </DialogHeader>
          <div className="space-y-3 text-[12.5px]">
            {pauseError && (
              <div className="rounded-md border border-destructive/40 bg-destructive/10 p-2.5 text-[12px] text-destructive">
                {pauseError}
              </div>
            )}
            <div className="space-y-2">
              {pausePreview?.items.map((it) => {
                const checked = pauseSelectedIds.includes(it.taskId);
                return (
                  <label key={it.taskId} className="flex cursor-pointer items-start gap-2 rounded-md border p-2.5">
                    <Checkbox
                      checked={checked}
                      onCheckedChange={(v) =>
                        setPauseSelectedIds((prev) =>
                          v === true ? [...new Set([...prev, it.taskId])] : prev.filter((x) => x !== it.taskId),
                        )
                      }
                    />
                    <div className="min-w-0 flex-1 space-y-1 text-[11.5px]">
                      <div className="flex flex-wrap items-center gap-1.5">
                        <span className="font-semibold text-foreground">{it.name}</span>
                        <Badge variant="outline" className="font-mono text-[10px]">r{it.publishedRevision} · rev #{it.scheduleRevision}</Badge>
                      </div>
                      {it.affectedWorkflows.length > 0 && (
                        <div className="text-[11px] text-muted-foreground">
                          关联流程：{it.affectedWorkflows.map((w) => `${w.workflowName}(${w.mode})`).join("、")}
                        </div>
                      )}
                      {it.sharedConsumers.length > 0 && (
                        <div className="text-[11px] text-amber-700 dark:text-amber-300">
                          影响共享下游：{it.sharedConsumers.map((c) => c.name).join("、")}
                        </div>
                      )}
                    </div>
                  </label>
                );
              })}
            </div>
          </div>
          <DialogFooter>
            <Button variant="outline" size="sm" onClick={() => setPauseOpen(false)}>取消</Button>
            <Button
              variant="destructive"
              size="sm"
              disabled={busy || pauseSelectedIds.length === 0}
              onClick={() => void confirmBatchPause()}
            >
              确认暂停所选（{pauseSelectedIds.length}）
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {production && (
        <WorkflowCutoverDialog
          open={cutoverOpen}
          onOpenChange={setCutoverOpen}
          wsId={w.id}
          workflowId={f.id}
          workflowName={f.name}
          onChanged={() => {
            void refreshWorkspace(w.id).catch(() => undefined);
            void reloadNodeTasks();
          }}
        />
      )}
      {production && node && (node.kind === "sync" || node.kind === "model") && (
        <TaskScheduleDialog
          open={nodeSchedOpen}
          onOpenChange={setNodeSchedOpen}
          wsId={w.id}
          wsSlug={w.slug}
          kind={node.kind}
          refId={node.ref}
          existingTaskId={node.taskId || stepTaskById[node.id]?.id}
          defaultName={node.label}
          defaultOutputName={currentOutputName}
          onSaved={() => {
            void reloadNodeTasks();
            void refreshWorkspace(w.id).catch(() => undefined);
          }}
        />
      )}
    </>
  );
}
