import type { Workspace, Flow, Step, RunInstance, StepResult, DataAsset } from "@/types/studio";
import { query, output, id, today } from "./query";
export const labels = {
  sync: "数据同步",
  model: "SQL 模型",
  check: "行数检查",
  ready: "数据就绪",
  query: "SQL 查询",
};

export function outputNameOf(slug: string, step: Pick<Step, "label" | "outputName" | "kind">) {
  if (step.outputName) return step.outputName;
  const suffix = step.kind === "check" ? `_check` : step.kind === "ready" ? "" : "";
  return `${slug}.${step.label}${suffix}`;
}

export function parseSqlTables(sql: string): string[] {
  const cleaned = sql
    .replace(/--.*$/gm, "")
    .replace(/\/\*[\s\S]*?\*\//g, "");
  const ctes = new Set(
    [...cleaned.matchAll(/\b(?:WITH|,)\s*["`]?(\w+)["`]?\s+AS\s*\(/gi)].map((m) => m[1].toLowerCase()),
  );
  const found = new Set<string>();
  for (const m of cleaned.matchAll(/\b(?:FROM|JOIN)\s+((?:["`]?\w+["`]?\.)?["`]?\w+["`]?)/gi)) {
    const raw = m[1].replace(/["`]/g, "");
    const table = raw.includes(".") ? raw.split(".").pop()! : raw;
    if (table && !ctes.has(table.toLowerCase())) found.add(table);
  }
  return [...found];
}

export function resolveSqlOutputs(w: Workspace, steps: Step[], node: Step): {
  outputNames: string[];
  matchedNodeIds: string[];
} {
  if (node.kind !== "model" || node.autoParseDeps === false) {
    return { outputNames: [], matchedNodeIds: [] };
  }
  const m = w.models.find((x) => x.id === node.ref);
  if (!m) return { outputNames: [], matchedNodeIds: [] };
  const parsed = new Set(parseSqlTables(m.sql).map((t) => t.toLowerCase()));
  for (const aid of m.upstreamAssetIds) {
    const a = w.assets.find((x) => x.id === aid);
    if (a) parsed.add(a.name.toLowerCase());
  }
  const ignored = new Set(node.ignoredAutoDeps ?? []);
  const outputNames: string[] = [];
  const matchedNodeIds: string[] = [];
  for (const t of parsed) {
    const a = w.assets.find((x) => x.name.toLowerCase() === t);
    const outName = `${w.slug}.${a?.name ?? t}`;
    outputNames.push(outName);
    if (ignored.has(outName)) continue;
    const hit = steps.find(
      (s) =>
        s.id !== node.id &&
        ((a && s.ref === a.id && (s.kind === "ready" || s.kind === "check")) ||
          (a?.pipelineId && s.kind === "sync" && s.ref === a.pipelineId) ||
          (a?.modelId && s.kind === "model" && s.ref === a.modelId) ||
          outputNameOf(w.slug, s).toLowerCase() === outName.toLowerCase()),
    );
    if (hit && !matchedNodeIds.includes(hit.id)) matchedNodeIds.push(hit.id);
  }
  return { outputNames: [...new Set(outputNames)], matchedNodeIds };
}

export function allOutputCandidates(w: Workspace, currentFlowId?: string) {
  const list: { outputName: string; label: string; source: string }[] = [];
  const seen = new Set<string>();
  const push = (outputName: string, label: string, source: string) => {
    if (seen.has(outputName)) return;
    seen.add(outputName);
    list.push({ outputName, label, source });
  };
  for (const a of w.assets) push(`${w.slug}.${a.name}`, a.name, "数据资产");
  for (const m of w.models) push(`${w.slug}.${m.name}`, m.name, "SQL 模型");
  for (const p of w.pipelines) push(`${w.slug}.${p.name}`, p.name, "数据同步");
  for (const fl of w.flows ?? []) {
    if (fl.id === currentFlowId) continue;
    for (const s of fl.steps) {
      push(outputNameOf(w.slug, s), s.label, `跨流程 · ${fl.name}`);
    }
  }
  return list;
}
export function options(w: Workspace) {
  return [
    ...(w.syncJobs ?? []).map((j) => ({ kind: "sync" as const, ref: j.id, label: j.name })),
    ...w.pipelines
      .filter((p) => p.modeSummary !== "cdc")
      .map((p) => ({ kind: "sync" as const, ref: p.id, label: p.name })),
    ...w.assets.map((a) => ({ kind: "ready" as const, ref: a.id, label: a.name })),
    ...w.models.map((m) => ({ kind: "model" as const, ref: m.id, label: m.name })),
    ...w.assets.map((a) => ({ kind: "check" as const, ref: a.id, label: a.name })),
    { kind: "query" as const, ref: "sql", label: "只读查询" },
  ];
}
export function suggest(w: Workspace, key?: string, includeChecks = false): Flow {
  const steps: Step[] = [];
  const list = options(w);
  function add(kind: Step["kind"], ref: string, parents: string[] = []) {
    const existing = steps.find((s) => s.kind === kind && s.ref === ref);
    if (existing) return existing.id;
    const item = list.find((s) => s.kind === kind && s.ref === ref);
    if (!item) throw Error("缺少依赖，请检查上游");
    const node: Step = {
      ...item,
      id: id(),
      parents,
      outputName: outputNameOf(w.slug, item),
      autoParseDeps: kind === "model" ? true : undefined,
      autoParents: kind === "model" ? [...parents] : undefined,
      ignoredAutoDeps: kind === "model" ? [] : undefined,
      externalDeps: [],
      x: 0,
      y: 0,
      min: 1,
    };
    steps.push(node);
    return node.id;
  }
  function input(a: DataAsset) {
    const p = w.pipelines.find((p) => p.id === a.pipelineId);
    const j = (w.syncJobs ?? []).find((s) => s.currentAssetId === a.id || s.targetTable === a.name);
    // A7: Reuse existing readiness check for already-scheduled/static/CDC assets;
    // only pull sync automatically when the sync job exists and is NOT yet scheduled.
    const alreadyScheduled =
      Boolean(j) &&
      (w.flows ?? []).some(
        (fl) => fl.enabled && fl.steps.some((st) => st.kind === "sync" && st.ref === j!.id),
      );
    if (alreadyScheduled || !j || (p && p.modeSummary === "cdc")) {
      return add("ready", a.id);
    }
    return add("sync", j.id);
  }
  const m = key ? w.models.find((m) => m.id === key) : undefined;
  const a = key ? w.assets.find((a) => a.id === key || (m && a.modelId === m.id)) : undefined;
  if (m) {
    const parents = w.assets.filter((a) => m.upstreamAssetIds.includes(a.id)).map(input);
    const mid = add("model", m.id, [...new Set(parents)]);
    if (includeChecks && a) add("check", a.id, [mid]);
  } else if (a) {
    const pid = input(a);
    if (includeChecks) add("check", a.id, [pid]);
  }
  return {
    id: id(),
    name: m ? m.name + " · 每日加工" : a ? a.name + " · 调度" : "新建工作流",
    revision: 0,
    enabled: false,
    time: "03:00",
    timezone: "Asia/Shanghai",
    bizDateOffsetDays: -1,
    steps: layout(steps),
  };
}

export function shiftIsoDate(iso: string, deltaDays: number): string {
  const base = new Date(`${iso}T00:00:00Z`);
  if (Number.isNaN(base.getTime())) return iso;
  base.setUTCDate(base.getUTCDate() + deltaDays);
  return base.toISOString().slice(0, 10);
}
export function layout(steps: Step[]) {
  const depths = new Map<string, number>(),
    counts: number[] = [];
  const sorted: Step[] = [];
  while (sorted.length < steps.length) {
    const s = steps.find((x) => !depths.has(x.id) && x.parents.every((p) => depths.has(p)));
    if (!s) throw Error("存在循环依赖或失效连线");
    const d = Math.max(0, ...s.parents.map((p) => depths.get(p)! + 1));
    depths.set(s.id, d);
    counts[d] = (counts[d] ?? 0) + 1;
    sorted.push({ ...s, x: d * 260, y: (counts[d] - 1) * 116 });
  }
  return sorted.map((s) => ({ ...s, y: s.y + (Math.max(...counts) - counts[s.x / 260]) * 58 }));
}
export function validate(w: Workspace, f: Flow) {
  if (!f.name.trim() || !f.steps.length) throw Error("请填写名称并添加节点");
  const items = options(w);
  for (const s of f.steps) {
    if (!items.some((o) => o.kind === s.kind && o.ref === s.ref)) throw Error("节点资源缺失 · " + s.label);
    if (
      s.kind === "model" &&
      f.steps.some((other) => other !== s && other.kind === "model" && other.ref === s.ref)
    )
      throw Error("同一模型在一个工作流中只能写入一次");
    if (s.kind === "query" && !s.sql?.trim()) throw Error("请填写查询语句");
  }
  return layout(f.steps);
}
export async function execute(
  w: Workspace,
  f: Flow,
  date = today(),
  trigger: RunInstance["trigger"] = "manual",
  retry?: RunInstance,
) {
  const steps = validate(w, f);
  let assets = [...w.assets],
    written = 0,
    read = 0;
  const before = performance.now(),
    results: StepResult[] = [];
  for (const s of steps) {
    const start = performance.now();
    if (s.parents.some((p) => results.some((r) => r.id === p && ["failed", "waiting"].includes(r.status)))) {
      results.push({ id: s.id, status: "waiting", ms: 0, detail: "等待上游成功" });
      continue;
    }
    if (retry?.results?.some((r) => r.id === s.id && ["success", "reused"].includes(r.status))) {
      results.push({ id: s.id, status: "reused", ms: 0, detail: "沿用上次成功结果" });
      continue;
    }
    try {
      let detail = "";
      const a = assets.find((a) => a.id === s.ref);
      const p = w.pipelines.find((p) => p.id === (s.kind === "sync" ? s.ref : a?.pipelineId));
      if (s.kind === "sync") {
        if (!p || p.status === "paused") throw Error("同步已暂停或不存在");
        detail = "模拟同步 · " + p.streams.length + " 张表";
      } else if (s.kind === "check" || s.kind === "ready") {
        if (!a) throw Error("找不到资产");
        if (
          s.kind === "ready" &&
          p?.modeSummary === "cdc" &&
          (p.status !== "running" || p.maxLagSeconds > 60)
        )
          throw Error("CDC 未运行或延迟超过 60 秒");
        if (s.kind === "check" && a.rowCount < (s.min ?? 1))
          throw Error(a.rowCount + " 行，低于阈值 " + s.min);
        detail = a.name + " · " + a.rowCount + " 行";
      } else {
        const m = s.kind === "model" ? w.models.find((m) => m.id === s.ref) : undefined;
        const conn = m?.destinationId ?? w.connections.find((c) => c.isDefaultDestination)?.id ?? "";
        const current = { ...w, assets };
        const r = await query(current, conn, m?.sql ?? s.sql!, {
          ...Object.fromEntries((m?.params ?? []).map((p) => [p.name, p.value])),
          bizdate: date,
        });
        read += assets.filter((a) => r.inputs.includes(a.id)).reduce((n, a) => n + a.sampleRows.length, 0);
        if (m) {
          const out = output(current, m, r);
          assets = [out, ...assets.filter((a) => a.id !== out.id)];
          written += out.rowCount;
        }
        detail = (m ? "写入" : "查询") + " " + r.rows.length + " 行样本";
      }
      results.push({ id: s.id, status: "success", detail, ms: Math.ceil(performance.now() - start) });
    } catch (e) {
      results.push({
        id: s.id,
        status: "failed",
        detail: String(e),
        ms: Math.ceil(performance.now() - start),
      });
    }
  }
  const run: RunInstance = {
    id: id(),
    targetType: "workflow",
    targetId: f.id,
    targetName: f.name,
    flow: f,
    results,
    trigger,
    bizDate: date,
    status: results.some((r) => r.status === "failed") ? "failed" : "success",
    startedAt: new Date().toLocaleString(),
    durationMs: Math.ceil(performance.now() - before),
    rowsRead: read,
    rowsWritten: written,
    dlqCount: 0,
    logExcerpt: results.map((r) => steps.find((s) => s.id === r.id)?.label + " · " + r.detail).join("\n"),
  };
  return { run, assets };
}

export const statuses: Record<string, string> = {
  success: "成功",
  failed: "失败",
  waiting: "等待",
  reused: "已复用",
  running: "运行中",
  canceled: "已取消",
  queued: "排队中",
  pending: "待执行",
  unknown: "未知",
};
