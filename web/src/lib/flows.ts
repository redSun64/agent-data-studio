import type { Workspace, Flow, Step, RunInstance, StepResult, DataAsset } from "@/types/studio";
import { query, output, id, today } from "./query";
export const labels = {
  sync: "数据同步",
  model: "SQL 模型",
  check: "行数检查",
  ready: "数据就绪",
  query: "SQL 查询",
};
export function options(w: Workspace) {
  return [
    ...w.pipelines
      .filter((p) => p.modeSummary !== "cdc")
      .map((p) => ({ kind: "sync" as const, ref: p.id, label: p.name })),
    ...w.assets.map((a) => ({ kind: "ready" as const, ref: a.id, label: a.name })),
    ...w.models.map((m) => ({ kind: "model" as const, ref: m.id, label: m.name })),
    ...w.assets.map((a) => ({ kind: "check" as const, ref: a.id, label: a.name })),
    { kind: "query" as const, ref: "sql", label: "只读查询" },
  ];
}
export function suggest(w: Workspace, key?: string): Flow {
  const steps: Step[] = [];
  const list = options(w);
  function add(kind: Step["kind"], ref: string, parents: string[] = []) {
    const existing = steps.find((s) => s.kind === kind && s.ref === ref);
    if (existing) return existing.id;
    const item = list.find((s) => s.kind === kind && s.ref === ref);
    if (!item) throw Error("缺少依赖，请检查上游");
    const node = { ...item, id: id(), parents, x: 0, y: 0, min: 1 };
    steps.push(node);
    return node.id;
  }
  function input(a: DataAsset) {
    const p = w.pipelines.find((p) => p.id === a.pipelineId);
    return p && p.modeSummary !== "cdc" ? add("sync", p.id) : add("ready", a.id);
  }
  const m = w.models.find((m) => m.id === key);
  const a = w.assets.find((a) => a.id === key || (m && a.modelId === m.id));
  if (m) {
    const parents = w.assets.filter((a) => m.upstreamAssetIds.includes(a.id)).map(input);
    const mid = add("model", m.id, [...new Set(parents)]);
    if (a) add("check", a.id, [mid]);
  } else if (a) add("check", a.id, [input(a)]);
  return {
    id: id(),
    name: m ? m.name + " · 每日加工" : a ? a.name + " · 检查" : "新建工作流",
    revision: 0,
    enabled: false,
    time: "03:00",
    steps: layout(steps),
  };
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
    sorted.push({ ...s, x: d * 240, y: (counts[d] - 1) * 108 });
  }
  return sorted.map((s) => ({ ...s, y: s.y + (Math.max(...counts) - counts[s.x / 240]) * 54 }));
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

export const statuses = {
  success: "成功",
  failed: "失败",
  waiting: "等待",
  reused: "已复用",
  running: "运行中",
  canceled: "已取消",
};
