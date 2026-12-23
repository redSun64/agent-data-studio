import type { Workspace, DataAsset, SqlModel, ToolDef, Connection } from "@/types/studio";
import { api, isProduction } from "./api";
export type Result = { columns: DataAsset["columns"]; rows: DataAsset["sampleRows"]; inputs: string[] };
export const id = () =>
  crypto.randomUUID?.() ?? Array.from(crypto.getRandomValues(new Uint32Array(4))).join("-");
export const demoDate = (ref: string) => (ref.startsWith("mdl-") ? "2026-12-21" : today());
export const today = () => new Date().toLocaleDateString("sv-SE");
export const quote = (s: string) => '"' + s.replaceAll('"', '""') + '"';
export const table = (a: DataAsset) => quote(a.schema) + "." + quote(a.name);
export const validName = (s: string) => /^[\p{L}_][\p{L}\d_]*$/u.test(s);

/** 数据源用途：分析直连（只读 SQL / MCP）与同步入仓，两者互斥 */
export const connectionUsage = (c: Pick<Connection, "role" | "allowDirectQuery" | "allowSync">): "analytics" | "sync" =>
  c.role === "destination" || c.allowDirectQuery ? "analytics" : "sync";
export function catalog(w: Workspace): DataAsset[] {
  return [
    ...w.assets,
    ...w.connections
      .filter((c) => c.role === "source" && c.allowDirectQuery === true)
      .flatMap((c) =>
        c.tables.map((t) => ({
          ...t,
          id: c.id + "/" + t.schema + "/" + t.name,
          description: t.comment,
          connectionId: c.id,
          dialect: c.dialect,
          storageEngine: c.kind,
          origin: "direct" as const,
          rowCount: t.rowCountEstimate,
          rawSizeMb: t.sizeMb,
          compressedSizeMb: 0,
          hasMetaColumns: false,
          freshnessLabel: "直连样本",
        })),
      ),
  ];
}
export async function query(
  w: Workspace,
  connectionId: string,
  sql: string,
  bindings: Record<string, string | number> = {},
): Promise<Result> {
  if (isProduction()) {
    if (connectionId && connectionId !== "local-duckdb") {
      throw Error("外部连接分析直连将在二期开放，当前仅支持内置 DuckDB");
    }
    const r = await api.query(w.id, sql, bindings, connectionId);
    return {
      columns: r.columns.map((c) => ({ ...c, nullable: c.nullable ?? true })),
      rows: r.rows,
      inputs: r.inputs,
    };
  }
  const connection = w.connections.find((c) => c.id === connectionId);
  if (!connection || (connection.role === "source" && !connection.allowDirectQuery))
    return Promise.reject(Error("该连接未开放只读查询"));
  if (
    connection.role === "source" &&
    !["duckdb", "redis", "http", "none"].includes(connection.dialect) &&
    !connection.database?.trim()
  )
    return Promise.reject(Error("分析直连数据源未配置数据库，请先在数据源中补充数据库 / 服务名"));
  return new Promise((resolve, reject) => {
    const worker = new Worker(new URL("./query.worker.ts", import.meta.url), { type: "module" });
    const timer = setTimeout(() => {
      worker.terminate();
      reject(Error("查询超时，请简化查询"));
    }, 8000);
    function done() {
      clearTimeout(timer);
      worker.terminate();
    }
    worker.onerror = (e) => {
      done();
      reject(Error(e.message));
    };
    worker.onmessage = ({ data }) => {
      done();
      data.error ? reject(Error(data.error)) : resolve(data);
    };
    worker.postMessage({
      tables: catalog(w).filter((t) => t.connectionId === connectionId),
      sql: sql.replace(/'?\$\{(\w+)\}'?/g, ":$1"),
      bindings: Object.fromEntries(Object.entries(bindings).map(([k, v]) => [":" + k, v])),
    });
  });
}
export function output(w: Workspace, m: SqlModel, r: Result, folder?: string): DataAsset {
  const c = w.connections.find((c) => c.id === m.destinationId && c.role === "destination");
  if (!c) throw Error("模型只能写入平台存储");
  const old = w.assets.find((a) => a.modelId === m.id);
  if (
    w.assets.some(
      (a) => a.connectionId === c.id && a.name.toLowerCase() === m.name.toLowerCase() && a.id !== old?.id,
    )
  )
    throw Error("同名资产已存在");
  const seen = new Set<string>();
  function check(key: string) {
    if (old && key === old.id) throw Error("模型依赖成环");
    if (seen.has(key)) return;
    seen.add(key);
    w.models
      .find((x) => x.id === w.assets.find((a) => a.id === key)?.modelId)
      ?.upstreamAssetIds.forEach(check);
  }
  r.inputs.forEach(check);
  return {
    id: old?.id ?? id(),
    description: old?.description,
    folder: folder !== undefined ? folder || undefined : (old?.folder ?? m.folder),
    name: m.name,
    schema: c.schema || "main",
    connectionId: c.id,
    dialect: c.dialect,
    storageEngine: c.kind,
    origin: "sql_model",
    modelId: m.id,
    rowCount: r.rows.length,
    rawSizeMb: 0,
    compressedSizeMb: 0,
    freshnessLabel: "刚刚",
    hasMetaColumns: false,
    columns: r.columns,
    sampleRows: r.rows,
  };
}
export function makeTool(
  a: DataAsset,
  sql = "SELECT * FROM " + table(a),
  params: ToolDef["params"] = [],
): ToolDef {
  return {
    id: id(),
    name: "query_" + a.name,
    description: "查询 " + a.name,
    sourceMode: a.origin === "direct" ? "direct" : "warehouse",
    connectionId: a.connectionId,
    dialect: a.dialect,
    kind: "sql",
    readOnlyGuard: true,
    content: "SELECT * FROM (\n" + sql.trim().replace(/;$/, "") + "\n) AS result\nLIMIT :limit",
    params: [
      ...params.filter((p) => p.name !== "limit"),
      { name: "limit", type: "number", required: true, defaultValue: "20", description: "返回行数" },
    ],
    hasApp: false,
    status: "draft",
    revision: 1,
    callsToday: 0,
    avgLatencyMs: 0,
    createdBy: "human",
  };
}
