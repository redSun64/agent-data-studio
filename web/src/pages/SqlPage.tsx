import { useMemo, useRef, useState } from "react";
import {
  ChevronDown,
  ChevronRight,
  FileCode2,
  Folder,
  FolderOpen,
  KeyRound,
  Link2,
  Play,
  Plus,
  Search,
  Sparkles,
  SquareTerminal,
  Table2,
  Wrench,
} from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { CodeEditor } from "@/components/code-editor";
import { DbIcon } from "@/components/db-icon";
import { Grid, Head, Pick, useDesk } from "@/components/workbench";
import {
  catalog,
  id,
  makeTool,
  output,
  query,
  quote,
  table,
  validName,
  type Result,
} from "@/lib/query";
import { cn } from "@/lib/utils";
import type { DataAsset, SqlModel } from "@/types/studio";

export function SqlPage() {
  const { w, go, dispatch, state, patch, isCurrent } = useDesk();
  const all = catalog(w);
  const first = w.models.find((m) => m.id === state.focus);
  const base = all.find((a) => a.id === state.focus) ?? w.assets[0];
  const defaultStore = w.connections.find((x) => x.isDefaultDestination);
  const initial = (a?: DataAsset) => (a ? "SELECT *\nFROM " + table(a) : "SELECT 1 AS value");

  const [sql, write] = useState(first?.sql ?? initial(base));
  const [model, edit] = useState(first);
  const [name, rename] = useState(first?.name ?? "dm_" + (base?.name ?? "result"));
  const [conn, connect] = useState(first?.destinationId ?? base?.connectionId ?? defaultStore?.id ?? "");
  const [kind, type] = useState(first?.materialization ?? "table");
  const [q, search] = useState("");
  const [result, set] = useState<Result>();
  const [busy, wait] = useState(false);
  const [error, fail] = useState("");
  const [openFolders, setOpenFolders] = useState<string[]>([
    "ODS / 贴源层",
    "DIM / 维度层",
    "DWD / 明细层",
    "ADS / 应用层",
    "main",
    "public",
    "erp_core",
    "MDM",
  ]);
  const [openTables, setOpenTables] = useState<string[]>(() => (base ? [base.id] : []));
  const [params, bind] = useState<Record<string, string>>(() =>
    Object.fromEntries(
      (first?.params ?? []).filter((p) => !p.value.startsWith("$")).map((p) => [p.name, p.value]),
    ),
  );

  const insert = useRef<(s: string) => void>(() => {});
  const c = w.connections.find((x) => x.id === conn);
  const variables = [...new Set([...sql.matchAll(/\$\{(\w+)\}/g)].map((x) => x[1]))];
  const values = Object.fromEntries(
    variables.map((k) => [k, params[k] ?? (k === "bizdate" ? "2026-12-21" : "")]),
  );
  const queries = w.queries ?? [];

  const groupedTables = useMemo(() => {
    const keyword = q.trim().toLowerCase();
    const visible = all.filter(
      (a) =>
        a.connectionId === conn &&
        (!keyword ||
          [a.name, a.folder, a.description, ...a.columns.map((k) => k.name)]
            .join(" ")
            .toLowerCase()
            .includes(keyword)),
    );
    const map = new Map<string, DataAsset[]>();
    for (const item of visible) {
      const group = c?.role === "destination" ? item.folder || "ODS / 贴源层" : item.schema || "default";
      const list = map.get(group) ?? [];
      list.push(item);
      map.set(group, list);
    }
    return [...map.entries()];
  }, [all, conn, q, c?.role]);

  function toggleFolder(folder: string) {
    setOpenFolders((prev) => (prev.includes(folder) ? prev.filter((x) => x !== folder) : [...prev, folder]));
  }
  function toggleTable(tableId: string) {
    setOpenTables((prev) => (prev.includes(tableId) ? prev.filter((x) => x !== tableId) : [...prev, tableId]));
  }

  function load(text: string, key: string, n: string, m?: SqlModel) {
    write(text);
    connect(key);
    rename(n);
    edit(m);
    type(m?.materialization ?? "table");
    set(undefined);
    fail("");
    bind(
      Object.fromEntries(
        (m?.params ?? []).filter((p) => !p.value.startsWith("$")).map((p) => [p.name, p.value]),
      ),
    );
  }

  async function run(action: string) {
    wait(true);
    fail("");
    set(undefined);
    try {
      const start = performance.now();
      const r = await query(w, conn, sql, values);
      if (!isCurrent()) return;
      set(r);
      if (action === "tool") {
        if (built && sql === model?.sql) {
          dispatch({ type: "CREATE_TOOL_AND_OPEN", tool: makeTool(built) });
          return;
        }
        const a = all.find((a) => r.inputs.includes(a.id));
        if (!a) throw Error("请选择资产查询");
        dispatch({
          type: "CREATE_TOOL_AND_OPEN",
          tool: makeTool(
            a,
            sql.replace(/'?\$\{(\w+)\}'?/g, ":$1"),
            variables.map((k) => ({
              name: k,
              type: "string",
              required: true,
              defaultValue: values[k],
              description: k,
            })),
          ),
        });
      }
      if (action === "build" && c) {
        if (!validName(name) || w.models.some((x) => x.id !== model?.id && x.name === name))
          throw Error("请使用唯一的模型名，以字母或下划线开头");
        const m: SqlModel = {
          id: model?.id ?? id(),
          name,
          description: name,
          destinationId: conn,
          dialect: c.dialect,
          sql,
          upstreamAssetIds: r.inputs,
          materialization: kind,
          triggerMode: model?.triggerMode ?? "manual",
          cron: model?.cron,
          params: variables.map((k) => ({ name: k, value: values[k], source: "manual" })),
          revision: (model?.revision ?? 0) + 1,
          lastBuiltAt: "刚刚",
          lastDurationMs: Math.round(performance.now() - start),
          rowCount: r.rows.length,
          status: "published",
        };
        const a = output(w, m, r);
        dispatch({ type: "SAVE_MODEL", model: m, asset: a, workspaceId: w.id });
        edit(m);
        toast.success("已更新资产 " + name);
      }
    } catch (e) {
      fail(String(e));
    } finally {
      wait(false);
    }
  }

  function join(a: DataAsset) {
    const left = all.find(
      (x) =>
        x.connectionId === conn && (sql.includes(table(x)) || sql.includes("." + x.name)) && x.id !== a.id,
    );
    const field = a.columns.find(
      (f) => !f.name.startsWith("_") && left?.columns.some((k) => k.name === f.name),
    );
    if (!left || !field) return toast.error("没有找到同名字段，请手动编写关联条件");
    if (sql !== initial(left) && !confirm("用新的 JOIN 草稿替换当前查询？")) return;
    set(undefined);
    write(
      "SELECT l.*, " +
        (a.columns
          .filter((f) => !left.columns.some((k) => k.name === f.name))
          .map((f) => "r." + quote(f.name))
          .join(", ") || "r.*") +
        "\nFROM " +
        table(left) +
        " l\nLEFT JOIN " +
        table(a) +
        " r ON l." +
        quote(field.name) +
        " = r." +
        quote(field.name),
    );
  }

  const built = w.assets.find((a) => a.modelId && a.modelId === model?.id);

  return (
    <>
      <Head
        title="SQL 开发"
        description="基于工作空间资产（DuckDB）探索与建模，或只读查询外部数据源。"
      >
        <Button size="sm" variant="outline" onClick={() => load("SELECT 1 AS value", conn, "dm_result")}>
          <Plus />
          新建查询
        </Button>
        <Button
          size="sm"
          variant="outline"
          disabled={!name || !sql}
          onClick={() => {
            patch({
              queries: [{ name, sql, connectionId: conn }, ...queries.filter((x) => x.name !== name)],
            });
            toast.success("已保存查询");
          }}
        >
          保存查询
        </Button>
        <Button size="sm" disabled={busy} onClick={() => run("preview")}>
          <Play />
          运行预览
        </Button>
      </Head>

      <div className="grid min-h-[560px] overflow-hidden rounded-xl border bg-card lg:grid-cols-[276px_minmax(0,1fr)]">
        {/* Left DataWorks-style Asset Explorer */}
        <aside className="flex flex-col border-b bg-muted/15 lg:border-r lg:border-b-0">
          <div className="border-b p-2.5">
            <div className="relative">
              <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />
              <Input
                className="pl-8"
                placeholder="搜索表、字段或模型"
                value={q}
                onChange={(e) => search(e.target.value)}
              />
            </div>
          </div>

          <div className="flex-1 overflow-y-auto p-2 space-y-4">
            {/* Tables grouped by folder/schema */}
            <section>
              <div className="mb-1.5 flex items-center justify-between px-2">
                <span className="text-[12px] font-semibold tracking-[0.02em] text-muted-foreground">
                  {c?.role === "source" ? "外部表 · 只读" : "工作空间资产"}
                </span>
                <span className="text-[12px] text-muted-foreground tabular-nums">
                  {groupedTables.reduce((s, [, list]) => s + list.length, 0)}
                </span>
              </div>

              {!groupedTables.length && (
                <p className="px-2 py-3 text-[12px] text-muted-foreground">
                  暂无匹配表，可导入文件或切换查询连接。
                </p>
              )}

              <div className="space-y-0.5">
                {groupedTables.map(([group, tables]) => {
                  const isFolderOpen = openFolders.includes(group) || q.trim().length > 0;
                  return (
                    <div key={group}>
                      <button
                        onClick={() => toggleFolder(group)}
                        className="flex h-7 w-full items-center gap-1.5 rounded-md px-1.5 text-left text-[12px] font-medium text-foreground transition-colors hover:bg-muted"
                      >
                        {isFolderOpen ? (
                          <ChevronDown className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                        ) : (
                          <ChevronRight className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                        )}
                        {isFolderOpen ? (
                          <FolderOpen className="h-3.5 w-3.5 shrink-0 text-amber-500/80" />
                        ) : (
                          <Folder className="h-3.5 w-3.5 shrink-0 text-amber-500/80" />
                        )}
                        <span className="flex-1 truncate">{group}</span>
                        <span className="text-[12px] text-muted-foreground tabular-nums">
                          {tables.length}
                        </span>
                      </button>

                      {isFolderOpen && (
                        <div className="ml-3 space-y-0.5 border-l pl-1.5 py-0.5">
                          {tables.map((a) => {
                            const isTableOpen = openTables.includes(a.id) || q.trim().length > 0;
                            return (
                              <div key={a.id} className="rounded-md">
                                <button
                                  onClick={() => toggleTable(a.id)}
                                  className={cn(
                                    "flex h-7 w-full items-center gap-1.5 rounded-md px-1.5 text-left text-[12px] transition-colors hover:bg-muted",
                                    isTableOpen ? "bg-muted/70 font-medium text-foreground" : "text-foreground/90",
                                  )}
                                >
                                  {isTableOpen ? (
                                    <ChevronDown className="h-3 w-3 shrink-0 text-muted-foreground" />
                                  ) : (
                                    <ChevronRight className="h-3 w-3 shrink-0 text-muted-foreground" />
                                  )}
                                  <Table2 className="h-3.5 w-3.5 shrink-0 text-teal-600" />
                                  <span className="flex-1 truncate" title={a.description || a.name}>
                                    {a.name}
                                  </span>
                                  <span className="text-[12px] text-muted-foreground tabular-nums">
                                    {a.columns.length}列
                                  </span>
                                </button>

                                {isTableOpen && (
                                  <div className="mt-0.5 mb-1.5 ml-3 space-y-1 border-l border-teal-600/20 pl-2">
                                    <div className="flex items-center gap-1 pt-0.5">
                                      <button
                                        onClick={() => load(initial(a), conn, "dm_" + a.name)}
                                        className="inline-flex h-5 items-center gap-1 rounded border bg-background px-1.5 text-[12px] font-medium text-foreground transition-colors hover:border-teal-600/40 hover:text-teal-700 dark:hover:text-teal-300"
                                      >
                                        <Sparkles className="h-2.5 w-2.5" />
                                        查询
                                      </button>
                                      <button
                                        onClick={() => insert.current(table(a))}
                                        className="inline-flex h-5 items-center gap-1 rounded border bg-background px-1.5 text-[12px] text-muted-foreground transition-colors hover:border-border hover:text-foreground"
                                      >
                                        插入表
                                      </button>
                                      <button
                                        title="按同名字段生成 LEFT JOIN"
                                        onClick={() => join(a)}
                                        className="inline-flex h-5 items-center gap-1 rounded border bg-background px-1.5 text-[12px] text-muted-foreground transition-colors hover:border-border hover:text-foreground"
                                      >
                                        <Link2 className="h-2.5 w-2.5" />
                                        JOIN
                                      </button>
                                    </div>

                                    <div className="space-y-px">
                                      {a.columns.map((f) => (
                                        <button
                                          key={f.name}
                                          onClick={() => insert.current(quote(f.name))}
                                          title={`点击插入字段 ${f.name}`}
                                          className="group flex h-6 w-full items-center gap-1.5 rounded px-1.5 text-left transition-colors hover:bg-muted"
                                        >
                                          {f.primaryKey ? (
                                            <KeyRound className="h-3 w-3 shrink-0 text-amber-500" />
                                          ) : (
                                            <span className="h-1.5 w-1.5 shrink-0 rounded-full bg-muted-foreground/35 ml-0.5 mr-1" />
                                          )}
                                          <span className="min-w-0 flex-1 truncate text-[12px] text-foreground/85 group-hover:text-foreground">
                                            {f.name}
                                          </span>
                                          <span className="shrink-0 text-[12px] uppercase tracking-tight text-muted-foreground/80">
                                            {f.type.replace(/\(.*\)/, "")}
                                          </span>
                                        </button>
                                      ))}
                                    </div>
                                  </div>
                                )}
                              </div>
                            );
                          })}
                        </div>
                      )}
                    </div>
                  );
                })}
              </div>
            </section>

            {/* Models */}
            <section>
              <div className="mb-1 flex items-center justify-between px-2">
                <span className="text-[12px] font-semibold tracking-[0.02em] text-muted-foreground">
                  SQL 模型
                </span>
                <span className="text-[12px] text-muted-foreground tabular-nums">{w.models.length}</span>
              </div>
              <div className="space-y-0.5">
                {w.models.map((m) => (
                  <button
                    key={m.id}
                    onClick={() => load(m.sql, m.destinationId, m.name, m)}
                    className={cn(
                      "flex h-7 w-full items-center gap-2 rounded-md px-2 text-left text-[12px] transition-colors",
                      model?.id === m.id
                        ? "bg-teal-600/10 font-medium text-teal-800 dark:text-teal-300"
                        : "text-foreground hover:bg-muted",
                    )}
                  >
                    <SquareTerminal className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                    <span className="min-w-0 flex-1 truncate">{m.name}</span>
                    <span
                      className={cn(
                        "h-1.5 w-1.5 shrink-0 rounded-full",
                        m.status === "published" ? "bg-emerald-500" : "bg-zinc-400",
                      )}
                    />
                  </button>
                ))}
              </div>
            </section>

            {/* Saved queries */}
            {queries.length > 0 && (
              <section>
                <div className="mb-1 flex items-center justify-between px-2">
                  <span className="text-[12px] font-semibold tracking-[0.02em] text-muted-foreground">
                    已存查询
                  </span>
                </div>
                <div className="space-y-0.5">
                  {queries
                    .filter((x) =>
                      w.connections.some((c) => c.id === x.connectionId && c.allowDirectQuery === true),
                    )
                    .map((x) => (
                      <button
                        key={x.name}
                        onClick={() => load(x.sql, x.connectionId, x.name)}
                        className="flex h-7 w-full items-center gap-2 rounded-md px-2 text-left text-[12px] text-foreground transition-colors hover:bg-muted"
                      >
                        <FileCode2 className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                        <span className="truncate">{x.name}</span>
                      </button>
                    ))}
                </div>
              </section>
            )}
          </div>
        </aside>

        {/* Right SQL Editor & Results */}
        <article className="flex min-w-0 flex-col gap-3.5 p-4">
          <div className={cn("grid gap-2.5", "sm:grid-cols-[240px_1fr]")}>
            <Pick
              label="连接"
              value={conn}
              options={w.connections
                .filter(
                  (x) =>
                    x.role === "destination" ||
                    (x.allowDirectQuery === true && !["none", "redis"].includes(x.dialect)),
                )
                .sort((a, b) => a.role.localeCompare(b.role))
                .map((x) => [
                  x.id,
                  <span className="inline-flex min-w-0 items-center gap-2">
                    <DbIcon kind={x.kind} size="xs" />
                    <span className="truncate">
                      {(x.role === "source"
                        ? "外部只读 · "
                        : x.kind === "duckdb"
                          ? "存储介质 · "
                          : `外部介质 (${x.kind}) · `) + x.name}
                    </span>
                  </span>,
                ])}
              onChange={(v) => load(initial(all.find((x) => x.connectionId === v)), v, "dm_result")}
            />
            <Input
              aria-label="模型名称"
              placeholder="模型或查询名称"
              value={name}
              onChange={(e) => rename(e.target.value)}
            />
          </div>

          {c?.role === "source" && (
            <div className="flex flex-wrap items-center gap-2 rounded-lg border border-amber-500/25 bg-amber-500/5 px-3 py-2 text-[12px] text-amber-800 dark:text-amber-300">
              <span>外部只读查询，结果不进入资产目录。</span>
              {c.allowSync && (
                <Button
                  size="xs"
                  variant="link"
                  className="h-auto p-0"
                  onClick={() => go("pipelines", "sync/" + c.id)}
                >
                  同步到 DuckDB →
                </Button>
              )}
            </div>
          )}

          <div className="overflow-hidden rounded-lg border">
            <CodeEditor
              value={sql}
              height={264}
              onReady={(fn) => (insert.current = fn)}
              onChange={(s) => {
                set(undefined);
                write(s);
              }}
            />
          </div>

          <div className="flex flex-wrap items-end justify-between gap-3">
            <div className="flex flex-wrap items-end gap-2.5">
              {variables.map((k) => (
                <label key={k} className="space-y-1 text-[12px] text-muted-foreground">
                  <span className="block">{k}</span>
                  <Input
                    className="w-36"
                    value={values[k]}
                    onChange={(e) => {
                      bind({ ...params, [k]: e.target.value });
                      set(undefined);
                    }}
                  />
                </label>
              ))}
              {c?.role === "destination" && (
                <div className="w-28">
                  <Pick
                    label="输出方式"
                    value={kind}
                    options={[
                      ["table", "数据表"],
                      ["view", "视图"],
                    ]}
                    onChange={(v) => type(v as typeof kind)}
                  />
                </div>
              )}
            </div>

            <div className="flex flex-wrap items-center gap-2">
              {c?.role === "destination" && (
                <Button disabled={busy} size="sm" onClick={() => run("build")}>
                  保存并物化
                </Button>
              )}
              <Button variant="outline" disabled={busy} size="sm" onClick={() => run("tool")}>
                <Wrench />
                {built && sql === model?.sql ? "基于结果建工具" : "创建工具"}
              </Button>
              {built && (
                <>
                  <Button size="sm" variant="outline" onClick={() => go("assets", built.id)}>
                    查看资产
                  </Button>
                  <Button size="sm" variant="outline" onClick={() => go("flows", model!.id)}>
                    编排工作流
                  </Button>
                </>
              )}
            </div>
          </div>

          <div className="text-[12px] text-muted-foreground">
            SQLite 本地样本模拟 · 单连接查询 · 跨库请先同步到 DuckDB · 视图以快照预览
          </div>

          {busy && <div className="text-[12px] text-muted-foreground">正在执行查询…</div>}
          {error && (
            <p
              role="alert"
              className="rounded-lg border border-destructive/30 bg-destructive/5 px-3 py-2 text-[12px] text-destructive"
            >
              {error}
            </p>
          )}
          {result && (
            <div className="space-y-2.5">
              <div className="flex flex-wrap items-center gap-2 text-[12px] text-muted-foreground">
                <span>{c?.role === "source" ? "识别外部表" : "输入资产"}</span>
                {result.inputs.map((k) => (
                  <Badge
                    key={k}
                    variant="secondary"
                    className="cursor-pointer hover:bg-muted"
                    onClick={() => (c?.role === "source" ? go("connections", c.id) : go("assets", k))}
                  >
                    {all.find((a) => a.id === k)?.name}
                  </Badge>
                ))}
              </div>
              <Grid columns={result.columns} rows={result.rows} />
            </div>
          )}
        </article>
      </div>
    </>
  );
}
