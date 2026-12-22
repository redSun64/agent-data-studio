import { useRef, useState } from "react";
import { Play, Plus, Table2 } from "lucide-react";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { CodeEditor } from "@/components/code-editor";
import { Head, Grid, ListItem, Pick, useDesk } from "@/components/workbench";
import { catalog, query, output, id, makeTool, table, quote, validName, type Result } from "@/lib/query";
import type { SqlModel, DataAsset } from "@/types/studio";
export function SqlPage() {
  const { w, go, dispatch, state, patch, isCurrent } = useDesk(),
    all = catalog(w);
  const first = w.models.find((m) => m.id === state.focus);
  const base = all.find((a) => a.id === state.focus) ?? all[0];
  const initial = (a?: DataAsset) => (a ? "SELECT *\nFROM " + table(a) : "SELECT 1 AS value");
  const [sql, write] = useState(first?.sql ?? initial(base)),
    [model, edit] = useState(first),
    [name, rename] = useState(first?.name ?? "dm_" + (base?.name ?? "result")),
    [conn, connect] = useState(first?.destinationId ?? base?.connectionId ?? ""),
    [kind, type] = useState(first?.materialization ?? "table"),
    [q, search] = useState(""),
    [result, set] = useState<Result>(),
    [busy, wait] = useState(false),
    [error, fail] = useState(""),
    [params, bind] = useState<Record<string, string>>(() =>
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
      <Head title="SQL 开发">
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
      <div className="desk sql">
        <aside>
          <Input placeholder="搜索表、字段" value={q} onChange={(e) => search(e.target.value)} />
          <h3>可用资产</h3>
          {all
            .filter(
              (a) =>
                a.connectionId === conn &&
                [a.name, ...a.columns.map((k) => k.name)].join(" ").toLowerCase().includes(q.toLowerCase()),
            )
            .map((a) => (
              <details key={a.id}>
                <summary>
                  <Table2 size={14} />
                  {a.name}
                </summary>
                <div className="pl-2">
                  <div className="flex gap-2 text-2xs text-teal-600">
                    <button onClick={() => load(initial(a), conn, "dm_" + a.name)}>新查询</button>
                    <button onClick={() => insert.current(table(a))}>插入表</button>
                    <button title="按同名字段重建查询" onClick={() => join(a)}>
                      生成 JOIN
                    </button>
                  </div>
                  {a.columns.map((f) => (
                    <ListItem key={f.name} onClick={() => insert.current(quote(f.name))}>
                      {f.name}
                    </ListItem>
                  ))}
                </div>
              </details>
            ))}
          <h3>模型</h3>
          {w.models.map((m) => (
            <ListItem
              active={model?.id === m.id}
              key={m.id}
              onClick={() => load(m.sql, m.destinationId, m.name, m)}
            >
              {m.name}
            </ListItem>
          ))}
          {queries.length > 0 && <h3>已存查询</h3>}
          {queries.map((x) => (
            <ListItem key={x.name} onClick={() => load(x.sql, x.connectionId, x.name)}>
              {x.name}
            </ListItem>
          ))}
        </aside>
        <article className="space-y-4">
          <div className="flex gap-2">
            <Pick
              label="连接"
              value={conn}
              options={w.connections
                .filter((x) => x.allowDirectQuery !== false && !["none", "redis"].includes(x.dialect))
                .map((x) => [x.id, x.name])}
              onChange={(v) => load(initial(all.find((x) => x.connectionId === v)), v, "dm_result")}
            />
            <Input aria-label="模型名称" value={name} onChange={(e) => rename(e.target.value)} />
          </div>
          <CodeEditor
            value={sql}
            height={255}
            onReady={(fn) => (insert.current = fn)}
            onChange={(s) => {
              set(undefined);
              write(s);
            }}
          />
          <div className="flex items-center gap-2 flex-wrap">
            {variables.map((k) => (
              <label key={k}>
                {k}
                <Input
                  value={values[k]}
                  onChange={(e) => {
                    bind({ ...params, [k]: e.target.value });
                    set(undefined);
                  }}
                />
              </label>
            ))}
            {c?.role === "destination" && (
              <>
                <div>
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
                <Button disabled={busy} size="sm" onClick={() => run("build")}>
                  保存并物化
                </Button>
              </>
            )}
            <Button variant="outline" disabled={busy} size="sm" onClick={() => run("tool")}>
              {built && sql === model?.sql ? "基于结果建工具" : "创建工具"}
            </Button>
            {built && (
              <>
                <Button size="sm" variant="outline" onClick={() => go("assets", built.id)}>
                  查看资产
                </Button>
                <Button size="sm" onClick={() => go("flows", model!.id)}>
                  编排工作流
                </Button>
              </>
            )}
          </div>
          <div className="sub">SQLite 本地样本 · 单连接查询 · 跨库请先同步 · 视图以快照预览</div>
          {busy && "正在查询…"}
          {error && (
            <p role="alert" className="text-destructive">
              {error}
            </p>
          )}
          {result && (
            <>
              <div className="flex gap-2 items-center flex-wrap">
                输入资产{" "}
                {result.inputs.map((k) => (
                  <Button key={k} variant="secondary" size="sm" onClick={() => go("assets", k)}>
                    {all.find((a) => a.id === k)?.name}
                  </Button>
                ))}
              </div>
              <Grid columns={result.columns} rows={result.rows} />
            </>
          )}
        </article>
      </div>
    </>
  );
}
