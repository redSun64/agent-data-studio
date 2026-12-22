import { useState } from "react";
import { Table2, ArrowRight, FileUp, SquareTerminal, Wrench } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { Head, Grid, ListItem, useDesk } from "@/components/workbench";
import { catalog, makeTool } from "@/lib/query";
export function AssetsPage() {
  const { w, state, dispatch, go } = useDesk(),
    all = catalog(w);
  const [active, set] = useState(state.focus),
    [q, search] = useState("");
  const a = all.find((x) => x.id === active) ?? all[0];
  const m = w.models.find((x) => x.id === a?.modelId),
    p = w.pipelines.find((x) => x.id === a?.pipelineId);
  const tools = w.tools.filter((t) => t.connectionId === a?.connectionId && t.content.includes(a.name));
  return (
    <>
      <Head title="数据资产">
        <Button size="sm" variant="outline" onClick={() => go("import")}>
          <FileUp />
          导入文件
        </Button>
      </Head>
      <div className="desk">
        <aside>
          <Input placeholder="搜索表或字段" value={q} onChange={(e) => search(e.target.value)} />
          {w.connections.map((c) => {
            const items = all.filter(
              (x) =>
                x.connectionId === c.id &&
                [x.name, ...x.columns.map((k) => k.name)].join(" ").toLowerCase().includes(q.toLowerCase()),
            );
            return items.length ? (
              <section key={c.id}>
                <h3>
                  {c.name} · {c.role === "source" ? "直连" : "平台"}
                </h3>
                {items.map((x) => (
                  <ListItem key={x.id} active={x === a} onClick={() => set(x.id)}>
                    <Table2 />
                    <span className="truncate">{x.name}</span>
                  </ListItem>
                ))}
              </section>
            ) : null;
          })}
        </aside>
        {a ? (
          <article key={a.id}>
            <Head title={a.schema + "." + a.name}>
              <Button size="sm" variant="outline" onClick={() => go("sql", a.id)}>
                <SquareTerminal />
                {a.origin === "direct" ? "查询" : "SQL 加工"}
              </Button>
              <Button size="sm" onClick={() => dispatch({ type: "CREATE_TOOL_AND_OPEN", tool: makeTool(a) })}>
                <Wrench />
                创建工具
              </Button>
            </Head>
            <p className="sub mb-5">
              {{ pipeline: "同步表", sql_model: "加工表", file: "导入表", direct: "外部表" }[a.origin]} ·{" "}
              {a.dialect} · {a.rowCount.toLocaleString()} 行 · {a.freshnessLabel}
            </p>
            <Tabs defaultValue="rows">
              <TabsList>
                <TabsTrigger value="rows">数据预览</TabsTrigger>
                <TabsTrigger value="schema">字段结构</TabsTrigger>
                <TabsTrigger value="lineage">血缘与服务</TabsTrigger>
              </TabsList>
              <TabsContent value="rows">
                <Grid columns={a.columns} rows={a.sampleRows} />
              </TabsContent>
              <TabsContent value="schema">
                {a.columns.map((c) => (
                  <div className="line" key={c.name}>
                    {c.name}
                    <span>
                      {c.type} {c.primaryKey ? "PK" : ""}
                    </span>
                    {c.comment}
                  </div>
                ))}
              </TabsContent>
              <TabsContent value="lineage">
                <div className="flex flex-wrap gap-3 items-center py-5">
                  {p && (
                    <Button
                      variant="outline"
                      onClick={() => {
                        dispatch({ type: "SELECT_PIPELINE", id: p.id });
                        go("pipelines");
                      }}
                    >
                      {p.name}
                    </Button>
                  )}
                  <div>
                    {m?.upstreamAssetIds.map((k) => (
                      <ListItem key={k} onClick={() => set(k)}>
                        {all.find((x) => x.id === k)?.name ?? "缺失上游"}
                      </ListItem>
                    ))}
                  </div>
                  {m && (
                    <Button variant="outline" onClick={() => go("sql", m.id)}>
                      编辑模型
                    </Button>
                  )}
                  <ArrowRight size={16} />
                  <strong>{a.name}</strong>
                  <ArrowRight size={16} />
                  <div>
                    {w.models
                      .filter((x) => x.upstreamAssetIds.includes(a.id))
                      .map((x) => (
                        <ListItem key={x.id} onClick={() => go("sql", x.id)}>
                          SQL · {x.name}
                        </ListItem>
                      ))}
                    {tools.map((t) => (
                      <div key={t.id}>
                        <ListItem
                          onClick={() => {
                            dispatch({ type: "SET_TOOL_FILTER_CONN", connectionId: t.connectionId });
                            dispatch({ type: "SELECT_TOOL", id: t.id });
                            go("tools");
                          }}
                        >
                          {t.name}
                        </ListItem>
                        {w.endpoints
                          .filter((e) => e.toolIds.includes(t.id))
                          .map((e) => (
                            <ListItem key={e.id} onClick={() => go("endpoints")}>
                              ↳ {e.name}
                            </ListItem>
                          ))}
                      </div>
                    ))}
                    {a.origin !== "direct" && (
                      <Button size="sm" variant="ghost" onClick={() => go("flows", a.modelId ?? a.id)}>
                        ＋ 编排工作流
                      </Button>
                    )}
                  </div>
                </div>
              </TabsContent>
            </Tabs>
          </article>
        ) : (
          <article>请先导入文件或添加数据源</article>
        )}
      </div>
    </>
  );
}
