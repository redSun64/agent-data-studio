import { useEffect, useState } from "react";
import { MoreHorizontal, Plus, Pencil } from "lucide-react";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Sheet, SheetHeader, SheetContent, SheetTitle, SheetDescription } from "@/components/ui/sheet";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { Table, TableRow, TableBody, TableCell, TableHead, TableHeader } from "@/components/ui/table";
import { ConnectionDialog, driverName } from "@/components/connection-dialog";
import { DbIcon } from "@/components/db-icon";
import { Head, useDesk } from "@/components/workbench";
import { SpecDrawer, StatusDot } from "@/components/studio-bits";
import { toConnectionSpec } from "@/lib/spec";
import { catalog, makeTool, quote } from "@/lib/query";
import { defaultSchemaForConnection, quoteIdent } from "@/lib/connections";
import { api } from "@/lib/api";
import { useStudio } from "@/lib/store";
import { cn } from "@/lib/utils";
import type { Connection } from "@/types/studio";
type SourceGroup = "analytics" | "sync";
export function ConnectionsPage() {
  const { w: workspace, go, dispatch, state } = useDesk();
  const { production, refreshWorkspace } = useStudio();
  const allSources = workspace.connections.filter((c) => c.role === "source");
  const all = catalog(workspace);
  const analyticsSources = allSources.filter((c) => c.allowDirectQuery === true);
  const syncSources = allSources.filter((c) => c.allowDirectQuery !== true && c.allowSync === true);
  const [group, setGroup] = useState<SourceGroup>(() => {
    const target = workspace.connections.find((c) => c.id === state.focus);
    if (target?.role === "source") return target.allowDirectQuery ? "analytics" : "sync";
    if (analyticsSources.length === 0 && syncSources.length > 0) return "sync";
    return "analytics";
  });
  const sources = group === "analytics" ? analyticsSources : syncSources;
  const [editor, edit] = useState<Connection | "new" | null>(state.focus === "new" ? "new" : null);
  const [selected, view] = useState(state.focus),
    [q, search] = useState(""),
    [tableQuery, setTableQuery] = useState(""),
    [spec, inspect] = useState<Connection>();
  const conn = allSources.find((c) => c.id === selected);
  useEffect(() => {
    const target = workspace.connections.find((c) => c.id === state.focus);
    if (target?.role === "source") setGroup(target.allowDirectQuery ? "analytics" : "sync");
  }, [state.focus]);
  const matches = sources.filter((c) =>
    [c.name, c.endpointLabel, driverName(c.kind), c.database]
      .join(" ")
      .toLowerCase()
      .includes(q.trim().toLowerCase()),
  );
  const quickCreateTool = (conn: Connection, tableName?: string, tableSchema?: string) => {
    const external = all.find(
      (a) => a.connectionId === conn.id && a.name === tableName && a.schema === tableSchema,
    );
    if (external) {
      dispatch({ type: "CREATE_TOOL_AND_OPEN", tool: makeTool(external) });
      return;
    }
    const schemaName = tableSchema || conn.schema || defaultSchemaForConnection(conn) || (conn.dialect === "postgres" ? "public" : conn.dialect === "sqlserver" ? "dbo" : "");
    const tblRef = tableName ? `${schemaName ? schemaName + "." : ""}${tableName}` : "your_table";
    const sqlTblRef = tableName
      ? [schemaName, tableName].filter(Boolean).map((part) => quoteIdent(conn.dialect, part)).join(".")
      : "your_table";
    const isRedis = conn.kind === "redis";
    const isHttp = conn.kind === "http";
    const sqlTemplate =
      conn.dialect === "sqlserver"
        ? `SELECT TOP (:limit) *\nFROM ${sqlTblRef};`
        : `SELECT *\nFROM ${sqlTblRef}\nLIMIT :limit;`;
    dispatch({
      type: "CREATE_TOOL_AND_OPEN",
      tool: {
        id: `tool-${Date.now()}`,
        name: isRedis
          ? `${conn.name}_lookup`
          : isHttp
            ? `${conn.name}_fetch`
            : tableName
              ? `query_${tableName}`
              : `query_${conn.name}`,
        description: tableName
          ? `${conn.role === "source" ? "直连只读" : "分析库"}查询 ${tblRef}`
          : `基于 ${conn.name} 的自定义工具`,
        sourceMode: isHttp ? "http" : isRedis ? "redis" : conn.role === "source" ? "direct" : "warehouse",
        connectionId: conn.id,
        dialect: conn.dialect,
        kind: isHttp ? "http" : isRedis ? "redis" : "sql",
        readOnlyGuard: true,
        content: isRedis
          ? `HGETALL key:{{id}}`
          : isHttp
            ? `GET /resources/{{id}}\nAccept: application/json`
            : sqlTemplate,
        params: [
          isRedis || isHttp
            ? { name: "id", type: "string", required: true, defaultValue: "1001", description: "标识 ID" }
            : {
                name: "limit",
                type: "number",
                required: false,
                defaultValue: "20",
                description: "最大返回条数",
              },
        ],
        hasApp: false,
        status: "draft",
        revision: 1,
        callsToday: 0,
        avgLatencyMs: 0,
        createdBy: "human",
      },
    });
    if (!production) toast.success(`已基于 ${conn.name}${tableName ? `.${tableName}` : ""} 创建工具草稿`);
  };

  return (
    <>
      <Head
        title="数据源"
        description="分析直连数据源用于只读 SQL 与 MCP 工具（必须指定数据库）；同步数据源仅用于数据集成入仓 DuckDB，不暴露为 MCP 工具。"
      >
        <Button size="sm" onClick={() => edit("new")}>
          <Plus />
          {group === "analytics" ? "添加分析数据源" : "添加同步数据源"}
        </Button>
      </Head>
      <div className="overflow-hidden rounded-xl border bg-card">
        <div className="flex flex-wrap items-center justify-between gap-2.5 border-b px-4 py-3">
          <div
            className="inline-flex items-center gap-0.5 rounded-lg border bg-muted/50 p-0.5"
            role="tablist"
            aria-label="数据源用途"
          >
            <button
              type="button"
              role="tab"
              aria-selected={group === "analytics"}
              onClick={() => {
                setGroup("analytics");
                search("");
              }}
              className={cn(
                "inline-flex h-7.5 items-center gap-1.5 rounded-md px-3 text-[12.5px] transition-colors",
                group === "analytics"
                  ? "bg-background font-medium text-foreground shadow-sm"
                  : "text-muted-foreground hover:text-foreground",
              )}
            >
              分析直连 · MCP
              <span className="rounded bg-muted px-1 text-[11.5px] tabular-nums">
                {analyticsSources.length}
              </span>
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={group === "sync"}
              onClick={() => {
                setGroup("sync");
                search("");
              }}
              className={cn(
                "inline-flex h-7.5 items-center gap-1.5 rounded-md px-3 text-[12.5px] transition-colors",
                group === "sync"
                  ? "bg-background font-medium text-foreground shadow-sm"
                  : "text-muted-foreground hover:text-foreground",
              )}
            >
              同步数据源
              <span className="rounded bg-muted px-1 text-[11.5px] tabular-nums">
                {syncSources.length}
              </span>
            </button>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <Input
              className="w-56 max-w-full"
              placeholder={group === "analytics" ? "搜索分析数据源" : "搜索同步数据源"}
              value={q}
              onChange={(e) => search(e.target.value)}
            />
            <span className="text-[12.5px] leading-[18px] text-muted-foreground tabular-nums">
              {matches.length} 个{group === "analytics" ? "分析直连" : "同步"}数据源
            </span>
          </div>
        </div>
        <p className="border-b bg-muted/20 px-4 py-2 text-[12px] leading-[18px] text-muted-foreground">
          {group === "analytics"
            ? "仅用于只读 SQL 查询与 MCP 工具发布；连接必须指定数据库，SQL 固定在该库执行。"
            : "仅用于数据集成选表与同步入仓 DuckDB；数据库可留空，按账号权限浏览实例下全部库，不出现在工具与 SQL 控制台中。"}
        </p>
        <Table>
          <TableHeader className="bg-muted/30">
            <TableRow className="hover:bg-muted/30">
              <TableHead>连接</TableHead>
              <TableHead>地址</TableHead>
              <TableHead>引用</TableHead>
              <TableHead>状态</TableHead>
              <TableHead className="text-right">操作</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {matches.map((c) => {
              const syncJobs = (workspace.syncJobs ?? []).filter((j) => j.connectionId === c.id).length;
              const pipes = workspace.pipelines.filter((p) => p.sourceId === c.id).length + syncJobs,
                tools = workspace.tools.filter((t) => t.connectionId === c.id).length,
                queries = workspace.queries?.filter((x) => x.connectionId === c.id).length ?? 0;
              const used = pipes || tools || queries;
              return (
                <TableRow key={c.id}>
                  <TableCell>
                    <button onClick={() => view(c.id)} className="flex items-center gap-2.5 text-left">
                      <DbIcon kind={c.kind} size="md" />
                      <div>
                        <div className="text-[13.5px] leading-[20px] font-semibold tracking-[-0.01em] text-foreground hover:underline">
                          {c.name}
                        </div>
                        <div className="text-[12px] leading-[16px] text-muted-foreground">
                          {driverName(c.kind)}
                        </div>
                      </div>
                    </button>
                  </TableCell>
                  <TableCell>
                    <div
                      className="max-w-56 truncate font-mono text-[12.5px] leading-[18px] text-foreground/90 tabular-nums"
                      title={c.endpointLabel}
                    >
                      {c.endpointLabel}
                    </div>
                    <div className="font-mono text-[11.5px] leading-[16px] text-muted-foreground tabular-nums">
                      {group === "analytics" ? c.database || "—" : c.database || "全部库（未设默认库）"}
                    </div>
                  </TableCell>
                  <TableCell className="text-[12.5px] leading-[18px] text-muted-foreground tabular-nums">
                    {group === "analytics"
                      ? `${tools} 工具 · ${queries} 查询`
                      : `${pipes} 同步任务`}
                  </TableCell>
                  <TableCell>
                    <StatusDot status={c.status} label={c.status === "standby" ? "未测试" : undefined} />
                  </TableCell>
                  <TableCell className="text-right">
                    <div className="inline-flex items-center justify-end gap-1">
                      <Button variant="outline" size="xs" onClick={() => edit(c)}>
                        <Pencil />
                        编辑
                      </Button>
                      {group === "sync" && c.allowSync && (
                        <Button variant="ghost" size="xs" onClick={() => go("pipelines", "sync/" + c.id)}>
                          同步
                        </Button>
                      )}
                      {group === "analytics" && c.allowDirectQuery && (
                        <Button
                          variant="ghost"
                          size="xs"
                          onClick={() => quickCreateTool(c, c.tables[0]?.name, c.tables[0]?.schema)}
                        >
                          建工具
                        </Button>
                      )}
                      <DropdownMenu>
                        <DropdownMenuTrigger asChild>
                          <Button variant="ghost" size="icon-xs" aria-label={c.name + " 更多"}>
                            <MoreHorizontal />
                          </Button>
                        </DropdownMenuTrigger>
                        <DropdownMenuContent align="end">
                          <DropdownMenuItem onClick={() => view(c.id)}>连接详情</DropdownMenuItem>
                          <DropdownMenuItem
                            onClick={() => {
                              if (production) {
                                void (async () => {
                                  try {
                                    const res = await api.testSavedConnection(workspace.id, c.id);
                                    await refreshWorkspace(workspace.id);
                                    toast.success(res.message || "连接测试通过");
                                  } catch (e) {
                                    toast.error(e instanceof Error ? e.message : String(e));
                                    await refreshWorkspace(workspace.id).catch(() => undefined);
                                  }
                                })();
                                return;
                              }
                              dispatch({
                                type: "UPDATE_CONNECTION",
                                connection: { ...c, status: "connected", lastCheckedAt: "刚刚" },
                              });
                              toast.success("模拟测试通过");
                            }}
                          >
                            测试连接
                          </DropdownMenuItem>
                          <DropdownMenuItem onClick={() => inspect(c)}>查看 YAML</DropdownMenuItem>
                          <DropdownMenuItem
                            onClick={() => {
                              if (used) return toast.error("请先移除关联的任务、工具或保存查询");
                              if (!confirm("删除连接 " + c.name + "？")) return;
                              if (production) {
                                void (async () => {
                                  try {
                                    await api.deleteConnection(workspace.id, c.id);
                                    await refreshWorkspace(workspace.id);
                                    toast.success("连接已删除");
                                  } catch (e) {
                                    toast.error(e instanceof Error ? e.message : String(e));
                                  }
                                })();
                                return;
                              }
                              dispatch({ type: "DELETE_CONNECTION", id: c.id });
                            }}
                          >
                            删除连接
                          </DropdownMenuItem>
                        </DropdownMenuContent>
                      </DropdownMenu>
                    </div>
                  </TableCell>
                </TableRow>
              );
            })}
          </TableBody>
        </Table>
        {!matches.length && (
          <p className="p-10 sub text-center">
            {group === "analytics" ? "暂无分析直连数据源" : "暂无同步数据源"}
          </p>
        )}
      </div>
      {editor && (
        <ConnectionDialog
          existing={editor === "new" ? undefined : editor}
          usage={editor === "new" ? group : editor.allowDirectQuery ? "analytics" : "sync"}
          onClose={() => edit(null)}
          onSaved={() => search("")}
        />
      )}
      <Sheet open={!!conn} onOpenChange={(o) => { if (!o) { view(undefined); setTableQuery(""); } }}>
        <SheetContent className="sm:max-w-xl overflow-auto">
          {conn && (
            <>
              <SheetHeader>
                <SheetTitle>{conn.name}</SheetTitle>
                <SheetDescription className="text-[12.5px]">
                  {driverName(conn.kind)} ·{" "}
                  <span className="font-mono tabular-nums">{conn.endpointLabel}</span> · {conn.lastCheckedAt}
                </SheetDescription>
              </SheetHeader>
              <div className="px-5 space-y-3">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <Input
                    className="h-8 max-w-xs text-[12.5px]"
                    placeholder="搜索表名或 Schema..."
                    value={tableQuery}
                    onChange={(e) => setTableQuery(e.target.value)}
                  />
                  <span className="text-[12px] text-muted-foreground tabular-nums">
                    {conn.tables.filter((t) => {
                      const kw = tableQuery.trim().toLowerCase();
                      return !kw || `${t.schema}.${t.name}`.toLowerCase().includes(kw);
                    }).length}{" "}
                    / {conn.tables.length} 张表
                  </span>
                </div>
                {conn.tables
                  .filter((t) => {
                    const kw = tableQuery.trim().toLowerCase();
                    return !kw || `${t.schema}.${t.name}`.toLowerCase().includes(kw);
                  })
                  .map((t) => (
                  <section key={t.schema + t.name}>
                    <div className="line">
                      <strong className="mr-auto font-mono text-[13px]">
                        {t.schema}.{t.name}
                      </strong>
                      {conn.allowDirectQuery && (
                        <>
                          <Button
                            variant="outline"
                            size="sm"
                            onClick={() => go("sql", conn.id + "/" + t.schema + "/" + t.name)}
                          >
                            只读查询
                          </Button>
                          <Button size="sm" onClick={() => quickCreateTool(conn, t.name, t.schema)}>
                            建工具
                          </Button>
                        </>
                      )}
                    </div>
                    <p className="sub mt-2">{t.columns.map((k) => k.name).join(" · ")}</p>
                  </section>
                ))}
                {conn.allowSync && (
                  <Button size="sm" onClick={() => go("pipelines", "sync/" + conn.id)}>
                    新建同步任务
                  </Button>
                )}
                {workspace.pipelines
                  .filter((p) => p.sourceId === conn.id)
                  .map((p) => (
                    <div key={p.id}>
                      <Button
                        variant="link"
                        onClick={() => {
                          dispatch({ type: "SELECT_PIPELINE", id: p.id });
                          go("pipelines");
                        }}
                      >
                        任务 · {p.name}
                      </Button>
                    </div>
                  ))}
                {(workspace.syncJobs ?? [])
                  .filter((j) => j.connectionId === conn.id)
                  .map((j) => (
                    <div key={j.id}>
                      <Button variant="link" onClick={() => go("pipelines", "sync/" + j.id)}>
                        同步任务 · {j.name}
                      </Button>
                    </div>
                  ))}
                {workspace.tools
                  .filter((t) => t.connectionId === conn.id)
                  .map((t) => (
                    <div key={t.id}>
                      <Button
                        variant="link"
                        onClick={() => {
                          dispatch({ type: "SET_TOOL_FILTER_CONN", connectionId: conn.id });
                          dispatch({ type: "SELECT_TOOL", id: t.id });
                          go("tools");
                        }}
                      >
                        工具 · {t.name}
                      </Button>
                    </div>
                  ))}
              </div>
            </>
          )}
        </SheetContent>
      </Sheet>
      <SpecDrawer
        open={!!spec}
        onOpenChange={(o) => !o && inspect(undefined)}
        title={spec?.name ?? ""}
        yaml={spec ? toConnectionSpec(spec) : ""}
      />
    </>
  );
}
