import { useState } from "react";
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
import { catalog, makeTool } from "@/lib/query";
import type { Connection } from "@/types/studio";
export function ConnectionsPage() {
  const { w: workspace, go, dispatch, state } = useDesk();
  const sources = workspace.connections.filter((c) => c.role === "source"),
    all = catalog(workspace);
  const [editor, edit] = useState<Connection | "new" | null>(state.focus === "new" ? "new" : null);
  const [selected, view] = useState(state.focus),
    [q, search] = useState(""),
    [spec, inspect] = useState<Connection>();
  const conn = sources.find((c) => c.id === selected);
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
    const tblRef = tableName ? `${tableSchema || conn.schema || "public"}.${tableName}` : "your_table";
    const isRedis = conn.kind === "redis";
    const isHttp = conn.kind === "http";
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
            : `SELECT *\nFROM ${tblRef}\nLIMIT :limit;`,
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
    toast.success(`已基于 ${conn.name}${tableName ? `.${tableName}` : ""} 创建工具草稿`);
  };

  return (
    <>
      <Head
        title="数据源"
        description="统一管理外部数据库、Redis 与 HTTP API 连接，按用途控制只读直连或同步入库 DuckDB。"
      >
        <Button size="sm" onClick={() => edit("new")}>
          <Plus />
          添加数据源
        </Button>
      </Head>
      <div className="overflow-hidden rounded-xl border bg-card">
        <div className="flex flex-wrap items-center justify-between gap-2.5 border-b px-4 py-3">
          <Input
            className="max-w-xs"
            placeholder="搜索连接、类型或地址"
            value={q}
            onChange={(e) => search(e.target.value)}
          />
          <span className="text-[12.5px] leading-[18px] text-muted-foreground tabular-nums">
            {matches.length} 个外部连接
          </span>
        </div>
        <Table>
          <TableHeader className="bg-muted/30">
            <TableRow className="hover:bg-muted/30">
              <TableHead>连接</TableHead>
              <TableHead>地址</TableHead>
              <TableHead>用途</TableHead>
              <TableHead>引用</TableHead>
              <TableHead>状态</TableHead>
              <TableHead className="text-right">操作</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {matches.map((c) => {
              const pipes = workspace.pipelines.filter((p) => p.sourceId === c.id).length,
                tools = workspace.tools.filter((t) => t.connectionId === c.id).length;
              const used = pipes || tools || workspace.queries?.some((x) => x.connectionId === c.id);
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
                      {c.database || "—"}
                    </div>
                  </TableCell>
                  <TableCell className="text-[12.5px] leading-[18px]">
                    {c.allowSync ? (c.allowDirectQuery ? "只读 · 同步" : "仅同步") : "仅只读"}
                  </TableCell>
                  <TableCell className="text-[12.5px] leading-[18px] text-muted-foreground tabular-nums">
                    {pipes} 任务 · {tools} 工具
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
                      {c.allowSync && (
                        <Button variant="ghost" size="xs" onClick={() => go("pipelines", "sync/" + c.id)}>
                          同步
                        </Button>
                      )}
                      {c.allowDirectQuery && (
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
                              if (confirm("删除连接 " + c.name + "？"))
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
        {!matches.length && <p className="p-10 sub text-center">暂无匹配的连接</p>}
      </div>
      {editor && (
        <ConnectionDialog
          existing={editor === "new" ? undefined : editor}
          onClose={() => edit(null)}
          onSaved={() => search("")}
        />
      )}
      <Sheet open={!!conn} onOpenChange={(o) => !o && view(undefined)}>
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
              <div className="px-5 space-y-4">
                {conn.tables.map((t) => (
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
