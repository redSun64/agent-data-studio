import { useState } from "react";
import {
  Check,
  CheckCircle2,
  FileCode2,
  GitBranch,
  MoreHorizontal,
  Plus,
  RefreshCw,
  Table2,
  Trash2,
  Wrench,
} from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent } from "@/components/ui/card";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from "@/components/ui/sheet";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { AddConnectionDialog } from "@/components/connection-dialog";
import { DbIcon } from "@/components/db-icon";
import { PageHeader, SpecDrawer, StatusDot } from "@/components/studio-bits";
import { toConnectionSpec } from "@/lib/spec";
import { useStudio } from "@/lib/store";
import type { Connection } from "@/types/studio";

const KIND_NAME: Record<Connection["kind"], string> = {
  mysql: "MySQL",
  postgres: "PostgreSQL",
  sqlserver: "SQL Server",
  oracle: "Oracle",
  dm: "达梦 DM8",
  kingbase: "人大金仓",
  oceanbase: "OceanBase",
  redis: "Redis / Valkey",
  http: "HTTP API",
  csv: "CSV / Excel",
  duckdb: "DuckDB + Parquet",
  s3_parquet: "RustFS / S3 Parquet",
  clickhouse: "ClickHouse",
};

function getCapabilities(conn: Connection): { label: string; supported: boolean; accent?: string; tip?: string }[] {
  const canDirect = conn.allowDirectQuery !== false;
  const canSync = conn.allowSync ?? (conn.role === "destination" || !["http", "redis"].includes(conn.kind));
  if (conn.kind === "http") {
    return [
      { label: "直连", supported: canDirect, accent: "border-sky-500/25 bg-sky-500/10 text-sky-700 dark:text-sky-300" },
    ];
  }
  if (conn.kind === "redis") {
    return [
      { label: "直连", supported: canDirect, accent: "border-sky-500/25 bg-sky-500/10 text-sky-700 dark:text-sky-300" },
    ];
  }
  return [
    {
      label: "直连",
      supported: canDirect,
      accent: "border-sky-500/25 bg-sky-500/10 text-sky-700 dark:text-sky-300",
      tip: canDirect ? "已允许在工具与调试中直连只读查询" : "已关闭直连查询，仅限同步入仓使用",
    },
    {
      label: "CDC",
      supported: canSync && conn.cdcSupported,
      accent: "border-emerald-500/25 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300",
      tip: !canSync ? "未启用数据同步用途" : conn.cdcSupported ? "已支持原生日志 CDC" : "暂不支持原生日志 CDC",
    },
    {
      label: "增量",
      supported: canSync,
      tip: canSync ? "已允许在同步管道中使用增量/全量同步" : "未启用数据同步用途",
    },
  ];
}

export function ConnectionsPage() {
  const { state, workspace, dispatch } = useStudio();
  const [tab, setTab] = useState(state.focus==="storage"?"destinations":"sources");
  const [addOpen, setAddOpen] = useState(state.focus==="new");
  const [schemaConn, setSchemaConn] = useState<Connection | null>(null);
  const [specConn, setSpecConn] = useState<Connection | null>(null);

  const sources = workspace.connections.filter((c) => c.role === "source");
  const destinations = workspace.connections.filter((c) => c.role === "destination");

  const handleTest = (conn: Connection) => {
    toast.success(`连接正常：${conn.name}（11 ms）`);
  };

  const quickCreateTool = (conn: Connection, tableName?: string, tableSchema?: string) => {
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
            : { name: "limit", type: "number", required: false, defaultValue: "20", description: "最大返回条数" },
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
    <div className="space-y-5">
      <PageHeader
        title="数据源"
        description="选择直连建工具，或同步到平台后加工。连接与预检仅使用演示数据。"
        actions={
          <Button size="sm" onClick={() => setAddOpen(true)}>
            <Plus className="mr-1.5 h-3.5 w-3.5" />
            添加数据源
          </Button>
        }
      />

      <Tabs value={tab} onValueChange={setTab}>
        <TabsList>
          <TabsTrigger value="sources">外部数据源 ({sources.length})</TabsTrigger>
          <TabsTrigger value="destinations">平台存储引擎 ({destinations.length})</TabsTrigger>
        </TabsList>

        <TabsContent value="sources" className="mt-4">
          <div className="grid gap-4 md:grid-cols-2">
            {sources.map((conn) => {
              const linkedTools = workspace.tools.filter((t) => t.connectionId === conn.id).length;
              const linkedPipelines = workspace.pipelines.filter((p) => p.sourceId === conn.id).length;
              const caps = getCapabilities(conn);
              return (
                <Card key={conn.id} className="overflow-hidden">
                  <CardContent className="p-0">
                    {/* Top: Brand icon + Name + Status */}
                    <div className="flex items-start gap-3 p-4 pb-3">
                      <DbIcon kind={conn.kind} size="md" />
                      <div className="min-w-0 flex-1">
                        <div className="flex items-center justify-between gap-2">
                          <div className="truncate font-mono text-sm font-semibold">{conn.name}</div>
                          <StatusDot status={conn.status} />
                        </div>
                        <div className="mt-0.5 truncate text-2xs text-muted-foreground">
                          <span>{KIND_NAME[conn.kind]}</span>
                          <span className="mx-1.5 opacity-40">·</span>
                          <span className="font-mono">{conn.endpointLabel}</span>
                        </div>
                      </div>
                    </div>

                    {/* Middle: Capabilities + Linked counts */}
                    <div className="flex flex-wrap items-center justify-between gap-2 px-4 pb-3">
                      <div className="flex flex-wrap items-center gap-1.5">
                        {caps.map((cap) =>
                          cap.supported ? (
                            <span
                              key={cap.label}
                              className={`inline-flex items-center gap-1 rounded-md border px-2 py-0.5 text-3xs font-medium ${
                                cap.accent || "border-border bg-muted/50 text-foreground"
                              }`}
                            >
                              <Check className="h-2.5 w-2.5" />
                              {cap.label}
                            </span>
                          ) : (
                            <span
                              key={cap.label}
                              title={cap.tip}
                              className="inline-flex items-center rounded-md border border-dashed px-2 py-0.5 text-3xs text-muted-foreground/60 line-through"
                            >
                              {cap.label}
                            </span>
                          )
                        )}
                      </div>

                      <div className="flex items-center gap-1.5">
                        {linkedTools > 0 || conn.allowDirectQuery !== false ? (
                          <button
                            onClick={() => dispatch({ type: "JUMP_TO_TOOLS_FOR_CONN", connectionId: conn.id })}
                            className="inline-flex items-center gap-1 rounded-md px-1.5 py-0.5 text-3xs text-muted-foreground hover:bg-muted hover:text-foreground tabular-nums"
                          >
                            <Wrench className="h-3 w-3" /> {linkedTools} 工具
                          </button>
                        ) : null}
                        {linkedPipelines > 0 && (
                          <button
                            onClick={() => dispatch({ type: "SET_PAGE", page: "pipelines",focus:conn.id })}
                            className="inline-flex items-center gap-1 rounded-md px-1.5 py-0.5 text-3xs text-muted-foreground hover:bg-muted hover:text-foreground tabular-nums"
                          >
                            <GitBranch className="h-3 w-3" /> {linkedPipelines} 管道
                          </button>
                        )}
                      </div>
                    </div>

                    {/* Footer: Clean primary actions + More menu */}
                    <div className="flex items-center gap-1.5 border-t bg-muted/20 px-3 py-2">
                      {conn.allowDirectQuery !== false && (
                        <Button
                          variant="ghost"
                          size="sm"
                          className="h-7 gap-1 px-2 text-2xs font-medium"
                          onClick={() => quickCreateTool(conn, conn.tables[0]?.name, conn.tables[0]?.schema)}
                        >
                          <Wrench className="h-3 w-3" /> 建工具
                        </Button>
                      )}
                      {conn.allowSync && (
                        <Button
                          variant="ghost"
                          size="sm"
                          className="h-7 gap-1 px-2 text-2xs text-muted-foreground hover:text-foreground"
                          onClick={() => dispatch({ type: "SET_PAGE", page: "pipelines",focus:"sync/"+conn.id })}
                        >
                          <GitBranch className="h-3 w-3" /> 同步
                        </Button>
                      )}
                      {conn.tables.length > 0 && (
                        <Button
                          variant="ghost"
                          size="sm"
                          className="h-7 gap-1 px-2 text-2xs text-muted-foreground hover:text-foreground"
                          onClick={() => setSchemaConn(conn)}
                        >
                          <Table2 className="h-3 w-3" /> Schema ({conn.tables.length})
                        </Button>
                      )}
                      <Button
                        variant="ghost"
                        size="sm"
                        className="h-7 gap-1 px-2 text-2xs text-muted-foreground hover:text-foreground"
                        onClick={() => handleTest(conn)}
                      >
                        <RefreshCw className="h-3 w-3" /> 测试
                      </Button>

                      <DropdownMenu>
                        <DropdownMenuTrigger asChild>
                          <Button variant="ghost" size="icon" className="ml-auto h-7 w-7 text-muted-foreground">
                            <MoreHorizontal className="h-4 w-4" />
                          </Button>
                        </DropdownMenuTrigger>
                        <DropdownMenuContent align="end">
                          <DropdownMenuItem onClick={() => setSpecConn(conn)} className="text-xs gap-2">
                            <FileCode2 className="h-3.5 w-3.5" /> 查看 Spec (YAML)
                          </DropdownMenuItem>
                          <DropdownMenuSeparator />
                          <DropdownMenuItem
                            className="text-xs gap-2 text-destructive focus:text-destructive"
                            onClick={() => {
                              dispatch({ type: "DELETE_CONNECTION", id: conn.id });
                              toast.success(`已移除 ${conn.name}`);
                            }}
                          >
                            <Trash2 className="h-3.5 w-3.5" /> 删除数据源
                          </DropdownMenuItem>
                        </DropdownMenuContent>
                      </DropdownMenu>
                    </div>
                  </CardContent>
                </Card>
              );
            })}
          </div>
        </TabsContent>

        <TabsContent value="destinations" className="mt-4 space-y-3">
          <p className="text-2xs text-muted-foreground">
            平台预置托管分析存储（默认内置 DuckDB + Parquet）；数据量增长时可通过部署配置开启 RustFS / ClickHouse / 业务 PG。
          </p>
          <div className="grid gap-4 md:grid-cols-2">
            {destinations.map((conn) => (
              <Card key={conn.id} className={conn.isDefaultDestination ? "border-primary/40 overflow-hidden" : "overflow-hidden"}>
                <CardContent className="p-0">
                  <div className="flex items-start gap-3 p-4 pb-3">
                    <DbIcon kind={conn.kind} size="md" />
                    <div className="min-w-0 flex-1">
                      <div className="flex items-center justify-between gap-2">
                        <div className="flex items-center gap-2 min-w-0">
                          <span className="truncate font-mono text-sm font-semibold">{conn.name}</span>
                          {conn.isDefaultDestination && <Badge className="text-3xs">默认</Badge>}
                        </div>
                        <StatusDot status={conn.status} />
                      </div>
                      <div className="mt-0.5 truncate text-2xs text-muted-foreground">
                        <span>{KIND_NAME[conn.kind]}</span>
                        <span className="mx-1.5 opacity-40">·</span>
                        <span className="font-mono">{conn.endpointLabel}</span>
                      </div>
                    </div>
                  </div>
                  <div className="flex items-center justify-between gap-2 px-4 pb-3 text-3xs text-muted-foreground">
                    <span>{conn.tierLabel || "预置扩展槽位"}</span>
                    {conn.compressionRatio && <span className="font-mono">压缩比 {conn.compressionRatio}</span>}
                  </div>
                  <div className="flex items-center gap-1.5 border-t bg-muted/20 px-3 py-2">
                    {!conn.isDefaultDestination && (
                      <Button
                        variant="ghost"
                        size="sm"
                        className="h-7 gap-1 px-2 text-2xs font-medium"
                        onClick={() => {
                          dispatch({ type: "SET_DEFAULT_DESTINATION", id: conn.id });
                          toast.success(`已设为默认存储：${conn.name}`);
                        }}
                      >
                        <CheckCircle2 className="h-3 w-3" /> 设为默认
                      </Button>
                    )}
                    <Button
                      variant="ghost"
                      size="sm"
                      className="h-7 gap-1 px-2 text-2xs text-muted-foreground hover:text-foreground"
                      onClick={() => handleTest(conn)}
                    >
                      <RefreshCw className="h-3 w-3" /> 校验
                    </Button>
                    <Button
                      variant="ghost"
                      size="sm"
                      className="ml-auto h-7 gap-1 px-2 text-2xs text-muted-foreground hover:text-foreground"
                      onClick={() => setSpecConn(conn)}
                    >
                      <FileCode2 className="h-3 w-3" /> Spec
                    </Button>
                  </div>
                </CardContent>
              </Card>
            ))}
          </div>
        </TabsContent>
      </Tabs>

      <AddConnectionDialog
        open={addOpen}
        onOpenChange={setAddOpen}
        onCreate={(connection) => {
          dispatch({ type: "ADD_CONNECTION", connection });
          toast.success(`已添加数据源：${connection.name}`);
        }}
      />

      {/* Schema Sheet */}
      <Sheet open={Boolean(schemaConn)} onOpenChange={(o) => !o && setSchemaConn(null)}>
        <SheetContent className="w-full sm:max-w-2xl overflow-y-auto">
          <SheetHeader>
            <SheetTitle className="flex items-center gap-2 font-mono">
              {schemaConn && <DbIcon kind={schemaConn.kind} size="sm" />}
              {schemaConn?.name} · 表结构
            </SheetTitle>
            <SheetDescription>可直接基于任意表一键创建直连 MCP 工具。</SheetDescription>
          </SheetHeader>
          <div className="space-y-4 px-4 pb-6">
            {schemaConn?.tables.map((t) => (
              <div key={t.name} className="rounded-lg border p-3.5 space-y-2.5">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="font-mono text-xs font-semibold">{t.schema}.{t.name}</div>
                  <div className="flex items-center gap-2">
                    <span className="text-3xs text-muted-foreground tabular-nums">
                      ~{t.rowCountEstimate.toLocaleString()} 行 · {t.sizeMb} MB
                    </span>
                    {schemaConn && (
                      <Button
                        variant="outline"
                        size="sm"
                        className="h-6 gap-1 px-2 text-3xs"
                        onClick={() => {
                          setSchemaConn(null);
                          quickCreateTool(schemaConn, t.name, t.schema);
                        }}
                      >
                        <Wrench className="h-3 w-3" /> 建工具
                      </Button>
                    )}
                  </div>
                </div>
                {t.comment && <p className="text-2xs text-muted-foreground">{t.comment}</p>}
                <div className="overflow-x-auto rounded border">
                  <table className="w-full text-left text-2xs">
                    <thead className="bg-muted/40 text-3xs text-muted-foreground">
                      <tr>
                        <th className="p-2">字段</th>
                        <th className="p-2">类型</th>
                        <th className="p-2">约束</th>
                        <th className="p-2">说明</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y font-mono">
                      {t.columns.map((c) => (
                        <tr key={c.name}>
                          <td className="p-2 font-medium">{c.name}</td>
                          <td className="p-2 text-muted-foreground">{c.type}</td>
                          <td className="p-2">{c.primaryKey ? <Badge variant="secondary" className="text-3xs">PK</Badge> : c.nullable ? "NULL" : "NOT NULL"}</td>
                          <td className="p-2 font-sans text-muted-foreground">{c.comment || "—"}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            ))}
          </div>
        </SheetContent>
      </Sheet>

      <SpecDrawer
        open={Boolean(specConn)}
        onOpenChange={(o) => !o && setSpecConn(null)}
        title={specConn?.name || ""}
        yaml={specConn ? toConnectionSpec(specConn) : ""}
        agentPrompt={specConn ? `请检查数据源 ${specConn.name} 的表结构与技术详情（${specConn.cdcNote || "只读直连"}），并建议哪些表适合直连工具、哪些适合同步入平台。` : undefined}
      />
    </div>
  );
}
