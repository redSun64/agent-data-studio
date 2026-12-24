import { useMemo, useState } from "react";
import {
  Copy,
  History,
  KeyRound,
  Plus,
  Radio,
  Rocket,
  RotateCcw,
  Search,
  ShieldAlert,
  ShieldCheck,
  Trash2,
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
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { DbIcon } from "@/components/db-icon";
import { CopyButton, PageHeader } from "@/components/studio-bits";
import { PREBUILT_TOOL_OPTIONS } from "@/data/seed";
import { api } from "@/lib/api";
import { useStudio } from "@/lib/store";
import { cn } from "@/lib/utils";
import type { EndpointDef } from "@/types/studio";

async function copyText(text: string, label: string) {
  try {
    await navigator.clipboard.writeText(text);
    toast.success(`已复制${label}`);
  } catch {
    toast.error("无法访问剪贴板，请手动复制");
  }
}

export function EndpointsPage() {
  const { state, workspace, dispatch, production, issuedToken, clearIssuedToken, refreshWorkspace } = useStudio();
  const [activeId, setActiveId] = useState<string>(workspace.endpoints[0]?.id ?? "");
  const [toolSearch, setToolSearch] = useState("");
  const [connSearch, setConnSearch] = useState("");
  const [selectedConnId, setSelectedConnId] = useState("");
  const [clientTab, setClientTab] = useState<"cursor" | "claude" | "adk" | "langgraph">("cursor");
  const [releaseNote, setReleaseNote] = useState(
    production ? "同步最新草稿工具" : "同步最新草稿工具、预置工具包与 MCP App 资源",
  );
  const [tokenLabel, setTokenLabel] = useState("default-client");
  const [createOpen, setCreateOpen] = useState(false);
  const [newSlug, setNewSlug] = useState("");
  const [newName, setNewName] = useState("");
  const [newDesc, setNewDesc] = useState("");
  const [publishing, setPublishing] = useState(false);

  const ep =
    workspace.endpoints.find((e) => e.id === activeId) ?? workspace.endpoints[0] ?? null;

  const draftOrModCount = workspace.tools.filter(
    (t) => t.status !== "published" && workspace.endpoints.some((e) => e.toolIds.includes(t.id)),
  ).length;

  const connectionGroups = useMemo(() => {
    return workspace.connections
      .filter((conn) => conn.role === "destination" || conn.allowDirectQuery === true)
      .map((conn) => ({
        conn,
        customTools: workspace.tools.filter((t) => t.connectionId === conn.id),
        prebuilt: production ? [] : PREBUILT_TOOL_OPTIONS.filter((pt) => pt.sourceKind === conn.kind),
      }))
      .filter((g) => g.customTools.length + g.prebuilt.length > 0);
  }, [production, workspace.connections, workspace.tools]);

  const selectedInGroup = (g: (typeof connectionGroups)[number]) =>
    ep
      ? g.customTools.filter((t) => ep.toolIds.includes(t.id)).length +
        g.prebuilt.filter((pt) => ep.prebuiltToolKeys.includes(`${g.conn.id}::${pt.key}`)).length
      : 0;

  const visibleGroups = useMemo(() => {
    const q = connSearch.trim().toLowerCase();
    if (!q) return connectionGroups;
    return connectionGroups.filter((g) =>
      `${g.conn.name} ${g.conn.kind} ${g.conn.endpointLabel} ${g.conn.database ?? ""}`
        .toLowerCase()
        .includes(q),
    );
  }, [connectionGroups, connSearch]);

  const effectiveConnId = useMemo(() => {
    if (connectionGroups.some((g) => g.conn.id === selectedConnId)) return selectedConnId;
    const withSelected = connectionGroups.find((g) => selectedInGroup(g) > 0);
    return withSelected?.conn.id ?? connectionGroups[0]?.conn.id ?? "";
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [connectionGroups, selectedConnId, ep]);

  const activeGroup = connectionGroups.find((g) => g.conn.id === effectiveConnId) ?? null;
  const activeConn = activeGroup?.conn;
  const toolKeyword = toolSearch.trim().toLowerCase();

  const activeCustomTools = useMemo(() => {
    if (!activeGroup) return [];
    return activeGroup.customTools.filter(
      (t) =>
        !toolKeyword ||
        `${t.name} ${t.description} ${t.sourceMode}`.toLowerCase().includes(toolKeyword),
    );
  }, [activeGroup, toolKeyword]);

  const activePrebuilt = useMemo(() => {
    if (!activeGroup) return [];
    return activeGroup.prebuilt.filter(
      (pt) =>
        !toolKeyword ||
        `${pt.name} ${pt.description} ${pt.sourceKind}`.toLowerCase().includes(toolKeyword),
    );
  }, [activeGroup, toolKeyword]);

  const activePrebuiltDb =
    activeConn?.role === "destination"
      ? activeConn.schema || "main"
      : activeConn?.database || "";

  const handleCreateEndpoint = () => {
    const slug = newSlug.trim().toLowerCase();
    if (!/^[a-z0-9][a-z0-9-_]{0,62}$/.test(slug)) {
      toast.error("标识仅支持小写字母、数字、下划线和短横线");
      return;
    }
    if (workspace.endpoints.some((e) => e.slug === slug)) {
      toast.error(`端点标识「${slug}」已存在`);
      return;
    }
    const created: EndpointDef = {
      id: `ep-${Date.now()}`,
      slug,
      name: newName.trim() || slug,
      description: newDesc.trim() || "按工具组白名单暴露给 Agent 的 MCP 端点",
      authMode: "token",
      toolIds: [],
      prebuiltToolKeys: [],
      appIds: [],
      tokens: [],
      callsToday: 0,
      avgLatencyMs: 0,
      publishedVersion: "未发布",
    };
    if (production) {
      void (async () => {
        try {
          const saved = await api.createEndpoint(workspace.id, {
            slug,
            name: created.name,
            description: created.description,
            authMode: "token",
            toolIds: [],
          });
          await refreshWorkspace(workspace.id);
          setActiveId(String(saved.id || ""));
          setNewSlug("");
          setNewName("");
          setNewDesc("");
          setCreateOpen(false);
          toast.success(`已新建端点「${saved.name || created.name}」`);
        } catch (e) {
          toast.error(e instanceof Error ? e.message : String(e));
        }
      })();
      return;
    }
    dispatch({ type: "UPSERT_ENDPOINT", endpoint: created });
    setActiveId(created.id);
    setNewSlug("");
    setNewName("");
    setNewDesc("");
    setCreateOpen(false);
    toast.success(`已新建端点「${created.name}」`);
  };

  const origin = production && typeof window !== "undefined" ? window.location.origin : "http://studio.example.com:8080";
  const url = ep ? `${origin}/mcp/${workspace.slug}/${ep.slug}` : "";
  const epName = ep ? `${workspace.slug}-${ep.slug}` : "";
  const totalToolCount = ep ? ep.toolIds.length + ep.prebuiltToolKeys.length : 0;
  const estTokens = totalToolCount * 145;

  const clientSnippets: Record<typeof clientTab, string> = ep
    ? {
        cursor: JSON.stringify(
          {
            mcpServers: {
              [epName]:
                ep.authMode === "token"
                  ? { url, headers: { Authorization: "Bearer <YOUR_ENDPOINT_TOKEN>" } }
                  : { url },
            },
          },
          null,
          2,
        ),
        claude: JSON.stringify(
          {
            mcpServers: {
              [epName]: {
                command: "npx",
                args:
                  ep.authMode === "token"
                    ? ["-y", "mcp-remote", url, "--header", "Authorization: Bearer <YOUR_ENDPOINT_TOKEN>"]
                    : ["-y", "mcp-remote", url],
              },
            },
          },
          null,
          2,
        ),
        adk: `from mcp import ClientSession\nfrom mcp.client.streamable_http import streamablehttp_client\n\nasync with streamablehttp_client("${url}") as (read, write, _):\n    async with ClientSession(read, write) as session:\n        await session.initialize()\n        tools = await session.list_tools()\n        print([t.name for t in tools.tools])`,
        langgraph: `from langchain_mcp_adapters.client import MultiServerMCPClient\n\nclient = MultiServerMCPClient({\n    "${epName}": {\n        "url": "${url}",\n        "transport": "streamable_http",\n    }\n})\ntools = await client.get_tools()`,
      }
    : { cursor: "", claude: "", adk: "", langgraph: "" };

  const totalAuthTools = workspace.endpoints.reduce(
    (sum, item) => sum + item.toolIds.length + item.prebuiltToolKeys.length,
    0,
  );
  const canPublish = workspace.endpoints.length > 0 && (draftOrModCount > 0 || workspace.releases.length === 0 || totalAuthTools > 0);

  return (
    <>
      <PageHeader
        title="MCP 端点与发布快照"
        description="按场景拆分多个端点，独立配置鉴权、按数据源分组授权工具与发布不可变快照。"
        actions={
          <Button size="sm" onClick={() => setCreateOpen(true)}>
            <Plus />
            新建端点
          </Button>
        }
      />

      {state.focus && workspace.tools.some((t) => t.id === state.focus) && (
        <div className="mb-4 flex flex-wrap items-center gap-2 rounded-lg border bg-muted/25 px-3.5 py-2 text-[12px]">
          <span className="font-medium">
            快速授权：{workspace.tools.find((t) => t.id === state.focus)?.name}
          </span>
          {workspace.endpoints.map((item) => {
            const added = item.toolIds.includes(state.focus!);
            return (
              <Button
                key={item.id}
                size="xs"
                variant="outline"
                disabled={added}
                onClick={() => {
                  dispatch({ type: "TOGGLE_ENDPOINT_TOOL", endpointId: item.id, toolId: state.focus! });
                  setActiveId(item.id);
                }}
              >
                {added ? "已加入 " : "加入 "}
                {item.name}
              </Button>
            );
          })}
        </div>
      )}

      {workspace.endpoints.length === 0 ? (
        <div className="flex min-h-[240px] flex-col items-center justify-center rounded-xl border bg-card px-6 py-10 text-center">
          <div className="mb-3 flex h-10 w-10 items-center justify-center rounded-xl bg-muted text-muted-foreground">
            <Radio className="h-5 w-5" />
          </div>
          <h2 className="text-[15px] font-semibold text-foreground">还没有 MCP 端点</h2>
          <p className="mt-1 max-w-md text-[13px] leading-[20px] text-muted-foreground">
            创建第一个端点分组后，可按数据源授权工具、签发访问凭据并发布不可变快照供外部 Agent 接入。
          </p>
          <div className="mt-4">
            <Button size="sm" onClick={() => setCreateOpen(true)}>
              <Plus />
              新建第一个端点
            </Button>
          </div>
        </div>
      ) : (
      <div className="grid min-h-[600px] min-w-0 gap-4 xl:grid-cols-[232px_minmax(0,1fr)_292px]">
        {/* Left: Endpoint Group List */}
        <aside className="flex flex-col overflow-hidden rounded-xl border bg-card">
          <div className="flex items-center justify-between border-b px-3.5 py-2.5">
            <span className="text-[12px] font-semibold">端点分组 ({workspace.endpoints.length})</span>
            <button
              onClick={() => setCreateOpen(true)}
              className="rounded p-1 text-muted-foreground hover:bg-muted hover:text-foreground"
              title="新建端点"
            >
              <Plus className="h-3.5 w-3.5" />
            </button>
          </div>
          <div className="flex-1 space-y-1 overflow-y-auto p-2">
            {workspace.endpoints.map((item) => {
              const selected = ep?.id === item.id;
              const count = item.toolIds.length + item.prebuiltToolKeys.length;
              return (
                <button
                  key={item.id}
                  onClick={() => setActiveId(item.id)}
                  className={cn(
                    "w-full rounded-lg border px-2.5 py-2 text-left transition-colors",
                    selected
                      ? "border-teal-600/40 bg-teal-600/8"
                      : "border-transparent hover:bg-muted/60",
                  )}
                >
                  <div className="flex items-center gap-1.5">
                    <Radio
                      className={cn(
                        "h-3.5 w-3.5 shrink-0",
                        selected ? "text-teal-600" : "text-muted-foreground",
                      )}
                    />
                    <span className="min-w-0 flex-1 truncate text-[13px] font-medium">{item.name}</span>
                  </div>
                  <div className="mt-1 flex items-center justify-between text-[12px] text-muted-foreground tabular-nums">
                    <span className="truncate">{item.slug}</span>
                    <span className="shrink-0">{count} 工具</span>
                  </div>
                </button>
              );
            })}
          </div>
        </aside>

        {/* Center: Active Endpoint Tabbed Editor */}
        {ep ? (
          <section className="flex min-w-0 flex-col overflow-hidden rounded-xl border bg-card">
            <div className="flex flex-wrap items-center justify-between gap-2 border-b px-4 py-3">
              <div className="min-w-0">
                <div className="flex flex-wrap items-center gap-2">
                  <h2 className="truncate text-[15px] font-semibold">{ep.name}</h2>
                  <Badge variant="outline" className="font-mono text-[11.5px] tabular-nums">{ep.publishedVersion}</Badge>
                  <Badge variant="secondary" className="tabular-nums">
                    {totalToolCount} 工具
                  </Badge>
                </div>
                <p className="mt-0.5 truncate text-[12px] text-muted-foreground">{ep.description}</p>
              </div>
              <div className="text-right text-[12px] text-muted-foreground tabular-nums">
                <div>{ep.callsToday.toLocaleString()} 次/今日</div>
                <div className="text-[12px]">平均 {ep.avgLatencyMs} ms</div>
              </div>
            </div>

            <Tabs key={ep.id} defaultValue="tools" className="flex min-w-0 flex-1 flex-col">
              <div className="border-b px-4">
                <TabsList variant="line" className="h-10 gap-4">
                  <TabsTrigger value="config">基本配置</TabsTrigger>
                  <TabsTrigger value="tools">工具授权 ({totalToolCount})</TabsTrigger>
                  <TabsTrigger value="tokens">访问凭据 ({ep.tokens.length})</TabsTrigger>
                </TabsList>
              </div>

              {/* Tab 1: Basic Config */}
              <TabsContent value="config" className="space-y-4 p-4">
                <div className="grid gap-4 sm:grid-cols-2">
                  <div className="space-y-1.5">
                    <Label className="text-[12px]">端点标识（Slug）</Label>
                    <Input value={ep.slug} disabled />
                  </div>
                  <div className="space-y-1.5">
                    <Label className="text-[12px]">访问鉴权方式</Label>
                    <Select
                      value={ep.authMode}
                      onValueChange={(v) => {
                        dispatch({
                          type: "SET_ENDPOINT_AUTH",
                          endpointId: ep.id,
                          authMode: v as "token" | "none",
                        });
                        if (!production)
                          toast.info(
                            `鉴权已切换为：${v === "token" ? "Bearer Token" : "公开访问（无鉴权）"}`,
                          );
                      }}
                    >
                      <SelectTrigger className="w-full">
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        <SelectItem value="token">Bearer Token 鉴权（推荐）</SelectItem>
                        <SelectItem value="none">公开访问（无需凭据）</SelectItem>
                      </SelectContent>
                    </Select>
                  </div>
                </div>

                {ep.authMode === "none" && (
                  <div className="flex items-center gap-2 rounded-lg border border-amber-500/30 bg-amber-500/10 px-3 py-2 text-[12px] text-amber-800 dark:text-amber-300">
                    <ShieldAlert className="h-4 w-4 shrink-0" />
                    当前为无鉴权模式（none），请仅在受信任内网或 VPC 边界内使用。
                  </div>
                )}

                <div className="space-y-1.5">
                  <Label className="text-[12px]">展示名称</Label>
                  <Input
                    value={ep.name}
                    onChange={(e) =>
                      dispatch({ type: "UPSERT_ENDPOINT", endpoint: { ...ep, name: e.target.value } })
                    }
                  />
                </div>

                <div className="space-y-1.5">
                  <Label className="text-[12px]">服务说明</Label>
                  <Input
                    value={ep.description}
                    onChange={(e) =>
                      dispatch({
                        type: "UPSERT_ENDPOINT",
                        endpoint: { ...ep, description: e.target.value },
                      })
                    }
                  />
                </div>

                {/* MCP Apps */}
                {production ? (
                  <div className="rounded-lg border bg-muted/20 px-3 py-2.5 text-[12px] text-muted-foreground">
                    MCP Apps 交互视图尚未接入生产 API，当前已禁用。
                  </div>
                ) : (
                <div className="space-y-2 border-t pt-4">
                  <div className="flex items-center justify-between">
                    <Label className="text-[12px]">关联 MCP Apps ({ep.appIds.length})</Label>
                    <span className="text-[12px] text-muted-foreground">随此端点暴露的交互界面资源</span>
                  </div>
                  <div className="divide-y rounded-lg border">
                    {workspace.apps.map((app) => (
                      <label
                        key={app.id}
                        className="flex cursor-pointer items-center justify-between gap-3 px-3 py-2.5 text-[12px] hover:bg-muted/30"
                      >
                        <span className="flex min-w-0 items-center gap-2.5">
                          <Checkbox
                            checked={ep.appIds.includes(app.id)}
                            onCheckedChange={() =>
                              dispatch({ type: "TOGGLE_ENDPOINT_APP", endpointId: ep.id, appId: app.id })
                            }
                          />
                          <span className="truncate font-medium">{app.name}</span>
                        </span>
                        <span className="truncate text-[12px] text-muted-foreground">{app.uri}</span>
                      </label>
                    ))}
                    {!workspace.apps.length && (
                      <div className="px-3 py-4 text-center text-[12px] text-muted-foreground">
                        暂无 MCP App 资源
                      </div>
                    )}
                  </div>
                </div>
                )}

                {workspace.endpoints.length > 1 && (
                  <div className="border-t pt-4">
                    <Button
                      variant="destructive"
                      size="sm"
                      onClick={() => {
                        if (!confirm(`确认删除端点「${ep.name}」？`)) return;
                        dispatch({ type: "DELETE_ENDPOINT", endpointId: ep.id });
                        if (!production) toast.info(`已删除端点「${ep.name}」`);
                      }}
                    >
                      <Trash2 />
                      删除此端点
                    </Button>
                  </div>
                )}
              </TabsContent>

              {/* Tab 2: 先选数据源，再授权该数据源下的工具 */}
              <TabsContent value="tools" className="space-y-4 p-4">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div>
                    <div className="text-[13px] font-semibold">按数据源授权工具</div>
                    <p className="text-[12px] text-muted-foreground">
                      先在左侧选择数据源，再勾选其下的自定义工具与预置只读工具；预置 SQL 工具会绑定明确的执行数据库。
                    </p>
                  </div>
                  <div className="flex items-center gap-2">
                    <Badge variant="secondary" className="tabular-nums font-normal">
                      已授权 {totalToolCount} 个工具
                    </Badge>
                    <Badge variant="outline" className="tabular-nums font-normal">
                      预估上下文 ~{estTokens.toLocaleString()} tokens
                    </Badge>
                  </div>
                </div>

                <div className="grid min-h-[460px] gap-4 lg:grid-cols-[248px_minmax(0,1fr)]">
                  {/* 左：数据源列表 */}
                  <aside className="flex min-h-0 flex-col overflow-hidden rounded-xl border bg-muted/10">
                    <div className="relative border-b p-2.5">
                      <Search className="pointer-events-none absolute top-1/2 left-5 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />
                      <Input
                        className="h-8 pl-8 text-2xs"
                        placeholder="搜索数据源"
                        value={connSearch}
                        onChange={(e) => setConnSearch(e.target.value)}
                      />
                    </div>
                    <div className="flex-1 space-y-1 overflow-y-auto p-2">
                      {visibleGroups.map((g) => {
                        const active = g.conn.id === effectiveConnId;
                        const selectedCount = selectedInGroup(g);
                        const total = g.customTools.length + g.prebuilt.length;
                        return (
                          <button
                            key={g.conn.id}
                            type="button"
                            onClick={() => {
                              setSelectedConnId(g.conn.id);
                              setToolSearch("");
                            }}
                            className={cn(
                              "flex w-full items-center gap-2 rounded-lg border px-2.5 py-2 text-left transition-colors",
                              active
                                ? "border-teal-600/35 bg-teal-600/8"
                                : "border-transparent hover:bg-muted/50",
                            )}
                          >
                            <DbIcon kind={g.conn.kind} size="xs" />
                            <span className="min-w-0 flex-1">
                              <span className="block truncate font-mono text-[12px] font-medium">
                                {g.conn.name}
                              </span>
                              <span className="block truncate text-[11.5px] text-muted-foreground">
                                {g.conn.role === "destination" ? "平台存储" : "直连数据源"}
                                {g.conn.database ? ` · ${g.conn.database}` : ""}
                              </span>
                            </span>
                            <Badge
                              variant={selectedCount > 0 ? "secondary" : "outline"}
                              className="h-5 min-w-5 justify-center px-1.5 text-3xs tabular-nums"
                            >
                              {selectedCount}/{total}
                            </Badge>
                          </button>
                        );
                      })}
                      {!visibleGroups.length && (
                        <p className="px-2 py-6 text-center text-[12px] text-muted-foreground">
                          未匹配的数据源
                        </p>
                      )}
                    </div>
                  </aside>

                  {/* 右：当前数据源的工具 */}
                  <section className="min-w-0 space-y-4 rounded-xl border bg-card p-4">
                    {activeGroup && ep ? (
                      <>
                        <div className="flex flex-wrap items-center justify-between gap-3 border-b pb-3">
                          <div className="flex min-w-0 items-center gap-2.5">
                            <DbIcon kind={activeGroup.conn.kind} size="sm" />
                            <div className="min-w-0">
                              <div className="truncate font-mono text-[13px] font-semibold">
                                {activeGroup.conn.name}
                              </div>
                              <div className="truncate text-[12px] text-muted-foreground">
                                {activeGroup.conn.endpointLabel}
                                {activeGroup.conn.database
                                  ? ` · 默认库 ${activeGroup.conn.database}`
                                  : ""}
                              </div>
                            </div>
                          </div>
                          <div className="relative w-full max-w-60">
                            <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />
                            <Input
                              className="h-8 pl-8 text-2xs"
                              placeholder="搜索当前数据源的工具"
                              value={toolSearch}
                              onChange={(e) => setToolSearch(e.target.value)}
                            />
                          </div>
                        </div>

                        {/* 自定义工具 */}
                        <div className="space-y-2">
                          <div className="flex items-center justify-between">
                            <span className="text-[12px] font-semibold">
                              自定义工具 ({activeCustomTools.length})
                            </span>
                            <span className="text-[12px] text-muted-foreground">
                              来自「工具开发」的发布 / 草稿工具
                            </span>
                          </div>
                          {activeCustomTools.length ? (
                            <div className="divide-y overflow-hidden rounded-lg border">
                              {activeCustomTools.map((t) => {
                                const checked = ep.toolIds.includes(t.id);
                                const db = activeGroup.conn.database;
                                return (
                                  <label
                                    key={t.id}
                                    className="flex cursor-pointer items-center justify-between gap-3 px-3.5 py-2.5 hover:bg-muted/20"
                                  >
                                    <span className="flex min-w-0 items-center gap-2.5">
                                      <Checkbox
                                        checked={checked}
                                        onCheckedChange={() =>
                                          dispatch({
                                            type: "TOGGLE_ENDPOINT_TOOL",
                                            endpointId: ep.id,
                                            toolId: t.id,
                                          })
                                        }
                                      />
                                      <span className="min-w-0">
                                        <span className="block truncate font-mono text-[12px] font-medium">
                                          {t.name}
                                        </span>
                                        <span className="block truncate text-[12px] text-muted-foreground">
                                          {t.description}
                                        </span>
                                      </span>
                                    </span>
                                    <span className="flex shrink-0 items-center gap-1.5">
                                      {t.kind === "sql" && activeGroup.conn.role === "source" && (
                                        <Badge variant="outline" className="text-[11.5px] font-normal">
                                          落库 {db || "未配置"}
                                        </Badge>
                                      )}
                                    </span>
                                  </label>
                                );
                              })}
                            </div>
                          ) : (
                            <p className="rounded-lg border border-dashed py-4 text-center text-[12px] text-muted-foreground">
                              该数据源暂无匹配的自定义工具
                            </p>
                          )}
                        </div>

                        {/* 预置只读工具（绑定当前数据源） */}
                        {production && (
                          <div className="rounded-lg border bg-muted/20 px-3 py-2.5 text-[12px] text-muted-foreground">
                            预置工具包尚未接入生产 API，当前仅支持上方自定义工具授权。
                          </div>
                        )}
                        {!production && (
                        <div className="space-y-2 border-t pt-3">
                          <div className="flex flex-wrap items-center justify-between gap-2">
                            <span className="text-[12px] font-semibold">
                              预置只读工具 ({activePrebuilt.length}) · 绑定当前数据源
                            </span>
                            {activePrebuiltDb && (
                              <span className="text-[12px] text-muted-foreground">
                                SQL 执行落库 ·{" "}
                                <span className="font-mono text-foreground/80">{activePrebuiltDb}</span>
                              </span>
                            )}
                          </div>
                          {activePrebuilt.length ? (
                            <div className="divide-y overflow-hidden rounded-lg border">
                              {activePrebuilt.map((pt) => {
                                const scopedKey = `${activeGroup.conn.id}::${pt.key}`;
                                const checked = ep.prebuiltToolKeys.includes(scopedKey);
                                const db = activePrebuiltDb;
                                return (
                                  <label
                                    key={scopedKey}
                                    className="flex cursor-pointer items-center justify-between gap-3 px-3.5 py-2.5 hover:bg-muted/20"
                                  >
                                    <span className="flex min-w-0 items-center gap-2.5">
                                      <Checkbox
                                        checked={checked}
                                        disabled={production}
                                        onCheckedChange={() =>
                                          dispatch({
                                            type: "TOGGLE_ENDPOINT_PREBUILT",
                                            endpointId: ep.id,
                                            key: scopedKey,
                                          })
                                        }
                                      />
                                      <span className="min-w-0">
                                        <span className="block truncate font-mono text-[12px] font-medium">
                                          {pt.name}
                                        </span>
                                        <span className="block truncate text-[12px] text-muted-foreground">
                                          {pt.description}
                                        </span>
                                      </span>
                                    </span>
                                    <span className="flex shrink-0 items-center gap-1.5">
                                      {pt.requiresDatabase && (
                                        <Badge variant="outline" className="text-[11.5px] font-normal">
                                          落库 {db || "未配置"}
                                        </Badge>
                                      )}
                                    </span>
                                  </label>
                                );
                              })}
                            </div>
                          ) : (
                            <p className="rounded-lg border border-dashed py-4 text-center text-[12px] text-muted-foreground">
                              该数据源暂无匹配的预置只读工具
                            </p>
                          )}
                        </div>
                        )}
                      </>
                    ) : (
                      <p className="py-16 text-center text-[12px] text-muted-foreground">
                        暂无可授权的数据源
                      </p>
                    )}
                  </section>
                </div>
              </TabsContent>

              {/* Tab 3: Tokens */}
              <TabsContent value="tokens" className="space-y-4 p-4">
                <div className="flex flex-wrap items-center gap-2">
                  <Input
                    value={tokenLabel}
                    onChange={(e) => setTokenLabel(e.target.value)}
                    placeholder="凭据备注（如 Claude Desktop）"
                    className="max-w-xs"
                  />
                  <Button
                    size="sm"
                    onClick={() => {
                      dispatch({
                        type: "ISSUE_ENDPOINT_TOKEN",
                        endpointId: ep.id,
                        label: tokenLabel.trim() || "token",
                      });
                      if (!production) toast.success(`已签发新 Token：${tokenLabel}`);
                    }}
                  >
                    <KeyRound />
                    签发新 Token
                  </Button>
                </div>

                {issuedToken?.endpointId === ep.id && (
                  <div className="space-y-2 rounded-lg border border-teal-600/35 bg-teal-600/6 p-3">
                    <div className="flex flex-wrap items-center justify-between gap-2 text-[12px] font-medium">
                      <span>新签发凭据 · {issuedToken.label}（仅显示一次，请立即保存）</span>
                      <div className="flex items-center gap-1.5">
                        <CopyButton text={issuedToken.token} label="端点 Token" size="xs" />
                        <Button size="xs" variant="ghost" onClick={clearIssuedToken}>
                          清除
                        </Button>
                      </div>
                    </div>
                    <code className="block break-all rounded border bg-background/70 px-2.5 py-2 font-mono text-[12px]">{issuedToken.token}</code>
                    <p className="text-[12px] text-muted-foreground">
                      客户端请求头：Authorization: Bearer &lt;Token&gt;；与 workspace API Key 相互隔离，仅用于该端点。
                    </p>
                  </div>
                )}

                <div className="overflow-x-auto rounded-lg border">
                  <Table>
                    <TableHeader className="bg-muted/30">
                      <TableRow className="hover:bg-muted/30">
                        <TableHead>名称 / 前缀</TableHead>
                        <TableHead>最近使用</TableHead>
                        <TableHead>状态</TableHead>
                        <TableHead className="text-right">操作</TableHead>
                      </TableRow>
                    </TableHeader>
                    <TableBody>
                      {ep.tokens.map((tk) => (
                        <TableRow key={tk.id}>
                          <TableCell>
                            <div className={cn("font-medium", tk.revoked && "line-through text-muted-foreground")}>
                              {tk.label}
                            </div>
                            <div className="font-mono text-[11.5px] text-muted-foreground tabular-nums">{tk.prefix}</div>
                          </TableCell>
                          <TableCell className="text-[12px] text-muted-foreground">{tk.lastUsedAt}</TableCell>
                          <TableCell>
                            <Badge variant={tk.revoked ? "destructive" : "secondary"}>
                              {tk.revoked ? "已吊销" : "有效"}
                            </Badge>
                          </TableCell>
                          <TableCell className="text-right">
                            {!tk.revoked && (
                              <Button
                                size="xs"
                                variant="ghost"
                                onClick={() => {
                                  dispatch({
                                    type: "REVOKE_ENDPOINT_TOKEN",
                                    endpointId: ep.id,
                                    tokenId: tk.id,
                                  });
                                  if (!production) toast.info(`已吊销凭据「${tk.label}」`);
                                }}
                              >
                                吊销
                              </Button>
                            )}
                          </TableCell>
                        </TableRow>
                      ))}
                      {!ep.tokens.length && (
                        <TableRow>
                          <TableCell colSpan={4} className="py-6 text-center text-[12px] text-muted-foreground">
                            尚未签发访问凭据
                          </TableCell>
                        </TableRow>
                      )}
                    </TableBody>
                  </Table>
                </div>
              </TabsContent>
            </Tabs>
          </section>
        ) : (
          <div className="flex items-center justify-center rounded-xl border bg-card p-12 text-[13px] text-muted-foreground">
            请新建或选择一个端点
          </div>
        )}

        {/* Right: Access Info + Publish Snapshots */}
        <aside className="space-y-4">
          {ep && (
            <section className="space-y-3 rounded-xl border bg-card p-4">
              <div className="text-[13px] font-semibold">接入信息</div>
              <div className="flex items-center gap-1.5 rounded-lg border bg-muted/30 px-2.5 py-1.5">
                <code className="min-w-0 flex-1 truncate font-mono text-[12px]">{url}</code>
                <button
                  onClick={() => copyText(url, "端点地址")}
                  className="shrink-0 rounded p-1 text-muted-foreground hover:bg-muted hover:text-foreground"
                  title="复制地址"
                >
                  <Copy className="h-3.5 w-3.5" />
                </button>
              </div>

              <Tabs value={clientTab} onValueChange={(v) => setClientTab(v as typeof clientTab)}>
                <TabsList className="grid h-7 w-full grid-cols-4">
                  <TabsTrigger value="cursor" className="text-[12px]">Cursor</TabsTrigger>
                  <TabsTrigger value="claude" className="text-[12px]">Claude</TabsTrigger>
                  <TabsTrigger value="adk" className="text-[12px]">ADK</TabsTrigger>
                  <TabsTrigger value="langgraph" className="text-[12px]">LangGraph</TabsTrigger>
                </TabsList>
              </Tabs>
              <pre className="max-h-40 overflow-auto rounded-lg border bg-muted/25 p-2.5 font-mono text-[12px] leading-relaxed">
                {clientSnippets[clientTab]}
              </pre>
              <CopyButton text={clientSnippets[clientTab]} label="复制接入配置" size="xs" />

              {totalToolCount > 0 && (
                <div className="space-y-1.5 border-t pt-3">
                  <div className="text-[12px] font-medium text-muted-foreground">
                    已授权工具 · {totalToolCount}
                  </div>
                  <div className="flex max-h-48 flex-wrap gap-1 overflow-y-auto">
                    {ep.toolIds.map((tid) => {
                      const t = workspace.tools.find((x) => x.id === tid);
                      if (!t) return null;
                      return (
                        <Badge key={tid} variant="secondary" className="gap-1 pr-1 font-normal">
                          <span className="max-w-36 truncate">{t.name}</span>
                          <button
                            onClick={() =>
                              dispatch({ type: "TOGGLE_ENDPOINT_TOOL", endpointId: ep.id, toolId: tid })
                            }
                            aria-label={`移除 ${t.name}`}
                          >
                            <X className="h-2.5 w-2.5" />
                          </button>
                        </Badge>
                      );
                    })}
                    {ep.prebuiltToolKeys.map((pkey) => {
                      const [connId, baseKey] = pkey.split("::");
                      const p = PREBUILT_TOOL_OPTIONS.find((x) => x.key === baseKey);
                      if (!p) return null;
                      const conn = workspace.connections.find((c) => c.id === connId);
                      const db = p.requiresDatabase
                        ? conn?.database || (conn?.kind === "duckdb" ? conn.schema || "main" : "")
                        : undefined;
                      const label = `${p.name}${conn ? " · " + conn.name : ""}${p.requiresDatabase && db ? " / " + db : ""}`;
                      return (
                        <Badge key={pkey} variant="outline" className="gap-1 pr-1 font-normal">
                          <span className="max-w-64 truncate" title={label}>{label}</span>
                          <button
                            onClick={() =>
                              dispatch({ type: "TOGGLE_ENDPOINT_PREBUILT", endpointId: ep.id, key: pkey })
                            }
                            aria-label={`移除 ${p.name}`}
                          >
                            <X className="h-2.5 w-2.5" />
                          </button>
                        </Badge>
                      );
                    })}
                  </div>
                </div>
              )}
            </section>
          )}

          {/* Publish */}
          <section className="space-y-3 rounded-xl border bg-card p-4">
            <div className="space-y-0.5">
              <div className="flex items-center gap-1.5 text-[13px] font-semibold">
                <Rocket className="h-3.5 w-3.5" />
                发布不可变快照
              </div>
              <p className="text-[12px] text-muted-foreground">
                {production
                ? `当前有 ${draftOrModCount} 个草稿/修改工具；发布将固定工具版本、参数契约与数据资产版本，并立即切换新会话运行时。`
                : `当前有 ${draftOrModCount} 个草稿/修改工具；发布前客户端继续使用旧快照。`}
              </p>
            </div>
            <Input
              value={releaseNote}
              onChange={(e) => setReleaseNote(e.target.value)}
              placeholder="填写本次发布说明"
            />
            <Button
              size="sm"
              className="w-full"
              disabled={publishing || !canPublish}
              onClick={() => {
                if (publishing) return;
                const summary = releaseNote.trim() || "手动发布更新";
                if (
                  production &&
                  !confirm(
                    `确认发布新快照？\n\n• 影响端点：${workspace.endpoints.length} 个\n• 已授权工具总数：${totalAuthTools} 个\n• 草稿/待发布修改工具：${draftOrModCount} 个\n• 发布说明：${summary}\n\n发布后新会话将立即切换到此不可变快照。`,
                  )
                ) {
                  return;
                }
                setPublishing(true);
                try {
                  dispatch({ type: "PUBLISH_RELEASE", summary });
                  if (!production) toast.success("已发布本地模拟版本");
                } finally {
                  window.setTimeout(() => setPublishing(false), 600);
                }
              }}
            >
              <ShieldCheck />
              {publishing ? "发布中…" : "发布新版本"}
            </Button>
          </section>

          {/* Releases */}
          <section className="space-y-2.5 rounded-xl border bg-card p-4">
            <div className="flex items-center gap-1.5 text-[13px] font-semibold">
              <History className="h-3.5 w-3.5" />
              历史版本与回滚
            </div>
            <div className="space-y-2">
              {workspace.releases.length === 0 && (
                <p className="py-2 text-[12px] text-muted-foreground">暂无已发布版本</p>
              )}
              {workspace.releases.map((r) => (
                <div key={r.id} className="space-y-1 rounded-lg border p-2.5">
                  <div className="flex items-center justify-between">
                    <span className="text-[12px] font-semibold">{r.version}</span>
                    {r.isCurrent ? (
                      <Badge>当前线上</Badge>
                    ) : (
                      <Button
                        size="xs"
                        variant="outline"
                        onClick={() => {
                          if (!production && !r.snapshot) return toast.info("历史演示版本无数据快照");
                          if (!confirm("回滚将恢复当时的工具、端点与视图配置，确认继续？")) return;
                          dispatch({ type: "ROLLBACK_RELEASE", releaseId: r.id });
                          if (!production) toast.info(`已回滚至快照 ${r.version}`);
                        }}
                      >
                        <RotateCcw />
                        回滚
                      </Button>
                    )}
                  </div>
                  <p className="text-[12px] text-muted-foreground">{r.summary}</p>
                  <div className="text-[12px] text-muted-foreground tabular-nums">
                    {r.author} · {r.createdAt} · {r.toolCount} 工具
                  </div>
                </div>
              ))}
            </div>
          </section>
        </aside>
      </div>
      )}

      {/* Create Endpoint Dialog */}
      <Dialog open={createOpen} onOpenChange={setCreateOpen}>
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle>新建 MCP 端点分组</DialogTitle>
            <DialogDescription>为不同 Agent 或业务场景创建独立端点与工具白名单。</DialogDescription>
          </DialogHeader>
          <div className="space-y-3 py-1">
            <div className="space-y-1.5">
              <Label className="text-[12px]">端点标识（Slug）</Label>
              <Input
                value={newSlug}
                onChange={(e) => setNewSlug(e.target.value)}
                placeholder="如 inventory-ro"
              />
            </div>
            <div className="space-y-1.5">
              <Label className="text-[12px]">展示名称</Label>
              <Input
                value={newName}
                onChange={(e) => setNewName(e.target.value)}
                placeholder="如 库存查询助手端点"
              />
            </div>
            <div className="space-y-1.5">
              <Label className="text-[12px]">说明</Label>
              <Input
                value={newDesc}
                onChange={(e) => setNewDesc(e.target.value)}
                placeholder="说明该端点服务的客户端或业务场景"
              />
            </div>
          </div>
          <DialogFooter>
            <Button variant="outline" onClick={() => setCreateOpen(false)}>
              取消
            </Button>
            <Button onClick={handleCreateEndpoint}>创建端点</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </>
  );
}
