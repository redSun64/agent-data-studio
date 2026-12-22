import { useState } from "react";
import {
  AppWindow,
  History,
  KeyRound,
  Package,
  Plus,
  Rocket,
  RotateCcw,
  ShieldAlert,
  ShieldCheck,
} from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { CopyButton, PageHeader, SourceModeBadge } from "@/components/studio-bits";
import { PREBUILT_TOOL_OPTIONS } from "@/data/seed";
import { useStudio } from "@/lib/store";

export function EndpointsPage() {
  const { state, workspace, dispatch } = useStudio();
  const [releaseNote, setReleaseNote] = useState("同步最新草稿工具、预置工具包与 MCP App 资源");
  const [tokenLabel, setTokenLabel] = useState("demo-dev");

  const draftOrModCount = workspace.tools.filter(
    (t) => t.status !== "published" && workspace.endpoints.some((e) => e.toolIds.includes(t.id)),
  ).length;

  return (
    <div className="space-y-6">
      <PageHeader title="MCP 端点与发布快照" description="勾选端点可用的工具与视图，再发布本地快照。" />

      {state.focus && workspace.tools.some((t) => t.id === state.focus) && (
        <div className="line">
          <strong>{workspace.tools.find((t) => t.id === state.focus)?.name}</strong>
          {workspace.endpoints.map((ep) => (
            <Button
              key={ep.id}
              size="sm"
              variant="outline"
              disabled={ep.toolIds.includes(state.focus!)}
              onClick={() =>
                dispatch({ type: "TOGGLE_ENDPOINT_TOOL", endpointId: ep.id, toolId: state.focus! })
              }
            >
              {ep.toolIds.includes(state.focus!) ? "已加入 " : "加入 "}
              {ep.name}
            </Button>
          ))}
        </div>
      )}
      <div className="grid gap-4 lg:grid-cols-3">
        <div className="lg:col-span-2 space-y-4">
          {workspace.endpoints.map((ep) => {
            const url = `http://studio.example.com:8080/mcp/${workspace.slug}/${ep.slug}`;
            const mcpJson = JSON.stringify(
              {
                mcpServers: {
                  [ep.slug]:
                    ep.authMode === "token"
                      ? { url, headers: { Authorization: "Bearer <ENDPOINT_TOKEN>" } }
                      : { url },
                },
              },
              null,
              2,
            );
            return (
              <Card key={ep.id}>
                <CardHeader className="pb-3">
                  <div className="flex flex-wrap items-start justify-between gap-2">
                    <div className="space-y-1">
                      <CardTitle className="flex flex-wrap items-center gap-2 text-sm">
                        {ep.name}
                        <Badge variant="outline" className="font-mono text-3xs">
                          {ep.publishedVersion}
                        </Badge>
                        <Select
                          value={ep.authMode}
                          onValueChange={(v) => {
                            dispatch({
                              type: "SET_ENDPOINT_AUTH",
                              endpointId: ep.id,
                              authMode: v as "token" | "none",
                            });
                            toast.info(
                              `端点鉴权已切换为：${v === "token" ? "Bearer Token" : "无鉴权 (none)"}`,
                            );
                          }}
                        >
                          <SelectTrigger className="h-6 w-[132px] text-3xs">
                            <SelectValue />
                          </SelectTrigger>
                          <SelectContent>
                            <SelectItem value="token" className="text-2xs">
                              Bearer Token
                            </SelectItem>
                            <SelectItem value="none" className="text-2xs">
                              无鉴权 (none)
                            </SelectItem>
                          </SelectContent>
                        </Select>
                      </CardTitle>
                      <CardDescription className="text-2xs">{ep.description}</CardDescription>
                    </div>
                    <div className="text-right font-mono text-3xs text-muted-foreground tabular-nums">
                      {ep.callsToday} 次/今日 · {ep.avgLatencyMs} ms
                    </div>
                  </div>
                </CardHeader>
                <CardContent className="space-y-5">
                  <div className="flex flex-wrap items-center gap-2 rounded-md border bg-muted/40 px-3 py-2">
                    <code className="flex-1 truncate font-mono text-xs">{url}</code>
                    <CopyButton text={url} label="复制 URL" size="xs" />
                    <CopyButton text={mcpJson} label="复制 mcp.json" size="xs" />
                  </div>

                  {ep.authMode === "none" && (
                    <div className="flex items-center gap-2 rounded-md border border-amber-500/30 bg-amber-500/10 px-3 py-2 text-2xs text-amber-700 dark:text-amber-300">
                      <ShieldAlert className="h-4 w-4 shrink-0" />
                      当前为无鉴权模式（none），请仅在受信任内网/VPC 边界内使用。
                    </div>
                  )}

                  {/* 1. Custom Tools */}
                  <div className="space-y-2">
                    <div className="flex items-center justify-between text-2xs font-medium">
                      <span>1. 自定义工具白名单（含直连零 ETL 与分析库）</span>
                      <span className="text-3xs text-muted-foreground tabular-nums">
                        {ep.toolIds.length} / {workspace.tools.length}
                      </span>
                    </div>
                    <div className="grid gap-2 sm:grid-cols-2">
                      {workspace.tools.map((t) => {
                        const checked = ep.toolIds.includes(t.id);
                        return (
                          <label
                            key={t.id}
                            className="flex cursor-pointer items-center gap-2.5 rounded-md border p-2.5 hover:bg-muted/35"
                          >
                            <Checkbox
                              checked={checked}
                              onCheckedChange={() =>
                                dispatch({ type: "TOGGLE_ENDPOINT_TOOL", endpointId: ep.id, toolId: t.id })
                              }
                            />
                            <div className="min-w-0 flex-1">
                              <div className="truncate font-mono text-2xs font-medium">{t.name}</div>
                              <div className="mt-0.5">
                                <SourceModeBadge mode={t.sourceMode} />
                              </div>
                            </div>
                          </label>
                        );
                      })}
                    </div>
                  </div>

                  {/* 2. Built-in Prebuilt Tools */}
                  <div className="space-y-2">
                    <div className="flex items-center gap-1.5 text-2xs font-medium">
                      <Package className="h-3.5 w-3.5 text-muted-foreground" />
                      2. 内置预置工具包（开箱即用的只读元数据/SQL 工具）
                    </div>
                    <div className="grid gap-2 sm:grid-cols-2">
                      {PREBUILT_TOOL_OPTIONS.map((pt) => {
                        const checked = ep.prebuiltToolKeys.includes(pt.key);
                        return (
                          <label
                            key={pt.key}
                            className="flex cursor-pointer items-start gap-2.5 rounded-md border p-2.5 hover:bg-muted/35"
                          >
                            <Checkbox
                              className="mt-0.5"
                              checked={checked}
                              onCheckedChange={() =>
                                dispatch({ type: "TOGGLE_ENDPOINT_PREBUILT", endpointId: ep.id, key: pt.key })
                              }
                            />
                            <div className="min-w-0 flex-1">
                              <div className="flex items-center gap-1.5">
                                <span className="truncate font-mono text-2xs font-medium">{pt.name}</span>
                                <Badge variant="outline" className="text-3xs font-normal uppercase">
                                  {pt.sourceKind}
                                </Badge>
                              </div>
                              <div className="mt-0.5 text-3xs text-muted-foreground">{pt.description}</div>
                            </div>
                          </label>
                        );
                      })}
                    </div>
                  </div>

                  {/* 3. MCP App Resources */}
                  <div className="space-y-2">
                    <div className="flex items-center gap-1.5 text-2xs font-medium">
                      <AppWindow className="h-3.5 w-3.5 text-muted-foreground" />
                      3. 关联 MCP App 资源（ui://）
                    </div>
                    <div className="grid gap-2 sm:grid-cols-2">
                      {workspace.apps.map((app) => {
                        const checked = ep.appIds.includes(app.id);
                        return (
                          <label
                            key={app.id}
                            className="flex cursor-pointer items-center gap-2.5 rounded-md border p-2.5 hover:bg-muted/35"
                          >
                            <Checkbox
                              checked={checked}
                              onCheckedChange={() =>
                                dispatch({ type: "TOGGLE_ENDPOINT_APP", endpointId: ep.id, appId: app.id })
                              }
                            />
                            <div className="min-w-0 flex-1">
                              <div className="truncate font-mono text-2xs font-medium">{app.name}</div>
                              <div className="truncate font-mono text-3xs text-muted-foreground">
                                {app.uri}
                              </div>
                            </div>
                          </label>
                        );
                      })}
                    </div>
                  </div>

                  {/* Tokens */}
                  {ep.authMode === "token" && (
                    <div className="space-y-2 border-t pt-4">
                      <div className="flex flex-wrap items-center justify-between gap-2">
                        <span className="inline-flex items-center gap-1.5 text-2xs font-medium">
                          <KeyRound className="h-3.5 w-3.5" /> 端点专属 Token（与 Admin Session / Control Key
                          分离）
                        </span>
                        <div className="flex items-center gap-1.5">
                          <Input
                            value={tokenLabel}
                            onChange={(e) => setTokenLabel(e.target.value)}
                            placeholder="Token 备注"
                            className="h-7 w-32 text-2xs"
                          />
                          <Button
                            variant="outline"
                            size="sm"
                            className="h-7 gap-1 text-2xs"
                            onClick={() => {
                              dispatch({
                                type: "ISSUE_ENDPOINT_TOKEN",
                                endpointId: ep.id,
                                label: tokenLabel || "token",
                              });
                              toast.success(`已签发新 Token：${tokenLabel}`);
                            }}
                          >
                            <Plus className="h-3 w-3" /> 签发
                          </Button>
                        </div>
                      </div>
                      <div className="divide-y rounded-md border">
                        {ep.tokens.map((tk) => (
                          <div key={tk.id} className="flex items-center justify-between px-3 py-2 text-2xs">
                            <div className="flex items-center gap-2.5">
                              <span
                                className={tk.revoked ? "line-through text-muted-foreground" : "font-medium"}
                              >
                                {tk.label}
                              </span>
                              <code className="font-mono text-3xs text-muted-foreground">{tk.prefix}</code>
                            </div>
                            <div className="flex items-center gap-2">
                              <span className="text-3xs text-muted-foreground">
                                最近使用：{tk.lastUsedAt}
                              </span>
                              {tk.revoked ? (
                                <Badge variant="outline" className="text-3xs">
                                  已撤销
                                </Badge>
                              ) : (
                                <Button
                                  variant="ghost"
                                  size="sm"
                                  className="h-6 px-2 text-3xs text-muted-foreground hover:text-destructive"
                                  onClick={() => {
                                    dispatch({
                                      type: "REVOKE_ENDPOINT_TOKEN",
                                      endpointId: ep.id,
                                      tokenId: tk.id,
                                    });
                                    toast.info(`已撤销 Token：${tk.label}`);
                                  }}
                                >
                                  撤销
                                </Button>
                              )}
                            </div>
                          </div>
                        ))}
                      </div>
                    </div>
                  )}
                </CardContent>
              </Card>
            );
          })}
        </div>

        {/* Publish & Releases */}
        <div className="space-y-4">
          <Card>
            <CardHeader className="pb-3">
              <CardTitle className="flex items-center gap-2 text-sm">
                <Rocket className="h-4 w-4" /> 发布不可变快照
              </CardTitle>
              <CardDescription className="text-2xs">
                当前有 {draftOrModCount} 个草稿/修改工具；发布前客户端继续使用旧快照。
              </CardDescription>
            </CardHeader>
            <CardContent className="space-y-3">
              <Input
                value={releaseNote}
                onChange={(e) => setReleaseNote(e.target.value)}
                placeholder="填写本次发布说明"
                className="text-xs"
              />
              <Button
                className="w-full gap-1.5"
                size="sm"
                onClick={() => {
                  if (state.focus && !workspace.endpoints.some((e) => e.toolIds.includes(state.focus!)))
                    return toast.error("请先将当前工具加入端点");
                  dispatch({ type: "PUBLISH_RELEASE", summary: releaseNote || "手动发布更新" });
                  toast.success("已发布本地模拟版本");
                }}
              >
                <ShieldCheck className="h-3.5 w-3.5" /> 发布新版本
              </Button>
            </CardContent>
          </Card>

          <Card>
            <CardHeader className="pb-3">
              <CardTitle className="flex items-center gap-2 text-sm">
                <History className="h-4 w-4" /> 历史版本与回滚
              </CardTitle>
            </CardHeader>
            <CardContent className="space-y-2.5">
              {workspace.releases.map((r) => (
                <div key={r.id} className="rounded-md border p-3 space-y-1.5">
                  <div className="flex items-center justify-between">
                    <span className="font-mono text-xs font-semibold">{r.version}</span>
                    {r.isCurrent ? (
                      <Badge className="text-3xs">当前线上</Badge>
                    ) : (
                      <Button
                        variant="outline"
                        size="sm"
                        className="h-6 gap-1 px-2 text-3xs"
                        onClick={() => {
                          if (!r.snapshot) return toast.info("历史演示版本无数据快照");
                          if (!confirm("回滚将恢复当时的工具、端点与视图配置，确认继续？")) return;
                          dispatch({ type: "ROLLBACK_RELEASE", releaseId: r.id });
                          toast.info(`已回滚至快照 ${r.version}`);
                        }}
                      >
                        <RotateCcw className="h-3 w-3" /> 回滚
                      </Button>
                    )}
                  </div>
                  <p className="text-2xs text-muted-foreground">{r.summary}</p>
                  <div className="font-mono text-3xs text-muted-foreground">
                    {r.author} · {r.createdAt} · {r.toolCount} 工具
                  </div>
                </div>
              ))}
            </CardContent>
          </Card>
        </div>
      </div>
    </div>
  );
}
