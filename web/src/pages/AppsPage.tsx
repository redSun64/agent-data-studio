import { useEffect, useState } from "react";
import { AppWindow, Eye, Plus, Save, ShieldCheck, Trash2 } from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Switch } from "@/components/ui/switch";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { CodeEditor } from "@/components/code-editor";
import { CopyButton, PageHeader } from "@/components/studio-bits";
import { useStudio } from "@/lib/store";
import type { McpAppAsset } from "@/types/studio";

export function AppsPage() {
  const { workspace, dispatch } = useStudio();
  const [selectedId, setSelectedId] = useState(workspace.apps[0]?.id || "");
  const [draft, setDraft] = useState<McpAppAsset | null>(workspace.apps[0] || null);

  useEffect(() => {
    const found = workspace.apps.find((a) => a.id === selectedId) || workspace.apps[0] || null;
    setDraft(found);
  }, [selectedId, workspace.id, workspace.apps.length]);

  const handleNew = () => {
    const app: McpAppAsset = {
      id: `app-${Date.now()}`,
      name: "custom-view.html",
      uri: `ui://${workspace.slug}/custom-view`,
      description: "新建单文件 HTML MCP App 交互视图资源。",
      mimeType: "text/html;profile=mcp-app",
      csp: "default-src 'none'; style-src 'unsafe-inline'",
      permissions: "none",
      prefersBorder: true,
      isPrebuilt: false,
      html: `<!doctype html>\n<html lang="zh-CN">\n<head><meta charset="utf-8" /><style>body{margin:0;padding:16px;font-family:sans-serif;color:#18181b}</style></head>\n<body>\n  <h3 style="margin:0 0 8px;font-size:14px">自定义 MCP App 视图</h3>\n  <p style="margin:0;font-size:12px;color:#52525b">可在兼容的 MCP Host（如 Agent）中以沙箱 iframe 渲染。</p>\n</body>\n</html>`,
      updatedAt: "刚刚",
    };
    dispatch({ type: "UPSERT_APP", app });
    setSelectedId(app.id);
    setDraft(app);
    toast.success("已新建 MCP App 资源草稿");
  };

  const handleSave = () => {
    if (!draft) return;
    dispatch({ type: "UPSERT_APP", app: { ...draft, updatedAt: "刚刚" } });
    toast.success(`已保存 MCP App：${draft.uri}`);
  };

  return (
    <div className="space-y-6">
      <PageHeader
        title="MCP App 资源（ui://）"
        description="管理单文件 HTML 交互视图、URI、CSP 沙箱策略与权限，绑定工具后可在 Agent 对话中渲染。"
        actions={
          <Button size="sm" onClick={handleNew}>
            <Plus className="mr-1.5 h-3.5 w-3.5" /> 新建 App 资源
          </Button>
        }
      />

      <div className="grid gap-4 lg:grid-cols-12">
        <div className="lg:col-span-3 space-y-2">
          {workspace.apps.map((app) => {
            const active = draft?.id === app.id;
            return (
              <button
                key={app.id}
                onClick={() => setSelectedId(app.id)}
                className={`w-full rounded-lg border p-3 text-left transition-colors ${
                  active ? "border-primary bg-muted/45" : "hover:bg-muted/25"
                }`}
              >
                <div className="flex items-center justify-between gap-2">
                  <span className="inline-flex items-center gap-1.5 font-mono text-xs font-medium truncate">
                    <AppWindow className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                    {app.name}
                  </span>
                  {app.isPrebuilt && <Badge variant="secondary" className="text-3xs">内置</Badge>}
                </div>
                <div className="mt-1 truncate font-mono text-3xs text-muted-foreground">{app.uri}</div>
                <div className="mt-1 text-3xs text-muted-foreground">更新：{app.updatedAt}</div>
              </button>
            );
          })}
        </div>

        <div className="lg:col-span-9">
          {draft ? (
            <Card>
              <CardHeader className="flex flex-row flex-wrap items-start justify-between gap-2 border-b pb-3">
                <div className="space-y-1">
                  <CardTitle className="flex items-center gap-2 font-mono text-sm">
                    {draft.name}
                    <Badge variant="outline" className="text-3xs font-normal">{draft.mimeType}</Badge>
                  </CardTitle>
                  <CardDescription className="text-2xs">{draft.description}</CardDescription>
                </div>
                <div className="flex items-center gap-2">
                  <CopyButton text={draft.uri} label="复制 URI" size="xs" />
                  {!draft.isPrebuilt && (
                    <Button
                      variant="ghost"
                      size="icon"
                      className="h-7 w-7 text-muted-foreground hover:text-destructive"
                      onClick={() => {
                        dispatch({ type: "DELETE_APP", id: draft.id });
                        toast.info(`已删除 ${draft.name}`);
                      }}
                    >
                      <Trash2 className="h-3.5 w-3.5" />
                    </Button>
                  )}
                  <Button size="sm" className="h-7 gap-1 text-2xs" onClick={handleSave}>
                    <Save className="h-3 w-3" /> 保存资源
                  </Button>
                </div>
              </CardHeader>
              <CardContent className="pt-4 space-y-4">
                <div className="grid gap-3 sm:grid-cols-2">
                  <div className="space-y-1">
                    <Label className="text-2xs">Resource URI</Label>
                    <Input value={draft.uri} onChange={(e) => setDraft({ ...draft, uri: e.target.value })} className="h-8 font-mono text-xs" />
                  </div>
                  <div className="space-y-1">
                    <Label className="text-2xs">文件名（仅限相对 HTML 路径）</Label>
                    <Input value={draft.name} onChange={(e) => setDraft({ ...draft, name: e.target.value })} className="h-8 font-mono text-xs" />
                  </div>
                  <div className="space-y-1">
                    <Label className="flex items-center gap-1 text-2xs">
                      <ShieldCheck className="h-3 w-3 text-emerald-600" /> CSP 沙箱策略
                    </Label>
                    <Input value={draft.csp} onChange={(e) => setDraft({ ...draft, csp: e.target.value })} className="h-8 font-mono text-xs" />
                  </div>
                  <div className="flex items-center justify-between rounded-md border px-3 py-2">
                    <div>
                      <div className="text-2xs font-medium">prefersBorder（显示边框）</div>
                      <div className="text-3xs text-muted-foreground">permissions: {draft.permissions}</div>
                    </div>
                    <Switch checked={draft.prefersBorder} onCheckedChange={(v) => setDraft({ ...draft, prefersBorder: v })} />
                  </div>
                </div>

                <Tabs defaultValue="preview">
                  <TabsList>
                    <TabsTrigger value="preview" className="gap-1.5 text-2xs">
                      <Eye className="h-3 w-3" /> 沙箱预览
                    </TabsTrigger>
                    <TabsTrigger value="html" className="text-2xs">HTML 源码</TabsTrigger>
                  </TabsList>
                  <TabsContent value="preview" className="mt-3">
                    <div className={`overflow-hidden rounded-lg bg-white ${draft.prefersBorder ? "border" : ""}`}>
                      <iframe
                        title={draft.name}
                        sandbox="allow-scripts"
                        srcDoc={draft.html}
                        className="h-[220px] w-full border-0"
                      />
                    </div>
                  </TabsContent>
                  <TabsContent value="html" className="mt-3">
                    <CodeEditor
                      value={draft.html}
                      onChange={(html) => setDraft({ ...draft, html })}
                      language="plaintext"
                      height={260}
                    />
                  </TabsContent>
                </Tabs>
              </CardContent>
            </Card>
          ) : (
            <div className="rounded-lg border border-dashed p-10 text-center text-xs text-muted-foreground">
              暂无 MCP App 资源
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
