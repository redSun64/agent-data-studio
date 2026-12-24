import { lazy, Suspense } from "react";
const DataStudioPage = lazy(() =>
  import("@/pages/DataStudioPage").then((m) => ({ default: m.DataStudioPage })),
);
const FlowPage = lazy(() => import("@/pages/FlowPage").then((m) => ({ default: m.FlowPage })));
import { ImportPage } from "@/pages/ImportPage";
const OpsPage = lazy(() => import("@/pages/OpsPage").then((m) => ({ default: m.OpsPage })));
import { SettingsPage } from "@/pages/OverviewPage";
import { Settings, Workflow, Clock, ChevronDown } from "lucide-react";
import { Component, useEffect, useState, type ReactNode } from "react";
import {
  Activity,
  AppWindow,
  Bot,
  Database,
  GitBranch,
  Layers,
  LayoutDashboard,
  Moon,
  Radio,
  RotateCcw,
  Search,
  Sun,
  Wrench,
} from "lucide-react";
import { useTheme } from "@/lib/theme";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import {
  Sidebar,
  SidebarContent,
  SidebarFooter,
  SidebarGroup,
  SidebarGroupContent,
  SidebarGroupLabel,
  SidebarHeader,
  SidebarInset,
  SidebarMenu,
  SidebarMenuBadge,
  SidebarMenuButton,
  SidebarMenuItem,
  SidebarProvider,
  SidebarTrigger,
} from "@/components/ui/sidebar";
import { Toaster } from "@/components/ui/sonner";
import { AppearanceMenu } from "@/components/appearance-menu";
import { CommandPalette } from "@/components/command-palette";
import { ChangeRequestsDrawer } from "@/components/change-requests-drawer";
const PipelineWizard = lazy(() =>
  import("@/components/pipeline-wizard").then((m) => ({ default: m.PipelineWizard })),
);
import { StudioProvider, useStudio } from "@/lib/store";
const AgentControlPage = lazy(() =>
  import("@/pages/AgentControlPage").then((m) => ({ default: m.AgentControlPage })),
);
const AppsPage = lazy(() => import("@/pages/AppsPage").then((m) => ({ default: m.AppsPage })));
const ConnectionsPage = lazy(() =>
  import("@/pages/ConnectionsPage").then((m) => ({ default: m.ConnectionsPage })),
);
const EndpointsPage = lazy(() => import("@/pages/EndpointsPage").then((m) => ({ default: m.EndpointsPage })));
const LogsPage = lazy(() => import("@/pages/LogsPage").then((m) => ({ default: m.LogsPage })));
import { OverviewPage } from "@/pages/OverviewPage";
const PipelinesPage = lazy(() => import("@/pages/PipelinesPage").then((m) => ({ default: m.PipelinesPage })));
const ToolsPage = lazy(() => import("@/pages/ToolsPage").then((m) => ({ default: m.ToolsPage })));
const YamlPage = lazy(() => import("@/pages/YamlPage").then((m) => ({ default: m.YamlPage })));
import type { NavPageId, PipelineScenario } from "@/types/studio";

interface NavItem {
  id: NavPageId;
  title: string;
  hint?: string;
  phase?: string;
  icon: React.ComponentType<{ className?: string }>;
}

const TOP_ITEM: NavItem = { id: "overview", title: "工作台", icon: LayoutDashboard };

const NAV_GROUPS: { label: string; items: NavItem[] }[] = [
  {
    label: "数据管理",
    items: [{ id: "connections", title: "数据源", icon: Database }],
  },
  {
    label: "数据开发",
    items: [
      { id: "sql", title: "资产与 SQL", icon: Layers },
      { id: "pipelines", title: "数据集成", icon: GitBranch },
      { id: "flows", title: "工作流", icon: Workflow },
    ],
  },
  {
    label: "任务运维",
    items: [
      { id: "schedule", title: "调度任务", icon: Clock },
      { id: "runs", title: "运行实例", icon: Activity },
    ],
  },
  {
    label: "MCP 服务",
    items: [
      { id: "tools", title: "工具开发", icon: Wrench },
      { id: "apps", title: "交互视图", phase: "后续", icon: AppWindow },
      { id: "endpoints", title: "端点与发布", icon: Radio },
    ],
  },
];

const PHASE_PAGES = new Set<NavPageId>(["apps"]);

function ProductionPlaceholder({ title }: { title: string }) {
  return (
    <div className="mx-auto max-w-2xl rounded-xl border bg-card p-8 text-center">
      <div className="text-[15px] font-semibold">{title} · 尚未接通</div>
      <p className="mt-2 text-[13px] leading-[20px] text-muted-foreground">
        该模块尚未接入生产后端，模拟入口已禁用。
      </p>
    </div>
  );
}
class PageErrorBoundary extends Component<
  { resetKey: string; onReset: () => void; children: ReactNode },
  { error: Error | null }
> {
  state: { error: Error | null } = { error: null };

  static getDerivedStateFromError(error: Error) {
    return { error };
  }

  componentDidUpdate(prevProps: { resetKey: string }) {
    if (prevProps.resetKey !== this.props.resetKey && this.state.error) {
      this.setState({ error: null });
    }
  }

  render() {
    if (this.state.error) {
      return (
        <div className="rounded-lg border border-destructive/30 bg-destructive/5 p-6 space-y-3">
          <div className="text-sm font-semibold">页面渲染出错</div>
          <pre className="overflow-x-auto rounded border bg-background p-3 font-mono text-3xs text-muted-foreground">
            {this.state.error.message}
          </pre>
          <Button size="sm" variant="outline" onClick={this.props.onReset}>
            重置本地演示数据
          </Button>
        </div>
      );
    }
    return this.props.children;
  }
}

function StudioShell() {
  const { state, workspace, dispatch, pendingCrCount, production, sseStatus, lastSyncedAt, refreshWorkspace } = useStudio();
  const { resolvedTheme, setTheme } = useTheme();
  const [hidden, hide] = useState<string[]>([]);
  const [wizardOpen, setWizardOpen] = useState(false);
  const [wizardScenario, setWizardScenario] = useState<PipelineScenario>("cdc_database");
  const [paletteOpen, setPaletteOpen] = useState(false);

  const activeNavMeta = (() => {
    if (state.activePage === "overview") return { group: "", title: "工作台" };
    if (state.activePage === "import") return { group: "数据开发", title: "导入文件" };
    if (state.activePage === "assets") return { group: "数据开发", title: "资产与 SQL" };
    if (state.activePage === "agent") return { group: "", title: "AI 协同与 Control MCP" };
    if (state.activePage === "yaml") return { group: "", title: "YAML 配置" };
    if (state.activePage === "logs") return { group: "", title: "运行日志与审计" };
    if (state.activePage === "settings") return { group: "", title: "工作空间设置" };
    for (const g of NAV_GROUPS) {
      const hit = g.items.find((i) => i.id === state.activePage);
      if (hit) return { group: g.label, title: hit.title };
    }
    return { group: "", title: "" };
  })();
  const isMac = typeof navigator !== "undefined" && /Mac|iPhone|iPad/i.test(navigator.platform);

  const openWizard = (scenario: PipelineScenario = "cdc_database") => {
    if (scenario === "file_import") {
      dispatch({ type: "SET_PAGE", page: "import" });
      return;
    }
    if (production) {
      return;
    }
    setWizardScenario(scenario);
    setWizardOpen(true);
  };

  useEffect(() => {
    if (state.activePage === "pipelines" && state.focus?.startsWith("sync/"))
      openWizard("single_table_batch");
    window.scrollTo({ top: 0, behavior: "instant" });
  }, [state.activePage, state.activeWorkspaceId]);

  const renderPage = () => {
    if (production && PHASE_PAGES.has(state.activePage)) {
      return <ProductionPlaceholder title={NAV_GROUPS.flatMap((g) => g.items).find((i) => i.id === state.activePage)?.title ?? "该模块"} />;
    }
    switch (state.activePage) {
      case "overview":
        return <OverviewPage />;
      case "sql":
        return <DataStudioPage defaultTab="sql" />;
      case "flows":
        return <FlowPage />;
      case "runs":
      case "schedule":
        return <OpsPage />;
      case "settings":
        return <SettingsPage />;
      case "import":
        return <ImportPage />;
      case "connections":
        return <ConnectionsPage />;
      case "pipelines":
        return <PipelinesPage onOpenWizard={openWizard} />;
      case "assets":
        return <DataStudioPage defaultTab="overview" />;
      case "tools":
        return <ToolsPage />;
      case "apps":
        return <AppsPage />;
      case "endpoints":
        return <EndpointsPage />;
      case "yaml":
        return <YamlPage />;
      case "agent":
        return <AgentControlPage />;
      case "logs":
        return <LogsPage />;
    }
  };

  return (
    <SidebarProvider>
      <Sidebar collapsible="icon">
        <SidebarHeader className="border-b px-3 py-3">
          <div className="flex items-center gap-2.5 group-data-[collapsible=icon]:justify-center">
            <div className="flex h-7 w-7 shrink-0 items-center justify-center rounded-md bg-primary text-primary-foreground">
              <Database className="h-3.5 w-3.5" />
            </div>
            <div className="min-w-0 group-data-[collapsible=icon]:hidden">
              <div className="truncate text-[13px] font-semibold tracking-[-0.01em]">Agent Data Studio</div>
              <div className="text-[12px] text-muted-foreground">数据与 MCP 工作台</div>
            </div>
          </div>

          <div className="mt-3 group-data-[collapsible=icon]:hidden">
            <Select
              value={workspace.id}
              onValueChange={(id) => {
                if (id === workspace.id) return;
                dispatch({ type: "SET_WORKSPACE", workspaceId: id });
              }}
            >
              <SelectTrigger className="h-8 w-full text-[12px]">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {state.workspaces.map((ws) => (
                  <SelectItem key={ws.id} value={ws.id} className="text-[12px]">
                    {ws.name}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
        </SidebarHeader>

        <SidebarContent className="gap-1 pt-2">
          <SidebarGroup className="py-1">
            <SidebarGroupContent>
              <SidebarMenu>
                <SidebarMenuItem>
                  <SidebarMenuButton
                    isActive={state.activePage === TOP_ITEM.id}
                    tooltip={TOP_ITEM.title}
                    className="text-[13.5px] leading-[20px] font-normal data-[active=true]:font-medium"
                    onClick={() => dispatch({ type: "SET_PAGE", page: TOP_ITEM.id })}
                  >
                    <TOP_ITEM.icon className="h-4 w-4" />
                    <span>{TOP_ITEM.title}</span>
                  </SidebarMenuButton>
                </SidebarMenuItem>
              </SidebarMenu>
            </SidebarGroupContent>
          </SidebarGroup>

          {NAV_GROUPS.map((group) => (
            <SidebarGroup key={group.label} className="py-0">
              <SidebarGroupLabel className="text-[11.5px] leading-[16px] font-medium tracking-[0.04em] text-muted-foreground">
                <button
                  className="flex w-full justify-between items-center"
                  onClick={() =>
                    hide(
                      hidden.includes(group.label)
                        ? hidden.filter((x) => x !== group.label)
                        : [...hidden, group.label],
                    )
                  }
                >
                  {group.label}
                  <ChevronDown size={12} className={hidden.includes(group.label) ? "-rotate-90" : ""} />
                </button>
              </SidebarGroupLabel>
              <SidebarGroupContent>
                <SidebarMenu>
                  {!hidden.includes(group.label) &&
                    group.items
                      .filter((item) => !(production && Boolean(item.phase)))
                      .map((item) => {
                      const Icon = item.icon;
                      const disabled = production && Boolean(item.phase);
                      const active =
                        !disabled &&
                        (state.activePage === item.id ||
                          (state.activePage === "import" && item.id === "sql") ||
                          (state.activePage === "assets" && item.id === "sql"));
                      const dlqTotal = production ? 0 : workspace.dlqRecords.length;
                      return (
                        <SidebarMenuItem key={item.id}>
                          <SidebarMenuButton
                            isActive={active}
                            disabled={disabled}
                            tooltip={disabled ? `${item.title} · ${item.phase}开放（当前已禁用）` : item.hint ? `${item.title} · ${item.hint}` : item.title}
                            className="text-[13.5px] leading-[20px] font-normal data-[active=true]:font-medium disabled:opacity-45"
                            onClick={() => dispatch({ type: "SET_PAGE", page: item.id })}
                          >
                            <Icon className="h-4 w-4" />
                            <span>{item.title}</span>
                          </SidebarMenuButton>
                          {item.id === "pipelines" && dlqTotal > 0 && (
                            <SidebarMenuBadge
                              title={`${dlqTotal} 条死信记录待处理`}
                              className="h-4.5 min-w-4.5 rounded-full bg-amber-500/15 px-1.5 text-3xs font-medium text-amber-700 dark:text-amber-300 tabular-nums"
                            >
                              {dlqTotal}
                            </SidebarMenuBadge>
                          )}
                          {item.id === "agent" && pendingCrCount > 0 && (
                            <SidebarMenuBadge
                              title={`${pendingCrCount} 条待审变更`}
                              className="h-4.5 min-w-4.5 rounded-full bg-muted px-1.5 text-3xs font-medium text-foreground tabular-nums"
                            >
                              {pendingCrCount}
                            </SidebarMenuBadge>
                          )}
                        </SidebarMenuItem>
                      );
                    })}
                </SidebarMenu>
              </SidebarGroupContent>
            </SidebarGroup>
          ))}
        </SidebarContent>

        <SidebarFooter className="border-t p-2">
          <SidebarMenu>
            <SidebarMenuItem>
              <SidebarMenuButton
                isActive={state.activePage === "agent"}
                className="text-[13.5px] leading-[20px] font-normal data-[active=true]:font-medium"
                onClick={() => dispatch({ type: "SET_PAGE", page: "agent" })}
              >
                <Bot />
                <span>AI 协同与 Control MCP</span>
              </SidebarMenuButton>
            </SidebarMenuItem>
            <SidebarMenuItem>
              <SidebarMenuButton
                isActive={state.activePage === "yaml"}
                className="text-[13.5px] leading-[20px] font-normal data-[active=true]:font-medium"
                onClick={() => dispatch({ type: "SET_PAGE", page: "yaml" })}
              >
                <Layers />
                <span>YAML 配置</span>
              </SidebarMenuButton>
            </SidebarMenuItem>
            <SidebarMenuItem>
              <SidebarMenuButton
                isActive={state.activePage === "logs"}
                className="text-[13.5px] leading-[20px] font-normal data-[active=true]:font-medium"
                onClick={() => dispatch({ type: "SET_PAGE", page: "logs" })}
              >
                <Activity />
                <span>运行日志与审计</span>
              </SidebarMenuButton>
            </SidebarMenuItem>
            <SidebarMenuItem>
              <SidebarMenuButton
                isActive={state.activePage === "settings"}
                className="text-[13.5px] leading-[20px] font-normal data-[active=true]:font-medium"
                onClick={() => dispatch({ type: "SET_PAGE", page: "settings" })}
              >
                <Settings />
                <span>工作空间设置</span>
              </SidebarMenuButton>
            </SidebarMenuItem>
          </SidebarMenu>
        </SidebarFooter>
      </Sidebar>

      <SidebarInset className="min-w-0">
        <header className="sticky top-0 z-20 flex h-12 items-center justify-between gap-3 border-b bg-background/95 px-4 backdrop-blur supports-[backdrop-filter]:bg-background/80">
          <div className="flex items-center gap-2.5 min-w-0">
            <SidebarTrigger />
            <span className="truncate text-[12.5px] leading-[18px] text-muted-foreground">
              <span className="font-mono text-foreground/90 tabular-nums">{workspace.slug}</span>
              {activeNavMeta.title && (
                <>
                  <span className="mx-1.5 text-muted-foreground/50">/</span>
                  <span className="text-foreground/75">{activeNavMeta.title}</span>
                </>
              )}
              <span className="hidden lg:inline">{production ? " · 生产" : " · 原型"}</span>
            </span>
            <Badge variant="outline" className="hidden sm:inline-flex font-mono text-[11.5px] font-normal" title="工作空间 Agent 自主权策略（非待审数量）">
              {workspace.autonomyPolicy === "review_required"
                ? "策略：草稿待审"
                : workspace.autonomyPolicy === "safe_auto_apply"
                  ? "策略：受控自动"
                  : "策略：沙箱托管"}
            </Badge>
            {production && sseStatus !== "connected" && (
              <button
                type="button"
                onClick={() => void refreshWorkspace(workspace.id).catch((e) => toast.error(e instanceof Error ? e.message : String(e)))}
                title={lastSyncedAt ? `实时连接中断，上次同步：${new Date(lastSyncedAt).toLocaleTimeString()}，点击手动刷新` : "实时连接重连中，点击手动刷新"}
                className="hidden md:inline-flex items-center gap-1 rounded-full border border-amber-500/35 bg-amber-500/10 px-2 py-0.5 text-[11.5px] font-medium text-amber-700 hover:bg-amber-500/20 dark:text-amber-300"
              >
                <span className="h-1.5 w-1.5 rounded-full bg-amber-500" />
                {sseStatus === "offline" ? "已断开 · 刷新" : "重连中 · 刷新"}
              </button>
            )}
          </div>

          <div className="flex items-center gap-1.5">
            <Button
              variant="outline"
              size="sm"
              className="hidden h-7 gap-2 px-2.5 text-[12px] font-normal text-muted-foreground hover:text-foreground md:inline-flex"
              onClick={() => setPaletteOpen(true)}
              aria-label="打开快速跳转命令面板"
            >
              <Search className="h-3.5 w-3.5" />
              <span>跳转</span>
              <kbd className="ads-kbd ml-1">{isMac ? "⌘K" : "Ctrl K"}</kbd>
            </Button>
            <Button
              variant="ghost"
              size="icon"
              className="h-7 w-7 md:hidden"
              aria-label="打开快速跳转命令面板"
              onClick={() => setPaletteOpen(true)}
            >
              <Search className="h-3.5 w-3.5" />
            </Button>
            <Button
              variant={pendingCrCount > 0 ? "default" : "outline"}
              size="sm"
              className="h-7 gap-1.5 text-[12.5px] tabular-nums"
              onClick={() => dispatch({ type: "SET_CHANGE_DRAWER", open: true })}
            >
              <Bot className="h-3.5 w-3.5" />
              变更队列
              {pendingCrCount > 0 && (
                <span className="rounded bg-background/20 px-1 font-mono text-3xs tabular-nums">
                  {pendingCrCount}
                </span>
              )}
            </Button>

            <AppearanceMenu />

            <Button
              variant="ghost"
              size="icon"
              className="h-7 w-7"
              title="切换亮/暗主题"
              onClick={() => setTheme(resolvedTheme === "dark" ? "light" : "dark")}
            >
              {resolvedTheme === "dark" ? <Sun className="h-3.5 w-3.5" /> : <Moon className="h-3.5 w-3.5" />}
            </Button>

            {!production && (
              <Button
                variant="ghost"
                size="icon"
                className="h-7 w-7"
                title="重置原型演示数据"
                onClick={() => {
                  if (!confirm("清除全部本地原型数据，包括导入文件和工作流？")) return;
                  localStorage.removeItem("agent-data-studio:prototype:v1");
                  localStorage.removeItem("agent-data-studio:prototype:v2");
                  localStorage.removeItem("agent-data-studio:prototype:v3");
                  localStorage.removeItem("agent-data-studio:prototype:v4");
                  localStorage.removeItem("agent-data-studio:prototype:v5");
                  localStorage.removeItem("agent-data-studio:prototype:v6");
                  dispatch({ type: "RESET_DEMO" });
                  toast.success("已重置演示数据");
                }}
              >
                <RotateCcw className="h-3.5 w-3.5" />
              </Button>
            )}
          </div>
        </header>

        <div className="min-w-0 flex-1 p-5 lg:p-6 2xl:px-8 2xl:py-7">
          <div className="mx-auto min-w-0 w-full max-w-[1600px]">
            <PageErrorBoundary
              resetKey={`${workspace.id}:${state.activePage}`}
              onReset={() => {
                localStorage.removeItem("agent-data-studio:prototype:v1");
                localStorage.removeItem("agent-data-studio:prototype:v2");
                localStorage.removeItem("agent-data-studio:prototype:v3");
                localStorage.removeItem("agent-data-studio:prototype:v4");
                localStorage.removeItem("agent-data-studio:prototype:v5");
                localStorage.removeItem("agent-data-studio:prototype:v6");
                dispatch({ type: "RESET_DEMO" });
              }}
            >
              <div key={workspace.id + state.activePage + (state.focus ?? "")} className="ads-page-enter">
                <Suspense fallback={<div className="sub">正在打开…</div>}>{renderPage()}</Suspense>
              </div>
            </PageErrorBoundary>
          </div>
        </div>
      </SidebarInset>

      <CommandPalette open={paletteOpen} onOpenChange={setPaletteOpen} />

      <ChangeRequestsDrawer />
      {wizardOpen && (
        <Suspense fallback={null}>
          <PipelineWizard open initialScenario={wizardScenario} onOpenChange={setWizardOpen} />
        </Suspense>
      )}
      <Toaster position="bottom-right" theme={resolvedTheme} />
    </SidebarProvider>
  );
}

export default function App() {
  return (
    <StudioProvider>
      <StudioShell />
    </StudioProvider>
  );
}
