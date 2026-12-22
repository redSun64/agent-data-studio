import { useMemo, useState } from "react";
import {
  BarChart3,
  BarChartHorizontal,
  Filter,
  Gauge,
  Hash,
  LineChart,
  PieChart,
  ShieldCheck,
  Table2,
  Wrench,
} from "lucide-react";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { CopyButton } from "@/components/studio-bits";
import { Head, useDesk } from "@/components/workbench";
import { APP_PALETTES, compileAppHtml, inferDefaultVisualConfig } from "@/lib/app-template";
import { cn } from "@/lib/utils";
import type { AppChartType, AppPaletteKey } from "@/types/studio";

interface BuiltinComponentDef {
  id: AppChartType;
  group: "趋势与对比" | "占比与转化" | "指标与明细";
  name: string;
  uri: string;
  summary: string;
  bestFor: string;
  icon: React.ComponentType<{ className?: string }>;
}

const BUILTIN_COMPONENTS: BuiltinComponentDef[] = [
  {
    id: "row",
    group: "趋势与对比",
    name: "横向条形排行",
    uri: "ui://builtin/row-chart",
    summary: "带名次徽标、渐变条与占比标签，适合展示门店、商品或部门的 Top N 排名。",
    bestFor: "排行榜 · 维度对比",
    icon: BarChartHorizontal,
  },
  {
    id: "bar",
    group: "趋势与对比",
    name: "渐变柱状图",
    uri: "ui://builtin/bar-chart",
    summary: "含 Y 轴刻度、虚线网格与悬停底色高亮，适合离散类目与周期对比。",
    bestFor: "类目对比 · 区间分布",
    icon: BarChart3,
  },
  {
    id: "line",
    group: "趋势与对比",
    name: "平滑折线图",
    uri: "ui://builtin/line-chart",
    summary: "采用平滑贝塞尔曲线、渐变面积与光环节点，清晰呈现连续时序趋势。",
    bestFor: "时序趋势 · 增长分析",
    icon: LineChart,
  },
  {
    id: "pie",
    group: "占比与转化",
    name: "环形占比图",
    uri: "ui://builtin/pie-chart",
    summary: "居中展示汇总指标，右侧配备色点图例、数值与百分比明细。",
    bestFor: "构成占比 · 结构分析",
    icon: PieChart,
  },
  {
    id: "funnel",
    group: "占比与转化",
    name: "漏斗转化图",
    uri: "ui://builtin/funnel-chart",
    summary: "居中阶梯渐变条搭配相对首层转化率，直观反映阶段衰减。",
    bestFor: "流程转化 · 阶段留存",
    icon: Filter,
  },
  {
    id: "progress",
    group: "占比与转化",
    name: "目标进度卡片",
    uri: "ui://builtin/progress-card",
    summary: "自适应多列卡片布局，展示每项贡献值、占比与柔和进度条。",
    bestFor: "达成进度 · 贡献分布",
    icon: Gauge,
  },
  {
    id: "kpi",
    group: "指标与明细",
    name: "KPI 指标卡",
    uri: "ui://builtin/kpi-card",
    summary: "突出显示核心汇总大数，附带均值/峰值/样本数及高亮峰值迷你柱。",
    bestFor: "核心指标 · 执行概览",
    icon: Hash,
  },
  {
    id: "table",
    group: "指标与明细",
    name: "增强明细表",
    uri: "ui://builtin/data-table",
    summary: "等宽数字对齐，指标列自动叠加柔和内联数据条，支持 NULL 高亮。",
    bestFor: "明细查询 · 数据核对",
    icon: Table2,
  },
];

const GROUPS: BuiltinComponentDef["group"][] = ["趋势与对比", "占比与转化", "指标与明细"];

export function AppsPage() {
  const { w: workspace, dispatch, go } = useDesk();
  const [selectedId, setSelectedId] = useState<AppChartType>("row");
  const [palette, setPalette] = useState<AppPaletteKey>("teal");
  const [sampleAssetId, setSampleAssetId] = useState<string>(
    () =>
      workspace.assets.find((a) => a.origin === "sql_model")?.id ??
      workspace.assets[0]?.id ??
      "",
  );

  const active = BUILTIN_COMPONENTS.find((c) => c.id === selectedId) ?? BUILTIN_COMPONENTS[0];
  const sampleAsset = workspace.assets.find((a) => a.id === sampleAssetId) ?? workspace.assets[0];

  const previewHtml = useMemo(() => {
    const inferred = inferDefaultVisualConfig(sampleAsset);
    return compileAppHtml(
      {
        ...inferred,
        chartType: active.id,
        palette,
        title: sampleAsset?.description || `${active.name}示例`,
        subLabel: sampleAsset ? `示例数据：${sampleAsset.name}` : undefined,
      },
      sampleAsset?.columns ?? [],
      sampleAsset?.sampleRows ?? [],
    );
  }, [active, palette, sampleAsset]);

  const boundTools = workspace.tools.filter(
    (t) => t.hasApp && (t.uiConfig?.chartType === active.id || t.appUri === active.uri),
  );

  return (
    <div className="space-y-5">
      <Head
        title="内置交互组件"
        description="系统托管 8 个安全沙箱 MCP App 组件（不开放用户手写 HTML）。请在「工具开发」调试出真实返回字段后直接绑定。"
      >
        <Button size="sm" onClick={() => go("tools")}>
          <Wrench />
          前往工具开发绑定
        </Button>
      </Head>

      <div className="grid gap-4 lg:grid-cols-[264px_minmax(0,1fr)]">
        {/* Left: Grouped Built-in Component Catalog */}
        <aside className="space-y-4">
          {GROUPS.map((group) => {
            const items = BUILTIN_COMPONENTS.filter((c) => c.group === group);
            return (
              <section key={group} className="space-y-1">
                <div className="flex items-center justify-between px-1.5">
                  <span className="text-[11.5px] font-medium tracking-[0.04em] text-muted-foreground">
                    {group}
                  </span>
                  <span className="text-[11.5px] text-muted-foreground tabular-nums">
                    {items.length}
                  </span>
                </div>
                {items.map((comp) => {
                  const Icon = comp.icon;
                  const isSelected = comp.id === active.id;
                  const count = workspace.tools.filter(
                    (t) => t.hasApp && (t.uiConfig?.chartType === comp.id || t.appUri === comp.uri),
                  ).length;
                  return (
                    <button
                      key={comp.id}
                      onClick={() => setSelectedId(comp.id)}
                      className={cn(
                        "w-full rounded-lg border px-3 py-2 text-left transition-colors",
                        isSelected
                          ? "border-teal-600/60 bg-teal-600/8"
                          : "border-transparent bg-card hover:border-border hover:bg-muted/35",
                      )}
                    >
                      <div className="flex items-center gap-2">
                        <Icon
                          className={cn(
                            "h-4 w-4 shrink-0",
                            isSelected ? "text-teal-700 dark:text-teal-300" : "text-muted-foreground",
                          )}
                        />
                        <span className="flex-1 truncate text-[13px] font-semibold text-foreground">
                          {comp.name}
                        </span>
                        {count > 0 && (
                          <Badge variant="secondary" className="text-[11px] tabular-nums">
                            {count}
                          </Badge>
                        )}
                      </div>
                      <div className="mt-0.5 truncate pl-6 font-mono text-[11.5px] text-muted-foreground">
                        {comp.uri}
                      </div>
                    </button>
                  );
                })}
              </section>
            );
          })}
        </aside>

        {/* Right: Component Preview & Bound Tools */}
        <section className="min-w-0 overflow-hidden rounded-xl border bg-card">
          <div className="flex flex-wrap items-start justify-between gap-3 border-b px-5 py-4">
            <div className="space-y-1">
              <div className="flex flex-wrap items-center gap-2">
                <active.icon className="h-4 w-4 text-teal-600" />
                <h2 className="text-[16px] font-semibold">{active.name}</h2>
                <Badge variant="outline" className="text-[11.5px]">
                  {active.bestFor}
                </Badge>
                <Badge
                  variant="outline"
                  className="gap-1 border-emerald-500/30 bg-emerald-500/10 text-[11.5px] text-emerald-700 dark:text-emerald-300"
                >
                  <ShieldCheck className="h-3 w-3" />
                  平台内置 · 无自定义 HTML
                </Badge>
              </div>
              <p className="text-[12.5px] text-muted-foreground">{active.summary}</p>
            </div>
            <CopyButton text={active.uri} label="复制 URI" size="xs" />
          </div>

          <div className="space-y-4 p-5">
            {/* Live Sample Preview with Palette Switcher */}
            <div className="space-y-2.5">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex flex-wrap items-center gap-1.5">
                  <span className="mr-1 text-[12px] font-medium text-muted-foreground">配色</span>
                  {(Object.keys(APP_PALETTES) as AppPaletteKey[]).map((key) => {
                    const pal = APP_PALETTES[key];
                    return (
                      <button
                        key={key}
                        onClick={() => setPalette(key)}
                        className={cn(
                          "inline-flex h-7 items-center gap-1.5 rounded-full border px-2.5 text-[12px] transition-colors",
                          palette === key
                            ? "border-teal-600 bg-teal-600/8 font-medium text-foreground"
                            : "text-muted-foreground hover:text-foreground",
                        )}
                      >
                        <span
                          className="h-2.5 w-2.5 rounded-full"
                          style={{ backgroundColor: pal.main }}
                        />
                        {pal.label}
                      </button>
                    );
                  })}
                </div>
                <div className="flex items-center gap-2">
                  <span className="text-[12px] text-muted-foreground">示例表</span>
                  <Select value={sampleAsset?.id ?? ""} onValueChange={setSampleAssetId}>
                    <SelectTrigger className="h-8 w-48 font-mono text-[12px]">
                      <SelectValue placeholder="选择表" />
                    </SelectTrigger>
                    <SelectContent>
                      {workspace.assets.map((a) => (
                        <SelectItem key={a.id} value={a.id} className="font-mono text-[12px]">
                          {a.name}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </div>
              </div>
              <div className="overflow-hidden rounded-xl border bg-white shadow-[0_1px_2px_rgb(0_0_0/0.04)]">
                <iframe
                  key={previewHtml}
                  title={active.name}
                  sandbox="allow-scripts"
                  srcDoc={previewHtml}
                  className="h-[340px] w-full border-0"
                />
              </div>
            </div>

            {/* Bound Tools */}
            <div className="rounded-lg border bg-muted/20 p-4 space-y-2.5">
              <div className="flex items-center justify-between gap-2">
                <span className="inline-flex items-center gap-1.5 text-[12.5px] font-medium text-foreground">
                  <Wrench className="h-3.5 w-3.5 text-muted-foreground" />
                  已绑定此组件的工具（{boundTools.length}）
                </span>
                <Button size="xs" variant="outline" onClick={() => go("tools")}>
                  去工具开发配置
                </Button>
              </div>
              {boundTools.length ? (
                <div className="grid gap-2 sm:grid-cols-2">
                  {boundTools.map((t) => (
                    <button
                      key={t.id}
                      onClick={() => {
                        dispatch({ type: "SET_TOOL_FILTER_CONN", connectionId: t.connectionId });
                        dispatch({ type: "SELECT_TOOL", id: t.id });
                        go("tools");
                      }}
                      className="rounded-lg border bg-card px-3 py-2 text-left transition-colors hover:border-teal-600/50"
                    >
                      <div className="font-mono text-[12.5px] font-semibold text-foreground">
                        {t.name}
                      </div>
                      <div className="mt-0.5 truncate text-[12px] text-muted-foreground">
                        {t.description}
                      </div>
                    </button>
                  ))}
                </div>
              ) : (
                <p className="text-[12px] text-muted-foreground">
                  暂无工具绑定此组件。打开「工具开发」，选择目标工具并在右侧「实时调试台」测试后即可按真实字段绑定。
                </p>
              )}
            </div>
          </div>
        </section>
      </div>
    </div>
  );
}
