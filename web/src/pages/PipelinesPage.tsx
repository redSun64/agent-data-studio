import { Fragment, useEffect, useState } from "react";
import {
  AlertTriangle,
  ArrowRight,
  Bot,
  CalendarRange,
  ChevronDown,
  FileCode2,
  FileSpreadsheet,
  GitBranch,
  Pause,
  Play,
  Plus,
  RefreshCw,
  RotateCcw,
  Save,
  Search,
  TableProperties,
  Terminal,
  Trash2,
} from "lucide-react";
import {
  Area,
  AreaChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { toast } from "sonner";
import YAML from "yaml";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent } from "@/components/ui/card";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from "@/components/ui/sheet";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { BackfillDialog } from "@/components/backfill-dialog";
import { CodeEditor } from "@/components/code-editor";
import { ColumnMappingEditor } from "@/components/column-mapping-editor";
import { DbIcon } from "@/components/db-icon";
import {
  CopyButton,
  PageHeader,
  StatusDot,
  SyncModeBadge,
} from "@/components/studio-bits";
import { toPipelineSpec } from "@/lib/spec";
import { useStudio } from "@/lib/store";
import { SyncPanel } from "@/pages/SyncPanel";
import type {
  ColumnMapping,
  Pipeline,
  PipelineScenario,
  RunInstance,
} from "@/types/studio";

const SCENARIO_LABEL: Record<PipelineScenario, string> = {
  cdc_database: "整库 CDC",
  single_table_batch: "单表批/增量",
  file_import: "文件导入",
};

const TRIGGER_LABEL: Record<RunInstance["trigger"], string> = {
  schedule: "周期",
  manual: "手动",
  backfill: "补数据",
  agent: "Agent",
  unknown: "未知",
};

export function PipelinesPage(props: { onOpenWizard: (scenario?: PipelineScenario) => void }) {
  const { production } = useStudio();
  if (production) return <SyncPanel />;
  return <PrototypePipelinesPage {...props} />;
}

function PrototypePipelinesPage({
  onOpenWizard,
}: {
  onOpenWizard: (scenario?: PipelineScenario) => void;
}) {
  const { state, workspace, dispatch } = useStudio();
  const [detailTab, setDetailTab] = useState("overview");
  const [editMode, setEditMode] = useState<"wizard" | "yaml">("wizard");
  const [pipelineSearch, setPipelineSearch] = useState("");
  const [modeFilter, setModeFilter] = useState("all");
  const [runStatusFilter, setRunStatusFilter] = useState("all");
  const [runTriggerFilter, setRunTriggerFilter] = useState("all");
  const [expandedLogId, setExpandedLogId] = useState<string | null>(null);
  const [backfillOpen, setBackfillOpen] = useState(false);

  const visiblePipelines = workspace.pipelines.filter((p) => {
    if (modeFilter !== "all") {
      if (modeFilter === "cdc" && p.modeSummary !== "cdc") return false;
      if (modeFilter === "incremental" && !p.modeSummary.startsWith("incremental")) return false;
      if (modeFilter === "full" && !p.modeSummary.startsWith("full")) return false;
    }
    const q = pipelineSearch.trim().toLowerCase();
    if (!q) return true;
    return [
      p.name,
      p.description,
      connById(p.sourceId)?.name,
      ...p.streams.map((s) => `${s.sourceTable} ${s.targetTable}`),
    ]
      .join(" ")
      .toLowerCase()
      .includes(q);
  });
  const runningCount = workspace.pipelines.filter((p) => p.status === "running").length;
  const totalSynced24h = workspace.pipelines.reduce((sum, p) => sum + p.rowsSynced24h, 0);
  const maxLag = workspace.pipelines.reduce((m, p) => Math.max(m, p.maxLagSeconds), 0);

  const activePipeline =
    workspace.pipelines.find((p) => p.id === state.selectedPipelineId) || null;
  const connById = (id: string) => workspace.connections.find((c) => c.id === id);

  const [editDraft, setEditDraft] = useState<Pipeline | null>(null);
  const [activeStreamId, setActiveStreamId] = useState<string>("");
  const [yamlDraft, setYamlDraft] = useState("");

  useEffect(() => {
    if (!activePipeline) {
      setEditDraft(null);
      return;
    }
    setEditDraft(JSON.parse(JSON.stringify(activePipeline)) as Pipeline);
    setActiveStreamId(activePipeline.streams[0]?.id || "");
    setYamlDraft(
      toPipelineSpec(
        activePipeline,
        connById(activePipeline.sourceId)?.name || "",
        connById(activePipeline.destinationId)?.name || ""
      )
    );
  }, [activePipeline?.id, activePipeline?.revision]);

  const activeDlq = activePipeline
    ? workspace.dlqRecords.filter((d) => d.pipelineId === activePipeline.id)
    : [];

  const pipelineRuns = activePipeline
    ? workspace.runInstances.filter((r) => {
        if (r.targetType !== "pipeline" || r.targetId !== activePipeline.id) return false;
        if (runStatusFilter !== "all" && r.status !== runStatusFilter) return false;
        if (runTriggerFilter !== "all" && r.trigger !== runTriggerFilter) return false;
        return true;
      })
    : [];

  const totalPipelineRuns = activePipeline
    ? workspace.runInstances.filter(
        (r) => r.targetType === "pipeline" && r.targetId === activePipeline.id
      ).length
    : 0;

  const currentStream =
    editDraft?.streams.find((s) => s.id === activeStreamId) || editDraft?.streams[0];

  const handleSaveWizard = () => {
    if (!editDraft) return;
    dispatch({ type: "UPDATE_PIPELINE", pipeline: editDraft });
    toast.success(`已保存 ${editDraft.name} (rev ${editDraft.revision + 1})`);
  };

  const handleApplyYaml = () => {
    if (!editDraft) return;
    try {
      const parsed = YAML.parse(yamlDraft) as {
        metadata?: { name?: string };
        spec?: { schedule?: string; microBatch?: string };
      };
      const next: Pipeline = {
        ...editDraft,
        name: parsed?.metadata?.name || editDraft.name,
        schedule: parsed?.spec?.schedule || editDraft.schedule,
        microBatchLabel: parsed?.spec?.microBatch || editDraft.microBatchLabel,
      };
      dispatch({ type: "UPDATE_PIPELINE", pipeline: next });
      toast.success(`YAML 校验通过并已应用 (rev ${next.revision + 1})`);
    } catch (e) {
      toast.error(`YAML 解析失败：${(e as Error).message}`);
    }
  };

  const updateStreamMappings = (next: ColumnMapping[], generated: string) => {
    if (!editDraft || !currentStream) return;
    setEditDraft({
      ...editDraft,
      transformSnippet: generated,
      streams: editDraft.streams.map((s) =>
        s.id === currentStream.id ? { ...s, columnMappings: next } : s
      ),
    });
  };

  const runStatusDot = (status: RunInstance["status"]) => {
    if (status === "running") return <StatusDot status="running" label="运行中" />;
    if (status === "success") return <StatusDot status="published" label="成功" />;
    if (status === "failed") return <StatusDot status="error" label="失败" />;
    return <StatusDot status="paused" label="已取消" />;
  };

  return (
    <div className="space-y-4">
      <PageHeader
        title="数据集成"
        description="配置外部数据源到内置 DuckDB 的同步任务。数据库同步使用模拟样本，文件导入保存在本机。"
        actions={
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <Button size="sm">
                <Plus />
                新建管道
                <ChevronDown className="opacity-80" />
              </Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end" className="w-52">
              <DropdownMenuItem onClick={() => onOpenWizard("cdc_database")} className="gap-2 text-[13px]">
                <GitBranch className="h-3.5 w-3.5" /> 整库实时 CDC
              </DropdownMenuItem>
              <DropdownMenuItem onClick={() => onOpenWizard("single_table_batch")} className="gap-2 text-[13px]">
                <TableProperties className="h-3.5 w-3.5" /> 单表离线 / 增量
              </DropdownMenuItem>
              <DropdownMenuItem onClick={() => onOpenWizard("file_import")} className="gap-2 text-[13px]">
                <FileSpreadsheet className="h-3.5 w-3.5" /> 文件导入 (CSV/Excel)
              </DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
        }
      />

      {workspace.pipelines.length === 0 ? (
        <Card className="border-dashed">
          <CardContent className="space-y-3 py-12 text-center">
            <div className="text-[14px] font-medium">当前空间无同步管道（零 ETL 直连模式）</div>
            <p className="text-[12px] text-muted-foreground">
              可直接基于只读数据源创建 MCP 工具，或按需新建同步任务入库 DuckDB。
            </p>
            <div className="flex justify-center gap-2 pt-1">
              <Button variant="outline" size="sm" onClick={() => dispatch({ type: "SET_PAGE", page: "tools" })}>
                创建直连工具
              </Button>
              <Button size="sm" onClick={() => onOpenWizard("cdc_database")}>
                新建管道
              </Button>
            </div>
          </CardContent>
        </Card>
      ) : (
        <div className="space-y-3">
          {/* Compact Operational Summary */}
          <div className="grid grid-cols-2 divide-y overflow-hidden rounded-xl border bg-card sm:grid-cols-4 sm:divide-x sm:divide-y-0">
            <div className="px-4 py-3">
              <div className="text-[12px] text-muted-foreground">运行中 / 总任务</div>
              <div className="mt-0.5 text-[15px] font-semibold tabular-nums">
                {runningCount} <span className="text-[12px] font-normal text-muted-foreground">/ {workspace.pipelines.length}</span>
              </div>
            </div>
            <div className="px-4 py-3">
              <div className="text-[12px] text-muted-foreground">24h 同步行数</div>
              <div className="mt-0.5 text-[15px] font-semibold tabular-nums">
                {totalSynced24h.toLocaleString()}
              </div>
            </div>
            <div className="px-4 py-3">
              <div className="text-[12px] text-muted-foreground">最大延迟</div>
              <div className="mt-0.5 text-[15px] font-semibold tabular-nums">{maxLag}s</div>
            </div>
            <div className="px-4 py-3">
              <div className="text-[12px] text-muted-foreground">待处理 DLQ</div>
              <div
                className={`mt-0.5 text-[15px] font-semibold tabular-nums ${
                  workspace.dlqRecords.length > 0 ? "text-amber-600 dark:text-amber-400" : ""
                }`}
              >
                {workspace.dlqRecords.length}
              </div>
            </div>
          </div>

          {/* Unified Filter & Table Shell */}
          <div className="min-w-0 overflow-hidden rounded-xl border bg-card">
            <div className="flex flex-wrap items-center justify-between gap-2.5 border-b px-4 py-3">
              <div className="flex flex-wrap items-center gap-2">
                <div className="relative">
                  <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />
                  <Input
                    className="w-60 pl-8"
                    placeholder="搜索任务名、源表或目标表"
                    value={pipelineSearch}
                    onChange={(e) => setPipelineSearch(e.target.value)}
                  />
                </div>
                <Select value={modeFilter} onValueChange={setModeFilter}>
                  <SelectTrigger className="w-32">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="all">全部模式</SelectItem>
                    <SelectItem value="cdc">CDC 实时</SelectItem>
                    <SelectItem value="incremental">增量同步</SelectItem>
                    <SelectItem value="full">全量同步</SelectItem>
                  </SelectContent>
                </Select>
              </div>
              <span className="text-[12px] text-muted-foreground tabular-nums">
                {visiblePipelines.length} 条同步任务
              </span>
            </div>

            <div className="w-full overflow-x-auto">
            <Table>
              <TableHeader className="bg-muted/30">
                <TableRow className="hover:bg-muted/30">
                  <TableHead>任务名称</TableHead>
                  <TableHead>同步链路</TableHead>
                  <TableHead>模式</TableHead>
                  <TableHead>状态</TableHead>
                  <TableHead className="text-right">24h 同步</TableHead>
                  <TableHead className="text-right">延迟</TableHead>
                  <TableHead className="text-right">操作</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {visiblePipelines.map((p) => {
                  const src = connById(p.sourceId);
                  const dst = connById(p.destinationId);
                  const scenario = p.scenario || (p.modeSummary === "cdc" ? "cdc_database" : "single_table_batch");
                  return (
                    <TableRow
                      key={p.id}
                      className="cursor-pointer"
                      onClick={() => {
                        dispatch({ type: "SELECT_PIPELINE", id: p.id });
                        setDetailTab("runs");
                      }}
                    >
                      <TableCell>
                        <div className="space-y-0.5">
                          <div className="flex items-center gap-2">
                            <span className="font-semibold text-foreground">{p.name}</span>
                            {p.createdBy === "agent" && (
                              <Badge variant="secondary" className="gap-1 font-normal">
                                <Bot className="h-3 w-3" /> Agent
                              </Badge>
                            )}
                            {p.dlqCount > 0 && (
                              <Badge
                                variant="outline"
                                className="gap-1 border-amber-500/35 bg-amber-500/10 text-amber-700 dark:text-amber-300"
                              >
                                <AlertTriangle className="h-3 w-3" /> DLQ {p.dlqCount}
                              </Badge>
                            )}
                          </div>
                          <div className="text-[12px] text-muted-foreground">
                            {SCENARIO_LABEL[scenario]} · {p.streams.length} 张表 · {p.schedule}
                          </div>
                        </div>
                      </TableCell>
                      <TableCell>
                        <div className="inline-flex items-center gap-2 rounded-lg border bg-muted/25 px-2.5 py-1 text-[12px]">
                          <span className="inline-flex items-center gap-1.5 font-medium text-foreground">
                            {src && <DbIcon kind={src.kind} size="xs" />}
                            {src?.name}
                          </span>
                          <ArrowRight className="h-3 w-3 text-muted-foreground" />
                          <span className="inline-flex items-center gap-1.5 font-medium text-foreground">
                            {dst && <DbIcon kind={dst.kind} size="xs" />}
                            {dst?.name}
                          </span>
                        </div>
                      </TableCell>
                      <TableCell>
                        <SyncModeBadge mode={p.modeSummary} />
                      </TableCell>
                      <TableCell>
                        <StatusDot status={p.status} />
                      </TableCell>
                      <TableCell className="text-right text-[12px] font-medium tabular-nums">
                        {p.rowsSynced24h.toLocaleString()}
                      </TableCell>
                      <TableCell className="text-right text-[12px] text-muted-foreground tabular-nums">
                        {p.maxLagSeconds}s
                      </TableCell>
                      <TableCell className="text-right" onClick={(e) => e.stopPropagation()}>
                        <div className="inline-flex items-center justify-end gap-1">
                          <Button
                            variant="outline"
                            size="xs"
                            onClick={() => {
                              dispatch({ type: "SELECT_PIPELINE", id: p.id });
                              setDetailTab("runs");
                            }}
                          >
                            详情
                          </Button>
                          <Button
                            variant="ghost"
                            size="xs"
                            onClick={() => {
                              dispatch({ type: "RUN_PIPELINE_SYNC", id: p.id });
                              toast.success(`已触发 ${p.name} 同步实例`);
                            }}
                          >
                            <RefreshCw />
                            同步
                          </Button>
                          <Button
                            variant="ghost"
                            size="xs"
                            onClick={() => dispatch({ type: "TOGGLE_PIPELINE_STATUS", id: p.id })}
                          >
                            {p.status === "paused" ? <Play /> : <Pause />}
                            {p.status === "paused" ? "恢复" : "暂停"}
                          </Button>
                        </div>
                      </TableCell>
                    </TableRow>
                  );
                })}
              </TableBody>
            </Table>
            </div>

            {!visiblePipelines.length && (
              <div className="p-10 text-center text-[13px] text-muted-foreground">
                暂无匹配的同步任务
              </div>
            )}
          </div>
        </div>
      )}

      {/* Detail Sheet */}
      <Sheet open={Boolean(activePipeline)} onOpenChange={(o) => !o && dispatch({ type: "SELECT_PIPELINE", id: null })}>
        <SheetContent className="w-full sm:max-w-4xl flex flex-col p-0">
          {activePipeline && editDraft && (
            <>
              <SheetHeader className="border-b px-6 py-4">
                <SheetTitle className="flex flex-wrap items-center gap-2 font-mono">
                  {connById(activePipeline.sourceId) && (
                    <DbIcon kind={connById(activePipeline.sourceId)!.kind} size="sm" />
                  )}
                  <span>{activePipeline.name}</span>
                  <ArrowRight className="h-3.5 w-3.5 text-muted-foreground" />
                  {connById(activePipeline.destinationId) && (
                    <DbIcon kind={connById(activePipeline.destinationId)!.kind} size="sm" />
                  )}
                  <StatusDot status={activePipeline.status} />
                  <Badge variant="outline" className="text-3xs">rev {activePipeline.revision}</Badge>
                </SheetTitle>
                <SheetDescription className="text-2xs">{activePipeline.description}</SheetDescription>
              </SheetHeader>

              <div className="flex-1 overflow-y-auto px-6 py-4">
                <Tabs value={detailTab} onValueChange={setDetailTab}>
                  <TabsList>
                    <TabsTrigger value="overview">运行监控</TabsTrigger>
                    <TabsTrigger value="runs">运行实例 ({totalPipelineRuns})</TabsTrigger>
                    <TabsTrigger value="config">配置编辑</TabsTrigger>
                    <TabsTrigger value="state">表与位点 State</TabsTrigger>
                    <TabsTrigger value="dlq">死信队列 DLQ ({activeDlq.length})</TabsTrigger>
                  </TabsList>

                  {/* 1. Overview */}
                  <TabsContent value="overview" className="mt-4 space-y-4">
                    <div className="grid gap-3 sm:grid-cols-3">
                      <div className="rounded-md border p-3">
                        <div className="text-3xs text-muted-foreground">调度</div>
                        <div className="mt-0.5 text-xs font-medium">{activePipeline.schedule}</div>
                      </div>
                      <div className="rounded-md border p-3">
                        <div className="text-3xs text-muted-foreground">微批策略</div>
                        <div className="mt-0.5 text-xs font-medium">{activePipeline.microBatchLabel}</div>
                      </div>
                      <div className="rounded-md border p-3">
                        <div className="text-3xs text-muted-foreground">最近完成</div>
                        <div className="mt-0.5 text-xs font-medium">{activePipeline.lastRunAt}</div>
                      </div>
                    </div>
                    <div className="h-[240px] rounded-lg border p-4">
                      <div className="mb-2 text-2xs font-medium text-muted-foreground">实时吞吐（rows/s）</div>
                      <ResponsiveContainer width="100%" height="88%" minWidth={0}>
                        <AreaChart data={activePipeline.metrics} margin={{ top: 8, right: 16, left: -12, bottom: 0 }}>
                          <CartesianGrid strokeDasharray="3 3" stroke="var(--border)" vertical={false} />
                          <XAxis dataKey="time" tick={{ fontSize: 11, fill: "var(--muted-foreground)" }} axisLine={false} tickLine={false} />
                          <YAxis tick={{ fontSize: 11, fill: "var(--muted-foreground)" }} axisLine={false} tickLine={false} />
                          <Tooltip contentStyle={{ backgroundColor: "var(--popover)", borderColor: "var(--border)", borderRadius: 8, fontSize: 12 }} />
                          <Area type="monotone" dataKey="rowsPerSec" name="行/秒" stroke="var(--chart-1)" fill="var(--chart-1)" fillOpacity={0.14} strokeWidth={2} isAnimationActive={false} />
                        </AreaChart>
                      </ResponsiveContainer>
                    </div>
                  </TabsContent>

                  {/* 2. Run Instances + Backfill */}
                  <TabsContent value="runs" className="mt-4 space-y-3">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex items-center gap-2">
                        <Select value={runStatusFilter} onValueChange={setRunStatusFilter}>
                          <SelectTrigger className="h-8 w-28 text-2xs"><SelectValue /></SelectTrigger>
                          <SelectContent>
                            <SelectItem value="all">全部状态</SelectItem>
                            <SelectItem value="success">成功</SelectItem>
                            <SelectItem value="failed">失败</SelectItem>
                            <SelectItem value="running">运行中</SelectItem>
                          </SelectContent>
                        </Select>
                        <Select value={runTriggerFilter} onValueChange={setRunTriggerFilter}>
                          <SelectTrigger className="h-8 w-28 text-2xs"><SelectValue /></SelectTrigger>
                          <SelectContent>
                            <SelectItem value="all">全部触发</SelectItem>
                            <SelectItem value="schedule">周期</SelectItem>
                            <SelectItem value="manual">手动</SelectItem>
                            <SelectItem value="backfill">补数据</SelectItem>
                            <SelectItem value="agent">Agent</SelectItem>
                          </SelectContent>
                        </Select>
                      </div>
                      <Button size="sm" className="h-8 gap-1.5 text-2xs" onClick={() => setBackfillOpen(true)}>
                        <CalendarRange className="h-3.5 w-3.5" /> 补数据 (Backfill)
                      </Button>
                    </div>

                    <div className="overflow-x-auto rounded-lg border">
                      <table className="w-full text-left text-2xs">
                        <thead className="border-b bg-muted/40 text-3xs text-muted-foreground">
                          <tr>
                            <th className="p-2.5">实例 ID</th>
                            <th className="p-2.5">业务日期 / 窗口</th>
                            <th className="p-2.5">触发</th>
                            <th className="p-2.5">状态</th>
                            <th className="p-2.5">读 / 写</th>
                            <th className="p-2.5">耗时</th>
                            <th className="p-2.5 text-right">操作</th>
                          </tr>
                        </thead>
                        <tbody className="divide-y">
                          {pipelineRuns.map((r) => (
                            <Fragment key={r.id}>
                              <tr className="hover:bg-muted/20">
                                <td className="p-2.5 font-mono text-3xs whitespace-nowrap">{r.id}</td>
                                <td className="p-2.5 font-mono text-3xs whitespace-nowrap">{r.bizDate}</td>
                                <td className="p-2.5">
                                  <Badge variant="outline" className="text-3xs font-normal">{TRIGGER_LABEL[r.trigger]}</Badge>
                                </td>
                                <td className="p-2.5">{runStatusDot(r.status)}</td>
                                <td className="p-2.5 font-mono text-3xs tabular-nums whitespace-nowrap">
                                  {r.rowsRead.toLocaleString()} / {r.rowsWritten.toLocaleString()}
                                </td>
                                <td className="p-2.5 font-mono text-3xs tabular-nums whitespace-nowrap">
                                  {(r.durationMs / 1000).toFixed(2)}s
                                </td>
                                <td className="p-2.5 text-right whitespace-nowrap">
                                  <Button
                                    variant="ghost"
                                    size="sm"
                                    className="h-6 gap-1 px-2 text-3xs"
                                    onClick={() => setExpandedLogId(expandedLogId === r.id ? null : r.id)}
                                  >
                                    <Terminal className="h-3 w-3" /> 日志
                                  </Button>
                                  <Button
                                    variant="ghost"
                                    size="sm"
                                    className="h-6 gap-1 px-2 text-3xs"
                                    onClick={() => {
                                      dispatch({ type: "RERUN_INSTANCE", instanceId: r.id });
                                      toast.success(`已重跑实例 ${r.id}`);
                                    }}
                                  >
                                    <RotateCcw className="h-3 w-3" /> 重跑
                                  </Button>
                                </td>
                              </tr>
                              {expandedLogId === r.id && (
                                <tr key={`${r.id}-log`}>
                                  <td colSpan={7} className="bg-muted/25 p-3">
                                    <div className="mb-1.5 flex items-center justify-between">
                                      <span className="font-mono text-3xs text-muted-foreground">实例日志 · {r.startedAt}</span>
                                      <CopyButton text={r.logExcerpt} label="复制日志" size="xs" />
                                    </div>
                                    <pre className="overflow-x-auto rounded border bg-background p-2.5 font-mono text-3xs leading-relaxed">
                                      {r.logExcerpt}
                                    </pre>
                                  </td>
                                </tr>
                              )}
                            </Fragment>
                          ))}
                          {pipelineRuns.length === 0 && (
                            <tr>
                              <td colSpan={7} className="p-6 text-center text-muted-foreground">暂无匹配运行实例</td>
                            </tr>
                          )}
                        </tbody>
                      </table>
                    </div>
                  </TabsContent>

                  {/* 3. Dual-mode Config Editor (Wizard ↔ YAML) */}
                  <TabsContent value="config" className="mt-4 space-y-4">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="inline-flex rounded-md border bg-muted/40 p-0.5">
                        <button
                          onClick={() => setEditMode("wizard")}
                          className={`rounded px-3 py-1 text-2xs font-medium transition-colors ${editMode === "wizard" ? "bg-background text-foreground shadow-xs" : "text-muted-foreground"}`}
                        >
                          向导模式
                        </button>
                        <button
                          onClick={() => {
                            setYamlDraft(
                              toPipelineSpec(
                                editDraft,
                                connById(editDraft.sourceId)?.name || "",
                                connById(editDraft.destinationId)?.name || ""
                              )
                            );
                            setEditMode("yaml");
                          }}
                          className={`rounded px-3 py-1 text-2xs font-medium transition-colors ${editMode === "yaml" ? "bg-background text-foreground shadow-xs" : "text-muted-foreground"}`}
                        >
                          YAML 模式
                        </button>
                      </div>

                      {editMode === "wizard" ? (
                        <Button size="sm" className="h-8 gap-1.5 text-2xs" onClick={handleSaveWizard}>
                          <Save className="h-3.5 w-3.5" /> 保存配置
                        </Button>
                      ) : (
                        <div className="flex items-center gap-2">
                          <CopyButton text={yamlDraft} label="复制 YAML" size="xs" />
                          <Button size="sm" className="h-8 gap-1.5 text-2xs" onClick={handleApplyYaml}>
                            <FileCode2 className="h-3.5 w-3.5" /> 校验并应用
                          </Button>
                        </div>
                      )}
                    </div>

                    {editMode === "wizard" ? (
                      <div className="space-y-4">
                        <div className="grid gap-3 sm:grid-cols-2">
                          <div className="space-y-1">
                            <Label className="text-2xs">调度周期</Label>
                            <Input
                              value={editDraft.schedule}
                              onChange={(e) => setEditDraft({ ...editDraft, schedule: e.target.value })}
                              className="h-8 text-xs"
                            />
                          </div>
                          <div className="space-y-1">
                            <Label className="text-2xs">微批缓冲</Label>
                            <Input
                              value={editDraft.microBatchLabel}
                              onChange={(e) => setEditDraft({ ...editDraft, microBatchLabel: e.target.value })}
                              className="h-8 text-xs"
                            />
                          </div>
                        </div>

                        {currentStream && (
                          <div className="space-y-3 rounded-lg border p-3.5">
                            <div className="grid gap-3 sm:grid-cols-2">
                              <div className="space-y-1">
                                <Label className="text-2xs">数据过滤（WHERE 条件）</Label>
                                <Input
                                  value={currentStream.whereClause || ""}
                                  onChange={(e) =>
                                    setEditDraft({
                                      ...editDraft,
                                      streams: editDraft.streams.map((s) =>
                                        s.id === currentStream.id ? { ...s, whereClause: e.target.value } : s
                                      ),
                                    })
                                  }
                                  placeholder="updated_at >= '${bizdate}'"
                                  className="h-8 font-mono text-xs"
                                />
                              </div>
                              <div className="space-y-1">
                                <Label className="text-2xs">切片并发键（Split Key）</Label>
                                <Input
                                  value={currentStream.splitKey || ""}
                                  onChange={(e) =>
                                    setEditDraft({
                                      ...editDraft,
                                      streams: editDraft.streams.map((s) =>
                                        s.id === currentStream.id ? { ...s, splitKey: e.target.value } : s
                                      ),
                                    })
                                  }
                                  placeholder="id"
                                  className="h-8 font-mono text-xs"
                                />
                              </div>
                            </div>

                            <ColumnMappingEditor
                              streamLabel={`${currentStream.sourceSchema}.${currentStream.sourceTable} → ${currentStream.targetTable}`}
                              streams={editDraft.streams.map((s) => ({
                                id: s.id,
                                label: `${s.sourceSchema}.${s.sourceTable}`,
                              }))}
                              activeStreamId={currentStream.id}
                              onSelectStream={setActiveStreamId}
                              mappings={currentStream.columnMappings || []}
                              customScript={editDraft.transformSnippet}
                              onChange={updateStreamMappings}
                              onScriptOverride={(script) =>
                                setEditDraft({ ...editDraft, transformSnippet: script })
                              }
                            />
                          </div>
                        )}
                      </div>
                    ) : (
                      <CodeEditor value={yamlDraft} onChange={setYamlDraft} language="yaml" height={420} />
                    )}
                  </TabsContent>

                  {/* 4. State */}
                  <TabsContent value="state" className="mt-4 space-y-3">
                    {activePipeline.streams.map((s) => {
                      const diff = s.sourceRowCount - s.targetRowCount;
                      return (
                        <div key={s.id} className="rounded-lg border p-4 space-y-2.5">
                          <div className="flex flex-wrap items-center justify-between gap-2">
                            <div className="flex items-center gap-2 font-mono text-xs font-medium">
                              {s.sourceSchema}.{s.sourceTable} → {s.targetTable}
                              <SyncModeBadge mode={s.syncMode} />
                            </div>
                            <Button
                              variant="outline"
                              size="sm"
                              className="h-7 gap-1 text-2xs"
                              onClick={() => {
                                dispatch({ type: "RESET_STREAM_STATE", pipelineId: activePipeline.id, streamId: s.id });
                                toast.info(`已重置 ${s.sourceTable} 位点`);
                              }}
                            >
                              <RotateCcw className="h-3 w-3" /> 重置位点重刷
                            </Button>
                          </div>
                          <div className="grid gap-2 sm:grid-cols-3 text-2xs">
                            <div className="min-w-0 rounded border bg-muted/35 p-2.5">
                              <div className="text-3xs text-muted-foreground">Checkpoint</div>
                              <div className="mt-0.5 font-mono text-3xs break-all">{s.checkpointLabel}</div>
                            </div>
                            <div className="min-w-0 rounded border bg-muted/35 p-2.5 tabular-nums">
                              <div className="text-3xs text-muted-foreground">对账（源 / 目标）</div>
                              <div className="mt-0.5 font-mono text-3xs">
                                {s.sourceRowCount.toLocaleString()} / {s.targetRowCount.toLocaleString()}{" "}
                                {diff === 0 ? (
                                  <span className="text-emerald-600 dark:text-emerald-400">一致</span>
                                ) : (
                                  <span className="text-amber-600 dark:text-amber-400">差 {diff}</span>
                                )}
                              </div>
                            </div>
                            <div className="min-w-0 rounded border bg-muted/35 p-2.5">
                              <div className="text-3xs text-muted-foreground">Schema 演化 / 删除</div>
                              <div className="mt-0.5 font-mono text-3xs break-words">{s.schemaEvolution} · {s.deletePolicy}</div>
                            </div>
                          </div>
                        </div>
                      );
                    })}
                  </TabsContent>

                  {/* 5. DLQ */}
                  <TabsContent value="dlq" className="mt-4 space-y-3">
                    {activeDlq.length === 0 ? (
                      <div className="rounded-lg border border-dashed p-8 text-center text-xs text-muted-foreground">
                        当前无死信记录。
                      </div>
                    ) : (
                      activeDlq.map((d) => (
                        <div key={d.id} className="rounded-lg border border-amber-500/30 bg-amber-500/5 p-3.5 space-y-2">
                          <div className="flex items-start justify-between gap-2">
                            <div className="space-y-0.5">
                              <div className="font-mono text-2xs font-medium">{d.streamName} · {d.occurredAt}</div>
                              <div className="text-xs text-foreground">{d.reason}</div>
                            </div>
                            <div className="flex gap-1.5">
                              <Button size="sm" variant="outline" className="h-7 gap-1 text-2xs" onClick={() => { dispatch({ type: "HANDLE_DLQ", dlqId: d.id, action: "replay" }); toast.success("已重放死信记录"); }}>
                                <RefreshCw className="h-3 w-3" /> 重放
                              </Button>
                              <Button size="sm" variant="ghost" className="h-7 gap-1 text-2xs text-muted-foreground" onClick={() => { dispatch({ type: "HANDLE_DLQ", dlqId: d.id, action: "discard" }); toast.info("已丢弃"); }}>
                                <Trash2 className="h-3 w-3" /> 丢弃
                              </Button>
                            </div>
                          </div>
                          <pre className="overflow-x-auto rounded border bg-background p-2 font-mono text-3xs text-muted-foreground">
                            {d.rawPayload}
                          </pre>
                        </div>
                      ))
                    )}
                  </TabsContent>
                </Tabs>
              </div>
            </>
          )}
        </SheetContent>
      </Sheet>

      {activePipeline && (
        <BackfillDialog
          open={backfillOpen}
          pipeline={activePipeline}
          onOpenChange={setBackfillOpen}
          onSubmit={(payload) => {
            dispatch({ type: "TRIGGER_BACKFILL", pipelineId: activePipeline.id, ...payload });
            toast.success(`已提交补数据实例（${payload.startDate} ~ ${payload.endDate}）`);
          }}
        />
      )}
    </div>
  );
}
