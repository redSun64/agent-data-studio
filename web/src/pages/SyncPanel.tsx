import { Fragment, useEffect, useMemo, useState } from "react";
import {
  Activity,
  AlertTriangle,
  ArrowRight,
  Check,
  CheckCircle2,
  Cloud,
  Database,
  FileCode2,
  HardDrive,
  Layers,
  Play,
  Plus,
  RefreshCw,
  RotateCcw,
  Save,
  Search,
  Settings2,
  Square,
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
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from "@/components/ui/sheet";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { CodeEditor } from "@/components/code-editor";
import { ColumnMappingEditor } from "@/components/column-mapping-editor";
import { ImpactDialog, type ImpactResponse } from "@/components/impact-dialog";
import { TaskScheduleDialog } from "@/components/task-schedule-dialog";
import { SyncFilterEditor } from "@/components/sync-filter-editor";
import { CdcJobsPanel } from "@/components/cdc-panel";
import { DbIcon } from "@/components/db-icon";
import { CopyButton, PageHeader, StatusDot, SyncModeBadge } from "@/components/studio-bits";
import { api } from "@/lib/api";
import { defaultSchemaForConnection, isSupportedSyncConnection } from "@/lib/connections";
import { useStudio } from "@/lib/store";
import type {
  ColumnMapping,
  SyncBatchDef,
  SyncJobDef,
  SyncProgressEvent,
  TableSchema,
} from "@/types/studio";

const STAGES: { id: string; label: string }[] = [
  { id: "preflight", label: "连接预检" },
  { id: "extracting", label: "dlt 抽取" },
  { id: "staging", label: "Parquet 暂存" },
  { id: "publishing", label: "DuckLake 发布" },
  { id: "confirmed", label: "确认完成" },
];

const STAGE_INDEX: Record<string, number> = {
  preflight: 0,
  extracting: 1,
  staging: 2,
  publishing: 3,
  confirmed: 4,
};

const WIZARD_STEPS = ["1. 数据源", "2. 选表与策略", "3. 字段映射", "4. 存储与确认"];

function mapTargetType(raw: string): string {
  const lower = (raw || "").toLowerCase();
  if (lower.includes("bigint")) return "BIGINT";
  if (lower.includes("int")) return "INT";
  if (lower.includes("decimal") || lower.includes("numeric")) return "DECIMAL(18,2)";
  if (lower.includes("double") || lower.includes("float") || lower.includes("real")) return "DOUBLE";
  if (lower.includes("bool") || lower.includes("bit")) return "BOOLEAN";
  if (lower === "date") return "DATE";
  if (lower.includes("time") || lower.includes("date")) return "TIMESTAMP";
  return "VARCHAR";
}

function defaultMappingsForTable(t?: TableSchema): ColumnMapping[] {
  if (!t?.columns?.length) return [];
  return t.columns.map((c) => ({
    sourceColumn: c.name,
    sourceType: c.type,
    targetColumn: c.name,
    targetType: mapTargetType(c.type),
    enabled: true,
    transform: "passthrough",
  }));
}

function formatDuration(ms?: number): string {
  if (!ms || ms <= 0) return "—";
  if (ms < 1000) return `${ms}ms`;
  return `${(ms / 1000).toFixed(1)}s`;
}

function formatShortTime(iso?: string): string {
  if (!iso) return "尚未运行";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return `${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")} ${String(
    d.getHours(),
  ).padStart(2, "0")}:${String(d.getMinutes()).padStart(2, "0")}:${String(d.getSeconds()).padStart(2, "0")}`;
}

function tableKey(t: { schema: string; name: string }) {
  return `${t.schema}.${t.name}`;
}

function defaultPrimaryKeyForTable(t: TableSchema): string {
  const cols = t.columns || [];
  return (
    cols.find((c) => c.primaryKey)?.name ||
    cols.find((c) => c.name.toLowerCase() === "id")?.name ||
    cols[0]?.name ||
    "id"
  );
}

function toSyncJobYaml(job: SyncJobDef, connName: string): string {
  return YAML.stringify({
    apiVersion: "ads.io/v1",
    kind: "SyncJob",
    metadata: {
      name: job.name,
      description: job.description || undefined,
      revision: job.revision,
    },
    spec: {
      connection: connName || job.connectionId,
      source: {
        schema: job.sourceSchema,
        table: job.sourceTable,
      },
      target: {
        schema: "main",
        table: job.targetTable,
        storage: job.storageMode,
      },
      mode: job.mode,
      primaryKey: job.primaryKey,
      cursorField: job.mode === "incremental" ? job.cursorField : undefined,
      whereClause: job.whereClause || undefined,
      filterStatus: job.filterStatus && job.filterStatus !== "none" ? job.filterStatus : undefined,
      filterRule: job.filterRule || undefined,
      whereClauseLegacy: job.whereClauseLegacy || undefined,
      columnMappings: (job.columnMappings || []).map((m) => ({
        source: m.sourceColumn,
        target: m.targetColumn,
        type: m.targetType,
        enabled: m.enabled,
        transform: m.transform,
      })),
    },
  });
}

function StageProgressBar({
  stage,
  status,
  rows,
  durationMs,
  message,
  compact = false,
}: {
  stage?: string;
  status?: string;
  rows?: number;
  durationMs?: number;
  message?: string;
  compact?: boolean;
}) {
  const isFailed = status === "failed" || stage === "failed";
  const isCanceled = status === "canceled" || stage === "canceled";
  const activeIdx = isFailed || isCanceled ? -1 : STAGE_INDEX[stage || ""] ?? -1;
  const isConfirmed = stage === "confirmed" || status === "confirmed" || status === "success";

  if (compact) {
    const label = isFailed
      ? "同步失败"
      : isCanceled
        ? "已中止"
        : isConfirmed
          ? "完成"
          : STAGES.find((s) => s.id === stage)?.label || "运行中";
    return (
      <div className="mt-1 flex items-center gap-2 text-[11px] text-muted-foreground tabular-nums">
        <span className={isFailed ? "text-destructive" : isCanceled ? "text-amber-600" : "text-teal-700 dark:text-teal-300"}>{label}</span>
        {typeof rows === "number" && rows > 0 && <span>{rows.toLocaleString()} 行</span>}
        {typeof durationMs === "number" && durationMs > 0 && <span>{formatDuration(durationMs)}</span>}
      </div>
    );
  }

  return (
    <div className="rounded-lg border bg-muted/20 p-3.5 space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2 text-[12px]">
        <div className="flex items-center gap-2 font-medium">
          {isFailed ? (
            <AlertTriangle className="h-3.5 w-3.5 text-destructive" />
          ) : isCanceled ? (
            <Square className="h-3.5 w-3.5 text-amber-600" />
          ) : isConfirmed ? (
            <CheckCircle2 className="h-3.5 w-3.5 text-emerald-600" />
          ) : (
            <RefreshCw className="h-3.5 w-3.5 animate-spin text-teal-600" />
          )}
          <span>
            {message ||
              (isConfirmed
                ? "最近一次同步已完成"
                : isFailed
                  ? "同步失败"
                  : isCanceled
                    ? "同步已中止"
                    : "正在执行同步…")}
          </span>
        </div>
        <div className="flex items-center gap-3 font-mono text-[11.5px] text-muted-foreground tabular-nums">
          <span>已处理 {(rows ?? 0).toLocaleString()} 行</span>
          <span>耗时 {formatDuration(durationMs)}</span>
        </div>
      </div>
      <div className="grid grid-cols-5 gap-1.5">
        {STAGES.map((st, idx) => {
          const done = isConfirmed || (activeIdx >= 0 && idx < activeIdx);
          const current = !isConfirmed && activeIdx === idx;
          return (
            <div key={st.id} className="space-y-1">
              <div
                className={`h-1.5 rounded-full transition-colors ${
                  isFailed
                    ? "bg-destructive/30"
                    : isCanceled
                      ? "bg-amber-500/35"
                      : done
                        ? "bg-emerald-500"
                        : current
                          ? "bg-teal-500"
                          : "bg-border"
                }`}
              />
              <div
                className={`truncate text-[11.5px] ${
                  done || current ? "font-medium text-foreground" : "text-muted-foreground"
                }`}
              >
                {st.label}
              </div>
            </div>
          );
        })}
      </div>
    </div>
  );
}

function shortColumnType(type?: string): string {
  const t = (type || "").toUpperCase();
  if (t.includes("TIMESTAMP WITH TIME ZONE")) return "TIMESTAMPTZ";
  if (t.includes("TIMESTAMP")) return "TIMESTAMP";
  if (t.includes("DATETIME")) return "DATETIME";
  if (t.includes("CHARACTER VARYING")) return "VARCHAR";
  return t.replace(/\(.+\)/, "").trim() || "COL";
}

function ColumnFieldSelect({
  value,
  columns,
  onChange,
  placeholder,
  className,
  prioritize,
}: {
  value: string;
  columns?: TableSchema["columns"];
  onChange: (next: string) => void;
  placeholder: string;
  className?: string;
  prioritize?: "pk" | "time";
}) {
  const cols = columns || [];
  if (cols.length === 0) {
    return (
      <Input
        className={className}
        value={value}
        placeholder={placeholder}
        onChange={(e) => onChange(e.target.value)}
      />
    );
  }
  const ordered =
    prioritize === "pk"
      ? [...cols].sort((a, b) => {
          const score = (c: TableSchema["columns"][number]) =>
            c.primaryKey ? 2 : c.name.toLowerCase() === "id" ? 1 : 0;
          return score(b) - score(a);
        })
      : prioritize === "time"
        ? [...cols].sort((a, b) => {
            const score = (c: TableSchema["columns"][number]) => {
              const isTime = /timestamp|datetime|date/i.test(c.type || "");
              if (isTime && /update|modif/i.test(c.name)) return 3;
              if (isTime) return 2;
              if (/update|modif|create/i.test(c.name)) return 1;
              return 0;
            };
            return score(b) - score(a);
          })
        : cols;
  const hasCurrent = !value || cols.some((c) => c.name === value);
  return (
    <Select value={value || undefined} onValueChange={onChange}>
      <SelectTrigger className={className}>
        <SelectValue placeholder={placeholder}>
          <span className="truncate font-mono">{value || placeholder}</span>
        </SelectValue>
      </SelectTrigger>
      <SelectContent className="max-h-64 min-w-[220px]">
        {!hasCurrent && (
          <SelectItem value={value} className="font-mono text-[11.5px]">
            <span className="flex w-full items-center justify-between gap-3">
              <span className="truncate">{value}</span>
              <span className="shrink-0 text-[11.5px] text-amber-600">当前值</span>
            </span>
          </SelectItem>
        )}
        {ordered.map((c) => {
          const isTime = /timestamp|datetime|date/i.test(c.type || "");
          return (
            <SelectItem key={c.name} value={c.name} className="font-mono text-[11.5px]">
              <span className="flex w-full items-center justify-between gap-3">
                <span className="truncate">{c.name}</span>
                <span className="shrink-0 text-[11.5px] text-muted-foreground">
                  {c.primaryKey ? "PK · " : isTime ? "时间 · " : ""}
                  {shortColumnType(c.type)}
                </span>
              </span>
            </SelectItem>
          );
        })}
      </SelectContent>
    </Select>
  );
}

interface WizardStreamDraft {
  table: TableSchema;
  enabled: boolean;
  targetTable: string;
  mode: "incremental" | "full";
  primaryKey: string;
  cursorField: string;
  filterRule?: import("@/types/studio").SyncFilterRule | null;
  whereClause?: string;
  mappings: ColumnMapping[];
}

export function SyncPanel() {
  const { state, workspace, dispatch, refreshWorkspace, production } = useStudio();
  const syncConns = workspace.connections.filter(
    (c) => c.role === "source" && isSupportedSyncConnection(c),
  );
  const cdcConns = syncConns.filter((c) =>
    /mysql|maria|oceanbase|postgres|kingbase/i.test(`${c.family || ""} ${c.kind || ""}`),
  );
  const jobs = workspace.syncJobs ?? [];
  const connById = (id: string) => workspace.connections.find((c) => c.id === id);

  const [search, setSearch] = useState("");
  const [modeFilter, setModeFilter] = useState("all");
  const [onlyFailed, setOnlyFailed] = useState(false);
  const [activeJobId, setActiveJobId] = useState<string>(() =>
    state.focus?.startsWith("sync/") && jobs.some((j) => j.id === state.focus?.slice(5))
      ? state.focus.slice(5)
      : "",
  );
  const [detailTab, setDetailTab] = useState("overview");
  const [editMode, setEditMode] = useState<"wizard" | "yaml">("wizard");

  // Live SSE progress keyed by jobId
  const [progressByJob, setProgressByJob] = useState<Record<string, SyncProgressEvent>>({});
  const [runningJobs, setRunningJobs] = useState<Record<string, boolean>>({});

  // Detail drawer state
  const [batches, setBatches] = useState<SyncBatchDef[]>([]);
  const [batchesLoading, setBatchesLoading] = useState(false);
  const [batchStatusFilter, setBatchStatusFilter] = useState("all");
  const [expandedLogId, setExpandedLogId] = useState<string | null>(null);
  const [logCache, setLogCache] = useState<Record<string, string>>({});
  const [logLoadingId, setLogLoadingId] = useState("");
  const [replayKey, setReplayKey] = useState("");

  // Edit config draft
  const [editDraft, setEditDraft] = useState<SyncJobDef | null>(null);
  const [savingEdit, setSavingEdit] = useState(false);
  const [impactTarget, setImpactTarget] = useState<SyncJobDef | null>(null);
  const [scheduleTarget, setScheduleTarget] = useState<SyncJobDef | null>(null);
  const [manualRunTarget, setManualRunTarget] = useState<SyncJobDef | null>(null);
  const [manualRunBizDate, setManualRunBizDate] = useState("");
  const [manualRunTimezone, setManualRunTimezone] = useState("Asia/Shanghai");
  const [impactData, setImpactData] = useState<ImpactResponse | null>(null);
  const [impactLoading, setImpactLoading] = useState(false);

  // Create wizard state (aligned with prototype PipelineWizard)
  const [wizardOpen, setWizardOpen] = useState(false);
  const [wizardScenario, setWizardScenario] = useState<"batch" | "cdc">("batch");
  const [integrationTab, setIntegrationTab] = useState<"offline" | "realtime">("offline");
  const [cdcReloadKey, setCdcReloadKey] = useState(0);
  const [cdcSourceKey, setCdcSourceKey] = useState("");
  const [cdcTargetTable, setCdcTargetTable] = useState("");
  const [cdcPrimaryKey, setCdcPrimaryKey] = useState("");
  const [cdcMappings, setCdcMappings] = useState<ColumnMapping[]>([]);
  const [wizardStep, setWizardStep] = useState(0);
  const [wizardSourceId, setWizardSourceId] = useState("");
  const [wizardTableQuery, setWizardTableQuery] = useState("");
  const [wizardOnlySelected, setWizardOnlySelected] = useState(false);
  const [wizardTestingConn, setWizardTestingConn] = useState(false);
  const [wizardStorage, setWizardStorage] = useState<"local" | "s3">("local");
  const [wizardS3, setWizardS3] = useState({
    endpoint: "",
    bucket: "",
    prefix: "",
    region: "",
    accessRef: "",
    secretRef: "",
    pathStyle: true,
  });
  const [wizardStreams, setWizardStreams] = useState<Record<string, WizardStreamDraft>>({});
  const [wizardActiveMapKey, setWizardActiveMapKey] = useState("");
  const [manualTable, setManualTable] = useState({
    schema: "",
    table: "",
    targetTable: "",
    mode: "incremental" as "incremental" | "full",
    primaryKey: "id",
    cursorField: "updated_at",
  });
  const [creating, setCreating] = useState(false);

  const activeJob = jobs.find((j) => j.id === activeJobId) || null;
  const activeAsset = activeJob
    ? workspace.assets.find((a) => a.id === activeJob.currentAssetId)
    : undefined;
  const activeConn = activeJob ? connById(activeJob.connectionId) : undefined;
  const activeConnTable = activeConn?.tables?.find(
    (t) => t.schema === activeJob?.sourceSchema && t.name === activeJob?.sourceTable,
  );

  // Subscribe to SSE sync_progress events dispatched from store.tsx
  useEffect(() => {
    const handler = (evt: Event) => {
      const detail = (evt as CustomEvent<SyncProgressEvent>).detail;
      if (!detail?.jobId) return;
      setProgressByJob((prev) => ({ ...prev, [detail.jobId]: detail }));
      if (detail.stage === "confirmed" || detail.stage === "failed" || detail.stage === "canceled") {
        setRunningJobs((prev) => ({ ...prev, [detail.jobId]: false }));
        void refreshWorkspace(workspace.id).catch(() => undefined);
        if (detail.jobId === activeJobId) {
          void loadBatches(detail.jobId);
        }
        if (detail.stage === "confirmed") {
          toast.success(`同步完成：${detail.rows.toLocaleString()} 行`);
        } else if (detail.stage === "canceled") {
          toast.info("同步任务已中止");
        } else {
          toast.error(detail.message || "同步失败");
        }
      } else {
        setRunningJobs((prev) => ({ ...prev, [detail.jobId]: true }));
      }
    };
    window.addEventListener("ads:sync-progress", handler);
    return () => window.removeEventListener("ads:sync-progress", handler);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [activeJobId, workspace.id]);

  // Keep local runningJobs map consistent with authoritative backend status.
  useEffect(() => {
    setRunningJobs((prev) => {
      let changed = false;
      const next = { ...prev };
      for (const j of jobs) {
        if (next[j.id] && j.status && j.status !== "running") {
          next[j.id] = false;
          changed = true;
        }
      }
      return changed ? next : prev;
    });
  }, [jobs]);

  const loadBatches = async (jobId: string) => {
    if (!jobId) return;
    setBatchesLoading(true);
    try {
      const r = await api.listSyncBatches(workspace.id, jobId);
      setBatches((r.batches || []) as unknown as SyncBatchDef[]);
    } catch {
      setBatches([]);
    } finally {
      setBatchesLoading(false);
    }
  };

  useEffect(() => {
    if (!activeJob) {
      setEditDraft(null);
      setBatches([]);
      setExpandedLogId(null);
      return;
    }
    const baseMappings =
      activeJob.columnMappings && activeJob.columnMappings.length > 0
        ? activeJob.columnMappings
        : defaultMappingsForTable(activeConnTable);
    setEditDraft({ ...activeJob, columnMappings: baseMappings });
    setReplayKey("");
    setExpandedLogId(null);
    void loadBatches(activeJob.id);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [activeJob?.id, activeJob?.revision]);

  // Derived operational metrics (100% real from backend)
  const runningCount = jobs.filter((j) => j.status === "running" || runningJobs[j.id]).length;
  const totalSyncedRows = jobs.reduce((s, j) => s + (j.rowsSynced24h || 0), 0);
  const maxDurationMs = jobs.reduce((m, j) => Math.max(m, j.lastDurationMs || 0), 0);
  const totalFailedBatches = jobs.reduce((s, j) => s + (j.failedBatchCount || 0), 0);

  const visibleJobs = useMemo(() => {
    const q = search.trim().toLowerCase();
    return jobs.filter((j) => {
      if (modeFilter !== "all" && j.mode !== modeFilter) return false;
      if (onlyFailed && !(j.failedBatchCount || j.status === "failed")) return false;
      if (!q) return true;
      return (
        j.name.toLowerCase().includes(q) ||
        j.sourceTable.toLowerCase().includes(q) ||
        j.sourceSchema.toLowerCase().includes(q) ||
        j.targetTable.toLowerCase().includes(q)
      );
    });
  }, [jobs, search, modeFilter, onlyFailed]);

  const visibleBatches = useMemo(
    () => batches.filter((b) => batchStatusFilter === "all" || b.status === batchStatusFilter),
    [batches, batchStatusFilter],
  );
  const failedBatches = useMemo(
    () => batches.filter((b) => ["failed", "publish_blocked", "conflict"].includes(b.status)),
    [batches],
  );
  const chartData = useMemo(
    () =>
      [...batches]
        .reverse()
        .slice(-20)
        .map((b) => ({
          label: b.runKey.slice(-8),
          rows: b.rowCount || b.progressRows || 0,
          duration: Number(((b.durationMs || 0) / 1000).toFixed(2)),
        })),
    [batches],
  );

  const cancelSync = async (jobId: string) => {
    try {
      const r = await api.cancelSyncJob(workspace.id, jobId);
      setRunningJobs((prev) => ({ ...prev, [jobId]: false }));
      await refreshWorkspace(workspace.id).catch(() => undefined);
      if (activeJobId === jobId) await loadBatches(jobId);
      toast.info(r.message || "已发送中止信号");
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    }
  };

  const triggerSync = async (jobId: string, customRunKey?: string, bizDate?: string, timezone?: string) => {
    setRunningJobs((prev) => ({ ...prev, [jobId]: true }));
    setProgressByJob((prev) => ({
      ...prev,
      [jobId]: {
        jobId,
        runKey: customRunKey || "",
        stage: "preflight",
        status: "running",
        rows: 0,
        durationMs: 0,
        message: "已提交同步任务，等待执行…",
      },
    }));
    try {
      await api.runSyncJob(workspace.id, jobId, customRunKey || undefined, true, bizDate || undefined, timezone || undefined);
      toast.success("已触发同步任务，可在运行监控查看实时进度");
      // Fallback poll in case SSE is interrupted
      setTimeout(() => {
        void refreshWorkspace(workspace.id).catch(() => undefined);
        if (activeJobId === jobId) void loadBatches(jobId);
      }, 1500);
    } catch (e) {
      setRunningJobs((prev) => ({ ...prev, [jobId]: false }));
      toast.error(e instanceof Error ? e.message : String(e));
    }
  };

  const toggleLog = async (b: SyncBatchDef) => {
    if (expandedLogId === b.id) {
      setExpandedLogId(null);
      return;
    }
    setExpandedLogId(b.id);
    if (logCache[b.id] !== undefined) return;
    if (b.logText) {
      setLogCache((prev) => ({ ...prev, [b.id]: b.logText }));
      return;
    }
    setLogLoadingId(b.id);
    try {
      const r = await api.getSyncBatchLog(workspace.id, b.jobId, b.id);
      setLogCache((prev) => ({ ...prev, [b.id]: r.logText || r.error || "暂无日志输出" }));
    } catch {
      setLogCache((prev) => ({ ...prev, [b.id]: b.error || "日志加载失败" }));
    } finally {
      setLogLoadingId("");
    }
  };

  const saveEditConfig = async () => {
    if (!editDraft) return;
    if (editDraft.mode === "incremental" && !editDraft.cursorField.trim()) {
      return toast.error("增量模式请选择水位游标字段，或切换为全量模式");
    }
    const filterChanged =
      Boolean(activeJob?.confirmedWatermark) &&
      (editDraft.whereClause || "").trim() !== (activeJob?.whereClause || "").trim();
    if (filterChanged && editDraft.filterChangePolicy !== "keep" && editDraft.filterChangePolicy !== "reset") {
      return toast.error("过滤条件已变更且存在已确认水位，请明确选择水位策略（沿用或重置）");
    }
    setSavingEdit(true);
    try {
      const payload = {
        ...editDraft,
        columnMappings: editDraft.columnMappings || [],
      };
      await api.updateSyncJob(workspace.id, editDraft.id, payload);
      await refreshWorkspace(workspace.id);
      toast.success(`已保存 ${editDraft.name} 配置`);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setSavingEdit(false);
    }
  };

  const resetJobState = async (job: SyncJobDef) => {
    if (!confirm(`重置「${job.name}」的同步位点？下次运行将重新拉取数据。`)) return;
    try {
      await api.resetSyncJobState(workspace.id, job.id);
      await refreshWorkspace(workspace.id);
      toast.success("已重置同步位点");
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    }
  };

  const removeJob = async (job: SyncJobDef) => {
    setImpactTarget(job);
    setImpactData(null);
    setImpactLoading(true);
    try {
      const imp = await api.getImpact(workspace.id, "sync", job.id);
      setImpactData(imp);
    } catch {
      setImpactData({
        kind: "sync",
        id: job.id,
        items: [],
        byKind: { asset: 0, model: 0, workflow: 0, tool: 0 },
        counts: { total: 0 },
        complete: false,
        truncated: false,
        warnings: ["影响分析请求失败，无法确认无下游依赖"],
        note: "基于资产血缘、模型输入、工作流节点与 SQL 表标识符匹配",
      });
    } finally {
      setImpactLoading(false);
    }
  };

  const confirmRemoveJob = async () => {
    if (!impactTarget) return;
    const job = impactTarget;
    setImpactTarget(null);
    try {
      await api.deleteSyncJob(workspace.id, job.id);
      if (activeJobId === job.id) setActiveJobId("");
      await refreshWorkspace(workspace.id);
      toast.success("同步任务已删除");
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    }
  };

  const openStandaloneTaskDialog = (job: SyncJobDef) => {
    setScheduleTarget(job);
  };

  const requestManualSync = (job: SyncJobDef) => {
    const usesVars = /\$\{(?:bizdate|biz_date|bizdate_compact|biz_start|biz_end)\}/i.test(job.whereClause || "");
    if (usesVars) {
      setManualRunTarget(job);
      setManualRunBizDate(new Date().toISOString().slice(0, 10));
      setManualRunTimezone("Asia/Shanghai");
      return;
    }
    void triggerSync(job.id);
  };

  // ---------- Create Wizard Logic ----------
  const openWizard = (connId?: string, scenario: "batch" | "cdc" = "batch") => {
    const list = scenario === "cdc" ? cdcConns : syncConns;
    const initialConn = connId || list[0]?.id || "";
    setWizardScenario(scenario);
    setWizardSourceId(initialConn);
    setWizardStep(0);
    setWizardStorage("local");
    setWizardStreams({});
    setWizardActiveMapKey("");
    setCdcSourceKey("");
    setCdcTargetTable("");
    setCdcPrimaryKey("");
    setCdcMappings([]);
    setManualTable({
      schema: defaultSchemaForConnection(connById(initialConn)) || "",
      table: "",
      targetTable: "",
      mode: "incremental",
      primaryKey: "id",
      cursorField: "updated_at",
    });
    setWizardOpen(true);
  };

  const wizardConn =
    (wizardScenario === "cdc" ? cdcConns : syncConns).find((c) => c.id === wizardSourceId) ||
    (wizardScenario === "cdc" ? cdcConns[0] : syncConns[0]);
  const wizardTables = wizardConn?.tables || [];
  const wizardSteps =
    wizardScenario === "cdc"
      ? ["1. 数据源", "2. 选表与主键", "3. 字段映射", "4. 确认并启动"]
      : WIZARD_STEPS;

  useEffect(() => {
    if (!wizardOpen || !wizardConn) return;
    if (wizardSourceId !== wizardConn.id) setWizardSourceId(wizardConn.id);
    const next: Record<string, WizardStreamDraft> = {};
    for (const [idx, t] of (wizardConn.tables || []).entries()) {
      const k = tableKey(t);
      const cols = t.columns || [];
      // Smarter primary key default: explicit PK -> "id" -> first column.
      const pk =
        cols.find((c) => c.primaryKey)?.name ||
        cols.find((c) => c.name.toLowerCase() === "id")?.name ||
        cols[0]?.name ||
        "id";
      // Smarter watermark default: ONLY time/update columns, NEVER foreign keys like ticket_id!
      const isTimeCol = (c: { name: string; type: string }) =>
        /timestamp|datetime|date/i.test(c.type || "");
      const cursor =
        cols.find((c) => /^(update_time|updated_at|modify_time|modified_at|gmt_modified|last_modified)$/i.test(c.name))?.name ||
        cols.find((c) => /update|modif/i.test(c.name) && isTimeCol(c))?.name ||
        cols.find((c) => /^(create_time|created_at|gmt_create)$/i.test(c.name))?.name ||
        cols.find((c) => isTimeCol(c))?.name ||
        "";
      next[k] = {
        table: t,
        enabled: idx === 0,
        targetTable: `raw_${t.name}`,
        mode: cursor ? "incremental" : "full",
        primaryKey: pk,
        cursorField: cursor,
        mappings: defaultMappingsForTable(t),
      };
    }
    setWizardStreams(next);
    setWizardTableQuery("");
    setWizardOnlySelected(false);
    const first = wizardConn.tables?.[0];
    setWizardActiveMapKey(first ? tableKey(first) : "");
    setManualTable((m) => ({ ...m, schema: defaultSchemaForConnection(wizardConn) || m.schema }));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [wizardConn?.id, wizardOpen]);

  useEffect(() => {
    if (!wizardOpen || wizardScenario !== "cdc" || !wizardConn) return;
    const tables = wizardConn.tables || [];
    if (tables.length === 0) {
      setManualTable((m) => ({ ...m, schema: defaultSchemaForConnection(wizardConn) || m.schema }));
      return;
    }
    const current = tables.find((t) => tableKey(t) === cdcSourceKey);
    if (current) {
      const currentCols = new Set(current.columns.map((c) => c.name.toLowerCase()));
      if (!cdcMappings.length || cdcMappings.some((m) => !currentCols.has(m.sourceColumn.toLowerCase()))) {
        setCdcMappings(defaultMappingsForTable(current));
      }
      return;
    }
    const first = tables[0];
    setCdcSourceKey(tableKey(first));
    setCdcTargetTable(`raw_${first.name}`);
    setCdcPrimaryKey(defaultPrimaryKeyForTable(first));
    setCdcMappings(defaultMappingsForTable(first));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [wizardOpen, wizardScenario, wizardConn?.id, wizardTables.length]);

  const chooseCdcTable = (t: TableSchema) => {
    const k = tableKey(t);
    if (k !== cdcSourceKey) {
      setCdcMappings(defaultMappingsForTable(t));
    }
    setCdcSourceKey(k);
    setCdcTargetTable(`raw_${t.name}`);
    setCdcPrimaryKey(defaultPrimaryKeyForTable(t));
  };

  const selectedWizardStreams = useMemo(
    () => Object.values(wizardStreams).filter((s) => s.enabled),
    [wizardStreams],
  );
  const filteredWizardEntries = useMemo(() => {
    const q = wizardTableQuery.trim().toLowerCase();
    return Object.entries(wizardStreams).filter(([, s]) => {
      if (wizardOnlySelected && !s.enabled) return false;
      if (!q) return true;
      return (
        s.table.name.toLowerCase().includes(q) ||
        s.table.schema.toLowerCase().includes(q) ||
        s.targetTable.toLowerCase().includes(q)
      );
    });
  }, [wizardStreams, wizardTableQuery, wizardOnlySelected]);
  const currentWizardMapStream =
    selectedWizardStreams.find((s) => tableKey(s.table) === wizardActiveMapKey) ||
    selectedWizardStreams[0];
  const cdcSelectedTable = wizardTables.find((t) => tableKey(t) === cdcSourceKey);
  const cdcActiveMappings = cdcMappings.filter((m) => m.enabled && m.transform !== "drop");
  const cdcEffectivePk = (() => {
    const srcPk = cdcPrimaryKey || (cdcSelectedTable ? defaultPrimaryKeyForTable(cdcSelectedTable) : "");
    const hit = cdcActiveMappings.find((m) => m.sourceColumn.toLowerCase() === srcPk.toLowerCase());
    return hit?.targetColumn || srcPk;
  })();
  const filteredCdcTables = useMemo(() => {
    const q = wizardTableQuery.trim().toLowerCase();
    if (!q) return wizardTables;
    return wizardTables.filter(
      (t) =>
        t.name.toLowerCase().includes(q) ||
        t.schema.toLowerCase().includes(q) ||
        `raw_${t.name}`.toLowerCase().includes(q),
    );
  }, [wizardTables, wizardTableQuery]);

  const refreshWizardMetadata = async (connId: string) => {
    if (!connId) return;
    setWizardTestingConn(true);
    try {
      const r = await api.testSavedConnection(workspace.id, connId);
      await refreshWorkspace(workspace.id);
      toast.success(`已刷新源表元数据（${(r.tables || []).length} 张表）`);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setWizardTestingConn(false);
    }
  };

  const submitWizard = async (runImmediately: boolean) => {
    if (!wizardConn) return toast.error("请先选择或新建同步连接");
    const targets = selectedWizardStreams;
    const useManual = targets.length === 0 && manualTable.table.trim();
    if (!targets.length && !useManual) {
      return toast.error("请至少选择一张源表，或手动填写表名");
    }
    if (!useManual) {
      const missingCursor = targets.find((s) => s.mode === "incremental" && !s.cursorField.trim());
      if (missingCursor) {
        return toast.error(`请为 ${missingCursor.table.name} 选择水位字段，或将模式改为全量`);
      }
    } else if (manualTable.mode === "incremental" && !manualTable.cursorField.trim()) {
      return toast.error("增量模式请填写水位字段，或切换为全量模式");
    }
    if (wizardStorage === "s3" && (!wizardS3.bucket.trim() || !wizardS3.accessRef.trim() || !wizardS3.secretRef.trim())) {
      return toast.error("S3 存储需要填写桶名与凭据引用");
    }
    setCreating(true);
    try {
      const createdIds: string[] = [];
      const s3Fields =
        wizardStorage === "s3"
          ? {
              s3Endpoint: wizardS3.endpoint.trim(),
              s3Bucket: wizardS3.bucket.trim(),
              s3Prefix: wizardS3.prefix.trim(),
              s3Region: wizardS3.region.trim(),
              s3PathStyle: wizardS3.pathStyle,
              s3AccessRef: wizardS3.accessRef.trim(),
              s3SecretRef: wizardS3.secretRef.trim(),
            }
          : {};
      if (useManual) {
        const tname = manualTable.table.trim();
        const saved = (await api.createSyncJob(workspace.id, {
          connectionId: wizardConn.id,
          name: `${manualTable.targetTable.trim() || "raw_" + tname}_sync`,
          sourceSchema: manualTable.schema.trim() || defaultSchemaForConnection(wizardConn),
          sourceTable: tname,
          targetTable: manualTable.targetTable.trim() || `raw_${tname}`,
          primaryKey: manualTable.primaryKey.trim() || "id",
          cursorField: manualTable.mode === "incremental" ? manualTable.cursorField.trim() : "",
          mode: manualTable.mode,
          storageMode: wizardStorage,
          ...s3Fields,
        })) as any;
        createdIds.push(String(saved.id));
      } else {
        for (const s of targets) {
          const saved = (await api.createSyncJob(workspace.id, {
            connectionId: wizardConn.id,
            name: `${s.targetTable}_sync`,
            sourceSchema: s.table.schema,
            sourceTable: s.table.name,
            targetTable: s.targetTable.trim() || `raw_${s.table.name}`,
            primaryKey: s.primaryKey.trim() || "id",
            cursorField: s.mode === "incremental" ? s.cursorField.trim() : "",
            mode: s.mode,
            storageMode: wizardStorage,
            filterRule: s.filterRule ?? undefined,
            whereClause: s.whereClause?.trim() || undefined,
            columnMappings: s.mappings,
            ...s3Fields,
          })) as any;
          createdIds.push(String(saved.id));
        }
      }
      await refreshWorkspace(workspace.id);
      setWizardOpen(false);
      toast.success(`已创建 ${createdIds.length} 个同步任务`);
      if (createdIds[0]) {
        setActiveJobId(createdIds[0]);
        setDetailTab("overview");
      }
      if (runImmediately) {
        for (const jid of createdIds) {
          void triggerSync(jid);
        }
      }
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setCreating(false);
    }
  };

  const submitCDC = async (start: boolean) => {
    if (!wizardConn) return toast.error("请先选择同步连接");
    let schema = "";
    let sourceTable = "";
    let targetTable = "";
    let primaryKey = "";
    if (wizardTables.length > 0) {
      const t = wizardTables.find((x) => tableKey(x) === cdcSourceKey);
      if (!t) return toast.error("请选择一张源表");
      schema = t.schema;
      sourceTable = t.name;
      targetTable = cdcTargetTable.trim() || `raw_${t.name}`;
      primaryKey = cdcPrimaryKey.trim() || defaultPrimaryKeyForTable(t);
    } else {
      if (!manualTable.table.trim()) return toast.error("请填写源表名");
      schema = manualTable.schema.trim() || defaultSchemaForConnection(wizardConn) || "";
      sourceTable = manualTable.table.trim();
      targetTable = manualTable.targetTable.trim() || `raw_${sourceTable}`;
      primaryKey = manualTable.primaryKey.trim() || "id";
    }
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(targetTable)) {
      return toast.error("目标表名必须是合法标识符（字母、数字、下划线）");
    }
    setCreating(true);
    try {
      await api.createCDCJob(workspace.id, {
        name: `${targetTable}_cdc`,
        connectionId: wizardConn.id,
        sourceSchema: schema,
        sourceTable,
        targetTable,
        primaryKeys: primaryKey ? [primaryKey] : undefined,
        columnMappings: wizardTables.length > 0 && cdcMappings.length > 0 ? cdcMappings : undefined,
        start,
      });
      toast.success(start ? "实时同步任务已创建并启动，正在建立一致快照" : "实时同步任务已保存");
      setWizardOpen(false);
      setIntegrationTab("realtime");
      setCdcReloadKey((k) => k + 1);
      void refreshWorkspace(workspace.id);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setCreating(false);
    }
  };

  const activeProgress = activeJob ? progressByJob[activeJob.id] : undefined;
  const activeLatestBatch = batches[0];
  const isActiveRunning = Boolean(activeJob && (runningJobs[activeJob.id] || activeJob.status === "running"));

  return (
    <div className="space-y-4">
      <PageHeader
        title="数据集成"
        description="离线同步基于 dlt 批量抽取入仓 DuckLake；实时同步基于 MySQL Binlog / PostgreSQL 逻辑复制持续写入 DuckLake 并保留历史快照。"
        actions={
          integrationTab === "realtime" ? (
            <Button size="sm" onClick={() => openWizard(undefined, "cdc")}>
              <Activity /> 新建实时同步
            </Button>
          ) : (
            <Button size="sm" onClick={() => openWizard(undefined, "batch")}>
              <Plus /> 新建离线同步
            </Button>
          )
        }
      />

      <Tabs value={integrationTab} onValueChange={(v) => setIntegrationTab(v as "offline" | "realtime")}>
        <TabsList>
          <TabsTrigger value="offline">离线同步</TabsTrigger>
          <TabsTrigger value="realtime">实时同步</TabsTrigger>
        </TabsList>
      </Tabs>

      {integrationTab === "realtime" ? (
        <CdcJobsPanel workspaceId={workspace.id} reloadKey={cdcReloadKey} />
      ) : jobs.length === 0 ? (
        <Card className="border-dashed">
          <CardContent className="space-y-3 py-12 text-center">
            <div className="mx-auto flex h-11 w-11 items-center justify-center rounded-xl bg-teal-600/10 text-teal-700 dark:text-teal-300">
              <Database className="h-5 w-5" />
            </div>
            <div className="text-[14px] font-medium">当前空间无离线同步任务（零 ETL 直连模式）</div>
            <p className="mx-auto max-w-md text-[12.5px] text-muted-foreground">
              可直接基于只读数据源创建 MCP 工具，或通过离线同步向导勾选源表、配置字段映射并同步入仓 DuckLake；需要持续捕获源端变更可切换到「实时同步」。
            </p>
            <div className="flex justify-center gap-2 pt-1">
              <Button variant="outline" size="sm" onClick={() => dispatch({ type: "SET_PAGE", page: "tools" })}>
                创建直连工具
              </Button>
              <Button size="sm" onClick={() => openWizard(undefined, "batch")}>
                <Plus /> 新建离线同步
              </Button>
            </div>
          </CardContent>
        </Card>
      ) : (
        <div className="space-y-3">
          {/* 4-cell KPI summary bar matching prototype PipelinesPage */}
          <div className="grid grid-cols-2 divide-y overflow-hidden rounded-xl border bg-card sm:grid-cols-4 sm:divide-x sm:divide-y-0">
            <div className="px-4 py-3">
              <div className="text-[12px] text-muted-foreground">运行中 / 总任务</div>
              <div className="mt-0.5 text-[15px] font-semibold tabular-nums">
                {runningCount}{" "}
                <span className="text-[12px] font-normal text-muted-foreground">/ {jobs.length}</span>
              </div>
            </div>
            <div className="px-4 py-3">
              <div className="text-[12px] text-muted-foreground">累计已确认行数</div>
              <div className="mt-0.5 text-[15px] font-semibold tabular-nums">
                {totalSyncedRows.toLocaleString()}
              </div>
            </div>
            <div className="px-4 py-3">
              <div className="text-[12px] text-muted-foreground">最近最大耗时</div>
              <div className="mt-0.5 text-[15px] font-semibold tabular-nums">{formatDuration(maxDurationMs)}</div>
            </div>
            <button
              type="button"
              onClick={() => setOnlyFailed((v) => !v)}
              className={`px-4 py-3 text-left transition-colors hover:bg-muted/30 ${
                onlyFailed ? "bg-amber-500/10" : ""
              }`}
              title="点击仅看含失败或异常批次的任务（按批次粒度重试恢复）"
            >
              <div className="text-[12px] text-muted-foreground">
                异常 / 阻塞批次{onlyFailed ? "（筛选中）" : ""}
              </div>
              <div
                className={`mt-0.5 text-[15px] font-semibold tabular-nums ${
                  totalFailedBatches > 0 ? "text-amber-600 dark:text-amber-400" : ""
                }`}
              >
                {totalFailedBatches}
              </div>
            </button>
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
                    value={search}
                    onChange={(e) => setSearch(e.target.value)}
                  />
                </div>
                <Select value={modeFilter} onValueChange={setModeFilter}>
                  <SelectTrigger className="w-32">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="all">全部模式</SelectItem>
                    <SelectItem value="incremental">增量同步</SelectItem>
                    <SelectItem value="full">全量同步</SelectItem>
                  </SelectContent>
                </Select>
              </div>
              <span className="text-[12px] text-muted-foreground tabular-nums">
                {visibleJobs.length} 条同步任务
              </span>
            </div>

            <div className="w-full overflow-x-auto">
              <Table>
                <TableHeader className="bg-muted/30">
                  <TableRow className="hover:bg-muted/30">
                    <TableHead>任务名称</TableHead>
                    <TableHead className="hidden min-[1400px]:table-cell">同步链路</TableHead>
                    <TableHead>模式</TableHead>
                    <TableHead>状态</TableHead>
                    <TableHead className="text-right">已同步行数</TableHead>
                    <TableHead className="text-right">最近耗时</TableHead>
                    <TableHead className="text-right">操作</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {visibleJobs.map((j) => {
                    const src = connById(j.connectionId);
                    const prog = progressByJob[j.id];
                    const isRun = Boolean(runningJobs[j.id] || j.status === "running");
                    const mapCount = (j.columnMappings || []).filter((m) => m.enabled && m.transform !== "drop").length;
                    return (
                      <TableRow
                        key={j.id}
                        className="cursor-pointer"
                        onClick={() => {
                          setActiveJobId(j.id);
                          setDetailTab("overview");
                        }}
                      >
                        <TableCell className="max-w-[320px]">
                          <div className="min-w-0 space-y-0.5">
                            <div className="flex flex-wrap items-center gap-2">
                              <span className="truncate font-semibold text-foreground">{j.name}</span>
                              {j.filterStatus === "active" && (
                                <Badge variant="secondary" className="text-[11px]">
                                  过滤
                                </Badge>
                              )}
                              {j.filterStatus === "legacy_pending" && (
                                <Badge
                                  variant="outline"
                                  className="border-amber-500/45 bg-amber-500/10 text-[11px] text-amber-700 dark:text-amber-300"
                                >
                                  旧规则待确认
                                </Badge>
                              )}
                              {j.failedBatchCount ? (
                                <Badge
                                  variant="outline"
                                  className="gap-1 border-amber-500/35 bg-amber-500/10 text-amber-700 dark:text-amber-300"
                                >
                                  <AlertTriangle className="h-3 w-3" /> 异常 {j.failedBatchCount}
                                </Badge>
                              ) : null}
                            </div>
                            <div className="font-mono text-[11.5px] text-muted-foreground">
                              {j.sourceSchema}.{j.sourceTable} → main.{j.targetTable}
                              {mapCount > 0 ? <span className="font-sans"> · 映射 {mapCount} 列</span> : ""}
                            </div>
                            {isRun && prog && (
                              <StageProgressBar
                                compact
                                stage={prog.stage}
                                status={prog.status}
                                rows={prog.rows}
                                durationMs={prog.durationMs}
                              />
                            )}
                          </div>
                        </TableCell>
                        <TableCell className="hidden min-[1400px]:table-cell">
                          <div className="inline-flex items-center gap-2 rounded-lg border bg-muted/25 px-2.5 py-1 text-[12px]">
                            <span className="inline-flex items-center gap-1.5 font-medium text-foreground">
                              {src && <DbIcon kind={src.kind} size="xs" />}
                              {src?.name || "连接缺失"}
                            </span>
                            <ArrowRight className="h-3 w-3 text-muted-foreground" />
                            <span className="inline-flex items-center gap-1.5 font-medium text-foreground">
                              <DbIcon kind="duckdb" size="xs" />
                              DuckLake
                            </span>
                          </div>
                        </TableCell>
                        <TableCell>
                          <SyncModeBadge mode={j.mode === "full" ? "full_overwrite" : "incremental_upsert"} />
                        </TableCell>
                        <TableCell>
                          <StatusDot
                            status={
                              isRun
                                ? "running"
                                : j.status === "success"
                                  ? "published"
                                  : j.status === "failed"
                                    ? "error"
                                    : "standby"
                            }
                            label={
                              isRun
                                ? "同步中"
                                : j.status === "success"
                                  ? "成功"
                                  : j.status === "failed"
                                    ? "失败"
                                    : j.status === "canceled"
                                      ? "已中止"
                                      : "待运行"
                            }
                          />
                        </TableCell>
                        <TableCell className="text-right text-[12px] font-medium tabular-nums">
                          {(j.rowsSynced24h || 0).toLocaleString()}
                        </TableCell>
                        <TableCell className="text-right text-[12px] text-muted-foreground tabular-nums">
                          {formatDuration(j.lastDurationMs)}
                        </TableCell>
                        <TableCell className="text-right" onClick={(e) => e.stopPropagation()}>
                          <div className="inline-flex items-center justify-end gap-1">
                            <Button
                              variant="outline"
                              size="xs"
                              onClick={() => {
                                setActiveJobId(j.id);
                                setDetailTab("runs");
                              }}
                            >
                              详情
                            </Button>
                            {production && (
                              <Button
                                variant="outline"
                                size="xs"
                                title="独立调度"
                                onClick={() => openStandaloneTaskDialog(j)}
                              >
                                <Settings2 className="h-3 w-3" />
                                调度
                              </Button>
                            )}
                            {isRun ? (
                              <Button
                                variant="outline"
                                size="xs"
                                className="border-destructive/40 text-destructive hover:bg-destructive/10"
                                onClick={() => void cancelSync(j.id)}
                              >
                                <Square className="h-3 w-3" />
                                中止
                              </Button>
                            ) : (
                              <Button
                                variant="ghost"
                                size="xs"
                                onClick={() => void triggerSync(j.id)}
                              >
                                <RefreshCw />
                                同步
                              </Button>
                            )}
                          </div>
                        </TableCell>
                      </TableRow>
                    );
                  })}
                </TableBody>
              </Table>
            </div>

            {!visibleJobs.length && (
              <div className="p-10 text-center text-[13px] text-muted-foreground">暂无匹配的同步任务</div>
            )}
          </div>
        </div>
      )}

      {/* Detail Sheet (5 tabs aligned with prototype PipelinesPage) */}
      <Sheet open={Boolean(activeJob)} onOpenChange={(o) => !o && setActiveJobId("")}>
        <SheetContent className="flex w-full flex-col p-0 sm:max-w-4xl">
          {activeJob && editDraft && (
            <>
              <SheetHeader className="border-b px-6 py-4">
                <div className="flex flex-wrap items-center justify-between gap-2 pr-6">
                  <SheetTitle className="flex flex-wrap items-center gap-2 font-mono text-[15px]">
                    {activeConn && <DbIcon kind={activeConn.kind} size="sm" />}
                    <span>{activeJob.name}</span>
                    <ArrowRight className="h-3.5 w-3.5 text-muted-foreground" />
                    <DbIcon kind="duckdb" size="sm" />
                    <StatusDot
                      status={
                        isActiveRunning
                          ? "running"
                          : activeJob.status === "success"
                            ? "published"
                            : activeJob.status === "failed"
                              ? "error"
                              : "standby"
                      }
                      label={
                        isActiveRunning
                          ? "运行中"
                          : activeJob.status === "success"
                            ? "成功"
                            : activeJob.status === "failed"
                              ? "失败"
                              : activeJob.status === "canceled"
                                ? "已中止"
                                : "待运行"
                      }
                    />
                    <Badge variant="outline" className="text-[11px]">
                      rev {activeJob.revision}
                    </Badge>
                  </SheetTitle>
                  <div className="flex items-center gap-2">
                    {isActiveRunning ? (
                      <Button
                        size="sm"
                        variant="outline"
                        className="border-destructive/40 text-destructive hover:bg-destructive/10"
                        onClick={() => void cancelSync(activeJob.id)}
                      >
                        <Square className="h-3.5 w-3.5" /> 中止同步
                      </Button>
                    ) : (
                      <Button size="sm" onClick={() => requestManualSync(activeJob)}>
                        <Play /> 立即同步
                      </Button>
                    )}
                    <Button
                      size="sm"
                      variant="ghost"
                      className="text-muted-foreground"
                      onClick={() => void removeJob(activeJob)}
                    >
                      <Trash2 /> 删除
                    </Button>
                  </div>
                </div>
                <SheetDescription className="text-[12px]">
                  <span className="font-mono">
                    {activeJob.sourceSchema}.{activeJob.sourceTable} → main.{activeJob.targetTable}
                  </span>
                  {activeJob.description ? ` · ${activeJob.description}` : ""}
                </SheetDescription>
              </SheetHeader>

              <div className="flex-1 overflow-y-auto px-6 py-4">
                <Tabs value={detailTab} onValueChange={setDetailTab}>
                  <TabsList>
                    <TabsTrigger value="overview">运行监控</TabsTrigger>
                    <TabsTrigger value="runs">运行实例 ({batches.length})</TabsTrigger>
                    <TabsTrigger value="config">配置与映射</TabsTrigger>
                    <TabsTrigger value="state">表与位点 State</TabsTrigger>
                    <TabsTrigger value="dlq">异常与死信 ({failedBatches.length})</TabsTrigger>
                  </TabsList>

                  {/* 1. Overview */}
                  <TabsContent value="overview" className="mt-4 space-y-4">
                    {(activeProgress || activeLatestBatch) && (
                      <StageProgressBar
                        stage={activeProgress?.stage || activeLatestBatch?.stage || activeLatestBatch?.status}
                        status={activeProgress?.status || activeLatestBatch?.status}
                        rows={
                          isActiveRunning
                            ? activeProgress?.rows ?? activeLatestBatch?.progressRows ?? 0
                            : activeLatestBatch?.rowCount ?? activeProgress?.rows ?? 0
                        }
                        durationMs={activeProgress?.durationMs || activeLatestBatch?.durationMs}
                        message={activeProgress?.message || activeLatestBatch?.error}
                      />
                    )}
                    <div className="grid gap-3 sm:grid-cols-3">
                      <div className="rounded-lg border p-3">
                        <div className="text-[11.5px] text-muted-foreground">同步模式</div>
                        <div className="mt-0.5 text-[13px] font-medium">
                          {activeJob.mode === "full" ? "全量覆盖（主键合并）" : "水位增量（主键合并）"}
                        </div>
                        <div className="mt-0.5 font-mono text-[11px] text-muted-foreground">
                          PK {activeJob.primaryKey}
                          {activeJob.cursorField ? ` · ${activeJob.cursorField}` : ""}
                        </div>
                      </div>
                      <div className="rounded-lg border p-3">
                        <div className="text-[11.5px] text-muted-foreground">存储目标</div>
                        <div className="mt-0.5 flex items-center gap-1.5 text-[13px] font-medium">
                          {activeJob.storageMode === "s3" ? (
                            <>
                              <Cloud className="h-3.5 w-3.5" /> S3 对象存储
                            </>
                          ) : (
                            <>
                              <HardDrive className="h-3.5 w-3.5" /> DuckLake（内置统一存储）
                            </>
                          )}
                        </div>
                      </div>
                      <div className="rounded-lg border p-3">
                        <div className="text-[11.5px] text-muted-foreground">最近完成</div>
                        <div className="mt-0.5 text-[13px] font-medium tabular-nums">
                          {formatShortTime(activeJob.lastRunAt)}
                        </div>
                      </div>
                    </div>
                    {activeJob.lastError && (
                      <div className="rounded-lg border border-destructive/30 bg-destructive/5 px-3 py-2 text-[12px] text-destructive">
                        {activeJob.lastError}
                      </div>
                    )}
                    <div className="h-[240px] rounded-lg border p-4">
                      <div className="mb-2 text-[12px] font-medium text-muted-foreground">批次同步行数</div>
                      {chartData.length > 0 ? (
                        <ResponsiveContainer width="100%" height="88%" minWidth={0}>
                          <AreaChart data={chartData} margin={{ top: 8, right: 16, left: -12, bottom: 0 }}>
                            <CartesianGrid strokeDasharray="3 3" stroke="var(--border)" vertical={false} />
                            <XAxis
                              dataKey="label"
                              tick={{ fontSize: 11, fill: "var(--muted-foreground)" }}
                              axisLine={false}
                              tickLine={false}
                            />
                            <YAxis
                              tick={{ fontSize: 11, fill: "var(--muted-foreground)" }}
                              axisLine={false}
                              tickLine={false}
                            />
                            <Tooltip
                              contentStyle={{
                                backgroundColor: "var(--popover)",
                                borderColor: "var(--border)",
                                borderRadius: 8,
                                fontSize: 12,
                              }}
                            />
                            <Area
                              type="monotone"
                              dataKey="rows"
                              name="行数"
                              stroke="var(--chart-1)"
                              fill="var(--chart-1)"
                              fillOpacity={0.14}
                              strokeWidth={2}
                              isAnimationActive={false}
                            />
                          </AreaChart>
                        </ResponsiveContainer>
                      ) : (
                        <div className="flex h-[85%] items-center justify-center text-[12px] text-muted-foreground">
                          运行同步后将在此展示真实批次趋势
                        </div>
                      )}
                    </div>
                  </TabsContent>

                  {/* 2. Run Instances */}
                  <TabsContent value="runs" className="mt-4 space-y-3">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex items-center gap-2">
                        <Select value={batchStatusFilter} onValueChange={setBatchStatusFilter}>
                          <SelectTrigger className="h-8 w-28 text-[12px]">
                            <SelectValue />
                          </SelectTrigger>
                          <SelectContent>
                            <SelectItem value="all">全部状态</SelectItem>
                            <SelectItem value="confirmed">已确认</SelectItem>
                            <SelectItem value="running">运行中</SelectItem>
                            <SelectItem value="failed">失败</SelectItem>
                          </SelectContent>
                        </Select>
                        <Button
                          size="sm"
                          variant="outline"
                          className="h-8 text-[12px]"
                          disabled={batchesLoading}
                          onClick={() => void loadBatches(activeJob.id)}
                        >
                          <RefreshCw className={batchesLoading ? "animate-spin" : ""} /> 刷新
                        </Button>
                      </div>
                      <div className="flex items-center gap-2">
                        <Input
                          className="h-8 w-44 font-mono text-[11.5px]"
                          value={replayKey}
                          onChange={(e) => setReplayKey(e.target.value)}
                          placeholder="指定 runKey 重放"
                        />
                        <Button
                          size="sm"
                          variant="outline"
                          className="h-8 text-[12px]"
                          disabled={!replayKey.trim() || isActiveRunning}
                          onClick={() => void triggerSync(activeJob.id, replayKey.trim())}
                        >
                          <RotateCcw /> 重放
                        </Button>
                      </div>
                    </div>

                    <div className="overflow-x-auto rounded-lg border">
                      <table className="w-full text-left text-[12px]">
                        <thead className="border-b bg-muted/40 text-[11.5px] text-muted-foreground">
                          <tr>
                            <th className="p-2.5">runKey</th>
                            <th className="p-2.5">状态 / 阶段</th>
                            <th className="p-2.5 text-right">行数</th>
                            <th className="p-2.5 text-right">耗时</th>
                            <th className="p-2.5">水位 / 快照</th>
                            <th className="p-2.5 text-right">操作</th>
                          </tr>
                        </thead>
                        <tbody className="divide-y">
                          {visibleBatches.map((b) => (
                            <Fragment key={b.id}>
                              <tr className="hover:bg-muted/20">
                                <td className="p-2.5 font-mono text-[11.5px] whitespace-nowrap">{b.runKey}</td>
                                <td className="p-2.5 whitespace-nowrap">
                                  <Badge
                                    variant={
                                      b.status === "confirmed"
                                        ? "secondary"
                                        : b.status === "failed" || b.status === "publish_blocked"
                                          ? "destructive"
                                          : "outline"
                                    }
                                  >
                                    {b.status === "confirmed"
                                      ? "已确认"
                                      : b.status === "failed"
                                        ? "失败"
                                        : b.status === "canceled"
                                          ? "已中止"
                                          : b.stage
                                            ? STAGES.find((s) => s.id === b.stage)?.label || b.stage
                                            : b.status}
                                  </Badge>
                                </td>
                                <td className="p-2.5 text-right font-mono tabular-nums">
                                  {(b.rowCount || b.progressRows || 0).toLocaleString()}
                                </td>
                                <td className="p-2.5 text-right font-mono text-muted-foreground tabular-nums">
                                  {formatDuration(b.durationMs)}
                                </td>
                                <td className="p-2.5 font-mono text-[11px] text-muted-foreground">
                                  {b.watermarkEnd ? <div>{b.watermarkEnd}</div> : null}
                                  {b.ducklakeSnapshotId ? <div>snap #{b.ducklakeSnapshotId}</div> : null}
                                  {!b.watermarkEnd && !b.ducklakeSnapshotId ? "—" : null}
                                </td>
                                <td className="p-2.5 text-right whitespace-nowrap">
                                  <Button
                                    variant="ghost"
                                    size="sm"
                                    className="h-6 gap-1 px-2 text-[11.5px]"
                                    onClick={() => void toggleLog(b)}
                                  >
                                    <Terminal className="h-3 w-3" /> 日志
                                  </Button>
                                  <Button
                                    variant="ghost"
                                    size="sm"
                                    className="h-6 gap-1 px-2 text-[11.5px]"
                                    disabled={isActiveRunning}
                                    onClick={() => void triggerSync(activeJob.id, b.runKey)}
                                  >
                                    <RotateCcw className="h-3 w-3" /> 重放
                                  </Button>
                                </td>
                              </tr>
                              {expandedLogId === b.id && (
                                <tr>
                                  <td colSpan={6} className="bg-muted/25 p-3">
                                    <div className="mb-1.5 flex items-center justify-between">
                                      <span className="font-mono text-[11px] text-muted-foreground">
                                        批次日志 · {formatShortTime(b.startedAt || b.createdAt)}
                                      </span>
                                      <CopyButton text={logCache[b.id] || ""} label="复制日志" size="xs" />
                                    </div>
                                    <pre className="max-h-72 overflow-auto rounded border bg-background p-2.5 font-mono text-[11px] leading-relaxed whitespace-pre-wrap">
                                      {logLoadingId === b.id
                                        ? "加载日志中…"
                                        : logCache[b.id] || b.error || "暂无日志"}
                                    </pre>
                                  </td>
                                </tr>
                              )}
                            </Fragment>
                          ))}
                          {visibleBatches.length === 0 && (
                            <tr>
                              <td colSpan={6} className="p-8 text-center text-muted-foreground">
                                暂无批次记录
                              </td>
                            </tr>
                          )}
                        </tbody>
                      </table>
                    </div>
                  </TabsContent>

                  {/* 3. Dual-mode Config & Column Mapping Editor */}
                  <TabsContent value="config" className="mt-4 space-y-4">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="inline-flex rounded-md border bg-muted/40 p-0.5">
                        <button
                          onClick={() => setEditMode("wizard")}
                          className={`rounded px-3 py-1 text-[12px] font-medium transition-colors ${
                            editMode === "wizard" ? "bg-background text-foreground shadow-xs" : "text-muted-foreground"
                          }`}
                        >
                          可视化配置
                        </button>
                        <button
                          onClick={() => setEditMode("yaml")}
                          className={`rounded px-3 py-1 text-[12px] font-medium transition-colors ${
                            editMode === "yaml" ? "bg-background text-foreground shadow-xs" : "text-muted-foreground"
                          }`}
                        >
                          YAML 视图
                        </button>
                      </div>
                      {editMode === "wizard" ? (
                        <Button size="sm" disabled={savingEdit} onClick={() => void saveEditConfig()}>
                          <Save className="h-3.5 w-3.5" /> {savingEdit ? "保存中…" : "保存配置"}
                        </Button>
                      ) : (
                        <CopyButton
                          text={toSyncJobYaml(editDraft, activeConn?.name || "")}
                          label="复制 YAML"
                          size="sm"
                        />
                      )}
                    </div>

                    {editMode === "wizard" ? (
                      <div className="space-y-4">
                        <div className="grid gap-3 sm:grid-cols-2">
                          <div className="space-y-1">
                            <Label className="text-[12px]">任务名称</Label>
                            <Input
                              value={editDraft.name}
                              onChange={(e) => setEditDraft({ ...editDraft, name: e.target.value })}
                              className="h-8 text-[12.5px]"
                            />
                          </div>
                          <div className="space-y-1">
                            <Label className="text-[12px]">同步模式</Label>
                            <Select
                              value={editDraft.mode}
                              onValueChange={(v) =>
                                setEditDraft({ ...editDraft, mode: v as "full" | "incremental" })
                              }
                            >
                              <SelectTrigger className="h-8 text-[12.5px]">
                                <SelectValue />
                              </SelectTrigger>
                              <SelectContent>
                                <SelectItem value="incremental">水位增量（主键合并）</SelectItem>
                                <SelectItem value="full">全量覆盖（主键合并）</SelectItem>
                              </SelectContent>
                            </Select>
                          </div>
                          <div className="space-y-1">
                            <Label className="text-[12px]">主键字段</Label>
                            <ColumnFieldSelect
                              value={editDraft.primaryKey}
                              columns={activeConnTable?.columns}
                              onChange={(v) => setEditDraft({ ...editDraft, primaryKey: v })}
                              placeholder="选择主键字段"
                              prioritize="pk"
                              className="h-8 w-full font-mono text-[12px]"
                            />
                          </div>
                          {editDraft.mode === "incremental" && (
                            <div className="space-y-1">
                              <Label className="text-[12px]">水位游标字段</Label>
                              <ColumnFieldSelect
                                value={editDraft.cursorField}
                                columns={activeConnTable?.columns}
                                onChange={(v) => setEditDraft({ ...editDraft, cursorField: v })}
                                placeholder="选择水位字段"
                                prioritize="time"
                                className="h-8 w-full font-mono text-[12px]"
                              />
                            </div>
                          )}
                        </div>

                        <SyncFilterEditor
                          wsId={workspace.id}
                          connectionId={editDraft.connectionId}
                          sourceSchema={editDraft.sourceSchema}
                          sourceTable={editDraft.sourceTable}
                          columns={activeConnTable?.columns || []}
                          mode={editDraft.mode}
                          cursorField={editDraft.cursorField}
                          watermark={activeJob?.confirmedWatermark}
                          filterRule={editDraft.filterRule}
                          whereClause={editDraft.whereClause}
                          filterStatus={editDraft.filterStatus}
                          whereClauseLegacy={editDraft.whereClauseLegacy}
                          onChange={(rule, expr) =>
                            setEditDraft({
                              ...editDraft,
                              filterRule: rule,
                              whereClause: expr,
                              filterStatus: rule || expr ? "active" : "none",
                              // T14: Never carry over last filterChangePolicy when editing filter again!
                              filterChangePolicy: undefined,
                            })
                          }
                          onConfirmLegacy={async (action) => {
                            try {
                              const updated = (await api.confirmLegacySyncFilter(
                                workspace.id,
                                editDraft.id,
                                action,
                              )) as unknown as SyncJobDef;
                              setEditDraft({ ...editDraft, ...updated });
                              await refreshWorkspace(workspace.id);
                              toast.success(action === "enable" ? "已校验并启用旧过滤条件" : "已忽略并清空旧过滤条件");
                            } catch (e) {
                              toast.error(e instanceof Error ? e.message : String(e));
                            }
                          }}
                        />

                        {activeJob?.confirmedWatermark &&
                          (editDraft.whereClause || "") !== (activeJob.whereClause || "") && (
                            <div className="space-y-2 rounded-lg border border-amber-500/40 bg-amber-500/10 p-3 text-[12px]">
                              <div className="font-medium text-amber-900 dark:text-amber-200">
                                检测到过滤条件已变更（当前水位：{activeJob.confirmedWatermark}）
                              </div>
                              <p className="text-[11.5px] text-muted-foreground">
                                扩大范围可能漏掉历史数据；缩小范围不会自动删除目标表已有旧记录。请选择本次保存的水位策略：
                              </p>
                              <Select
                                value={editDraft.filterChangePolicy || ""}
                                onValueChange={(v) =>
                                  setEditDraft({
                                    ...editDraft,
                                    filterChangePolicy: v as "keep" | "reset",
                                  })
                                }
                              >
                                <SelectTrigger className="h-8 w-72 bg-background text-[12px]">
                                  <SelectValue placeholder="请选择本次水位策略（必选）" />
                                </SelectTrigger>
                                <SelectContent>
                                  <SelectItem value="keep">沿用当前水位（不回拉历史）</SelectItem>
                                  <SelectItem value="reset">重置水位重新抽取（不删旧行）</SelectItem>
                                </SelectContent>
                              </Select>
                            </div>
                          )}

                        <div className="rounded-lg border p-3.5">
                          <ColumnMappingEditor
                            productionMode
                            streamLabel={`${editDraft.sourceSchema}.${editDraft.sourceTable} → main.${editDraft.targetTable}`}
                            mappings={editDraft.columnMappings || []}
                            onChange={(next) => setEditDraft({ ...editDraft, columnMappings: next })}
                          />
                          {(editDraft.columnMappings || []).length === 0 && (
                            <div className="mt-2 flex items-center justify-between text-[12px] text-muted-foreground">
                              <span>当前任务未固定字段映射（默认全列透传）。</span>
                              {activeConnTable && (
                                <Button
                                  size="xs"
                                  variant="outline"
                                  onClick={() =>
                                    setEditDraft({
                                      ...editDraft,
                                      columnMappings: defaultMappingsForTable(activeConnTable),
                                    })
                                  }
                                >
                                  载入源表字段
                                </Button>
                              )}
                            </div>
                          )}
                        </div>
                      </div>
                    ) : (
                      <CodeEditor
                        value={toSyncJobYaml(editDraft, activeConn?.name || "")}
                        onChange={() => undefined}
                        language="yaml"
                        height={420}
                        readOnly
                      />
                    )}
                  </TabsContent>

                  {/* 4. State */}
                  <TabsContent value="state" className="mt-4 space-y-3">
                    <div className="rounded-lg border p-4 space-y-3">
                      <div className="flex flex-wrap items-center justify-between gap-2">
                        <div className="flex items-center gap-2 font-mono text-[12.5px] font-medium">
                          {activeJob.sourceSchema}.{activeJob.sourceTable} → main.{activeJob.targetTable}
                          <SyncModeBadge mode={activeJob.mode === "full" ? "full_overwrite" : "incremental_upsert"} />
                        </div>
                        <div className="flex items-center gap-2">
                          {activeAsset && (
                            <Button
                              variant="outline"
                              size="sm"
                              className="h-7 gap-1 text-[12px]"
                              onClick={() => {
                                setActiveJobId("");
                                dispatch({ type: "SET_PAGE", page: "catalog", focus: activeAsset.id });
                              }}
                            >
                              <Layers className="h-3 w-3" /> 查看资产表
                            </Button>
                          )}
                          <Button
                            variant="outline"
                            size="sm"
                            className="h-7 gap-1 text-[12px]"
                            onClick={() => openStandaloneTaskDialog(activeJob)}
                          >
                            <Settings2 className="h-3 w-3" /> 独立调度
                          </Button>
                          <Button
                            variant="outline"
                            size="sm"
                            className="h-7 gap-1 text-[12px]"
                            onClick={() => void resetJobState(activeJob)}
                          >
                            <RotateCcw className="h-3 w-3" /> 重置位点重刷
                          </Button>
                        </div>
                      </div>
                      <div className="grid gap-2 sm:grid-cols-3 text-[12px]">
                        <div className="rounded border bg-muted/35 p-2.5">
                          <div className="text-[11px] text-muted-foreground">已确认水位 Checkpoint</div>
                          <div className="mt-0.5 font-mono text-[11.5px] break-all">
                            {activeJob.confirmedWatermark || "—（首次运行将全量初始化）"}
                          </div>
                        </div>
                        <div className="rounded border bg-muted/35 p-2.5 tabular-nums">
                          <div className="text-[11px] text-muted-foreground">当前已发布资产</div>
                          <div className="mt-0.5 font-mono text-[11.5px]">
                            {activeAsset
                              ? `v${activeAsset.currentVersion ?? 1} · ${activeAsset.rowCount.toLocaleString()} 行`
                              : "尚未发布"}
                          </div>
                        </div>
                        <div className="rounded border bg-muted/35 p-2.5">
                          <div className="text-[11px] text-muted-foreground">最新 DuckLake 快照</div>
                          <div className="mt-0.5 font-mono text-[11.5px]">
                            {activeLatestBatch?.ducklakeSnapshotId
                              ? `snapshot #${activeLatestBatch.ducklakeSnapshotId}`
                              : "—"}
                          </div>
                        </div>
                      </div>
                    </div>
                  </TabsContent>

                  {/* 5. Failed / Blocked */}
                  <TabsContent value="dlq" className="mt-4 space-y-3">
                    {failedBatches.length === 0 ? (
                      <div className="rounded-lg border border-dashed p-8 text-center text-[12.5px] text-muted-foreground">
                        当前无异常或阻塞批次。
                      </div>
                    ) : (
                      failedBatches.map((b) => (
                        <div
                          key={b.id}
                          className="space-y-2 rounded-lg border border-amber-500/30 bg-amber-500/5 p-3.5"
                        >
                          <div className="flex items-start justify-between gap-2">
                            <div className="space-y-0.5">
                              <div className="font-mono text-[12px] font-medium">
                                {b.runKey} · {formatShortTime(b.updatedAt || b.createdAt)}
                              </div>
                              <div className="text-[12.5px] text-foreground">{b.error || b.status}</div>
                            </div>
                            <div className="flex gap-1.5">
                              <Button
                                size="sm"
                                variant="outline"
                                className="h-7 gap-1 text-[12px]"
                                disabled={isActiveRunning}
                                onClick={() => void triggerSync(activeJob.id, b.runKey)}
                              >
                                <RefreshCw className="h-3 w-3" /> 重放
                              </Button>
                              <Button
                                size="sm"
                                variant="ghost"
                                className="h-7 gap-1 text-[12px]"
                                onClick={() => {
                                  setDetailTab("runs");
                                  void toggleLog(b);
                                }}
                              >
                                <Terminal className="h-3 w-3" /> 日志
                              </Button>
                            </div>
                          </div>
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

      {/* Create Wizard: 离线同步 4 步 / 实时同步 3 步 */}
      <Dialog open={wizardOpen} onOpenChange={setWizardOpen}>
        <DialogContent className="flex max-h-[88vh] w-[95vw] flex-col sm:max-w-5xl">
          <DialogHeader>
            <DialogTitle>{wizardScenario === "cdc" ? "新建实时同步" : "新建离线同步"}</DialogTitle>
            <DialogDescription>
              {wizardScenario === "cdc"
                ? "通过 MySQL Binlog / PostgreSQL 逻辑复制持续采集，微批写入 DuckLake 并保留历史快照。"
                : "基于 dlt 批量抽取入仓 DuckLake，支持多表配置、字段映射与脱敏规则。"}
            </DialogDescription>
          </DialogHeader>

          <div className="flex flex-wrap gap-1.5 border-b pb-3">
            {wizardSteps.map((label, i) => (
              <button
                key={label}
                type="button"
                onClick={() => i <= wizardStep && setWizardStep(i)}
                className={`rounded-md px-2.5 py-1 text-[12px] font-medium transition-colors ${
                  i === wizardStep
                    ? "bg-teal-600/12 text-teal-800 dark:text-teal-300"
                    : i < wizardStep
                      ? "text-foreground hover:bg-muted"
                      : "text-muted-foreground"
                }`}
              >
                {i < wizardStep ? <Check className="mr-1 inline h-3 w-3" /> : null}
                {label}
              </button>
            ))}
          </div>

          <div className="flex-1 overflow-y-auto py-2">
            {/* Step 0: Source */}
            {wizardStep === 0 && (
              <div className="space-y-4">
                <div className="space-y-2">
                  <Label className="text-[12.5px]">
                    {wizardScenario === "cdc" ? "选择实时同步源数据源" : "选择离线同步源数据源"}
                  </Label>
                  <div className="flex flex-wrap items-center gap-2">
                    <Select value={wizardSourceId} onValueChange={setWizardSourceId}>
                      <SelectTrigger className="w-80">
                        <SelectValue placeholder="请选择同步连接" />
                      </SelectTrigger>
                      <SelectContent>
                        {(wizardScenario === "cdc" ? cdcConns : syncConns).map((c) => (
                          <SelectItem key={c.id} value={c.id}>
                            <span className="inline-flex items-center gap-2">
                              <DbIcon kind={c.kind} size="xs" />
                              {c.name}（{c.database || c.endpointLabel}）
                            </span>
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                    {wizardConn && (
                      <Button
                        size="sm"
                        variant="outline"
                        disabled={wizardTestingConn}
                        onClick={() => void refreshWizardMetadata(wizardConn.id)}
                      >
                        <RefreshCw className={wizardTestingConn ? "animate-spin" : ""} /> 刷新表元数据
                      </Button>
                    )}
                  </div>
                  {(wizardScenario === "cdc" ? cdcConns : syncConns).length === 0 && (
                    <p className="text-[12px] text-amber-700 dark:text-amber-300">
                      {wizardScenario === "cdc"
                        ? "当前还没有可用于 CDC 的 MySQL / PostgreSQL 同步连接，请先前往左侧「数据源」页面添加。"
                        : "当前还没有同步入仓连接，请先前往左侧「数据源」页面添加。"}
                    </p>
                  )}
                  {wizardScenario === "cdc" && (
                    <p className="text-[12px] text-muted-foreground">
                      CDC 要求 MySQL：binlog_format=ROW、binlog_row_image=FULL；PostgreSQL：wal_level=logical 且表有主键。
                    </p>
                  )}
                </div>
              </div>
            )}

            {/* Step 1: Table selection & policy */}
            {wizardStep === 1 && wizardScenario === "batch" && (
              <div className="space-y-3">
                {wizardTables.length > 0 ? (
                  <>
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex flex-wrap items-center gap-2">
                        <div className="relative">
                          <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />
                          <Input
                            className="h-8 w-64 pl-8 text-[12.5px]"
                            placeholder="搜索表名或目标表..."
                            value={wizardTableQuery}
                            onChange={(e) => setWizardTableQuery(e.target.value)}
                          />
                        </div>
                        <Button
                          size="xs"
                          variant={wizardOnlySelected ? "secondary" : "outline"}
                          onClick={() => setWizardOnlySelected((v) => !v)}
                        >
                          仅看已选 ({selectedWizardStreams.length})
                        </Button>
                      </div>
                      <div className="flex items-center gap-2 text-[12px] text-muted-foreground">
                        <span className="tabular-nums">
                          显示 {filteredWizardEntries.length} / {wizardTables.length} 张表
                        </span>
                        <Button
                          size="xs"
                          variant="ghost"
                          onClick={() =>
                            setWizardStreams((prev) => {
                              const next = { ...prev };
                              for (const [k] of filteredWizardEntries) {
                                next[k] = { ...next[k], enabled: true };
                              }
                              return next;
                            })
                          }
                        >
                          全选当前
                        </Button>
                        <Button
                          size="xs"
                          variant="ghost"
                          onClick={() =>
                            setWizardStreams((prev) =>
                              Object.fromEntries(Object.entries(prev).map(([k, v]) => [k, { ...v, enabled: false }])),
                            )
                          }
                        >
                          清空
                        </Button>
                      </div>
                    </div>
                    <div className="ads-grid-scroll max-h-[390px] overflow-auto rounded-lg border">
                      <table className="w-max min-w-full text-left text-[12px]">
                        <thead className="sticky top-0 z-10 border-b bg-muted/95 text-[11.5px] text-muted-foreground backdrop-blur">
                          <tr>
                            <th className="w-10 p-2.5 text-center">选</th>
                            <th className="min-w-[230px] p-2.5">源表</th>
                            <th className="min-w-[200px] p-2.5">目标表（main.）</th>
                            <th className="w-[100px] p-2.5">模式</th>
                            <th className="min-w-[155px] p-2.5">主键</th>
                            <th className="min-w-[180px] p-2.5">水位字段</th>
                          </tr>
                        </thead>
                        <tbody className="divide-y">
                          {filteredWizardEntries.map(([k, s]) => (
                            <tr
                              key={k}
                              className={
                                s.enabled
                                  ? "bg-teal-600/[0.04]"
                                  : "cursor-pointer hover:bg-muted/30"
                              }
                              onClick={() => {
                                if (!s.enabled) {
                                  setWizardStreams((prev) => ({
                                    ...prev,
                                    [k]: { ...prev[k], enabled: true },
                                  }));
                                }
                              }}
                            >
                              <td className="p-2.5 text-center" onClick={(e) => e.stopPropagation()}>
                                <Checkbox
                                  checked={s.enabled}
                                  onCheckedChange={(v) =>
                                    setWizardStreams((prev) => ({
                                      ...prev,
                                      [k]: { ...prev[k], enabled: Boolean(v) },
                                    }))
                                  }
                                />
                              </td>
                              <td className="p-2.5">
                                <div className="font-mono text-[12px] font-medium whitespace-nowrap text-foreground">
                                  {s.table.name}
                                </div>
                                <div className="font-mono text-[11px] whitespace-nowrap text-muted-foreground">
                                  {s.table.schema} · {s.table.columns.length} 列
                                </div>
                              </td>
                              <td className="p-2.5" onClick={(e) => e.stopPropagation()}>
                                {s.enabled ? (
                                  <Input
                                    className="h-7 w-48 font-mono text-[11.5px]"
                                    value={s.targetTable}
                                    onChange={(e) =>
                                      setWizardStreams((prev) => ({
                                        ...prev,
                                        [k]: { ...prev[k], targetTable: e.target.value },
                                      }))
                                    }
                                  />
                                ) : (
                                  <span className="font-mono text-[11.5px] text-muted-foreground whitespace-nowrap">
                                    {s.targetTable}
                                  </span>
                                )}
                              </td>
                              <td className="p-2.5" onClick={(e) => e.stopPropagation()}>
                                {s.enabled ? (
                                  <Select
                                    value={s.mode}
                                    onValueChange={(v) =>
                                      setWizardStreams((prev) => ({
                                        ...prev,
                                        [k]: { ...prev[k], mode: v as "incremental" | "full" },
                                      }))
                                    }
                                  >
                                    <SelectTrigger className="h-7 w-24 text-[11.5px]">
                                      <SelectValue />
                                    </SelectTrigger>
                                    <SelectContent>
                                      <SelectItem value="incremental">增量</SelectItem>
                                      <SelectItem value="full">全量</SelectItem>
                                    </SelectContent>
                                  </Select>
                                ) : (
                                  <span className="text-[11.5px] text-muted-foreground">
                                    {s.mode === "incremental" ? "增量" : "全量"}
                                  </span>
                                )}
                              </td>
                              <td className="p-2.5" onClick={(e) => e.stopPropagation()}>
                                {s.enabled ? (
                                  <ColumnFieldSelect
                                    className="h-7 w-36 font-mono text-[11.5px]"
                                    value={s.primaryKey}
                                    columns={s.table.columns}
                                    placeholder="选择主键"
                                    prioritize="pk"
                                    onChange={(v) =>
                                      setWizardStreams((prev) => ({
                                        ...prev,
                                        [k]: { ...prev[k], primaryKey: v },
                                      }))
                                    }
                                  />
                                ) : (
                                  <span className="font-mono text-[11.5px] text-muted-foreground whitespace-nowrap">
                                    {s.primaryKey}
                                  </span>
                                )}
                              </td>
                              <td className="p-2.5" onClick={(e) => e.stopPropagation()}>
                                {s.mode === "incremental" ? (
                                  s.enabled ? (
                                    <ColumnFieldSelect
                                      className="h-7 w-44 font-mono text-[11.5px]"
                                      value={s.cursorField}
                                      columns={s.table.columns}
                                      placeholder="选择水位字段"
                                      prioritize="time"
                                      onChange={(v) =>
                                        setWizardStreams((prev) => ({
                                          ...prev,
                                          [k]: { ...prev[k], cursorField: v },
                                        }))
                                      }
                                    />
                                  ) : (
                                    <span className="font-mono text-[11.5px] text-muted-foreground whitespace-nowrap">
                                      {s.cursorField || "—"}
                                    </span>
                                  )
                                ) : (
                                  <span className="text-muted-foreground">—</span>
                                )}
                              </td>
                            </tr>
                          ))}
                          {filteredWizardEntries.length === 0 && (
                            <tr>
                              <td colSpan={6} className="p-8 text-center text-muted-foreground">
                                没有匹配的源表
                              </td>
                            </tr>
                          )}
                        </tbody>
                      </table>
                    </div>

                    {selectedWizardStreams.length > 0 && wizardConn && (
                      <div className="space-y-2.5">
                        {selectedWizardStreams.map((s) => {
                          const k = tableKey(s.table);
                          return (
                            <div key={k} className="space-y-1.5">
                              {selectedWizardStreams.length > 1 && (
                                <div className="font-mono text-[11.5px] font-medium text-muted-foreground">
                                  {s.table.schema}.{s.table.name}
                                </div>
                              )}
                              <SyncFilterEditor
                                wsId={workspace.id}
                                connectionId={wizardConn.id}
                                sourceSchema={s.table.schema}
                                sourceTable={s.table.name}
                                columns={s.table.columns || []}
                                mode={s.mode}
                                filterRule={s.filterRule}
                                whereClause={s.whereClause}
                                onChange={(rule, expr) =>
                                  setWizardStreams((prev) => ({
                                    ...prev,
                                    [k]: { ...prev[k], filterRule: rule, whereClause: expr },
                                  }))
                                }
                              />
                            </div>
                          );
                        })}
                      </div>
                    )}
                  </>
                ) : (
                  <div className="space-y-3 rounded-lg border p-4">
                    <div className="text-[12.5px] font-medium">手动填写源表（未拉取到元数据时使用）</div>
                    <div className="grid gap-3 sm:grid-cols-2">
                      <label className="space-y-1 text-[12px]">
                        源 Schema / 数据库名
                        <Input
                          className="font-mono text-[12px]"
                          value={manualTable.schema}
                          onChange={(e) => setManualTable({ ...manualTable, schema: e.target.value })}
                        />
                      </label>
                      <label className="space-y-1 text-[12px]">
                        源表名
                        <Input
                          className="font-mono text-[12px]"
                          value={manualTable.table}
                          onChange={(e) => setManualTable({ ...manualTable, table: e.target.value })}
                        />
                      </label>
                      <label className="space-y-1 text-[12px]">
                        目标表名（留空默认 raw_源表）
                        <Input
                          className="font-mono text-[12px]"
                          value={manualTable.targetTable}
                          onChange={(e) => setManualTable({ ...manualTable, targetTable: e.target.value })}
                        />
                      </label>
                      <label className="space-y-1 text-[12px]">
                        主键字段
                        <Input
                          className="font-mono text-[12px]"
                          value={manualTable.primaryKey}
                          onChange={(e) => setManualTable({ ...manualTable, primaryKey: e.target.value })}
                        />
                      </label>
                      <label className="space-y-1 text-[12px]">
                        水位字段（增量模式）
                        <Input
                          className="font-mono text-[12px]"
                          value={manualTable.cursorField}
                          onChange={(e) => setManualTable({ ...manualTable, cursorField: e.target.value })}
                        />
                      </label>
                    </div>
                  </div>
                )}
              </div>
            )}

            {/* Step 1 (CDC): single table, target and primary key */}
            {wizardStep === 1 && wizardScenario === "cdc" && (
              <div className="space-y-3">
                {wizardTables.length > 0 ? (
                  <>
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="relative">
                        <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />
                        <Input
                          className="h-8 w-64 pl-8 text-[12.5px]"
                          placeholder="搜索表名或目标表..."
                          value={wizardTableQuery}
                          onChange={(e) => setWizardTableQuery(e.target.value)}
                        />
                      </div>
                      <span className="text-[12px] text-muted-foreground tabular-nums">
                        显示 {filteredCdcTables.length} / {wizardTables.length} 张表 · 单选
                      </span>
                    </div>
                    <div className="ads-grid-scroll max-h-[390px] overflow-auto rounded-lg border">
                      <table className="w-max min-w-full text-left text-[12px]">
                        <thead className="sticky top-0 z-10 border-b bg-muted/95 text-[11.5px] text-muted-foreground backdrop-blur">
                          <tr>
                            <th className="w-10 p-2.5 text-center">选</th>
                            <th className="min-w-[230px] p-2.5">源表</th>
                            <th className="min-w-[200px] p-2.5">目标表（main.）</th>
                            <th className="min-w-[155px] p-2.5">主键</th>
                          </tr>
                        </thead>
                        <tbody className="divide-y">
                          {filteredCdcTables.map((t) => {
                            const k = tableKey(t);
                            const selected = cdcSourceKey === k;
                            return (
                              <tr
                                key={k}
                                className={selected ? "bg-teal-600/[0.04]" : "cursor-pointer hover:bg-muted/30"}
                                onClick={() => {
                                  chooseCdcTable(t);
                                }}
                              >
                                <td className="p-2.5 text-center" onClick={(e) => e.stopPropagation()}>
                                  <input
                                    type="radio"
                                    checked={selected}
                                    onChange={() => {
                                      chooseCdcTable(t);
                                    }}
                                    className="h-3.5 w-3.5 accent-teal-600"
                                  />
                                </td>
                                <td className="p-2.5">
                                  <div className="font-mono text-[12px] font-medium whitespace-nowrap text-foreground">
                                    {t.name}
                                  </div>
                                  <div className="font-mono text-[11px] whitespace-nowrap text-muted-foreground">
                                    {t.schema} · {t.columns.length} 列
                                  </div>
                                </td>
                                <td className="p-2.5" onClick={(e) => e.stopPropagation()}>
                                  {selected ? (
                                    <Input
                                      className="h-8 w-44 text-[12px]"
                                      value={cdcTargetTable}
                                      onChange={(e) => setCdcTargetTable(e.target.value)}
                                      placeholder={`raw_${t.name}`}
                                    />
                                  ) : (
                                    <span className="font-mono text-[11.5px] text-muted-foreground">raw_{t.name}</span>
                                  )}
                                </td>
                                <td className="p-2.5" onClick={(e) => e.stopPropagation()}>
                                  {selected ? (
                                    <Select value={cdcPrimaryKey} onValueChange={setCdcPrimaryKey}>
                                      <SelectTrigger className="h-8 w-36 text-[12px]">
                                        <SelectValue placeholder="主键列" />
                                      </SelectTrigger>
                                      <SelectContent>
                                        {t.columns.map((c) => (
                                          <SelectItem key={c.name} value={c.name}>
                                            {c.name}
                                          </SelectItem>
                                        ))}
                                      </SelectContent>
                                    </Select>
                                  ) : (
                                    <span className="font-mono text-[11.5px] text-muted-foreground">
                                      {defaultPrimaryKeyForTable(t)}
                                    </span>
                                  )}
                                </td>
                              </tr>
                            );
                          })}
                        </tbody>
                      </table>
                    </div>
                    <div className="rounded-lg border bg-muted/20 px-3 py-2 text-[12px] text-muted-foreground">
                      已选：{cdcSelectedTable ? `${cdcSelectedTable.schema}.${cdcSelectedTable.name} → main.${cdcTargetTable || "raw_" + cdcSelectedTable.name}` : "尚未选择"} · 主键 {cdcPrimaryKey || "—"}
                    </div>
                  </>
                ) : (
                  <div className="grid gap-3 sm:grid-cols-2">
                    <div className="min-w-0 space-y-1">
                      <Label className="text-[12px]">源 Schema / 数据库</Label>
                      <Input
                        value={manualTable.schema}
                        onChange={(e) => setManualTable({ ...manualTable, schema: e.target.value })}
                      />
                    </div>
                    <div className="min-w-0 space-y-1">
                      <Label className="text-[12px]">源表</Label>
                      <Input
                        value={manualTable.table}
                        onChange={(e) => {
                          const v = e.target.value;
                          setManualTable({
                            ...manualTable,
                            table: v,
                            targetTable: manualTable.targetTable || (v ? `raw_${v}` : ""),
                          });
                        }}
                        placeholder="orders"
                      />
                    </div>
                    <div className="min-w-0 space-y-1">
                      <Label className="text-[12px]">目标表（DuckLake）</Label>
                      <Input
                        value={manualTable.targetTable}
                        onChange={(e) => setManualTable({ ...manualTable, targetTable: e.target.value })}
                        placeholder={manualTable.table ? `raw_${manualTable.table}` : "orders"}
                      />
                    </div>
                    <div className="min-w-0 space-y-1">
                      <Label className="text-[12px]">主键列</Label>
                      <Input
                        value={manualTable.primaryKey}
                        onChange={(e) => setManualTable({ ...manualTable, primaryKey: e.target.value })}
                        placeholder="id"
                      />
                    </div>
                  </div>
                )}
              </div>
            )}

            {/* Step 2 (CDC): Column Mapping */}
            {wizardStep === 2 && wizardScenario === "cdc" && (
              <div className="space-y-3">
                {cdcSelectedTable ? (
                  <ColumnMappingEditor
                    productionMode
                    streamLabel={`${cdcSelectedTable.schema}.${cdcSelectedTable.name} → main.${cdcTargetTable || `raw_${cdcSelectedTable.name}`}`}
                    mappings={cdcMappings}
                    defaultMappings={defaultMappingsForTable(cdcSelectedTable)}
                    onChange={(next) => setCdcMappings(next)}
                  />
                ) : (
                  <div className="rounded-lg border border-dashed p-8 text-center text-[12.5px] text-muted-foreground">
                    手动填表模式默认全列透传；刷新表元数据后可配置字段映射。
                  </div>
                )}
              </div>
            )}

            {/* Step 3 (CDC): confirm & start */}
            {wizardStep === 3 && wizardScenario === "cdc" && (
              <div className="space-y-4">
                <div className="rounded-lg border bg-muted/20 p-3.5 space-y-2 text-[12.5px]">
                  <div className="flex items-center gap-2 font-medium">
                    <Settings2 className="h-3.5 w-3.5 text-teal-600" />
                    CDC 任务摘要
                  </div>
                  <div className="space-y-1 font-mono text-[11.5px] text-muted-foreground">
                    {cdcSelectedTable ? (
                      <div>
                        {wizardConn?.name} · {cdcSelectedTable.schema}.{cdcSelectedTable.name} → main.
                        {cdcTargetTable || `raw_${cdcSelectedTable.name}`} · PK {cdcPrimaryKey || defaultPrimaryKeyForTable(cdcSelectedTable)}
                        {cdcEffectivePk &&
                        cdcEffectivePk !== (cdcPrimaryKey || defaultPrimaryKeyForTable(cdcSelectedTable))
                          ? ` → ${cdcEffectivePk}`
                          : ""}
                      </div>
                    ) : manualTable.table ? (
                      <div>
                        {wizardConn?.name} · {manualTable.schema}.{manualTable.table} → main.
                        {manualTable.targetTable || `raw_${manualTable.table}`} · PK {manualTable.primaryKey || "id"}
                      </div>
                    ) : (
                      <div>尚未选择表</div>
                    )}
                    <div>
                      {cdcSelectedTable
                        ? `字段映射：保留 ${cdcActiveMappings.length} / ${cdcMappings.length} 列（快照与增量共用）`
                        : "字段映射：全列透传（手动填表模式）"}
                    </div>
                    <div>存储：DuckLake（本地 Parquet 事务表 + 历史快照）</div>
                    <div>首次启动：自动建立一致快照，随后持续消费源端增量日志</div>
                  </div>
                </div>
                <div className="rounded-lg border border-amber-500/30 bg-amber-500/5 p-3 text-[12px] text-amber-800 dark:text-amber-200">
                  启动前确认源端已开启日志并授权：MySQL 需 binlog_format=ROW、binlog_row_image=FULL；PostgreSQL 需 wal_level=logical 且目标表具备主键。
                </div>
              </div>
            )}

            {/* Step 2: Column Mapping */}
            {wizardStep === 2 && wizardScenario === "batch" && (
              <div className="space-y-3">
                {currentWizardMapStream ? (
                  <ColumnMappingEditor
                    productionMode
                    streamLabel={`${currentWizardMapStream.table.schema}.${currentWizardMapStream.table.name} → main.${currentWizardMapStream.targetTable}`}
                    streams={selectedWizardStreams.map((s) => ({
                      id: tableKey(s.table),
                      label: `${s.table.schema}.${s.table.name}`,
                    }))}
                    activeStreamId={tableKey(currentWizardMapStream.table)}
                    onSelectStream={setWizardActiveMapKey}
                    mappings={currentWizardMapStream.mappings}
                    onChange={(next) => {
                      const k = tableKey(currentWizardMapStream.table);
                      setWizardStreams((prev) => ({
                        ...prev,
                        [k]: { ...prev[k], mappings: next },
                      }));
                    }}
                  />
                ) : (
                  <div className="rounded-lg border border-dashed p-8 text-center text-[12.5px] text-muted-foreground">
                    手动填表模式默认全列透传；创建后可在元数据刷新完到「配置与映射」里编辑。
                  </div>
                )}
              </div>
            )}

            {/* Step 3: Storage & Confirm */}
            {wizardStep === 3 && wizardScenario === "batch" && (
              <div className="space-y-4">
                <div className="space-y-2">
                  <Label className="text-[12.5px]">存储方式</Label>
                  <Select value={wizardStorage} onValueChange={(v) => setWizardStorage(v as "local" | "s3")}>
                    <SelectTrigger className="w-72">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="local">
                        DuckLake（本地 Parquet 事务表）
                      </SelectItem>
                      <SelectItem value="s3">S3 兼容对象存储（暂存）</SelectItem>
                    </SelectContent>
                  </Select>
                  {wizardStorage === "s3" && (
                    <p className="text-[12px] text-amber-700 dark:text-amber-300">
                      当前 DuckLake 统一存储使用本地 Parquet 目录，S3 后端适配将在后续补齐。
                    </p>
                  )}
                  {wizardStorage === "s3" && (
                    <div className="grid gap-3 rounded-lg border p-3.5 sm:grid-cols-2">
                      <Input
                        placeholder="Endpoint（可选，如 http://rustfs:9000）"
                        value={wizardS3.endpoint}
                        onChange={(e) => setWizardS3({ ...wizardS3, endpoint: e.target.value })}
                      />
                      <Input
                        placeholder="Bucket 桶名 *"
                        value={wizardS3.bucket}
                        onChange={(e) => setWizardS3({ ...wizardS3, bucket: e.target.value })}
                      />
                      <Input
                        placeholder="前缀 Prefix（可选）"
                        value={wizardS3.prefix}
                        onChange={(e) => setWizardS3({ ...wizardS3, prefix: e.target.value })}
                      />
                      <Input
                        placeholder="Region（可选）"
                        value={wizardS3.region}
                        onChange={(e) => setWizardS3({ ...wizardS3, region: e.target.value })}
                      />
                      <Input
                        placeholder="AccessKey 引用（env: / secret://）"
                        value={wizardS3.accessRef}
                        onChange={(e) => setWizardS3({ ...wizardS3, accessRef: e.target.value })}
                      />
                      <Input
                        placeholder="SecretKey 引用（env: / secret://）"
                        value={wizardS3.secretRef}
                        onChange={(e) => setWizardS3({ ...wizardS3, secretRef: e.target.value })}
                      />
                    </div>
                  )}
                </div>

                <div className="rounded-lg border bg-muted/20 p-3.5 space-y-2 text-[12.5px]">
                  <div className="flex items-center gap-2 font-medium">
                    <Settings2 className="h-3.5 w-3.5 text-teal-600" />
                    任务摘要（将创建 {selectedWizardStreams.length || (manualTable.table ? 1 : 0)} 个同步任务）
                  </div>
                  <div className="space-y-1 font-mono text-[11.5px] text-muted-foreground">
                    {selectedWizardStreams.length > 0 ? (
                      selectedWizardStreams.map((s) => {
                        const kept = s.mappings.filter((m) => m.enabled && m.transform !== "drop").length;
                        return (
                          <div key={tableKey(s.table)}>
                            {s.table.schema}.{s.table.name} → main.{s.targetTable} · {s.mode} · PK {s.primaryKey} · 保留{" "}
                            {kept} 列
                          </div>
                        );
                      })
                    ) : manualTable.table ? (
                      <div>
                        {manualTable.schema}.{manualTable.table} → main.
                        {manualTable.targetTable || "raw_" + manualTable.table}
                      </div>
                    ) : (
                      <div>尚未选择表</div>
                    )}
                  </div>
                </div>
              </div>
            )}
          </div>

          <DialogFooter className="border-t pt-3">
            {wizardStep > 0 && (
              <Button variant="outline" onClick={() => setWizardStep((s) => s - 1)}>
                上一步
              </Button>
            )}
            <Button variant="ghost" onClick={() => setWizardOpen(false)}>
              取消
            </Button>
            {wizardStep < wizardSteps.length - 1 ? (
              <Button
                onClick={() => {
                  if (wizardStep === 0 && !wizardConn) {
                    return toast.error(
                      wizardScenario === "cdc"
                        ? "请先选择 MySQL / PostgreSQL 同步连接"
                        : "请先选择或新建同步连接",
                    );
                  }
                  if (wizardStep === 1 && wizardScenario === "batch") {
                    if (!selectedWizardStreams.length && !manualTable.table.trim()) {
                      return toast.error("请至少选择一张源表或手动填写表名");
                    }
                    const missingCursor = selectedWizardStreams.find(
                      (s) => s.mode === "incremental" && !s.cursorField.trim(),
                    );
                    if (missingCursor) {
                      return toast.error(`请为 ${missingCursor.table.name} 选择水位字段，或将模式改为全量`);
                    }
                    if (!selectedWizardStreams.length && manualTable.mode === "incremental" && !manualTable.cursorField.trim()) {
                      return toast.error("增量模式请填写水位字段，或切换为全量模式");
                    }
                  }
                  if (wizardStep === 1 && wizardScenario === "cdc") {
                    if (wizardTables.length > 0) {
                      if (!cdcSelectedTable) return toast.error("请选择一张源表");
                      if (!cdcTargetTable.trim()) return toast.error("请填写目标表名");
                      if (!cdcPrimaryKey.trim()) return toast.error("请选择主键列");
                    } else {
                      if (!manualTable.table.trim()) return toast.error("请填写源表名");
                      if (!manualTable.primaryKey.trim()) return toast.error("请填写主键列");
                    }
                  }
                  if (wizardStep === 2 && wizardScenario === "cdc" && cdcSelectedTable) {
                    if (!cdcMappings.length) return toast.error("请配置字段映射");
                    if (!cdcActiveMappings.length) return toast.error("字段映射至少需要保留一列");
                    const seenDst = new Set<string>();
                    for (const m of cdcActiveMappings) {
                      const dst = (m.targetColumn || m.sourceColumn).trim();
                      if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(dst)) {
                        return toast.error(`目标列名非法: ${dst || m.sourceColumn}`);
                      }
                      const key = dst.toLowerCase();
                      if (seenDst.has(key)) return toast.error(`目标列名重复: ${dst}`);
                      seenDst.add(key);
                    }
                    if (cdcPrimaryKey && !cdcActiveMappings.some((m) => m.sourceColumn.toLowerCase() === cdcPrimaryKey.toLowerCase())) {
                      return toast.error("主键列必须在字段映射中保留并启用");
                    }
                  }
                  setWizardStep((s) => s + 1);
                }}
              >
                下一步
              </Button>
            ) : wizardScenario === "cdc" ? (
              <>
                <Button variant="outline" disabled={creating} onClick={() => void submitCDC(false)}>
                  {creating ? "创建中…" : "仅保存"}
                </Button>
                <Button disabled={creating} onClick={() => void submitCDC(true)}>
                  <Play /> {creating ? "创建中…" : "保存并立即启动"}
                </Button>
              </>
            ) : (
              <>
                <Button variant="outline" disabled={creating} onClick={() => void submitWizard(false)}>
                  {creating ? "创建中…" : "仅保存"}
                </Button>
                <Button disabled={creating} onClick={() => void submitWizard(true)}>
                  <Play /> {creating ? "创建中…" : "保存并立即同步"}
                </Button>
              </>
            )}
          </DialogFooter>
        </DialogContent>
      </Dialog>
      <ImpactDialog
        open={Boolean(impactTarget)}
        title={`删除同步任务 · ${impactTarget?.name ?? ""}`}
        description="删除同步任务后已发布资产表会保留，但可能影响以下直接或间接下游："
        impact={impactData}
        loading={impactLoading}
        confirmLabel="确认删除"
        onCancel={() => setImpactTarget(null)}
        onConfirm={() => void confirmRemoveJob()}
        onJump={(kind, id) => {
          setImpactTarget(null);
          if (kind === "asset") dispatch({ type: "SET_PAGE", page: "catalog", focus: id });
          else if (kind === "model") dispatch({ type: "SET_PAGE", page: "models", focus: id });
          else if (kind === "workflow") dispatch({ type: "SET_PAGE", page: "flows", focus: id });
          else if (kind === "tool") dispatch({ type: "SET_PAGE", page: "tools", focus: id });
        }}
      />
      {scheduleTarget && (
        <TaskScheduleDialog
          open={Boolean(scheduleTarget)}
          onOpenChange={(v) => {
            if (!v) setScheduleTarget(null);
          }}
          wsId={workspace.id}
          wsSlug={workspace.slug}
          kind="sync"
          refId={scheduleTarget.id}
          defaultName={scheduleTarget.name}
          defaultOutputName={`${workspace.slug}.${scheduleTarget.targetTable}`}
          onSaved={() => void refreshWorkspace(workspace.id).catch(() => undefined)}
        />
      )}
      <Dialog open={Boolean(manualRunTarget)} onOpenChange={(v) => !v && setManualRunTarget(null)}>
        <DialogContent className="max-w-sm">
          <DialogHeader>
            <DialogTitle>确认同步参数 · {manualRunTarget?.name}</DialogTitle>
            <DialogDescription>
              该同步任务包含业务日期变量，请确认本次运行的业务日期与时区。
            </DialogDescription>
          </DialogHeader>
          <div className="space-y-3 text-[12.5px]">
            <div className="space-y-1">
              <Label className="text-[12px]">业务日期</Label>
              <Input type="date" value={manualRunBizDate} onChange={(e) => setManualRunBizDate(e.target.value)} />
            </div>
            <div className="space-y-1">
              <Label className="text-[12px]">时区</Label>
              <Input className="font-mono text-[12px]" value={manualRunTimezone} onChange={(e) => setManualRunTimezone(e.target.value)} />
            </div>
          </div>
          <DialogFooter>
            <Button variant="outline" size="sm" onClick={() => setManualRunTarget(null)}>取消</Button>
            <Button
              size="sm"
              onClick={() => {
                if (!manualRunTarget) return;
                const jid = manualRunTarget.id;
                setManualRunTarget(null);
                void triggerSync(jid, undefined, manualRunBizDate || undefined, manualRunTimezone || undefined);
              }}
            >
              开始同步
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
