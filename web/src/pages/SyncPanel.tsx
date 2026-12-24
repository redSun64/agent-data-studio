import { useEffect, useMemo, useState } from "react";
import {
  AlertCircle,
  CheckCircle2,
  ChevronLeft,
  ChevronRight,
  Cloud,
  Database,
  HardDrive,
  Pencil,
  Plus,
  Play,
  RefreshCw,
  RotateCcw,
  Save,
  Settings2,
  Trash2,
} from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent } from "@/components/ui/card";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Switch } from "@/components/ui/switch";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { ConnectionDialog } from "@/components/connection-dialog";
import { Head } from "@/components/workbench";
import { api } from "@/lib/api";
import { useStudio } from "@/lib/store";
import type { Connection, SyncBatchDef, SyncJobDef } from "@/types/studio";

const MANUAL = "__manual__";

const emptyJob = (connectionId = ""): SyncJobDef => ({
  id: "",
  connectionId,
  name: "",
  description: "",
  sourceSchema: "public",
  sourceTable: "",
  targetTable: "",
  primaryKey: "",
  cursorField: "",
  mode: "incremental",
  storageMode: "local",
  s3Endpoint: "",
  s3Bucket: "",
  s3Prefix: "ads",
  s3Region: "",
  s3PathStyle: true,
  s3AccessRef: "",
  s3SecretRef: "",
  status: "idle",
  lastRunAt: "",
  lastError: "",
  confirmedWatermark: "",
  currentAssetId: "",
  revision: 1,
});

const STEP_LABELS = ["连接与任务", "源表与字段", "存储与保存"] as const;

function Field({
  label,
  hint,
  required,
  children,
}: {
  label: string;
  hint?: string;
  required?: boolean;
  children: React.ReactNode;
}) {
  return (
    <label className="space-y-1 text-[12px] text-muted-foreground">
      <span>
        {label}
        {required ? " *" : ""}
      </span>
      {children}
      {hint ? <span className="block text-[11.5px] leading-[16px]">{hint}</span> : null}
    </label>
  );
}

function MetaField({
  label,
  value,
  options,
  onChange,
  placeholder,
  hint,
  required,
  disabled,
}: {
  label: string;
  value: string;
  options: string[];
  onChange: (value: string) => void;
  placeholder?: string;
  hint?: string;
  required?: boolean;
  disabled?: boolean;
}) {
  const [manual, setManual] = useState(false);
  const inOptions = value !== "" && options.includes(value);
  const manualActive = options.length === 0 || manual || (value !== "" && !inOptions);

  if (options.length === 0) {
    return (
      <Field label={label} hint={hint} required={required}>
        <Input
          value={value}
          disabled={disabled}
          onChange={(e) => onChange(e.target.value)}
          placeholder={placeholder}
        />
      </Field>
    );
  }

  return (
    <Field label={label} hint={hint} required={required}>
      <Select
        disabled={disabled}
        value={manualActive ? MANUAL : value}
        onValueChange={(next) => {
          if (next === MANUAL) {
            setManual(true);
            onChange("");
          } else {
            setManual(false);
            onChange(next);
          }
        }}
      >
        <SelectTrigger className="w-full text-[13px]" aria-label={label}>
          <SelectValue placeholder={`请选择${label}`} />
        </SelectTrigger>
        <SelectContent>
          {options.map((item) => (
            <SelectItem key={item} value={item} className="text-[13px]">
              <span className="font-mono">{item}</span>
            </SelectItem>
          ))}
          <SelectItem value={MANUAL} className="text-[13px]">
            手动填写…
          </SelectItem>
        </SelectContent>
      </Select>
      {manualActive ? (
        <Input
          className="mt-1.5 font-mono text-[12px]"
          value={value}
          disabled={disabled}
          onChange={(e) => onChange(e.target.value)}
          placeholder={placeholder}
          aria-label={label + "（手动填写）"}
        />
      ) : null}
    </Field>
  );
}

export function SyncPanel() {
  const { state, workspace, refreshWorkspace } = useStudio();
  const syncConns = workspace.connections.filter(
    (c) => c.role === "source" && c.allowSync === true && c.allowDirectQuery !== true && c.kind === "postgres",
  );
  const otherSyncConns = workspace.connections.filter(
    (c) => c.role === "source" && c.allowSync === true && c.allowDirectQuery !== true && c.kind !== "postgres",
  );
  const jobs = workspace.syncJobs ?? [];
  const focusConn = state.focus?.startsWith("sync/") ? state.focus.slice(5) : "";
  const [selectedId, setSelectedId] = useState<string>(() => {
    if (focusConn && jobs.some((j) => j.id === focusConn)) return focusConn;
    return jobs[0]?.id ?? "";
  });
  const selected = jobs.find((j) => j.id === selectedId);

  const [wizardOpen, setWizardOpen] = useState(false);
  const [wizardStep, setWizardStep] = useState(0);
  const [wizardMode, setWizardMode] = useState<"create" | "edit">("create");
  const [draft, setDraft] = useState<SyncJobDef>(emptyJob(focusConn || syncConns[0]?.id || ""));
  const [connDialogOpen, setConnDialogOpen] = useState(false);
  const [testingConn, setTestingConn] = useState(false);
  const [saving, setSaving] = useState(false);
  const [running, setRunning] = useState(false);
  const [runKey, setRunKey] = useState("");
  const [batches, setBatches] = useState<SyncBatchDef[]>([]);
  const [batchesLoading, setBatchesLoading] = useState(false);
  const [batchesError, setBatchesError] = useState("");
  const [busyBatchId, setBusyBatchId] = useState("");

  useEffect(() => {
    if (selected) setRunKey("");
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selectedId]);

  useEffect(() => {
    if (!selectedId) {
      setBatches([]);
      setBatchesError("");
      return;
    }
    let cancelled = false;
    setBatchesLoading(true);
    setBatchesError("");
    void api
      .listSyncBatches(workspace.id, selectedId)
      .then((r) => {
        if (!cancelled) setBatches((r.batches || []) as unknown as SyncBatchDef[]);
      })
      .catch((e) => {
        if (!cancelled) {
          setBatches([]);
          setBatchesError(e instanceof Error ? e.message : String(e));
        }
      })
      .finally(() => {
        if (!cancelled) setBatchesLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [selectedId, workspace.id, jobs]);

  const currentAsset = useMemo(
    () => workspace.assets.find((a) => a.id === selected?.currentAssetId),
    [workspace.assets, selected?.currentAssetId],
  );
  const draftConn = workspace.connections.find((c) => c.id === draft.connectionId);
  const metadataTables = draftConn?.tables ?? [];
  const schemaOptions = useMemo(() => {
    const set = new Set<string>(metadataTables.map((t) => t.schema).filter(Boolean));
    if (draftConn?.schema) set.add(draftConn.schema);
    if (draft.sourceSchema) set.add(draft.sourceSchema);
    return [...set];
  }, [metadataTables, draftConn?.schema, draft.sourceSchema]);
  const tablesInSchema = useMemo(
    () =>
      metadataTables.filter(
        (t) => (t.schema || draftConn?.schema || "public") === (draft.sourceSchema || draftConn?.schema || "public"),
      ),
    [metadataTables, draftConn?.schema, draft.sourceSchema],
  );
  const tableOptions = useMemo(() => {
    const set = new Set<string>(tablesInSchema.map((t) => t.name));
    if (draft.sourceTable) set.add(draft.sourceTable);
    return [...set];
  }, [tablesInSchema, draft.sourceTable]);
  const currentTableMeta = metadataTables.find(
    (t) =>
      t.name === draft.sourceTable &&
      (t.schema || draftConn?.schema || "public") === (draft.sourceSchema || draftConn?.schema || "public"),
  );
  const columnNames = useMemo(() => {
    const set = new Set<string>(currentTableMeta?.columns.map((c) => c.name) ?? []);
    if (draft.primaryKey) set.add(draft.primaryKey);
    if (draft.cursorField) set.add(draft.cursorField);
    return [...set];
  }, [currentTableMeta, draft.primaryKey, draft.cursorField]);

  const setField = <K extends keyof SyncJobDef>(key: K, value: SyncJobDef[K]) =>
    setDraft((d) => ({ ...d, [key]: value }));

  const reload = async (jobId?: string) => {
    const ws = await refreshWorkspace(workspace.id);
    if (jobId) setSelectedId(jobId);
    return ws;
  };

  const refreshBatches = async (jobId = selectedId) => {
    if (!jobId) return;
    setBatchesLoading(true);
    setBatchesError("");
    try {
      const res = await api.listSyncBatches(workspace.id, jobId);
      setBatches((res.batches || []) as unknown as SyncBatchDef[]);
    } catch (e) {
      setBatchesError(e instanceof Error ? e.message : String(e));
    } finally {
      setBatchesLoading(false);
    }
  };

  const openCreateWizard = (connectionId?: string) => {
    const preferred = connectionId || draft.connectionId || focusConn || syncConns[0]?.id || "";
    const conn = workspace.connections.find((c) => c.id === preferred);
    setWizardMode("create");
    setDraft({ ...emptyJob(preferred), sourceSchema: conn?.schema || "public" });
    setWizardStep(0);
    setWizardOpen(true);
  };

  useEffect(() => {
    const target = state.focus?.startsWith("sync/") ? state.focus.slice(5) : "";
    if (!target) return;
    if (jobs.some((j) => j.id === target)) {
      setSelectedId(target);
      return;
    }
    const conn = workspace.connections.find((c) => c.id === target);
    if (conn && conn.allowSync && !conn.allowDirectQuery && conn.kind === "postgres") {
      openCreateWizard(target);
    }
    // 入口 focus 变化时自动选中任务或按连接发起向导
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [state.focus]);

  const openEditWizard = (job: SyncJobDef) => {
    setWizardMode("edit");
    setDraft({ ...job });
    setWizardStep(1);
    setWizardOpen(true);
  };

  const applyTable = (tableName: string, base: SyncJobDef = draft) => {
    const next: SyncJobDef = { ...base, sourceTable: tableName };
    const meta = metadataTables.find(
      (t) =>
        t.name === tableName &&
        (t.schema || draftConn?.schema || "public") === (base.sourceSchema || draftConn?.schema || "public"),
    );
    if (meta) {
      const pk = meta.columns.find((c) => c.primaryKey)?.name || (base.sourceTable === tableName ? next.primaryKey : "");
      const cursor =
        meta.columns.find((c) => /timestamp|datetime|date|time/i.test(c.type))?.name ||
        meta.columns[0]?.name ||
        next.cursorField;
      next.primaryKey = pk || "";
      if (next.mode === "incremental") next.cursorField = cursor || "";
      if (!base.targetTable || base.targetTable === `raw_${base.sourceTable}`) {
        next.targetTable = `raw_${tableName}`;
      }
      if (!base.name) next.name = `${tableName}_sync`;
    }
    return next;
  };

  const chooseSchema = (schema: string) => {
    const firstTable = metadataTables.find(
      (t) => (t.schema || draftConn?.schema || "public") === schema,
    );
    let next: SyncJobDef = { ...draft, sourceSchema: schema };
    if (firstTable) {
      next = applyTable(firstTable.name, next);
    }
    setDraft(next);
  };

  const testConnection = async () => {
    if (!draft.connectionId) {
      toast.error("请先选择或创建同步连接");
      return;
    }
    setTestingConn(true);
    try {
      const res = await api.testSavedConnection(workspace.id, draft.connectionId);
      await refreshWorkspace(workspace.id);
      toast.success(`${res.message || "连接测试通过"} · 发现 ${res.tables?.length ?? 0} 张表`);
    } catch (e) {
      await refreshWorkspace(workspace.id).catch(() => undefined);
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setTestingConn(false);
    }
  };

  const validateStep = (step: number): string => {
    if (step === 0) {
      if (!draft.connectionId) return "请选择同步连接，或当场新建一个同步入仓数据源";
      if (!draft.name.trim()) return "请填写任务名称";
    }
    if (step === 1) {
      if (!draft.sourceSchema.trim()) return "请选择或填写源 Schema";
      if (!draft.sourceTable.trim()) return "请选择或填写源表";
      if (!draft.targetTable.trim()) return "请填写目标表名";
      if (!draft.primaryKey.trim()) return "请选择或填写主键字段";
      if (draft.mode === "incremental" && !draft.cursorField.trim())
        return "增量模式必须指定水位游标字段";
    }
    if (step === 2 && draft.storageMode === "s3") {
      if (!draft.s3Bucket?.trim()) return "S3 存储必须填写桶名";
      if (!draft.s3AccessRef?.trim() || !draft.s3SecretRef?.trim())
        return "S3 存储必须填写 AccessKey / SecretKey 引用";
    }
    return "";
  };

  const nextStep = () => {
    const error = validateStep(wizardStep);
    if (error) return toast.error(error);
    setWizardStep((s) => Math.min(2, s + 1));
  };

  const saveWizard = async () => {
    for (let step = 0; step <= 2; step++) {
      const error = validateStep(step);
      if (error) {
        setWizardStep(step);
        toast.error(error);
        return;
      }
    }
    setSaving(true);
    try {
      const payload: SyncJobDef = {
        ...draft,
        name: draft.name.trim(),
        sourceSchema: draft.sourceSchema.trim(),
        sourceTable: draft.sourceTable.trim(),
        targetTable: draft.targetTable.trim(),
        primaryKey: draft.primaryKey.trim(),
        cursorField: draft.mode === "incremental" ? draft.cursorField.trim() : "",
        ...(draft.storageMode === "s3"
          ? {}
          : {
              s3Endpoint: "",
              s3Bucket: "",
              s3Prefix: "",
              s3Region: "",
              s3AccessRef: "",
              s3SecretRef: "",
            }),
      };
      // 后端更新时空值表示沿用旧值，因此全量模式仅隐藏水位，不尝试清空历史字段。
      if (draft.mode === "full" && draft.id) payload.cursorField = draft.cursorField;
      let saved: any;
      if (draft.id) saved = await api.updateSyncJob(workspace.id, draft.id, payload);
      else saved = await api.createSyncJob(workspace.id, payload);
      const savedId = String(saved.id || draft.id);
      await reload(savedId);
      setWizardOpen(false);
      toast.success(`${wizardMode === "edit" ? "同步任务已更新" : "同步任务已保存"}：${saved.name || payload.name}`);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setSaving(false);
    }
  };

  const runJob = async (jobId: string, requestedRunKey?: string, replayLabel?: string) => {
    if (!jobId) {
      toast.error("请先保存同步任务");
      return;
    }
    setRunning(true);
    try {
      const res = await api.runSyncJob(workspace.id, jobId, requestedRunKey?.trim() || undefined);
      await reload(jobId);
      await refreshBatches(jobId);
      const batch = res.batch as any;
      toast.success(
        `${replayLabel || "同步完成"}：runKey=${String(batch?.runKey || "")}，${batch?.rowCount ?? 0} 行${res.reused ? "（复用已暂存批次）" : ""}`,
      );
    } catch (e) {
      await reload(jobId).catch(() => undefined);
      await refreshBatches(jobId);
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setRunning(false);
      setBusyBatchId("");
    }
  };

  const removeJob = async (job: SyncJobDef) => {
    if (!job.id) return;
    if (!confirm("删除同步任务 " + job.name + "？已发布资产版本会保留。")) return;
    try {
      await api.deleteSyncJob(workspace.id, job.id);
      setSelectedId("");
      await reload();
      toast.success("同步任务已删除");
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    }
  };

  const saveDisabled = saving || running;

  return (
    <>
      <Head
        title="数据集成"
        description="使用同步入仓连接配置 PostgreSQL 表全量或水位增量同步；批次先暂存并校验，原始层资产发布成功后才确认水位。"
      >
        <Button size="sm" variant="outline" disabled={saveDisabled} onClick={() => setConnDialogOpen(true)}>
          <Database /> 新建同步连接
        </Button>
        <Button size="sm" onClick={() => openCreateWizard()}>
          <Plus /> 新建同步任务
        </Button>
      </Head>

      {syncConns.length === 0 && (
        <Card className="mb-4 border-amber-500/30 bg-amber-500/5">
          <CardContent className="flex flex-wrap items-center justify-between gap-3 py-3 text-[13px] text-amber-800 dark:text-amber-300">
            <span>
              尚无同步入仓用途的 PostgreSQL 连接。分析直连连接不能执行同步，可在此处或「数据源」中新建同步数据源。
            </span>
            <Button size="xs" variant="outline" onClick={() => setConnDialogOpen(true)}>
              <Plus /> 新建同步连接
            </Button>
          </CardContent>
        </Card>
      )}
      {otherSyncConns.length > 0 && (
        <Card className="mb-4 border-amber-500/30 bg-amber-500/5">
          <CardContent className="py-3 text-[13px] text-amber-800 dark:text-amber-300">
            当前同步执行仅支持 PostgreSQL；已忽略 {otherSyncConns.length} 个其他类型的同步连接（
            {otherSyncConns.map((c) => c.name).join("、")}）。
          </CardContent>
        </Card>
      )}

      {jobs.length === 0 ? (
        <Card>
          <CardContent className="flex flex-col items-center justify-center gap-3 px-6 py-14 text-center">
            <div className="flex h-11 w-11 items-center justify-center rounded-xl bg-teal-600/10 text-teal-700 dark:text-teal-300">
              <Database className="h-5 w-5" />
            </div>
            <div>
              <div className="text-[15px] font-semibold">还没有同步任务</div>
              <p className="mt-1 max-w-lg text-[13px] leading-[20px] text-muted-foreground">
                {syncConns.length === 0
                  ? "先新建一个同步入仓连接，向导会实际测试连接并读取表与字段元数据，然后保存同步任务。"
                  : "从已有同步连接开始，选择元数据表与字段后保存任务；也可以首步当场新建连接并自动选中。"}
              </p>
            </div>
            <div className="flex flex-wrap items-center justify-center gap-2">
              {syncConns.length === 0 ? (
                <Button size="sm" onClick={() => setConnDialogOpen(true)}>
                  <Plus /> 新建同步连接
                </Button>
              ) : (
                <>
                  <Button size="sm" onClick={() => openCreateWizard()}>
                    <Plus /> 新建同步任务
                  </Button>
                  <Button size="sm" variant="outline" onClick={() => setConnDialogOpen(true)}>
                    <Database /> 新建同步连接
                  </Button>
                </>
              )}
            </div>
          </CardContent>
        </Card>
      ) : (
        <div className="grid gap-4 lg:grid-cols-[260px_minmax(0,1fr)]">
          <Card className="h-fit">
            <CardContent className="space-y-1 p-2">
              <div className="flex items-center justify-between px-2 py-1.5">
                <span className="text-[12px] font-semibold text-muted-foreground">同步任务</span>
                <span className="text-[11.5px] text-muted-foreground tabular-nums">{jobs.length}</span>
              </div>
              {jobs.map((j) => (
                <button
                  key={j.id}
                  onClick={() => setSelectedId(j.id)}
                  className={`flex w-full flex-col rounded-lg px-2.5 py-2 text-left text-[12.5px] transition-colors ${
                    selectedId === j.id ? "bg-teal-600/10 text-teal-800 dark:text-teal-300" : "hover:bg-muted"
                  }`}
                >
                  <span className="flex items-center justify-between gap-2">
                    <span className="truncate font-medium">{j.name}</span>
                    <Badge
                      variant={j.status === "success" ? "secondary" : j.status === "failed" ? "destructive" : "outline"}
                      className="shrink-0 text-[10.5px]"
                    >
                      {j.status}
                    </Badge>
                  </span>
                  <span className="truncate font-mono text-[11.5px] text-muted-foreground">
                    {j.sourceSchema}.{j.sourceTable} → {j.targetTable}
                  </span>
                </button>
              ))}
            </CardContent>
          </Card>

          <div className="space-y-4">
            {selected ? (
              <>
                <Card>
                  <CardContent className="space-y-4 pt-4">
                    <div className="flex flex-wrap items-start justify-between gap-3">
                      <div className="min-w-0">
                        <h2 className="flex items-center gap-2 text-[15px] font-semibold">
                          <Database className="h-4 w-4 text-teal-600" />
                          <span className="truncate">{selected.name}</span>
                          <Badge variant="outline" className="font-mono text-[11px]">
                            rev {selected.revision}
                          </Badge>
                        </h2>
                        <p className="mt-1 text-[12.5px] text-muted-foreground">
                          {selected.description || "未填写任务说明"}
                        </p>
                      </div>
                      <div className="flex flex-wrap items-center gap-2">
                        <Button size="sm" variant="outline" disabled={running} onClick={() => openEditWizard(selected)}>
                          <Pencil /> 编辑任务
                        </Button>
                        <Button size="sm" variant="ghost" disabled={running} onClick={() => void removeJob(selected)}>
                          <Trash2 /> 删除
                        </Button>
                      </div>
                    </div>

                    <div className="grid gap-3 text-[12.5px] sm:grid-cols-2 xl:grid-cols-4">
                      <div className="rounded-lg border bg-muted/20 px-3 py-2">
                        <div className="text-[11.5px] text-muted-foreground">同步连接</div>
                        <div className="mt-0.5 truncate font-medium">
                          {workspace.connections.find((c) => c.id === selected.connectionId)?.name || "连接不存在"}
                        </div>
                        <div className="truncate font-mono text-[11px] text-muted-foreground">
                          {workspace.connections.find((c) => c.id === selected.connectionId)?.endpointLabel}
                        </div>
                      </div>
                      <div className="rounded-lg border bg-muted/20 px-3 py-2">
                        <div className="text-[11.5px] text-muted-foreground">源表 → 目标表</div>
                        <div className="mt-0.5 truncate font-mono text-[12px]">
                          {selected.sourceSchema}.{selected.sourceTable}
                        </div>
                        <div className="truncate font-mono text-[11px] text-muted-foreground">
                          → main.{selected.targetTable}
                        </div>
                      </div>
                      <div className="rounded-lg border bg-muted/20 px-3 py-2">
                        <div className="text-[11.5px] text-muted-foreground">同步模式</div>
                        <div className="mt-0.5 font-medium">
                          {selected.mode === "full" ? "全量覆盖（主键合并）" : "水位增量（主键合并）"}
                        </div>
                        <div className="truncate font-mono text-[11px] text-muted-foreground">
                          PK {selected.primaryKey}
                          {selected.mode === "incremental" && selected.cursorField
                            ? ` · 水位 ${selected.cursorField}`
                            : ""}
                        </div>
                      </div>
                      <div className="rounded-lg border bg-muted/20 px-3 py-2">
                        <div className="text-[11.5px] text-muted-foreground">存储方式</div>
                        <div className="mt-0.5 flex items-center gap-1.5 font-medium">
                          {selected.storageMode === "s3" ? (
                            <>
                              <Cloud className="h-3.5 w-3.5" /> S3 兼容对象存储
                            </>
                          ) : (
                            <>
                              <HardDrive className="h-3.5 w-3.5" /> 本地 Parquet 目录
                            </>
                          )}
                        </div>
                        <div className="truncate font-mono text-[11px] text-muted-foreground">
                          {selected.storageMode === "s3"
                            ? selected.s3Bucket || "未配置桶"
                            : "本地工作空间目录"}
                        </div>
                      </div>
                    </div>

                    <div className="grid gap-3 border-t pt-3 text-[12.5px] sm:grid-cols-2 xl:grid-cols-4">
                      <div>
                        <div className="text-[11.5px] text-muted-foreground">最近运行</div>
                        <div className="mt-0.5 font-medium">{selected.lastRunAt || "尚未运行"}</div>
                      </div>
                      <div>
                        <div className="text-[11.5px] text-muted-foreground">状态</div>
                        <Badge
                          className="mt-0.5"
                          variant={
                            selected.status === "success"
                              ? "secondary"
                              : selected.status === "failed"
                                ? "destructive"
                                : "outline"
                          }
                        >
                          {selected.status}
                        </Badge>
                      </div>
                      {selected.mode === "incremental" ? (
                        <div>
                          <div className="text-[11.5px] text-muted-foreground">已确认水位</div>
                          <div className="mt-0.5 font-mono text-[12px]">{selected.confirmedWatermark || "—"}</div>
                        </div>
                      ) : (
                        <div>
                          <div className="text-[11.5px] text-muted-foreground">当前可用原始版本</div>
                          <div className="mt-0.5">
                            {currentAsset
                              ? `${currentAsset.name} · v${currentAsset.currentVersion ?? 1} · ${currentAsset.rowCount} 行`
                              : "尚无已发布版本"}
                          </div>
                        </div>
                      )}
                      {selected.mode === "incremental" && (
                        <div>
                          <div className="text-[11.5px] text-muted-foreground">当前可用原始版本</div>
                          <div className="mt-0.5">
                            {currentAsset
                              ? `${currentAsset.name} · v${currentAsset.currentVersion ?? 1} · ${currentAsset.rowCount} 行`
                              : "尚无已发布版本"}
                          </div>
                        </div>
                      )}
                    </div>

                    {selected.lastError && (
                      <p
                        role="alert"
                        className="rounded-lg border border-destructive/30 bg-destructive/5 px-3 py-2 text-[12px] text-destructive"
                      >
                        {selected.lastError}
                      </p>
                    )}

                    <div className="flex flex-wrap items-center gap-2 border-t pt-3">
                      <Button
                        size="sm"
                        variant="outline"
                        disabled={running || !selected.id}
                        onClick={() => void runJob(selected.id)}
                      >
                        <Play /> {running ? "运行中…" : "运行同步"}
                      </Button>
                      <details className="w-full rounded-lg border bg-muted/20 px-3 py-2 text-[12px]">
                        <summary className="flex cursor-pointer items-center gap-1.5 text-muted-foreground">
                          <Settings2 className="h-3.5 w-3.5" /> 高级 · 指定 runKey / 重放批次
                        </summary>
                        <div className="mt-2 flex flex-wrap items-center gap-2">
                          <Input
                            className="w-64 font-mono text-[12px]"
                            value={runKey}
                            onChange={(e) => setRunKey(e.target.value)}
                            placeholder="runKey（选填，同键复用已暂存批次）"
                          />
                          <Button
                            size="sm"
                            variant="outline"
                            disabled={running || !runKey.trim()}
                            onClick={() => void runJob(selected.id, runKey.trim(), "按 runKey 重放")}
                          >
                            <RotateCcw /> 按 runKey 重放
                          </Button>
                          <span className="text-[11.5px] text-muted-foreground">
                            仅支持字母、数字、下划线、短横线，最长 96 个字符。
                          </span>
                        </div>
                      </details>
                    </div>
                  </CardContent>
                </Card>

                <Card>
                  <CardContent className="space-y-3 pt-4 text-[12.5px]">
                    <div className="flex items-center justify-between gap-2">
                      <div>
                        <div className="font-medium">批次与暂存清单</div>
                        <div className="text-[11.5px] text-muted-foreground">
                          批次先暂存并校验，原始层资产发布成功后才确认水位。
                        </div>
                      </div>
                      <Button size="xs" variant="outline" disabled={batchesLoading} onClick={() => void refreshBatches()}>
                        <RefreshCw className={batchesLoading ? "animate-spin" : ""} /> 刷新批次
                      </Button>
                    </div>
                    {batchesError && (
                      <p role="alert" className="rounded-lg border border-destructive/30 bg-destructive/5 px-3 py-2 text-[12px] text-destructive">
                        {batchesError}
                      </p>
                    )}
                    <Table>
                      <TableHeader>
                        <TableRow>
                          <TableHead>runKey</TableHead>
                          <TableHead>状态</TableHead>
                          <TableHead>行数</TableHead>
                          {selected.mode === "incremental" && <TableHead>水位</TableHead>}
                          <TableHead>文件数</TableHead>
                          <TableHead>错误</TableHead>
                          <TableHead className="text-right">操作</TableHead>
                        </TableRow>
                      </TableHeader>
                      <TableBody>
                        {batches.map((b) => (
                          <TableRow key={b.id}>
                            <TableCell className="font-mono text-[11.5px]">{b.runKey}</TableCell>
                            <TableCell>
                              <Badge
                                variant={
                                  b.status === "confirmed"
                                    ? "secondary"
                                    : b.status === "failed" || b.status === "publish_blocked"
                                      ? "destructive"
                                      : "outline"
                                }
                              >
                                {b.status}
                              </Badge>
                            </TableCell>
                            <TableCell className="tabular-nums">{b.rowCount}</TableCell>
                            {selected.mode === "incremental" && (
                              <TableCell className="font-mono text-[11.5px]">{b.watermarkEnd || "—"}</TableCell>
                            )}
                            <TableCell className="tabular-nums">{b.files?.length ?? 0}</TableCell>
                            <TableCell className="max-w-56 truncate text-destructive" title={b.error}>
                              {b.error || "—"}
                            </TableCell>
                            <TableCell className="text-right">
                              <Button
                                size="xs"
                                variant="outline"
                                disabled={running || busyBatchId === b.id}
                                onClick={() => {
                                  setBusyBatchId(b.id);
                                  void runJob(selected.id, b.runKey, "重放批次 " + b.runKey);
                                }}
                              >
                                <RotateCcw /> 重放
                              </Button>
                            </TableCell>
                          </TableRow>
                        ))}
                        {batches.length === 0 && (
                          <TableRow>
                            <TableCell
                              colSpan={selected.mode === "incremental" ? 7 : 6}
                              className="py-5 text-center text-muted-foreground"
                            >
                              {batchesLoading ? "正在加载批次…" : "暂无同步批次"}
                            </TableCell>
                          </TableRow>
                        )}
                      </TableBody>
                    </Table>
                  </CardContent>
                </Card>
              </>
            ) : (
              <Card>
                <CardContent className="px-6 py-12 text-center text-[13px] text-muted-foreground">
                  请选择左侧同步任务查看详情
                </CardContent>
              </Card>
            )}
          </div>
        </div>
      )}

      {connDialogOpen && (
        <ConnectionDialog
          usage="sync"
          onClose={() => setConnDialogOpen(false)}
          onSaved={(c: Connection) => {
            if (!wizardOpen) {
              setWizardMode("create");
              setDraft({
                ...emptyJob(c.id),
                sourceSchema: c.schema || "public",
              });
              setWizardStep(0);
              setWizardOpen(true);
            } else {
              setDraft((d) => ({
                ...d,
                connectionId: c.id,
                sourceSchema: c.schema || d.sourceSchema || "public",
              }));
            }
            toast.success(`已创建同步连接 ${c.name}，已自动选中`);
          }}
        />
      )}

      <Dialog
        open={wizardOpen}
        onOpenChange={(open) => {
          if (!open && saving) return;
          setWizardOpen(open);
        }}
      >
        <DialogContent className="max-h-[90dvh] overflow-y-auto sm:max-w-2xl">
          <DialogHeader>
            <DialogTitle className="flex items-center gap-2 text-[16px]">
              <Database className="h-4 w-4 text-teal-600" />
              {wizardMode === "edit" ? "编辑同步任务" : "新建同步任务"}
            </DialogTitle>
            <DialogDescription>
              选择已有同步连接或当场新建连接，再选择元数据表与字段；全量模式不维护水位，仅 S3 存储显示对象存储配置。
            </DialogDescription>
          </DialogHeader>

          <div className="flex items-center gap-1.5 text-[12px]">
            {STEP_LABELS.map((label, index) => (
              <div key={label} className="flex flex-1 items-center gap-1.5">
                <button
                  type="button"
                  disabled={wizardMode === "edit" && index === 0}
                  onClick={() => {
                    if (index === wizardStep) return;
                    if (index < wizardStep) setWizardStep(index);
                  }}
                  className={`flex h-7 items-center gap-1.5 rounded-lg px-2 transition-colors ${
                    index === wizardStep
                      ? "bg-teal-600/12 font-medium text-teal-800 dark:text-teal-300"
                      : index < wizardStep
                        ? "text-foreground hover:bg-muted"
                        : "text-muted-foreground"
                  }`}
                >
                  <span
                    className={`inline-flex h-4 w-4 items-center justify-center rounded-full text-[10px] tabular-nums ${
                      index <= wizardStep ? "bg-teal-600 text-white" : "bg-muted text-muted-foreground"
                    }`}
                  >
                    {index < wizardStep ? <CheckCircle2 className="h-3 w-3" /> : index + 1}
                  </span>
                  {label}
                </button>
                {index < STEP_LABELS.length - 1 && <div className="h-px flex-1 bg-border" />}
              </div>
            ))}
          </div>

          <div className="space-y-4 border-t pt-4">
            {wizardStep === 0 && (
              <div className="space-y-3">
                <div className="rounded-lg border bg-muted/20 p-3">
                  <div className="mb-2 flex flex-wrap items-center justify-between gap-2">
                    <div className="text-[12px] font-medium text-muted-foreground">同步连接（仅同步入仓用途）</div>
                    <div className="flex items-center gap-1.5">
                      <Button size="xs" variant="outline" disabled={testingConn} onClick={() => void testConnection()}>
                        <RefreshCw className={testingConn ? "animate-spin" : ""} />
                        {testingConn ? "测试中…" : "测试连接并刷新元数据"}
                      </Button>
                      <Button size="xs" variant="outline" onClick={() => setConnDialogOpen(true)}>
                        <Plus /> 新建连接
                      </Button>
                    </div>
                  </div>
                  {syncConns.length > 0 ? (
                    <Select
                      value={draft.connectionId || ""}
                      onValueChange={(value) => {
                        const conn = syncConns.find((c) => c.id === value);
                        setDraft((d) => ({
                          ...d,
                          connectionId: value,
                          sourceSchema: conn?.schema || "public",
                        }));
                      }}
                    >
                      <SelectTrigger className="w-full text-[13px]" aria-label="同步连接">
                        <SelectValue placeholder="请选择同步数据源" />
                      </SelectTrigger>
                      <SelectContent>
                        {syncConns.map((c) => (
                          <SelectItem key={c.id} value={c.id} className="text-[13px]">
                            {c.name} · {c.endpointLabel} · {c.tables?.length ?? 0} 张表
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  ) : (
                    <div className="rounded-md border border-dashed bg-background px-3 py-3 text-[12.5px] text-muted-foreground">
                      尚无同步入仓 PostgreSQL 连接，请点击「新建连接」当场创建；保存后会自动选中。
                    </div>
                  )}
                  {draftConn && (
                    <div className="mt-2 flex flex-wrap items-center gap-2 text-[11.5px] text-muted-foreground">
                      <Badge
                        variant={draftConn.status === "connected" ? "secondary" : "outline"}
                        className="text-[11px]"
                      >
                        {draftConn.status === "connected" ? "已连接" : draftConn.status}
                      </Badge>
                      <span className="font-mono">{draftConn.endpointLabel}</span>
                      {draftConn.database ? <span>库 {draftConn.database}</span> : null}
                      <span>{metadataTables.length} 张元数据表</span>
                      {draftConn.lastCheckedAt ? <span>最近测试 {draftConn.lastCheckedAt}</span> : null}
                    </div>
                  )}
                  {otherSyncConns.length > 0 && (
                    <p className="mt-2 text-[11.5px] text-amber-700 dark:text-amber-300">
                      当前同步仅支持 PostgreSQL，已隐藏 {otherSyncConns.length} 个其他类型连接。
                    </p>
                  )}
                </div>
                <Field label="任务名称" required>
                  <Input
                    value={draft.name}
                    onChange={(e) => setField("name", e.target.value)}
                    placeholder="orders_sync"
                  />
                </Field>
                <Field label="任务说明">
                  <Input
                    value={draft.description}
                    onChange={(e) => setField("description", e.target.value)}
                    placeholder="例如：每日同步订单增量到原始层"
                  />
                </Field>
              </div>
            )}

            {wizardStep === 1 && (
              <div className="space-y-3">
                <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border bg-muted/20 px-3 py-2 text-[12px]">
                  <span className="text-muted-foreground">
                    {metadataTables.length > 0
                      ? `已读取 ${metadataTables.length} 张元数据表，可直接选择，也可手动填写。`
                      : "当前连接暂无元数据表；请先测试连接刷新元数据，或直接手动填写表和字段。"}
                  </span>
                  {metadataTables.length === 0 && (
                    <Button size="xs" variant="outline" disabled={testingConn} onClick={() => void testConnection()}>
                      <RefreshCw className={testingConn ? "animate-spin" : ""} /> 测试连接
                    </Button>
                  )}
                </div>
                <div className="grid gap-3 sm:grid-cols-2">
                  <MetaField
                    label="源 Schema"
                    required
                    value={draft.sourceSchema}
                    options={schemaOptions}
                    placeholder="public"
                    onChange={chooseSchema}
                  />
                  <MetaField
                    label="源表"
                    required
                    value={draft.sourceTable}
                    options={tableOptions}
                    placeholder="orders"
                    onChange={(value) => {
                      const meta = metadataTables.find(
                        (t) =>
                          t.name === value &&
                          (t.schema || draftConn?.schema || "public") ===
                            (draft.sourceSchema || draftConn?.schema || "public"),
                      );
                      if (meta) setDraft(applyTable(value));
                      else setDraft((d) => ({ ...d, sourceTable: value }));
                    }}
                  />
                  <Field label="目标表（平台原始资产名）" required>
                    <Input
                      className="font-mono text-[12px]"
                      value={draft.targetTable}
                      onChange={(e) => setField("targetTable", e.target.value)}
                      placeholder="raw_orders"
                    />
                  </Field>
                  <Field label="同步模式" required>
                    <Select
                      value={draft.mode}
                      onValueChange={(value) => setField("mode", value as SyncJobDef["mode"])}
                    >
                      <SelectTrigger className="w-full text-[13px]" aria-label="同步模式">
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        <SelectItem value="incremental" className="text-[13px]">
                          水位增量（游标 &gt;= 已确认水位，主键合并）
                        </SelectItem>
                        <SelectItem value="full" className="text-[13px]">
                          全量（主键合并，不维护水位）
                        </SelectItem>
                      </SelectContent>
                    </Select>
                  </Field>
                  <MetaField
                    label="主键字段"
                    required
                    value={draft.primaryKey}
                    options={columnNames}
                    placeholder="order_id"
                    onChange={(value) => setField("primaryKey", value)}
                  />
                  {draft.mode === "incremental" && (
                    <MetaField
                      label="水位游标字段"
                      required
                      value={draft.cursorField}
                      options={columnNames}
                      placeholder="updated_at"
                      hint="增量模式按游标 >= 已确认水位抽取，并按主键合并快照。"
                      onChange={(value) => setField("cursorField", value)}
                    />
                  )}
                </div>
                {currentTableMeta && (
                  <div className="rounded-lg border bg-muted/20 px-3 py-2 text-[11.5px] text-muted-foreground">
                    元数据字段：{currentTableMeta.columns.map((c) => `${c.name} (${c.type})`).join("、") || "无字段信息"}
                  </div>
                )}
                {draft.mode === "full" && (
                  <p className="rounded-lg border bg-muted/20 px-3 py-2 text-[12px] text-muted-foreground">
                    全量模式不维护水位游标与已确认水位，界面已隐藏相关配置。
                  </p>
                )}
              </div>
            )}

            {wizardStep === 2 && (
              <div className="space-y-3">
                <Field label="暂存 / 发布存储" required>
                  <Select
                    value={draft.storageMode}
                    onValueChange={(value) => setField("storageMode", value as SyncJobDef["storageMode"])}
                  >
                    <SelectTrigger className="w-full text-[13px]" aria-label="暂存 / 发布存储">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="local" className="text-[13px]">
                        本地 Parquet 目录
                      </SelectItem>
                      <SelectItem value="s3" className="text-[13px]">
                        S3 兼容对象存储
                      </SelectItem>
                    </SelectContent>
                  </Select>
                </Field>
                {draft.storageMode === "s3" ? (
                  <div className="grid gap-3 rounded-lg border bg-muted/20 p-3 sm:grid-cols-2">
                    <Field label="S3 Endpoint">
                      <Input
                        className="font-mono text-[12px]"
                        value={draft.s3Endpoint || ""}
                        onChange={(e) => setField("s3Endpoint", e.target.value)}
                        placeholder="http://minio:9000"
                      />
                    </Field>
                    <Field label="Bucket" required>
                      <Input
                        className="font-mono text-[12px]"
                        value={draft.s3Bucket || ""}
                        onChange={(e) => setField("s3Bucket", e.target.value)}
                        placeholder="ads-lake"
                      />
                    </Field>
                    <Field label="Prefix">
                      <Input
                        className="font-mono text-[12px]"
                        value={draft.s3Prefix || ""}
                        onChange={(e) => setField("s3Prefix", e.target.value)}
                        placeholder="ads"
                      />
                    </Field>
                    <Field label="Region">
                      <Input
                        className="font-mono text-[12px]"
                        value={draft.s3Region || ""}
                        onChange={(e) => setField("s3Region", e.target.value)}
                        placeholder="us-east-1"
                      />
                    </Field>
                    <Field label="AccessKey 引用（env:/secret://）" required>
                      <Input
                        className="font-mono text-[12px]"
                        value={draft.s3AccessRef || ""}
                        onChange={(e) => setField("s3AccessRef", e.target.value)}
                        placeholder="env:ADS_S3_ACCESS_KEY"
                      />
                    </Field>
                    <Field label="SecretKey 引用（env:/secret://）" required>
                      <Input
                        className="font-mono text-[12px]"
                        value={draft.s3SecretRef || ""}
                        onChange={(e) => setField("s3SecretRef", e.target.value)}
                        placeholder="env:ADS_S3_SECRET_KEY"
                      />
                    </Field>
                    <label className="flex items-center gap-2 text-[12px] text-muted-foreground sm:col-span-2">
                      <Switch
                        checked={draft.s3PathStyle !== false}
                        onCheckedChange={(value) => setField("s3PathStyle", value)}
                      />
                      Path-style 访问（MinIO 等自建对象存储通常开启）
                    </label>
                  </div>
                ) : (
                  <p className="rounded-lg border bg-muted/20 px-3 py-2 text-[12px] text-muted-foreground">
                    本地存储将暂存与发布到工作空间本地 Parquet 目录，不显示 S3 配置。
                  </p>
                )}

                <div className="rounded-lg border bg-muted/20 px-3 py-3 text-[12px]">
                  <div className="mb-2 font-medium">任务摘要</div>
                  <dl className="grid gap-x-4 gap-y-1.5 sm:grid-cols-2">
                    <div className="flex justify-between gap-3">
                      <dt className="text-muted-foreground">连接</dt>
                      <dd className="truncate text-right font-medium">{draftConn?.name || "未选择"}</dd>
                    </div>
                    <div className="flex justify-between gap-3">
                      <dt className="text-muted-foreground">源表</dt>
                      <dd className="truncate text-right font-mono">
                        {draft.sourceSchema}.{draft.sourceTable || "—"}
                      </dd>
                    </div>
                    <div className="flex justify-between gap-3">
                      <dt className="text-muted-foreground">目标表</dt>
                      <dd className="truncate text-right font-mono">main.{draft.targetTable || "—"}</dd>
                    </div>
                    <div className="flex justify-between gap-3">
                      <dt className="text-muted-foreground">模式</dt>
                      <dd className="text-right">
                        {draft.mode === "full" ? "全量" : `增量 · ${draft.cursorField || "—"}`}
                      </dd>
                    </div>
                    <div className="flex justify-between gap-3">
                      <dt className="text-muted-foreground">主键</dt>
                      <dd className="truncate text-right font-mono">{draft.primaryKey || "—"}</dd>
                    </div>
                    <div className="flex justify-between gap-3">
                      <dt className="text-muted-foreground">存储</dt>
                      <dd className="text-right">
                        {draft.storageMode === "s3" ? `S3 · ${draft.s3Bucket || "—"}` : "本地 Parquet"}
                      </dd>
                    </div>
                  </dl>
                </div>

                {draft.mode === "full" && (
                  <div className="flex items-start gap-2 rounded-lg border bg-muted/20 px-3 py-2 text-[12px] text-muted-foreground">
                    <AlertCircle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
                    全量模式会按主键合并替换原始层快照，不维护水位游标。
                  </div>
                )}
              </div>
            )}
          </div>

          <DialogFooter className="flex-wrap gap-2 sm:justify-between">
            <div className="flex items-center gap-2">
              {wizardStep > (wizardMode === "edit" ? 1 : 0) && (
                <Button variant="outline" disabled={saving} onClick={() => setWizardStep((s) => Math.max(0, s - 1))}>
                  <ChevronLeft /> 上一步
                </Button>
              )}
            </div>
            <div className="flex items-center gap-2">
              <Button variant="outline" disabled={saving} onClick={() => setWizardOpen(false)}>
                取消
              </Button>
              {wizardStep < 2 ? (
                <Button disabled={saving} onClick={nextStep}>
                  下一步 <ChevronRight />
                </Button>
              ) : (
                <Button disabled={saving} onClick={() => void saveWizard()}>
                  <Save /> {saving ? "保存中…" : wizardMode === "edit" ? "保存修改" : "保存任务"}
                </Button>
              )}
            </div>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </>
  );
}
