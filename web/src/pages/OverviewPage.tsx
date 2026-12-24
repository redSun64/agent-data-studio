import { useEffect, useState } from "react";
import {
  Activity,
  ArrowUpRight,
  Bot,
  Cpu,
  Database,
  FileCode2,
  FileUp,
  HardDrive,
  Plus,
  RefreshCw,
  ScrollText,
  Settings2,
  SquareTerminal,
  Table2,
  Workflow,
  Zap,
} from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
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
import { Switch } from "@/components/ui/switch";
import { Textarea } from "@/components/ui/textarea";
import { DbIcon } from "@/components/db-icon";
import { StatusDot } from "@/components/studio-bits";
import { Head, useDesk } from "@/components/workbench";
import { api, isProduction, type DuckLakeStatus } from "@/lib/api";
import { statuses } from "@/lib/flows";
import type {
  Connection,
  DuckdbStorageConfig,
  ExternalEngineConfig,
  ExternalEngineKind,
} from "@/types/studio";

export function OverviewPage() {
  const { w, go, dispatch } = useDesk();
  const syncJobs = w.syncJobs ?? [];
  const failedSyncCount = syncJobs.reduce((sum, j) => sum + (j.failedBatchCount || (j.status === "failed" ? 1 : 0)), 0);
  const pendingCrCount = w.changeRequests.filter((c) => c.status === "pending").length;
  const flowCount = (w.flows ?? []).length;
  const recentItems = [
    ...w.runInstances.map((r) => ({
      id: `run:${r.id}`,
      kind: "workflow" as const,
      name: r.targetName,
      sub: r.bizDate || "—",
      sortTime: r.startedAt || "",
      status: r.status,
      onClick: () => go("runs", r.id),
    })),
    ...syncJobs
      .filter((j) => j.lastRunAt || j.status !== "idle")
      .map((j) => ({
        id: `sync:${j.id}`,
        kind: "sync" as const,
        name: j.name,
        sub: j.rowsSynced24h ? `${j.rowsSynced24h.toLocaleString()} 行` : "同步任务",
        sortTime: j.lastRunAt || "",
        status: j.status,
        onClick: () => go("pipelines", `sync/${j.id}`),
      })),
  ]
    .sort((a, b) => b.sortTime.localeCompare(a.sortTime))
    .slice(0, 6);
  const actions = [
    { icon: FileUp, name: "导入文件", desc: "上传 Excel 或 CSV 快速建表", disabled: false, run: () => go("import") },
    { icon: Database, name: "连接数据源", desc: "直连只读查询，或同步入仓 DuckLake", disabled: false, run: () => go("connections", "new") },
    { icon: SquareTerminal, name: "SQL 开发", desc: "按目录浏览资产并加工建模", disabled: false, run: () => go("sql") },
    { icon: Workflow, name: "编排工作流", desc: "通过任务 DAG 配置依赖与调度", disabled: false, run: () => go("flows") },
  ];
  return (
    <div className="space-y-6">
      <Head title="工作台" description={w.description}>
        <Badge variant="outline" className="text-[12px] font-medium">
          内置引擎 · DuckDB + DuckLake
        </Badge>
      </Head>

      <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4 2xl:gap-4">
        {actions.map((x) => (
          <button
            key={x.name}
            disabled={x.disabled}
            onClick={x.run}
            className="group rounded-xl border bg-card p-4 text-left transition-colors hover:border-teal-600/45 hover:bg-muted/30 disabled:cursor-not-allowed disabled:opacity-45 disabled:hover:border-border disabled:hover:bg-card 2xl:p-5"
          >
            <div className="mb-3 flex items-center justify-between">
              <span className="flex h-8 w-8 items-center justify-center rounded-lg bg-teal-600/10 text-teal-700 dark:text-teal-300 2xl:h-10 2xl:w-10">
                <x.icon className="h-4 w-4 2xl:h-[18px] 2xl:w-[18px]" />
              </span>
              <ArrowUpRight className="h-4 w-4 text-muted-foreground transition-colors group-hover:text-teal-600" />
            </div>
            <div className="text-[14px] font-semibold text-foreground 2xl:text-[15px]">{x.name}</div>
            <div className="mt-1 text-[12px] leading-[18px] text-muted-foreground 2xl:text-[13px] 2xl:leading-[20px]">
              {x.desc}
            </div>
          </button>
        ))}
      </div>

      <div className="grid grid-cols-2 overflow-hidden rounded-xl border bg-card md:grid-cols-4 md:divide-x">
        <button
          className="border-b px-4 py-3 text-left transition-colors hover:bg-muted/30 md:border-b-0"
          onClick={() => go("pipelines")}
        >
          <div className="text-[12px] text-muted-foreground">同步任务</div>
          <div className="mt-0.5 text-[18px] font-semibold tabular-nums">{syncJobs.length}</div>
        </button>
        <button
          className="border-b border-l px-4 py-3 text-left transition-colors hover:bg-muted/30 md:border-b-0 md:border-l-0"
          onClick={() => go("pipelines")}
        >
          <div className="text-[12px] text-muted-foreground">同步异常批次</div>
          <div className={`mt-0.5 text-[18px] font-semibold tabular-nums ${failedSyncCount > 0 ? "text-amber-600 dark:text-amber-400" : ""}`}>
            {failedSyncCount}
          </div>
        </button>
        <button
          className="px-4 py-3 text-left transition-colors hover:bg-muted/30"
          onClick={() => go("flows")}
        >
          <div className="text-[12px] text-muted-foreground">工作流</div>
          <div className="mt-0.5 text-[18px] font-semibold tabular-nums">{flowCount}</div>
        </button>
        <button
          className="border-l px-4 py-3 text-left transition-colors hover:bg-muted/30 md:border-l-0"
          onClick={() => dispatch({ type: "SET_CHANGE_DRAWER", open: true })}
        >
          <div className="text-[12px] text-muted-foreground">待审变更</div>
          <div className="mt-0.5 text-[18px] font-semibold tabular-nums">{pendingCrCount}</div>
        </button>
      </div>

      <div className="grid gap-5 2xl:gap-6 lg:grid-cols-[1.55fr_1fr]">
        <section className="rounded-xl border bg-card">
          <div className="flex items-center justify-between border-b px-4 py-3 2xl:px-5 2xl:py-3.5">
            <h2 className="text-[14px] font-semibold 2xl:text-[15px]">最近运行</h2>
            <div className="flex items-center gap-1">
              {syncJobs.length > 0 && (
                <Button size="xs" variant="ghost" onClick={() => go("pipelines")}>
                  同步批次
                </Button>
              )}
              <Button size="xs" variant="ghost" onClick={() => go("runs")}>
                工作流实例 →
              </Button>
            </div>
          </div>
          <div className="divide-y">
            {recentItems.map((item) => (
              <button
                key={item.id}
                className="flex w-full items-center gap-3 px-4 py-2.5 text-left text-[13px] transition-colors hover:bg-muted/40 2xl:px-5 2xl:py-3 2xl:text-[14px]"
                onClick={item.onClick}
              >
                <Activity className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                <span className="min-w-0 flex-1 truncate font-medium">{item.name}</span>
                <Badge variant="outline" className="hidden sm:inline-flex text-[11.5px] font-normal">
                  {item.kind === "sync" ? "同步" : "工作流"}
                </Badge>
                <span className="text-[12px] text-muted-foreground tabular-nums 2xl:text-[13px]">{item.sub}</span>
                <StatusDot
                  status={
                    item.status === "failed"
                      ? "error"
                      : item.status === "running"
                        ? "running"
                        : item.status === "success"
                          ? "published"
                          : "paused"
                  }
                  label={statuses[item.status] || item.status}
                />
              </button>
            ))}
            {recentItems.length === 0 && (
              <p className="px-4 py-8 text-center text-[12px] text-muted-foreground">
                暂无同步或工作流运行记录。可前往「数据集成」执行首次同步，或在「工作流」创建并试运行。
              </p>
            )}
          </div>
        </section>

        <section className="rounded-xl border bg-card">
          <div className="flex items-center justify-between border-b px-4 py-3 2xl:px-5 2xl:py-3.5">
            <h2 className="text-[14px] font-semibold 2xl:text-[15px]">数据资产</h2>
            <Button size="xs" variant="ghost" onClick={() => go("assets")}>
              查看全部 →
            </Button>
          </div>
          <div className="divide-y">
            {w.assets.slice(0, 5).map((a) => (
              <button
                key={a.id}
                className="flex w-full items-center gap-3 px-4 py-2.5 text-left text-[13px] transition-colors hover:bg-muted/40 2xl:px-5 2xl:py-3 2xl:text-[14px]"
                onClick={() => go("assets", a.id)}
              >
                <Table2 className="h-3.5 w-3.5 shrink-0 text-teal-600" />
                <div className="min-w-0 flex-1">
                  <div className="truncate font-medium">{a.name}</div>
                  {a.folder ? (
                    <div className="truncate text-[12px] text-muted-foreground">{a.folder}</div>
                  ) : null}
                </div>
                <span className="text-[12px] text-muted-foreground tabular-nums">
                  {a.rowCount.toLocaleString()} 行
                </span>
              </button>
            ))}
            {!w.assets.length && (
              <div className="px-4 py-8 text-center">
                <Button size="sm" variant="outline" onClick={() => go("import")}>
                  导入第一张表
                </Button>
              </div>
            )}
          </div>
        </section>
      </div>

      {(w.dlqRecords.length > 0 || w.changeRequests.some((c) => c.status === "pending")) && (
        <div className="flex flex-wrap gap-2">
          {w.dlqRecords.length > 0 && (
            <Button size="sm" variant="outline" onClick={() => go("pipelines")}>
              {w.dlqRecords.length} 条同步异常待处理
            </Button>
          )}
          <Button
            size="sm"
            variant="outline"
            onClick={() => dispatch({ type: "SET_CHANGE_DRAWER", open: true })}
          >
            <Bot />
            审核 Agent 变更
          </Button>
        </div>
      )}
    </div>
  );
}

const ENGINE_META: Record<
  ExternalEngineKind,
  { label: string; category: ExternalEngineConfig["category"]; placeholder: string }
> = {
  flink: { label: "Apache Flink", category: "compute", placeholder: "http://flink-jobmanager:8081" },
  spark: { label: "Apache Spark", category: "compute", placeholder: "spark://spark-master:7077" },
  dbt: { label: "dbt Core", category: "compute", placeholder: "file:///opt/dbt/project" },
  clickhouse: { label: "ClickHouse", category: "storage", placeholder: "clickhouse://host:9000/db" },
  s3_parquet: { label: "RustFS / S3 Parquet", category: "storage", placeholder: "s3://bucket/prefix/" },
  postgres: { label: "PostgreSQL", category: "storage", placeholder: "postgres://host:5432/db" },
  dagster: { label: "Dagster", category: "orchestrator", placeholder: "http://dagster-webserver:3000" },
  custom: { label: "自定义引擎", category: "compute", placeholder: "https://engine.internal/api" },
};

const CATEGORY_LABEL: Record<ExternalEngineConfig["category"], string> = {
  compute: "计算引擎",
  storage: "存储介质",
  orchestrator: "外部调度",
};

function engineToDestination(eng: ExternalEngineConfig): Connection {
  const kind: Connection["kind"] =
    eng.kind === "clickhouse" ? "clickhouse" : eng.kind === "postgres" ? "postgres" : "s3_parquet";
  const dialect: Connection["dialect"] =
    eng.kind === "clickhouse" ? "clickhouse" : eng.kind === "postgres" ? "postgres" : "duckdb";
  return {
    id: eng.id,
    name: eng.name.trim(),
    role: "destination",
    kind,
    dialect,
    endpointLabel: eng.endpoint.trim(),
    status: "connected",
    cdcSupported: true,
    isDefaultDestination: false,
    tierLabel: `外部存储介质 · ${ENGINE_META[eng.kind]?.label ?? eng.kind}`,
    lastCheckedAt: "已启用（模拟）",
    tables: [],
  };
}

export function SettingsPage() {
  const { w, patch, go } = useDesk();
  const duckdb = w.connections.find((c) => c.role === "destination" && c.kind === "duckdb");
  const duckdbCfg: DuckdbStorageConfig = w.duckdbStorage ?? {
    mode: "local",
    localPath: duckdb?.endpointLabel ?? `/data/${w.slug}/warehouse.duckdb`,
    parquetDir: `/data/${w.slug}/parquet/`,
    s3Endpoint: "http://rustfs:9000",
    s3BucketPrefix: `s3://ads-lake/${w.slug}/`,
    s3Region: "us-east-1",
    s3PathStyle: true,
    s3AuthRef: `secret://storage/${w.slug}-s3`,
  };
  const engines = w.externalEngines ?? [];
  const storageMedia = engines.filter((e) => e.category === "storage");
  const [editing, setEditing] = useState<ExternalEngineConfig | null>(null);
  const [isNew, setIsNew] = useState(false);
  const [duckdbEditing, setDuckdbEditing] = useState<DuckdbStorageConfig | null>(null);
  const [lakeStatus, setLakeStatus] = useState<DuckLakeStatus | null>(null);
  const [lakeLoading, setLakeLoading] = useState(false);

  const loadLakeStatus = async () => {
    if (!isProduction()) return;
    setLakeLoading(true);
    try {
      setLakeStatus(await api.ducklakeStatus(w.id));
    } catch {
      // ignore on transient errors
    } finally {
      setLakeLoading(false);
    }
  };

  useEffect(() => {
    void loadLakeStatus();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [w.id, w.ducklakeEnabled]);

  const recoverDuckLake = async () => {
    setLakeLoading(true);
    try {
      const st = await api.ducklakeRecover(w.id);
      setLakeStatus(st);
      toast.success("DuckLake 待确认发布恢复完成");
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "恢复失败");
    } finally {
      setLakeLoading(false);
    }
  };

  const unblockDuckLake = async () => {
    setLakeLoading(true);
    try {
      const st = await api.ducklakeUnblock(w.id);
      setLakeStatus(st);
      toast.success("已解除 DuckLake catalog 阻断");
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "解除阻断失败");
    } finally {
      setLakeLoading(false);
    }
  };

  const saveDuckdbConfig = () => {
    if (!duckdbEditing) return;
    if (duckdbEditing.mode === "local" && !duckdbEditing.localPath.trim()) {
      toast.error("请填写本地 DuckDB 文件路径");
      return;
    }
    if (
      duckdbEditing.mode === "s3" &&
      (!duckdbEditing.s3Endpoint?.trim() || !duckdbEditing.s3BucketPrefix?.trim())
    ) {
      toast.error("请填写 S3 Endpoint 与 Bucket / 前缀");
      return;
    }
    const clean: DuckdbStorageConfig = {
      ...duckdbEditing,
      localPath: duckdbEditing.localPath.trim(),
      parquetDir: duckdbEditing.parquetDir.trim(),
      s3Endpoint: duckdbEditing.s3Endpoint?.trim(),
      s3BucketPrefix: duckdbEditing.s3BucketPrefix?.trim(),
      s3Region: duckdbEditing.s3Region?.trim() || "us-east-1",
      s3AuthRef: duckdbEditing.s3AuthRef?.trim(),
    };
    const nextEndpointLabel =
      clean.mode === "s3" ? (clean.s3BucketPrefix ?? clean.localPath) : clean.localPath;
    patch({
      duckdbStorage: clean,
      connections: w.connections.map((c) =>
        c.role === "destination" && c.kind === "duckdb"
          ? {
              ...c,
              endpointLabel: nextEndpointLabel,
              lastCheckedAt: clean.mode === "s3" ? "S3 已配置（模拟）" : "实时",
            }
          : c,
      ),
    });
    setDuckdbEditing(null);
    toast.success(
      clean.mode === "s3"
        ? `DuckDB 已切换为 S3 存储：${clean.s3BucketPrefix}`
        : `DuckDB 已切换为本地存储：${clean.localPath}`,
    );
  };

  const isReferenced = (id: string) =>
    w.pipelines.some((p) => p.destinationId === id) ||
    w.assets.some((a) => a.connectionId === id) ||
    w.models.some((m) => m.destinationId === id);

  const syncStorageConnections = (nextEngines: ExternalEngineConfig[]) => {
    const kept = w.connections.filter((c) => !engines.some((e) => e.id === c.id) && !nextEngines.some((e) => e.id === c.id));
    const activeStorage = nextEngines
      .filter((e) => e.category === "storage" && e.enabled)
      .map(engineToDestination);
    return [...kept, ...activeStorage];
  };

  const openCreate = (defaultKind: ExternalEngineKind = "clickhouse") => {
    const meta = ENGINE_META[defaultKind];
    setIsNew(true);
    setEditing({
      id: `eng-${Date.now()}`,
      name: "",
      kind: defaultKind,
      category: meta.category,
      endpoint: meta.placeholder,
      description: "",
      enabled: defaultKind === "clickhouse" || meta.category === "storage",
      status: meta.category === "storage" ? "connected" : "standby",
      authRef: "",
      paramsYaml:
        meta.category === "storage"
          ? "compression: zstd\nmaxConnections: 8"
          : "parallelism: 4\ncheckpointIntervalSec: 30",
      lastCheckedAt: "未测试",
    });
  };

  const openEdit = (eng: ExternalEngineConfig) => {
    setIsNew(false);
    setEditing({ ...eng });
  };

  const saveEngine = () => {
    if (!editing || !editing.name.trim() || !editing.endpoint.trim()) {
      toast.error("请填写名称与接入地址");
      return;
    }
    const clean = {
      ...editing,
      name: editing.name.trim(),
      endpoint: editing.endpoint.trim(),
      status: editing.enabled ? ("connected" as const) : ("standby" as const),
    };
    const next = isNew ? [clean, ...engines] : engines.map((e) => (e.id === clean.id ? clean : e));
    patch({
      externalEngines: next,
      connections: syncStorageConnections(next),
    });
    setEditing(null);
    toast.success(
      isNew
        ? clean.category === "storage" && clean.enabled
          ? `已添加并启用存储介质 ${clean.name}，可在目标表中选用`
          : `已添加 ${clean.name}`
        : `已保存 ${clean.name}`,
    );
  };

  const toggleEngine = (eng: ExternalEngineConfig, enabled: boolean) => {
    if (!enabled && eng.category === "storage" && isReferenced(eng.id)) {
      toast.error("该存储介质已被同步管道、资产或模型引用，请先迁移或删除关联资源");
      return;
    }
    const next = engines.map((e) =>
      e.id === eng.id
        ? {
            ...e,
            enabled,
            status: (enabled ? "connected" : "standby") as ExternalEngineConfig["status"],
            lastCheckedAt: enabled ? "模拟已连接" : "未启用",
          }
        : e,
    );
    patch({
      externalEngines: next,
      connections: syncStorageConnections(next),
    });
    toast.success(
      enabled
        ? eng.category === "storage"
          ? `已启用存储介质 ${eng.name}，现可在目标表、SQL 物化与导入中选择`
          : `已启用外部引擎 ${eng.name}（模拟）`
        : `已停用 ${eng.name}`,
    );
  };

  const renderEngineRow = (eng: ExternalEngineConfig) => {
    const Icon = eng.category === "compute" ? Zap : eng.category === "storage" ? HardDrive : Cpu;
    return (
      <div
        key={eng.id}
        className="flex flex-wrap items-center gap-4 px-5 py-3.5 transition-colors hover:bg-muted/25"
      >
        <span className="flex h-9 w-9 shrink-0 items-center justify-center rounded-lg border bg-background">
          {eng.kind === "clickhouse" || eng.kind === "postgres" ? (
            <DbIcon kind={eng.kind} size="sm" />
          ) : (
            <Icon className="h-4 w-4 text-muted-foreground" />
          )}
        </span>

        <div className="min-w-0 flex-1 space-y-0.5">
          <div className="flex flex-wrap items-center gap-2">
            <span className="text-[13px] font-semibold">{eng.name}</span>
            <Badge variant="outline">{ENGINE_META[eng.kind]?.label ?? eng.kind}</Badge>
            <Badge variant="secondary">{CATEGORY_LABEL[eng.category]}</Badge>
            <StatusDot
              status={eng.enabled ? eng.status : "standby"}
              label={eng.enabled ? "已启用" : "未启用"}
            />
          </div>
          <div className="truncate font-mono text-[12px] text-muted-foreground tabular-nums">
            {eng.endpoint}
            {eng.description ? <span className="font-sans"> · {eng.description}</span> : ""}
          </div>
        </div>

        <div className="flex items-center gap-2.5">
          <Switch
            checked={eng.enabled}
            onCheckedChange={(v) => toggleEngine(eng, v)}
            aria-label={`启用 ${eng.name}`}
          />
          <Button size="sm" variant="outline" onClick={() => openEdit(eng)}>
            <Settings2 />
            配置
          </Button>
        </div>
      </div>
    );
  };

  return (
    <div className="space-y-6">
      <Head
        title="工作空间设置"
        description={
          isProduction()
            ? "管理内置存储引擎（DuckDB + DuckLake）健康状态、发布恢复与工作空间运行参数。"
            : "默认内置 DuckDB；启用外部存储介质后，可在同步管道、SQL 物化与导入中选取。"
        }
      />

      {/* Unified Built-in Storage Engine (DuckDB + DuckLake) */}
      <section className="rounded-xl border bg-card">
        <div className="flex flex-wrap items-center justify-between gap-3 border-b px-5 py-3.5">
          <div className="space-y-0.5">
            <div className="flex items-center gap-2">
              <h2 className="text-[14px] font-semibold">
                {isProduction() ? "内置存储引擎（DuckDB + DuckLake）" : "默认数据存储介质（内置）"}
              </h2>
              <Badge
                variant="outline"
                className="border-emerald-500/30 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300"
              >
                {isProduction() ? "统一启用" : "默认启用"}
              </Badge>
              {isProduction() && lakeStatus?.blocked && (
                <Badge variant="destructive">已阻断</Badge>
              )}
            </div>
            <p className="text-[12px] text-muted-foreground">
              {isProduction()
                ? "所有文件导入、同步入仓与 SQL 模型统一写入 DuckLake 事务表，由 DuckDB 执行查询与建模。"
                : "开箱零依赖，所有导入表、同步目标表与 SQL 加工模型默认写入 DuckDB。"}
            </p>
          </div>
          {isProduction() && (
            <div className="flex items-center gap-2">
              <Button size="sm" variant="outline" disabled={lakeLoading} onClick={() => void loadLakeStatus()}>
                <RefreshCw className={lakeLoading ? "animate-spin" : ""} />
                刷新
              </Button>
              <Button size="sm" variant="outline" disabled={lakeLoading} onClick={() => void recoverDuckLake()}>
                恢复待确认发布
              </Button>
              {lakeStatus?.blocked && (
                <Button size="sm" variant="outline" disabled={lakeLoading} onClick={() => void unblockDuckLake()}>
                  解除阻断
                </Button>
              )}
            </div>
          )}
        </div>

        <div className="flex flex-wrap items-center gap-4 px-5 py-4">
          <DbIcon kind="duckdb" size="lg" />
          <div className="min-w-0 flex-1 space-y-1">
            <div className="flex flex-wrap items-center gap-2">
              <span className="text-[14px] font-semibold">
                {isProduction() ? "DuckDB + DuckLake" : duckdb?.name ?? "local_duckdb"}
              </span>
              <Badge variant="secondary">SQLite Catalog + Parquet</Badge>
              <StatusDot status={lakeStatus?.blocked ? "error" : "connected"} label={lakeStatus?.blocked ? "已阻断" : "就绪"} />
            </div>
            <div className="text-[12px] text-muted-foreground tabular-nums">
              {isProduction() ? (
                <>
                  Catalog ID{" "}
                  <span className="font-mono text-foreground/85">
                    {lakeStatus?.catalogId || w.ducklakeCatalogId || "—"}
                  </span>
                  {" · "}
                  {w.assets.length} 张统一资产表
                  {" · 待确认发布 "}
                  <span className="text-foreground/85">{lakeStatus?.pendingPublications ?? 0}</span>
                </>
              ) : (
                <>
                  <span className="font-mono text-foreground/85">
                    {duckdbCfg.mode === "s3" ? duckdbCfg.s3BucketPrefix : duckdbCfg.localPath}
                  </span>
                  {" · 控制面 SQLite · "}
                  {w.assets.length} 张资产表
                </>
              )}
            </div>
            {isProduction() && lakeStatus?.catalogPath && (
              <div className="truncate text-[12px] text-muted-foreground">
                Catalog 路径：<span className="font-mono text-foreground/80">{lakeStatus.catalogPath}</span>
              </div>
            )}
            {isProduction() && lakeStatus?.blocked && lakeStatus.blockedReason && (
              <div className="text-[12px] text-destructive">阻断原因：{lakeStatus.blockedReason}</div>
            )}
          </div>
          {!isProduction() && (
            <Button size="sm" variant="outline" onClick={() => setDuckdbEditing({ ...duckdbCfg })}>
              <Settings2 />
              配置
            </Button>
          )}
        </div>
      </section>

      {/* External Storage Media (prototype only until real multi-destination support) */}
      {!isProduction() && (
      <section className="rounded-xl border bg-card">
        <div className="flex flex-wrap items-center justify-between gap-3 border-b px-5 py-3.5">
          <div className="space-y-0.5">
            <h2 className="text-[14px] font-semibold">外部数据存储介质（目标表可选）</h2>
            <p className="text-[12px] text-muted-foreground">
              启用后自动出现在「数据集成目标表」「SQL 输出介质」与「文件导入」下拉选项中，凭据仅存引用。
            </p>
          </div>
          <Button size="sm" variant="outline" onClick={() => openCreate("clickhouse")}>
            <Plus />
            添加存储介质
          </Button>
        </div>

        <div className="divide-y">
          {storageMedia.map(renderEngineRow)}
          {!storageMedia.length && (
            <div className="px-5 py-8 text-center text-[12px] text-muted-foreground">
              未配置外部存储介质，当前所有目标表默认写入内置 DuckDB。
            </div>
          )}
        </div>
      </section>
      )}

      {/* Workspace Governance */}
      <section className="rounded-xl border bg-card">
        <div className="border-b px-5 py-3.5">
          <h2 className="text-[14px] font-semibold">治理与配置</h2>
        </div>
        <div className="grid divide-y sm:grid-cols-3 sm:divide-x sm:divide-y-0">
          <button
            onClick={() => go("agent")}
            className="flex items-center gap-3 px-5 py-4 text-left transition-colors hover:bg-muted/35"
          >
            <Bot className="h-4 w-4 shrink-0 text-muted-foreground" />
            <div className="min-w-0 flex-1">
              <div className="text-[13px] font-medium">Agent 自主权策略</div>
              <div className="text-[12px] text-muted-foreground">草稿审批与控制端密钥</div>
            </div>
          </button>
          <button
            onClick={() => go("yaml")}
            className="flex items-center gap-3 px-5 py-4 text-left transition-colors hover:bg-muted/35"
          >
            <FileCode2 className="h-4 w-4 shrink-0 text-muted-foreground" />
            <div className="min-w-0 flex-1">
              <div className="text-[13px] font-medium">声明式 YAML 配置</div>
              <div className="text-[12px] text-muted-foreground">导出 ads.io/v1 工作空间 Spec</div>
            </div>
          </button>
          <button
            onClick={() => go("logs")}
            className="flex items-center gap-3 px-5 py-4 text-left transition-colors hover:bg-muted/35"
          >
            <ScrollText className="h-4 w-4 shrink-0 text-muted-foreground" />
            <div className="min-w-0 flex-1">
              <div className="text-[13px] font-medium">审计与运行日志</div>
              <div className="text-[12px] text-muted-foreground">查看变更与工具调用记录</div>
            </div>
          </button>
        </div>
      </section>

      <Dialog open={Boolean(duckdbEditing)} onOpenChange={(o) => !o && setDuckdbEditing(null)}>
        <DialogContent className="sm:max-w-lg">
          <DialogHeader>
            <DialogTitle>配置内置 DuckDB 存储</DialogTitle>
            <DialogDescription>
              默认使用本地磁盘零依赖运行；如需无状态部署或跨节点共享 Parquet，可切换为 S3 兼容对象存储（RustFS / MinIO / S3 / OSS）。
            </DialogDescription>
          </DialogHeader>
          {duckdbEditing && (
            <div className="space-y-3.5 py-1">
              <div className="space-y-1.5">
                <Label className="text-[12px]">底层存储方式</Label>
                <div className="grid grid-cols-2 gap-2">
                  <button
                    type="button"
                    onClick={() => setDuckdbEditing({ ...duckdbEditing, mode: "local" })}
                    className={`rounded-lg border px-3 py-2.5 text-left transition-colors ${
                      duckdbEditing.mode === "local"
                        ? "border-teal-600/60 bg-teal-600/5"
                        : "hover:bg-muted/40"
                    }`}
                  >
                    <div className="text-[13px] font-medium">本地文件（默认）</div>
                    <div className="mt-0.5 text-[12px] text-muted-foreground">零依赖，直接落盘容器卷</div>
                  </button>
                  <button
                    type="button"
                    onClick={() => setDuckdbEditing({ ...duckdbEditing, mode: "s3" })}
                    className={`rounded-lg border px-3 py-2.5 text-left transition-colors ${
                      duckdbEditing.mode === "s3"
                        ? "border-teal-600/60 bg-teal-600/5"
                        : "hover:bg-muted/40"
                    }`}
                  >
                    <div className="text-[13px] font-medium">S3 / RustFS 对象存储</div>
                    <div className="mt-0.5 text-[12px] text-muted-foreground">经 httpfs 读写 Parquet</div>
                  </button>
                </div>
              </div>

              <div className="space-y-1.5">
                <Label className="text-[12px]">DuckDB 目录文件（本地缓存 / 元数据）</Label>
                <Input
                  value={duckdbEditing.localPath}
                  placeholder={`/data/${w.slug}/warehouse.duckdb`}
                  onChange={(e) => setDuckdbEditing({ ...duckdbEditing, localPath: e.target.value })}
                />
              </div>

              {duckdbEditing.mode === "local" ? (
                <div className="space-y-1.5">
                  <Label className="text-[12px]">Parquet 数据目录</Label>
                  <Input
                    value={duckdbEditing.parquetDir}
                    placeholder={`/data/${w.slug}/parquet/`}
                    onChange={(e) => setDuckdbEditing({ ...duckdbEditing, parquetDir: e.target.value })}
                  />
                </div>
              ) : (
                <>
                  <div className="grid gap-3 sm:grid-cols-2">
                    <div className="space-y-1.5">
                      <Label className="text-[12px]">S3 Endpoint</Label>
                      <Input
                        value={duckdbEditing.s3Endpoint ?? ""}
                        placeholder="http://rustfs:9000"
                        onChange={(e) => setDuckdbEditing({ ...duckdbEditing, s3Endpoint: e.target.value })}
                      />
                    </div>
                    <div className="space-y-1.5">
                      <Label className="text-[12px]">Region</Label>
                      <Input
                        value={duckdbEditing.s3Region ?? ""}
                        placeholder="us-east-1"
                        onChange={(e) => setDuckdbEditing({ ...duckdbEditing, s3Region: e.target.value })}
                      />
                    </div>
                  </div>

                  <div className="space-y-1.5">
                    <Label className="text-[12px]">Bucket 与前缀路径</Label>
                    <Input
                      value={duckdbEditing.s3BucketPrefix ?? ""}
                      placeholder={`s3://ads-lake/${w.slug}/`}
                      onChange={(e) => setDuckdbEditing({ ...duckdbEditing, s3BucketPrefix: e.target.value })}
                    />
                  </div>

                  <div className="space-y-1.5">
                    <Label className="text-[12px]">AccessKey / SecretKey 凭据引用</Label>
                    <Input
                      value={duckdbEditing.s3AuthRef ?? ""}
                      placeholder={`secret://storage/${w.slug}-s3`}
                      onChange={(e) => setDuckdbEditing({ ...duckdbEditing, s3AuthRef: e.target.value })}
                    />
                  </div>

                  <div className="flex items-center justify-between rounded-lg border bg-muted/20 px-3 py-2.5">
                    <div>
                      <div className="text-[13px] font-medium">启用 Path Style 访问</div>
                      <div className="text-[12px] text-muted-foreground">
                        RustFS / MinIO 自建对象存储建议开启
                      </div>
                    </div>
                    <Switch
                      checked={duckdbEditing.s3PathStyle ?? true}
                      onCheckedChange={(v) => setDuckdbEditing({ ...duckdbEditing, s3PathStyle: v })}
                    />
                  </div>
                </>
              )}
            </div>
          )}
          <DialogFooter>
            {duckdbEditing?.mode === "s3" && (
              <Button
                variant="outline"
                onClick={() =>
                  toast.success(
                    `模拟 S3 连通性检查通过：${duckdbEditing.s3Endpoint} → ${duckdbEditing.s3BucketPrefix}`,
                  )
                }
              >
                测试 S3 连接
              </Button>
            )}
            <Button variant="outline" onClick={() => setDuckdbEditing(null)}>
              取消
            </Button>
            <Button onClick={saveDuckdbConfig}>保存配置</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <Dialog open={Boolean(editing)} onOpenChange={(o) => !o && setEditing(null)}>
        <DialogContent className="sm:max-w-lg">
          <DialogHeader>
            <DialogTitle>{isNew ? "添加外部存储介质" : `配置介质 · ${editing?.name}`}</DialogTitle>
            <DialogDescription>
              存储介质参数仅在本地原型保存，不包含明文密钥。
            </DialogDescription>
          </DialogHeader>
          {editing && (
            <div className="space-y-3.5 py-1">
              <div className="grid gap-3 sm:grid-cols-2">
                <div className="space-y-1.5">
                  <Label className="text-[12px]">介质类型</Label>
                  <Select
                    value={editing.kind}
                    onValueChange={(v) => {
                      const kind = v as ExternalEngineKind;
                      const meta = ENGINE_META[kind];
                      setEditing({
                        ...editing,
                        kind,
                        category: "storage",
                        endpoint: isNew ? meta.placeholder : editing.endpoint,
                      });
                    }}
                  >
                    <SelectTrigger className="w-full">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      {Object.entries(ENGINE_META)
                        .filter(([, meta]) => meta.category === "storage")
                        .map(([k, meta]) => (
                          <SelectItem key={k} value={k}>
                            {meta.label}
                          </SelectItem>
                        ))}
                    </SelectContent>
                  </Select>
                </div>
                <div className="space-y-1.5">
                  <Label className="text-[12px]">配置名称</Label>
                  <Input
                    value={editing.name}
                    placeholder="如 clickhouse_prod"
                    onChange={(e) => setEditing({ ...editing, name: e.target.value })}
                  />
                </div>
              </div>

              <div className="space-y-1.5">
                <Label className="text-[12px]">接入地址（Endpoint）</Label>
                <Input
                  value={editing.endpoint}
                  placeholder={ENGINE_META[editing.kind]?.placeholder}
                  onChange={(e) => setEditing({ ...editing, endpoint: e.target.value })}
                />
              </div>

              <div className="space-y-1.5">
                <Label className="text-[12px]">凭据引用（Secret Ref）</Label>
                <Input
                  value={editing.authRef ?? ""}
                  placeholder="secret://storage/clickhouse-ro"
                  onChange={(e) => setEditing({ ...editing, authRef: e.target.value })}
                />
              </div>

              <div className="space-y-1.5">
                <Label className="text-[12px]">用途说明</Label>
                <Input
                  value={editing.description}
                  placeholder="说明该存储介质适用的目标表场景"
                  onChange={(e) => setEditing({ ...editing, description: e.target.value })}
                />
              </div>

              <div className="space-y-1.5">
                <Label className="text-[12px]">扩展参数（YAML）</Label>
                <Textarea
                  rows={4}
                  className="font-mono text-[12px]"
                  value={editing.paramsYaml ?? ""}
                  onChange={(e) => setEditing({ ...editing, paramsYaml: e.target.value })}
                />
              </div>
            </div>
          )}
          <DialogFooter>
            <Button
              variant="outline"
              onClick={() => {
                if (!editing) return;
                toast.success(`模拟连通性检查通过：${editing.endpoint}`);
              }}
            >
              测试连接
            </Button>
            {!isNew && editing && (
              <Button
                variant="destructive"
                onClick={() => {
                  if (editing.category === "storage" && isReferenced(editing.id)) {
                    toast.error("该存储介质已被引用，请先迁移或删除关联资源");
                    return;
                  }
                  const next = engines.filter((e) => e.id !== editing.id);
                  patch({
                    externalEngines: next,
                    connections: syncStorageConnections(next),
                  });
                  setEditing(null);
                  toast.info("已移除配置");
                }}
              >
                删除
              </Button>
            )}
            <Button onClick={saveEngine}>保存配置</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
