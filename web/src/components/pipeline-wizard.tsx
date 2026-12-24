import { useEffect, useMemo, useState } from "react";
import { ArrowRight, CheckCircle2, GitBranch, Play, TableProperties } from "lucide-react";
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
import { ColumnMappingEditor, generateBloblangFromMappings } from "@/components/column-mapping-editor";
import { DbIcon } from "@/components/db-icon";
import { SyncModeBadge } from "@/components/studio-bits";
import { useStudio } from "@/lib/store";
import type {
  ColumnMapping,
  DeletePolicy,
  PipelineScenario,
  SchemaEvolutionPolicy,
  StreamConfig,
  SyncMode,
} from "@/types/studio";

interface Props {
  open: boolean;
  initialScenario?: PipelineScenario;
  onOpenChange: (open: boolean) => void;
}

import { ConnectionDialog } from "./connection-dialog";
const STEPS = ["1. 场景与源", "2. 选表与策略", "3. 字段映射", "4. 调度与试跑"];

const SCENARIO_META: {
  id: PipelineScenario;
  title: string;
  desc: string;
  icon: React.ComponentType<{ className?: string }>;
}[] = [
  {
    id: "cdc_database",
    title: "整库实时 CDC",
    desc: "持续读取变更日志，支持多表同步",
    icon: GitBranch,
  },
  {
    id: "single_table_batch",
    title: "单表离线 / 增量",
    desc: "支持 WHERE 过滤、切片键与定时补数",
    icon: TableProperties,
  },
];

function mapType(raw: string): string {
  const lower = raw.toLowerCase();
  if (lower.includes("bigint")) return "BIGINT";
  if (lower.includes("int")) return "INT";
  if (lower.includes("decimal") || lower.includes("numeric")) return "DECIMAL(18,2)";
  if (lower.includes("double") || lower.includes("float")) return "DOUBLE";
  if (lower.includes("time") || lower.includes("date")) return "TIMESTAMP";
  if (lower.includes("bool")) return "BOOLEAN";
  return "VARCHAR";
}

// 多库实例中同名表可能存在，选表状态统一用「库.Schema.表」限定键
const tableKey = (t: { schema: string; name: string }) => `${t.schema}.${t.name}`;

export function PipelineWizard({ open, initialScenario = "cdc_database", onOpenChange }: Props) {
  const { state, workspace, dispatch } = useStudio();
  const [adding, add] = useState(false);
  const [replicationUser, setReplicationUser] = useState("");
  const destinations = workspace.connections.filter(
    (c) => c.role === "destination" && (c.kind === "duckdb" || c.status !== "standby"),
  );

  const [scenario, setScenario] = useState<PipelineScenario>(initialScenario);
  const [step, setStep] = useState(0);
  const [name, setName] = useState("erp_orders_sync");
  const [sourceId, setSourceId] = useState("");
  const [destinationId, setDestinationId] = useState("");
  const [schedule, setSchedule] = useState("持续流式（微批 2s）");
  const [microBatch, setMicroBatch] = useState("2s / 10,000 行");
  const [whereClause, setWhereClause] = useState("updated_at >= '${bizdate}'");
  const [splitKey, setSplitKey] = useState("id");
  const [dryRunDone, setDryRunDone] = useState(false);

  const [mappingByTable, setMappingByTable] = useState<Record<string, ColumnMapping[]>>({});
  const [scriptByTable, setScriptByTable] = useState<Record<string, string>>({});
  const [activeMappingTable, setActiveMappingTable] = useState<string>("");

  const [streamDrafts, setStreamDrafts] = useState<
    Record<
      string,
      {
        enabled: boolean;
        syncMode: SyncMode;
        cursorField: string;
        primaryKey: string;
        schemaEvolution: SchemaEvolutionPolicy;
        deletePolicy: DeletePolicy;
      }
    >
  >({});

  const availableSources = useMemo(() => {
    const base = workspace.connections.filter(
      (c) => c.role === "source" && !["http", "redis"].includes(c.kind) && c.allowSync === true,
    );
    if (scenario === "cdc_database") {
      return base.filter((c) => c.cdcSupported);
    }
    return base;
  }, [workspace.connections, scenario]);

  useEffect(() => {
    if (!open) return;
    setSourceId(state.focus?.replace(/^sync\//, "") ?? "");
    setScenario(initialScenario);
    setStep(0);
    setDryRunDone(false);
    setSchedule(initialScenario === "cdc_database" ? "持续流式（微批 2s）" : "每日 02:00");
    setMicroBatch(initialScenario === "cdc_database" ? "2s / 10,000 行" : "全量 Staging 切换");
    setName(initialScenario === "cdc_database" ? "erp_cdc_pipeline" : "batch_table_sync");
  }, [open, initialScenario]);

  const selectedSource = availableSources.find((s) => s.id === sourceId) || availableSources[0];
  const selectedDest =
    destinations.find((d) => d.id === destinationId) ||
    destinations.find((d) => d.isDefaultDestination) ||
    destinations[0];

  useEffect(() => {
    if (!open) return;
    if (selectedSource && selectedSource.id !== sourceId) setSourceId(selectedSource.id);
    if (selectedDest && selectedDest.id !== destinationId) setDestinationId(selectedDest.id);
  }, [open, selectedSource, selectedDest, sourceId, destinationId]);

  const effectiveStreams = useMemo(() => {
    const tables = selectedSource?.tables || [];
    return tables.map((t, idx) => {
      const pk = t.columns.find((c) => c.primaryKey)?.name || t.columns[0]?.name || "id";
      const cursor = t.columns.find((c) => /updated|modified|time|date/i.test(c.name))?.name || pk;
      const existing = streamDrafts[tableKey(t)];
      const defaultEnabled = scenario === "single_table_batch" ? idx === 0 : true;
      return {
        table: t,
        enabled: existing?.enabled ?? defaultEnabled,
        syncMode:
          existing?.syncMode ??
          (scenario === "cdc_database" && selectedSource?.cdcSupported ? "cdc" : "incremental_upsert"),
        cursorField: existing?.cursorField ?? cursor,
        primaryKey: existing?.primaryKey ?? pk,
        schemaEvolution: existing?.schemaEvolution ?? "evolve_columns",
        deletePolicy: existing?.deletePolicy ?? "soft_delete",
      };
    });
  }, [scenario, selectedSource, streamDrafts]);

  const enabledStreams = effectiveStreams.filter((s) => s.enabled);

  const getDefaultMappings = (tableName: string): ColumnMapping[] => {
    const found = effectiveStreams.find((s) => tableKey(s.table) === tableName);
    if (!found) return [];
    return found.table.columns.map((c) => ({
      sourceColumn: c.name,
      sourceType: c.type,
      targetColumn: c.name,
      targetType: mapType(c.type),
      enabled: true,
      transform: /phone/i.test(c.name) ? "mask_phone" : /email/i.test(c.name) ? "mask_email" : "passthrough",
    }));
  };

  const currentMapKey = enabledStreams.some((s) => tableKey(s.table) === activeMappingTable)
    ? activeMappingTable
    : enabledStreams[0]
      ? tableKey(enabledStreams[0].table)
      : "";
  const currentStream = enabledStreams.find((s) => tableKey(s.table) === currentMapKey);

  const currentMappings = currentMapKey
    ? (mappingByTable[currentMapKey] ?? getDefaultMappings(currentMapKey))
    : [];

  const updateStream = (tableName: string, patch: Partial<(typeof streamDrafts)[string]>) => {
    setStreamDrafts((prev) => ({
      ...prev,
      [tableName]: {
        enabled: prev[tableName]?.enabled ?? true,
        syncMode: prev[tableName]?.syncMode ?? (scenario === "cdc_database" ? "cdc" : "incremental_upsert"),
        cursorField: prev[tableName]?.cursorField ?? "updated_at",
        primaryKey: prev[tableName]?.primaryKey ?? "id",
        schemaEvolution: prev[tableName]?.schemaEvolution ?? "evolve_columns",
        deletePolicy: prev[tableName]?.deletePolicy ?? "soft_delete",
        ...patch,
      },
    }));
  };

  function targetName(table: string, schema: string) {
    const duplicate = (selectedSource?.tables ?? []).some(
      (t) => t.name === table && t.schema !== schema,
    );
    const base = "raw_" + (duplicate ? `${schema}_${table}` : table);
    let n = base,
      i = 1;
    while (
      workspace.assets.some(
        (a) => a.connectionId === selectedDest?.id && a.name.toLowerCase() === n.toLowerCase(),
      )
    )
      n = base + "_" + ++i;
    return n;
  }
  useEffect(() => {
    setStreamDrafts({});
    setMappingByTable({});
    setScriptByTable({});
    setReplicationUser("");
    setDryRunDone(false);
  }, [sourceId, scenario, open]);
  const streaming = enabledStreams.some((s) => s.syncMode === "cdc");
  const handleCreate = () => {
    if (!selectedSource || !selectedDest || !name.trim() || !enabledStreams.length)
      return toast.error("请检查管道名称、连接和选表");
    if (streaming && !selectedSource.cdcSupported) return toast.error("该连接不支持 CDC");
    for (const item of enabledStreams) {
      const names = (mappingByTable[tableKey(item.table)] ?? getDefaultMappings(tableKey(item.table)))
        .filter((m) => m.enabled && m.transform !== "drop")
        .map((m) => m.targetColumn.trim().toLowerCase());
      if (!names.length || names.includes("") || new Set(names).size !== names.length)
        return toast.error("请检查目标字段，至少保留一列且列名不能重复");
    }
    if (!selectedDest) return;
    const actualSourceId = selectedSource?.id ?? "";
    const streams: StreamConfig[] = enabledStreams.map((s, idx) => {
      const maps = mappingByTable[tableKey(s.table)] ?? getDefaultMappings(tableKey(s.table));
      return {
        id: `st-${Date.now()}-${idx}`,
        sourceSchema: s.table.schema,
        sourceTable: s.table.name,
        targetTable: targetName(s.table.name, s.table.schema),
        enabled: true,
        syncMode: s.syncMode,
        cursorField: s.cursorField,
        primaryKey: s.primaryKey,
        whereClause: scenario === "single_table_batch" ? whereClause : undefined,
        splitKey: scenario === "single_table_batch" ? splitKey : undefined,
        columnMappings: maps,
        schemaEvolution: s.schemaEvolution,
        deletePolicy: s.deletePolicy,
        maskRules: maps
          .filter((m) => ["mask_phone", "mask_email", "sha256", "drop"].includes(m.transform))
          .map((m) => ({
            column: m.sourceColumn,
            strategy: m.transform as "mask_phone" | "mask_email" | "sha256" | "drop",
          })),
        checkpointLabel: s.syncMode === "cdc" ? "initial snapshot pending" : "cursor pending",
        lastSyncedAt: "刚刚",
        sourceRowCount: s.table.rowCountEstimate,
        targetRowCount: s.table.rowCountEstimate,
        lagSeconds: s.syncMode === "cdc" ? 1.4 : 0,
      };
    });
    const mainMode = streaming ? "cdc" : streams[0]?.syncMode || "incremental_upsert";
    const firstScript = currentMapKey
      ? (scriptByTable[currentMapKey] ?? generateBloblangFromMappings(currentMappings))
      : "";
    const pipelineId = "pl-" + Date.now();
    dispatch({
      type: "ADD_PIPELINE",
      pipeline: {
        id: pipelineId,
        name: name.trim() || "new_pipeline",
        scenario,
        description: `${selectedSource?.name} → ${selectedDest.name}（${scenario === "cdc_database" ? "整库 CDC" : "单表批/增量"}）`,
        sourceId: actualSourceId,
        destinationId: selectedDest.id,
        status: mainMode === "cdc" ? "running" : "idle",
        modeSummary: mainMode,
        replicationUser: streaming ? replicationUser.trim() || undefined : undefined,
        schedule,
        microBatchLabel: microBatch,
        revision: 1,
        rowsSynced24h: enabledStreams.reduce((sum, s) => sum + Math.min(s.table.rowCountEstimate, 28450), 0),
        maxLagSeconds: mainMode === "cdc" ? 1.4 : 0,
        dlqCount: 0,
        lastRunAt: "刚刚",
        transformSnippet: firstScript,
        createdBy: "human",
        streams,
        metrics: [
          { time: "10:40", rowsPerSec: 120, lagMs: 1100 },
          { time: "10:50", rowsPerSec: 210, lagMs: 1350 },
          { time: "11:00", rowsPerSec: 190, lagMs: 1200 },
        ],
      },
    });
    toast.success(`已创建「${name}」，同步注册 ${streams.length} 张落地表资产`);
    onOpenChange(false);
    dispatch({ type: "SET_PAGE", page: "catalog", focus: pipelineId + "-" + streams[0].targetTable });
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-4xl max-h-[90vh] flex flex-col">
        <DialogHeader>
          <DialogTitle>新建同步管道</DialogTitle>
          <DialogDescription>选择来源与目标，设置字段映射，最后试跑。</DialogDescription>
        </DialogHeader>

        {/* Stepper */}
        <div className="grid grid-cols-4 gap-2 border-y py-2">
          {STEPS.map((label, idx) => (
                <button
                  key={label}
                  disabled={
                    (idx > 0 && (!selectedSource || !selectedDest || !name.trim())) ||
                    (idx > 1 && !enabledStreams.length)
                  }
                  onClick={() => setStep(idx)}
                  className={`rounded-md px-2.5 py-1.5 text-left text-[12px] font-medium transition-colors ${
                    step === idx
                      ? "bg-primary text-primary-foreground"
                      : idx < step
                        ? "bg-muted text-foreground"
                        : "text-muted-foreground hover:bg-muted/60"
                  }`}
                >
                  {label}
                </button>
          ))}
        </div>

        {/* Mini Topology */}
        <div className="flex flex-wrap items-center gap-2 rounded-md border bg-muted/35 px-3 py-2 text-2xs">
          <span className="inline-flex items-center gap-1.5 font-mono font-medium">
            {selectedSource && <DbIcon kind={selectedSource.kind} size="xs" />}
            {selectedSource?.name || "未选源端"}
          </span>
          <ArrowRight className="h-3.5 w-3.5 text-muted-foreground" />
          <Badge variant="outline" className="text-3xs">
            字段映射 · 微批缓冲
          </Badge>
          <ArrowRight className="h-3.5 w-3.5 text-muted-foreground" />
          <span className="inline-flex items-center gap-1.5 font-mono font-medium">
            {selectedDest && <DbIcon kind={selectedDest.kind} size="xs" />}
            {selectedDest?.name || "未选存储"}
          </span>
          <span className="ml-auto text-muted-foreground tabular-nums">已选 {enabledStreams.length} 表</span>
        </div>

        <div className="flex-1 overflow-y-auto py-2 pr-1 space-y-4">
          {step === 0 && (
            <div className="space-y-4">
              {/* Scenario Picker */}
              <div className="grid gap-2.5 sm:grid-cols-2">
                {SCENARIO_META.map((item) => {
                  const Icon = item.icon;
                  const active = scenario === item.id;
                  return (
                    <button
                      key={item.id}
                      onClick={() => {
                        setScenario(item.id);
                        setMicroBatch(item.id === "cdc_database" ? "2s / 10,000 行" : "全量 Staging 切换");
                        setSchedule(item.id === "cdc_database" ? "持续流式（微批 2s）" : "每日 02:00");
                      }}
                      className={`rounded-lg border p-3 text-left transition-colors ${
                        active ? "border-primary bg-muted/45" : "hover:bg-muted/25"
                      }`}
                    >
                      <div className="flex items-center gap-2 text-xs font-semibold">
                        <Icon className="h-4 w-4" />
                        {item.title}
                      </div>
                      <p className="mt-1 text-3xs text-muted-foreground">{item.desc}</p>
                    </button>
                  );
                })}
              </div>

              <div className="grid gap-4 md:grid-cols-2">
                <div className="space-y-1.5 md:col-span-2">
                  <Label className="text-[12px]">任务名称</Label>
                  <Input
                    value={name}
                    onChange={(e) => setName(e.target.value)}
                    className="h-8 text-[13px]"
                  />
                </div>

                <div className="space-y-1.5">
                  <div className="flex h-5 items-center justify-between gap-2">
                    <Label className="text-[12px] leading-none">
                      {scenario === "cdc_database" ? "数据源 · 支持 CDC" : "数据源"}
                    </Label>
                    <Button
                      variant="link"
                      size="fit"
                      className="text-[12px] leading-none text-teal-700 dark:text-teal-300"
                      onClick={() => add(true)}
                    >
                      ＋ 新建数据源
                    </Button>
                  </div>
                  <Select value={selectedSource?.id || ""} onValueChange={setSourceId}>
                    <SelectTrigger className="h-8 w-full text-[13px]">
                      <SelectValue placeholder="无可用源端" />
                    </SelectTrigger>
                    <SelectContent>
                      {availableSources.map((s) => (
                        <SelectItem key={s.id} value={s.id}>
                          <span className="inline-flex items-center gap-2">
                            <DbIcon kind={s.kind} size="xs" />
                            <span>{s.name}</span>
                          </span>
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                  {!availableSources.length && (
                    <p className="sub">没有符合条件的连接，请新建或调整已有连接的用途。</p>
                  )}
                </div>
                <div className="space-y-1.5">
                  <div className="flex h-5 items-center justify-between gap-2">
                    <Label className="text-[12px] leading-none">目标存储介质</Label>
                    <button
                      type="button"
                      onClick={() => {
                        onOpenChange(false);
                        dispatch({ type: "SET_PAGE", page: "settings" });
                      }}
                      className="text-[12px] leading-none text-muted-foreground hover:text-foreground hover:underline"
                    >
                      {destinations.length > 1
                        ? `默认 DuckDB · 共 ${destinations.length} 个`
                        : "默认 DuckDB · 去配置"}
                    </button>
                  </div>
                  <Select value={selectedDest?.id || ""} onValueChange={setDestinationId}>
                    <SelectTrigger className="h-8 w-full text-[13px]">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      {destinations.map((d) => (
                        <SelectItem key={d.id} value={d.id}>
                          <span className="inline-flex items-center gap-2">
                            <DbIcon kind={d.kind} size="xs" />
                            <span>{d.name}</span>
                            {d.isDefaultDestination && (
                              <span className="text-[12px] text-muted-foreground">默认</span>
                            )}
                          </span>
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </div>
              </div>
            </div>
          )}

          {step === 1 && (
            <div className="space-y-3">
              <div className="overflow-x-auto rounded-lg border">
                <table className="w-full text-left text-xs">
                  <thead className="border-b bg-muted/40 text-2xs text-muted-foreground">
                    <tr>
                      <th className="p-2.5 w-10">启用</th>
                      <th className="p-2.5">源表 → 目标表</th>
                      <th className="p-2.5">Sync Mode</th>
                      <th className="p-2.5">PK / Cursor</th>
                      <th className="p-2.5">Schema 演化</th>
                      <th className="p-2.5">删除策略</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y">
                    {effectiveStreams.map((item) => (
                      <tr key={tableKey(item.table)} className={item.enabled ? "" : "opacity-50"}>
                        <td className="p-2.5">
                          <Checkbox
                            checked={item.enabled}
                            onCheckedChange={(v) => updateStream(tableKey(item.table), { enabled: Boolean(v) })}
                          />
                        </td>
                        <td className="p-2.5 font-mono text-2xs">
                          <div>
                            {item.table.schema}.{item.table.name}
                          </div>
                          <div className="text-muted-foreground">→ {targetName(item.table.name, item.table.schema)}</div>
                        </td>
                        <td className="p-2.5">
                          <Select
                            value={item.syncMode}
                            onValueChange={(v) => updateStream(tableKey(item.table), { syncMode: v as SyncMode })}
                          >
                            <SelectTrigger className="h-8 w-[136px] text-2xs">
                              <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                              <SelectItem
                                value="cdc"
                                disabled={scenario !== "cdc_database" && !selectedSource?.cdcSupported}
                              >
                                CDC 实时
                              </SelectItem>
                              <SelectItem value="incremental_upsert">增量 Upsert</SelectItem>
                              <SelectItem value="incremental_append">增量追加</SelectItem>
                              <SelectItem value="full_overwrite">全量覆盖</SelectItem>
                              <SelectItem value="full_append">全量追加</SelectItem>
                            </SelectContent>
                          </Select>
                        </td>
                        <td className="p-2.5 font-mono text-3xs text-muted-foreground">
                          <div>PK: {item.primaryKey}</div>
                          <div>Cursor: {item.cursorField}</div>
                        </td>
                        <td className="p-2.5">
                          <Select
                            value={item.schemaEvolution}
                            onValueChange={(v) =>
                              updateStream(tableKey(item.table), { schemaEvolution: v as SchemaEvolutionPolicy })
                            }
                          >
                            <SelectTrigger className="h-8 w-[108px] text-2xs">
                              <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                              <SelectItem value="evolve_columns">自动加列</SelectItem>
                              <SelectItem value="ignore">忽略新列</SelectItem>
                              <SelectItem value="freeze_alert">暂停告警</SelectItem>
                            </SelectContent>
                          </Select>
                        </td>
                        <td className="p-2.5">
                          <Select
                            value={item.deletePolicy}
                            onValueChange={(v) =>
                              updateStream(tableKey(item.table), { deletePolicy: v as DeletePolicy })
                            }
                          >
                            <SelectTrigger className="h-8 w-[92px] text-2xs">
                              <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                              <SelectItem value="soft_delete">软删除</SelectItem>
                              <SelectItem value="hard_delete">硬删除</SelectItem>
                              <SelectItem value="ignore">忽略删除</SelectItem>
                            </SelectContent>
                          </Select>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>

              {scenario === "single_table_batch" && (
                <div className="grid gap-3 rounded-lg border bg-muted/25 p-3 sm:grid-cols-2">
                  <div className="space-y-1">
                    <Label className="text-2xs">数据过滤（WHERE 条件，支持 ${"{bizdate}"}）</Label>
                    <Input
                      value={whereClause}
                      onChange={(e) => setWhereClause(e.target.value)}
                      placeholder="updated_at >= '${bizdate}'"
                      className="h-8 font-mono text-xs"
                    />
                  </div>
                  <div className="space-y-1">
                    <Label className="text-2xs">切片并发键（Split Key，可选）</Label>
                    <Input
                      value={splitKey}
                      onChange={(e) => setSplitKey(e.target.value)}
                      placeholder="id"
                      className="h-8 font-mono text-xs"
                    />
                  </div>
                </div>
              )}
            </div>
          )}

          {step === 2 && currentMapKey && (
            <ColumnMappingEditor
              streamLabel={`${currentStream ? tableKey(currentStream.table) : currentMapKey} → ${currentStream ? targetName(currentStream.table.name, currentStream.table.schema) : ""}`}
              streams={enabledStreams.map((s) => ({
                id: tableKey(s.table),
                label: tableKey(s.table),
              }))}
              activeStreamId={currentMapKey}
              onSelectStream={setActiveMappingTable}
              mappings={currentMappings}
              defaultMappings={getDefaultMappings(currentMapKey)}
              customScript={scriptByTable[currentMapKey]}
              onChange={(next, generated) => {
                setMappingByTable((prev) => ({ ...prev, [currentMapKey]: next }));
                setScriptByTable((prev) => ({ ...prev, [currentMapKey]: generated }));
              }}
              onScriptOverride={(script) =>
                setScriptByTable((prev) => ({ ...prev, [currentMapKey]: script }))
              }
            />
          )}

          {step === 3 && (
            <div className="space-y-4">
              <div className="grid gap-4 sm:grid-cols-2">
                <div className="space-y-1.5">
                  <Label className="text-2xs">同步调度策略</Label>
                  <Select value={schedule} onValueChange={setSchedule}>
                    <SelectTrigger className="h-8 text-xs">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="持续流式（微批 2s）">持续流式（微批 2s）</SelectItem>
                      <SelectItem value="每 5 分钟">每 5 分钟</SelectItem>
                      <SelectItem value="每小时">每小时</SelectItem>
                      <SelectItem value="每日 02:00">每日 02:00</SelectItem>
                      <SelectItem value="仅手动触发">仅手动触发</SelectItem>
                    </SelectContent>
                  </Select>
                </div>
                <div className="space-y-1.5">
                  <Label className="text-2xs">目标端微批缓冲</Label>
                  <Select value={microBatch} onValueChange={setMicroBatch}>
                    <SelectTrigger className="h-8 text-xs">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="2s / 10,000 行">2s / 10,000 行（默认推荐）</SelectItem>
                      <SelectItem value="5s / 50,000 行">5s / 50,000 行（高吞吐）</SelectItem>
                      <SelectItem value="全量 Staging 切换">全量 Staging 原子切换</SelectItem>
                    </SelectContent>
                  </Select>
                </div>
              </div>

              {streaming && (
                <div className="space-y-2">
                  <Label>CDC 复制账号（可选）</Label>
                  <Input
                    placeholder="默认沿用数据源账号"
                    value={replicationUser}
                    onChange={(e) => {
                      setReplicationUser(e.target.value);
                      setDryRunDone(false);
                    }}
                  />
                  <p className="sub">试跑时模拟检查日志读取和复制权限。</p>
                </div>
              )}
              <div className="rounded-lg border p-3.5 space-y-2.5">
                <div className="flex items-center justify-between">
                  <span className="text-xs font-medium">同步摘要</span>
                  <Button
                    variant="outline"
                    size="sm"
                    className="h-7 gap-1.5 text-2xs"
                    onClick={() => {
                      setDryRunDone(true);
                      toast.success("Dry-run 预检通过：0 冲突");
                    }}
                  >
                    <Play className="h-3 w-3" /> Dry-run 校验
                  </Button>
                </div>
                <div className="flex flex-wrap gap-2">
                  {enabledStreams.map((s) => (
                    <div
                      key={tableKey(s.table)}
                      className="inline-flex items-center gap-1.5 rounded-md border bg-muted/40 px-2.5 py-1 text-2xs"
                    >
                      <span className="font-mono">
                        {s.table.schema}.{s.table.name}
                      </span>
                      <SyncModeBadge mode={s.syncMode} />
                    </div>
                  ))}
                </div>
                {dryRunDone && (
                  <div className="flex items-center gap-2 rounded-md border border-emerald-500/25 bg-emerald-500/10 px-3 py-2 text-2xs text-emerald-700 dark:text-emerald-300">
                    <CheckCircle2 className="h-4 w-4 shrink-0" />
                    预检通过：字段映射有效、主键唯一、目标存储写缓冲就绪。
                  </div>
                )}
              </div>
            </div>
          )}
        </div>

        <DialogFooter className="border-t pt-3">
          {step > 0 && (
            <Button variant="outline" size="sm" onClick={() => setStep((s) => s - 1)}>
              上一步
            </Button>
          )}
          {step < STEPS.length - 1 ? (
            <Button
              size="sm"
              onClick={() => setStep((s) => s + 1)}
              disabled={
                !selectedSource || !selectedDest || !name.trim() || (step === 1 && !enabledStreams.length)
              }
            >
              下一步
            </Button>
          ) : (
            <Button size="sm" onClick={handleCreate} disabled={enabledStreams.length === 0}>
              创建并启动
            </Button>
          )}
        </DialogFooter>
      </DialogContent>
      {adding && (
        <ConnectionDialog
          purpose={scenario === "cdc_database" ? "cdc_database" : "single_table_batch"}
          onClose={() => add(false)}
          onSaved={(c) => setSourceId(c.id)}
        />
      )}
    </Dialog>
  );
}
