import {parseToolSql, renderToolSql} from "@/lib/tool-sql";
import { useRef, useEffect, useMemo, useState } from "react";
import {
  BarChart3,
  BarChartHorizontal,
  Bot,
  ChevronDown,
  ChevronRight,
  ExternalLink,
  Filter,
  Gauge,
  Hash,
  Layers,
  LineChart,
  PieChart,
  Play,
  Plus,
  Save,
  Search,
  ShieldCheck,
  Table2,
  Trash2,
  Wrench,
  X,
} from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/ui/collapsible";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Sheet, SheetContent, SheetDescription, SheetHeader, SheetTitle } from "@/components/ui/sheet";
import { Switch } from "@/components/ui/switch";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { Textarea } from "@/components/ui/textarea";
import { CodeEditor } from "@/components/code-editor";
import { DbIcon } from "@/components/db-icon";
import { CopyButton, DialectBadge, StatusDot } from "@/components/studio-bits";
import { toToolSpec } from "@/lib/spec";
import { query, quote } from "@/lib/query";
import { defaultSchemaForConnection, quoteIdent } from "@/lib/connections";
import { APP_PALETTES, compileAppHtml } from "@/lib/app-template";
import { useStudio } from "@/lib/store";
import { api } from "@/lib/api";
import { cn } from "@/lib/utils";
import type {
  AppAggKind,
  AppChartType,
  AppPaletteKey,
  AppValueFormat,
  ColumnSchema,
  McpAppVisualConfig,
  ToolDef,
  ToolOutputConfig,
  ToolParam,
} from "@/types/studio";

const BUILTIN_UI_OPTIONS: {
  id: AppChartType;
  label: string;
  uri: string;
  icon: React.ComponentType<{ className?: string }>;
}[] = [
  { id: "row", label: "条形排行", uri: "ui://builtin/row-chart", icon: BarChartHorizontal },
  { id: "bar", label: "柱状图", uri: "ui://builtin/bar-chart", icon: BarChart3 },
  { id: "line", label: "折线图", uri: "ui://builtin/line-chart", icon: LineChart },
  { id: "pie", label: "环形占比", uri: "ui://builtin/pie-chart", icon: PieChart },
  { id: "funnel", label: "漏斗转化", uri: "ui://builtin/funnel-chart", icon: Filter },
  { id: "progress", label: "目标进度", uri: "ui://builtin/progress-card", icon: Gauge },
  { id: "kpi", label: "KPI 卡", uri: "ui://builtin/kpi-card", icon: Hash },
  { id: "table", label: "明细表", uri: "ui://builtin/data-table", icon: Table2 },
];

function inferJsonTypes(rows: Record<string, string | number | boolean | null>[]) {
  const map = new Map<string, Set<string>>();
  for (const r of rows.slice(0, 50)) {
    for (const [k, v] of Object.entries(r)) {
      const set = map.get(k) ?? new Set<string>();
      set.add(v === null ? "null" : typeof v);
      map.set(k, set);
    }
  }
  return [...map.entries()].map(([name, types]) => ({ name, type: [...types].join(" | ") }));
}

function defaultToolUiConfig(
  chartType: AppChartType,
  cols: string[],
  title: string,
): McpAppVisualConfig {
  const dim = cols.find((c) => /name|store|region|city|status|date|time|label|tier|code/i.test(c)) ?? cols[0] ?? "label";
  const metric =
    cols.find((c) => /gmv|amount|count|qty|price|revenue|total|sum|avg|score|value/i.test(c)) ??
    cols.find((c) => c !== dim) ??
    cols[0] ??
    "value";
  return {
    chartType,
    xField: dim,
    yField: metric,
    agg: /gmv|amount|count|qty|price|revenue|total|sum|score|value/i.test(metric) ? "sum" : "count",
    sort: "desc",
    limit: 8,
    format: /gmv|amount|price|revenue|yuan/i.test(metric) ? "currency" : "number",
    palette: "teal",
    title: title || "结果可视化",
    showTitle: true,
    showValues: true,
    subLabel: "实时绑定工具返回",
  };
}

export function ToolsPage() {
  const { state, workspace, dispatch, production, refreshWorkspace } = useStudio();
  const [search, setSearch] = useState("");
  const [playgroundOpen, setPlaygroundOpen] = useState(false);
  const [schemaOpen, setSchemaOpen] = useState(false);
  const [paramJsonMode, setParamJsonMode] = useState(false);
  const [paramJsonText, setParamJsonText] = useState("{}");
  const [paramValues, setParamValues] = useState<Record<string, string>>({});
  const [outputColsOpen, setOutputColsOpen] = useState(true);
  const [resultTab, setResultTab] = useState<"table" | "json" | "sql" | "app">("table");
  const [debugResult, setDebugResult] = useState<{
    latencyMs: number;
    rows: Record<string, string | number | boolean | null>[];
    sourceLabel: string;
    renderedSql?: string;
  } | null>(null);

  const filterConn = state.toolFilterConnectionId || "all";

  const filteredTools = useMemo(() => {
    const q = search.trim().toLowerCase();
    return workspace.tools.filter((t) => {
      if (filterConn !== "all" && t.connectionId !== filterConn) return false;
      if (!q) return true;
      return t.name.toLowerCase().includes(q) || t.description.toLowerCase().includes(q);
    });
  }, [workspace.tools, filterConn, search]);

  const activeTool = filteredTools.find((t) => t.id === state.selectedToolId) || filteredTools[0] || null;

  const [draft, setDraft] = useState<ToolDef | null>(activeTool);

  useEffect(() => {
    setDraft(activeTool);
    if (activeTool) {
      const defaults: Record<string, string> = Object.create(null);
      for (const p of activeTool.params) defaults[p.name] = p.defaultValue || "";
      setParamValues({});
      setParamJsonMode(false);
      setParamJsonText(JSON.stringify(defaults, null, 2));
    }
    setDebugResult(null);
  }, [activeTool?.id, workspace.id]);

  const selectedConn = workspace.connections.find((c) => c.id === draft?.connectionId);

  // Linked tables from BOTH source discover catalog AND warehouse landed assets!
  const linkedTables = useMemo(() => {
    if (!selectedConn) return [];
    if (selectedConn.role === "destination") {
      return workspace.assets
        .filter((a) => a.connectionId === selectedConn.id)
        .map((a) => ({
          label: `${a.schema}.${a.name}`,
          comment: a.origin === "sql_model" ? "SQL 加工宽表" : "同步落地表",
          columns: a.columns.map((c) => c.name),
          rowCount: a.rowCount,
        }));
    }
    return selectedConn.tables.map((t) => ({
      label: `${t.schema}.${t.name}`,
      comment: t.comment || "直连源表",
      columns: t.columns.map((c) => c.name),
      rowCount: t.rowCountEstimate,
    }));
  }, [selectedConn, workspace.assets]);

  const outputConfig: ToolOutputConfig = draft?.outputConfig ?? {
    maxRows: 50,
    uiMaxRows: 200,
    includeStructured: true,
    summaryMode: "full",
    includeQuery: false,
  };

  const updateOutputConfig = (changes: Partial<ToolOutputConfig>) => {
    if (!draft) return;
    setDraft({ ...draft, outputConfig: { ...outputConfig, ...changes } });
  };

  const updateUiConfig = (changes: Partial<McpAppVisualConfig>) => {
    if (!draft?.uiConfig) return;
    const next = { ...draft.uiConfig, ...changes };
    const meta = BUILTIN_UI_OPTIONS.find((x) => x.id === next.chartType);
    setDraft({
      ...draft,
      hasApp: true,
      appUri: meta?.uri ?? draft.appUri,
      uiConfig: next,
    });
  };

  const queryableConnections = useMemo(
    () => workspace.connections.filter((c) => c.role === "destination" || c.allowDirectQuery === true),
    [workspace.connections],
  );

  const handleNewToolFromConnection = async (connectionId: string) => {
    const targetConn = queryableConnections.find((c) => c.id === connectionId);
    if (!targetConn) return;
    const isRedis = targetConn.kind === "redis";
    const isHttp = targetConn.kind === "http";
    const sourceMode = isHttp
      ? "http"
      : isRedis
        ? "redis"
        : targetConn.role === "source"
          ? "direct"
          : "warehouse";
    const firstTable =
      targetConn.role === "destination"
        ? workspace.assets.find((a) => a.connectionId === targetConn.id)
        : targetConn.tables[0];
    const tableRef = firstTable
      ? `${firstTable.schema || defaultSchemaForConnection(targetConn)}.${firstTable.name}`
      : "your_table";
    const sqlTableRef = firstTable
      ? [firstTable.schema || defaultSchemaForConnection(targetConn), firstTable.name]
          .filter(Boolean)
          .map((part) => quoteIdent(targetConn.dialect, part))
          .join(".")
      : "your_table";
    const sqlTemplate =
      targetConn.dialect === "sqlserver"
        ? `SELECT TOP (:limit) *\nFROM ${sqlTableRef};`
        : `SELECT *\nFROM ${sqlTableRef}\nLIMIT :limit;`;
    const baseName = isRedis
      ? `${targetConn.name}_lookup`
      : isHttp
        ? `${targetConn.name}_fetch`
        : firstTable
          ? `query_${firstTable.name}`
          : `query_${targetConn.name}`;
    const takenNames = new Set(workspace.tools.map((t) => t.name.toLowerCase()));
    let toolName = baseName;
    for (let i = 2; takenNames.has(toolName.toLowerCase()); i += 1) {
      toolName = `${baseName}_${i}`;
    }
    const newTool: ToolDef = {
      id: `tool-${Date.now()}`,
      name: toolName,
      description: isRedis
        ? `直连 ${targetConn.name} 只读查询`
        : isHttp
          ? `调用 ${targetConn.name} REST API`
          : `${sourceMode === "direct" ? "直连只读" : "分析库"}查询 ${tableRef}`,
      sourceMode,
      connectionId: targetConn.id,
      dialect: targetConn.dialect,
      kind: isHttp ? "http" : isRedis ? "redis" : "sql",
      readOnlyGuard: true,
      content: isRedis
        ? `HGETALL promo:active:{{key}}`
        : isHttp
          ? `GET /items/{{id}}\nAccept: application/json`
          : sqlTemplate,
      params: [
        isRedis
          ? { name: "key", type: "string", required: true, defaultValue: "SH-014", description: "键后缀" }
          : isHttp
            ? { name: "id", type: "string", required: true, defaultValue: "1001", description: "资源 ID" }
            : {
                name: "limit",
                type: "number",
                required: false,
                defaultValue: "20",
                description: "最大返回条数",
              },
      ],
      hasApp: false,
      status: "draft",
      revision: 1,
      callsToday: 0,
      avgLatencyMs: 0,
      createdBy: "human",
    };
    setSearch("");
    dispatch({ type: "SET_TOOL_FILTER_CONN", connectionId });
    if (production) {
      if (isRedis || isHttp) {
        toast.error("HTTP/Redis 工具将在后续版本开放");
        return;
      }
      try {
        const saved = (await api.createTool(workspace.id, newTool)) as unknown as ToolDef;
        await refreshWorkspace(workspace.id);
        dispatch({ type: "SELECT_TOOL", id: saved.id });
        setDraft(saved);
        setSchemaOpen(true);
        toast.success(`已基于 ${targetConn.name} 新建工具草稿`);
      } catch (e) {
        toast.error(e instanceof Error ? e.message : String(e));
      }
      return;
    }
    dispatch({ type: "UPSERT_TOOL", tool: newTool });
    dispatch({ type: "SELECT_TOOL", id: newTool.id });
    setDraft(newTool);
    if (!isRedis && !isHttp) setSchemaOpen(true);
    toast.success(`已基于 ${targetConn.name} 新建工具草稿`);
  };

  const directSources = queryableConnections.filter((c) => c.role === "source");
  const storageTargets = queryableConnections.filter((c) => c.role === "destination");

  const wrapCondition=useRef<((name:string)=>void) | null>(null);
  const parsed=useMemo(()=>{
    if(draft?.kind!=="sql") return;
    try { return {...parseToolSql(draft.content,draft.params),error:""}; }
    catch(e){return {missing:[],controls:[],error:(e as Error).message};}
  },[draft?.kind,draft?.content,draft?.params]);
  const templateError=parsed?.error || (parsed?.missing.length ? "缺少参数定义 "+parsed.missing.join(", ") : "");
  const preview=useMemo(()=>{
    if(draft?.kind!=="sql") return;
    try {
      const values=paramJsonMode?JSON.parse(paramJsonText):paramValues;
      return {result:renderToolSql(draft.content,draft.params,values)};
    }catch(e){return {error:(e as Error).message};}
  },[draft,paramJsonMode,paramJsonText,paramValues]);
  useEffect(()=>{setDebugResult(null)},[draft?.content,draft?.connectionId,draft?.params,paramJsonMode,paramJsonText,paramValues]);
  const handleSave = async () => {
    if (!draft) return false;
    if (
      !draft.name.trim() ||
      !draft.content.trim() ||
      workspace.tools.some((t) => t.id !== draft.id && t.name === draft.name)
    ) {
      toast.error("请填写唯一工具名与查询内容");
      return false;
    }
    if(templateError){toast.error(templateError);return false;}
    const next: ToolDef = {
      ...draft,
      status: draft.status === "published" ? "modified" : draft.status,
      revision: draft.revision + 1,
    };
    if (production) {
      try {
        const exists = workspace.tools.some((t) => t.id === draft.id);
        const payload = next;
        const saved = (exists
          ? await api.updateTool(workspace.id, draft.id, payload)
          : await api.createTool(workspace.id, payload)) as unknown as ToolDef;
        await refreshWorkspace(workspace.id);
        setDraft(saved);
        toast.success(`已保存工具草稿：${saved.name}`);
        return true;
      } catch (e) {
        toast.error(e instanceof Error ? e.message : String(e));
        await refreshWorkspace(workspace.id).catch(() => undefined);
        return false;
      }
    }
    dispatch({ type: "UPSERT_TOOL", tool: next });
    setDraft(next);
    toast.success(`已保存工具草稿：${next.name}`);
    return true;
  };

  const handleInsertIntoSql = (snippet: string) => {
    if (!draft) return;
    setDraft({
      ...draft,
      content:
        draft.content.endsWith("\n") || draft.content.endsWith(" ")
          ? draft.content + snippet
          : `${draft.content} ${snippet}`,
    });
    toast.success(`已插入：${snippet}`);
  };

  const addParam = () => {
    if (!draft) return;
    setDraft({
      ...draft,
      params: [
        ...draft.params,
        {
          name: `param_${draft.params.length + 1}`,
          type: "string",
          required: false,
          defaultValue: "",
          description: "",
        },
      ],
    });
  };

  const updateParam = (idx: number, patch: Partial<ToolParam>) => {
    if (!draft) return;
    setDraft({ ...draft, params: draft.params.map((p, i) => (i === idx ? { ...p, ...patch } : p)) });
  };

  const removeParam = (idx: number) => {
    if (!draft) return;
    setDraft({ ...draft, params: draft.params.filter((_, i) => i !== idx) });
  };

  const runDebug = async (openUiAfter = false) => {
    if (!draft) return;
    if (production) {
      if (draft.kind !== "sql") {
        toast.error("HTTP/Redis 工具将在后续版本开放");
        return;
      }
      setDebugResult(null);
      try {
        if (templateError) throw Error(templateError);
        const values = paramJsonMode ? JSON.parse(paramJsonText) : paramValues;
        const r = await api.debugTool(workspace.id, draft, values ?? {});
        setDebugResult({
          latencyMs: r.latencyMs,
          rows: r.rows,
          renderedSql: r.renderedSql,
          sourceLabel: (selectedConn?.name ?? "平台内置存储") + " · 真实后端执行",
        });
        if (openUiAfter && draft.hasApp) setResultTab("app");
        toast.success(`查询完成 (${r.latencyMs} ms · ${r.rowCount} 行)`);
      } catch (e) {
        toast.error(e instanceof Error ? e.message : String(e));
      }
      return;
    }
    if (draft.kind === "sql") {
      setDebugResult(null);
      try {
        if (!preview?.result) throw Error(preview?.error || "请检查参数");
        const {sql, renderedSql, bindings}=preview.result;
        const start = performance.now();
        const r = await query(workspace, draft.connectionId, sql, bindings);
        const rows = r.rows;
        setDebugResult({
          latencyMs: Math.round(performance.now() - start),
          rows,
          renderedSql,
          sourceLabel:
            (selectedConn?.name ?? "") +
            (selectedConn?.database ? ` / ${selectedConn.database}` : "") +
            " · 本地样本",
        });
        if (openUiAfter && draft.hasApp) setResultTab("app");
        toast.success("样本查询完成");
      } catch (e) {
        toast.error(String(e));
      }
      return;
    }
    const latency = draft.kind === "http" ? 118 : 3;
    const rows =
      draft.kind === "redis"
        ? [
            { field: "campaign_id", value: "DEC-2026-VIP" },
            { field: "discount_pct", value: "15" },
          ]
        : draft.kind === "http"
          ? [
              { checkpoint: "上海浦东转运中心", status: "in_transit", time: "2026-12-22 09:12:00" },
              { checkpoint: "北京朝阳网点", status: "arrived", time: "2026-12-22 10:28:40" },
            ]
          : [];
    setDebugResult({
      latencyMs: latency,
      rows,
      renderedSql: draft.content,
      sourceLabel: selectedConn?.name || draft.connectionId,
    });
    if (openUiAfter && draft.hasApp) setResultTab("app");
    toast.success(`模拟测试完成 (${latency} ms)`);
  };

  const yamlSnippet = draft ? toToolSpec(draft, selectedConn?.name || "") : "";
  const allResultColumns = useMemo(
    () => (debugResult ? inferJsonTypes(debugResult.rows) : []),
    [debugResult],
  );
  const availableUiCols = useMemo(() => {
    if (allResultColumns.length) return allResultColumns.map((c) => c.name);
    const linkedCols = linkedTables.flatMap((t) => t.columns);
    return [...new Set(linkedCols)];
  }, [allResultColumns, linkedTables]);

  const effectiveFields = useMemo(() => {
    const names = allResultColumns.map((c) => c.name);
    const chosen = outputConfig.selectedFields?.filter((f) => names.includes(f));
    return chosen?.length ? chosen : names;
  }, [allResultColumns, outputConfig.selectedFields]);

  const effectiveRows = useMemo(() => {
    if (!debugResult) return [];
    const maxRows = outputConfig.maxRows ?? 50;
    return debugResult.rows.slice(0, maxRows).map((row) =>
      Object.fromEntries(effectiveFields.map((k) => [k, row[k] ?? null])),
    );
  }, [debugResult, outputConfig.maxRows, effectiveFields]);

  const uiEffectiveRows = useMemo(() => {
    if (!debugResult) return [];
    const uiMax = outputConfig.uiMaxRows ?? 200;
    return debugResult.rows.slice(0, uiMax).map((row) =>
      Object.fromEntries(effectiveFields.map((k) => [k, row[k] ?? null])),
    );
  }, [debugResult, outputConfig.uiMaxRows, effectiveFields]);

  const effectiveColumnsSchema: ColumnSchema[] = useMemo(
    () =>
      effectiveFields.map((name) => {
        const obs = allResultColumns.find((c) => c.name === name);
        return {
          name,
          type: obs?.type === "number" ? "DOUBLE" : "VARCHAR",
          nullable: true,
        };
      }),
    [effectiveFields, allResultColumns],
  );

  const responsePayload = useMemo(() => {
    if (!debugResult) return null;
    const agentTruncated = debugResult.rows.length > effectiveRows.length;
    const uiTruncated = debugResult.rows.length > uiEffectiveRows.length;
    const hasUi = Boolean(draft?.hasApp && draft.appUri);
    const includeQuery = Boolean(outputConfig.includeQuery && debugResult.renderedSql);
    const meta: Record<string, unknown> = {};
    if (hasUi) meta.ui = { resourceUri: draft!.appUri };
    const uiMeta = Object.keys(meta).length ? { _meta: meta } : {};
    const summaryText = `返回 ${effectiveRows.length} 行${agentTruncated ? `（共 ${debugResult.rows.length} 行，已截断）` : ""}，字段：${effectiveFields.join(", ")}`;

    // 1. Agent receives compact summary only; MCP App (if bound) still gets full structured rows
    if (outputConfig.summaryMode === "compact") {
      return {
        content: [{ type: "text", text: summaryText }],
        structuredContent: {
          ...(hasUi
            ? { rows: uiEffectiveRows, ...(uiTruncated ? { truncated: true } : {}) }
            : { sample: effectiveRows.slice(0, 3) }),
          totalRows: debugResult.rows.length,
          ...(includeQuery ? { query: debugResult.renderedSql } : {}),
        },
        ...uiMeta,
      };
    }

    // 2. Legacy text-only JSON (no structuredContent)
    if (outputConfig.includeStructured === false) {
      if (includeQuery) meta.query = debugResult.renderedSql;
      return {
        content: [{ type: "text", text: JSON.stringify(effectiveRows, null, 2) }],
        ...(Object.keys(meta).length ? { _meta: meta } : {}),
      };
    }

    // 3. Default: Zero-duplication structuredContent (for UI/code) + 1-line summary (for Agent)
    const rowsForStructured = hasUi ? uiEffectiveRows : effectiveRows;
    const structuredTruncated = hasUi ? uiTruncated : agentTruncated;
    return {
      content: [{ type: "text", text: summaryText }],
      structuredContent: {
        rows: rowsForStructured,
        totalRows: debugResult.rows.length,
        ...(structuredTruncated ? { truncated: true } : {}),
        ...(includeQuery ? { query: debugResult.renderedSql } : {}),
      },
      ...uiMeta,
    };
  }, [
    debugResult,
    effectiveRows,
    uiEffectiveRows,
    effectiveFields,
    outputConfig,
    draft?.hasApp,
    draft?.appUri,
  ]);

  const liveUiHtml = useMemo(() => {
    if (!draft?.hasApp || !draft.uiConfig || !uiEffectiveRows.length) return "";
    return compileAppHtml(draft.uiConfig, effectiveColumnsSchema, uiEffectiveRows);
  }, [draft?.hasApp, draft?.uiConfig, effectiveColumnsSchema, uiEffectiveRows]);

  const toggleOutputField = (field: string) => {
    const names = allResultColumns.map((c) => c.name);
    const current = outputConfig.selectedFields?.length ? outputConfig.selectedFields : names;
    const has = current.includes(field);
    if (has && current.length === 1) {
      toast.error("至少保留一个返回字段");
      return;
    }
    const next = has ? current.filter((f) => f !== field) : [...current, field];
    updateOutputConfig({ selectedFields: next.length === names.length ? undefined : next });
  };

  return (
    <div className="grid min-h-[calc(100vh-5.5rem)] grid-cols-1 gap-4 lg:grid-cols-[248px_minmax(0,1fr)]">
      {/* Left compact list — mirrors database-mcp-studio */}
      <aside className="flex flex-col gap-3 rounded-lg border bg-card p-3">
        <div className="flex items-center justify-between gap-2">
          <div className="text-xs font-semibold tabular-nums">工具列表 ({filteredTools.length})</div>
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <Button size="sm" className="h-7 gap-1 px-2.5 text-2xs">
                <Plus className="h-3 w-3" /> 新建
                <ChevronDown className="h-3 w-3 opacity-70" />
              </Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end" className="w-60">
              {directSources.length > 0 && (
                <>
                  <DropdownMenuLabel className="text-3xs font-normal text-muted-foreground">
                    直连数据源
                  </DropdownMenuLabel>
                  {directSources.map((c) => (
                    <DropdownMenuItem
                      key={c.id}
                      onClick={() => handleNewToolFromConnection(c.id)}
                      className="gap-2 text-xs"
                    >
                      <DbIcon kind={c.kind} size="xs" />
                      <span className="truncate font-mono">{c.name}</span>
                    </DropdownMenuItem>
                  ))}
                </>
              )}
              {storageTargets.length > 0 && (
                <>
                  {directSources.length > 0 && <DropdownMenuSeparator />}
                  <DropdownMenuLabel className="text-3xs font-normal text-muted-foreground">
                    平台存储引擎
                  </DropdownMenuLabel>
                  {storageTargets.map((c) => (
                    <DropdownMenuItem
                      key={c.id}
                      onClick={() => handleNewToolFromConnection(c.id)}
                      className="gap-2 text-xs"
                    >
                      <DbIcon kind={c.kind} size="xs" />
                      <span className="truncate font-mono">{c.name}</span>
                      {c.isDefaultDestination && (
                        <Badge variant="secondary" className="ml-auto text-3xs">
                          默认
                        </Badge>
                      )}
                    </DropdownMenuItem>
                  ))}
                </>
              )}
              <DropdownMenuSeparator />
              <DropdownMenuItem
                onClick={() => dispatch({ type: "SET_PAGE", page: "connections" })}
                className="gap-2 text-xs text-muted-foreground"
              >
                <Plus className="h-3.5 w-3.5" /> 添加外部数据源…
              </DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
        </div>

        <div className="relative">
          <Search className="pointer-events-none absolute left-2.5 top-2 h-3.5 w-3.5 text-muted-foreground" />
          <Input
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            placeholder="搜索工具…"
            className="h-7.5 pl-8 text-2xs"
          />
        </div>

        <Select
          value={filterConn}
          onValueChange={(v) => dispatch({ type: "SET_TOOL_FILTER_CONN", connectionId: v })}
        >
          <SelectTrigger className="h-7.5 text-2xs">
            <SelectValue placeholder="全部数据源" />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value="all" className="text-2xs">
              <span className="inline-flex items-center gap-1.5">
                <Layers className="h-3.5 w-3.5 text-muted-foreground" />
                全部数据源 ({workspace.tools.length})
              </span>
            </SelectItem>
            {workspace.connections.map((c) => {
              const cnt = workspace.tools.filter((t) => t.connectionId === c.id).length;
              return (
                <SelectItem key={c.id} value={c.id} className="text-2xs">
                  <span className="inline-flex items-center gap-1.5">
                    <DbIcon kind={c.kind} size="xs" />
                    {c.name} ({cnt})
                  </span>
                </SelectItem>
              );
            })}
          </SelectContent>
        </Select>

        <div className="flex-1 space-y-1 overflow-y-auto pr-0.5">
          {filteredTools.map((tool) => {
            const active = draft?.id === tool.id;
            const conn = workspace.connections.find((c) => c.id === tool.connectionId);
            return (
              <button
                key={tool.id}
                onClick={() => dispatch({ type: "SELECT_TOOL", id: tool.id })}
                className={`w-full rounded-md px-2.5 py-2 text-left transition-colors ${
                  active ? "bg-muted text-foreground" : "hover:bg-muted/50 text-muted-foreground"
                }`}
              >
                <div className="flex items-center justify-between gap-1.5">
                  <span
                    className={`truncate font-mono text-2xs ${active ? "font-semibold text-foreground" : "font-medium text-foreground/90"}`}
                  >
                    {tool.name}
                  </span>
                  {tool.createdBy === "agent" && <Bot className="h-3 w-3 shrink-0 text-muted-foreground" />}
                </div>
                <div className="mt-1 flex items-center justify-between gap-1.5 text-3xs">
                  <span className="inline-flex min-w-0 items-center gap-1.5 truncate font-mono text-muted-foreground">
                    {conn && <DbIcon kind={conn.kind} size="xs" />}
                    <span className="truncate">{conn?.name || "—"}</span>
                  </span>
                  <StatusDot status={tool.status} label="" />
                </div>
              </button>
            );
          })}
          {filteredTools.length === 0 && (
            <div className="rounded-md border border-dashed p-5 text-center text-2xs text-muted-foreground">
              该数据源下暂无工具
            </div>
          )}
        </div>
      </aside>

      {/* Main wide editor — mirrors studio-editor.png */}
      <section className="flex flex-col rounded-lg border bg-card">
        {draft ? (
          <>
            {/* Top Editor Toolbar */}
            <div className="flex flex-wrap items-center justify-between gap-2 border-b px-5 py-3">
              <div className="flex flex-wrap items-center gap-2 min-w-0">
                <DialectBadge dialect={draft.dialect} />
                <Input
                  value={draft.name}
                  onChange={(e) => setDraft({ ...draft, name: e.target.value })}
                  className="h-7 w-[220px] border-transparent bg-transparent px-1.5 font-mono text-sm font-semibold hover:border-border focus-visible:border-border"
                />
                {draft.readOnlyGuard !== false && (
                  <Badge
                    variant="outline"
                    className="gap-1 border-emerald-500/30 text-emerald-700 dark:text-emerald-300 text-3xs"
                  >
                    <ShieldCheck className="h-3 w-3" /> 只读保护
                  </Badge>
                )}
              </div>

              <div className="flex flex-wrap items-center gap-1.5">
                {linkedTables.length > 0 && (
                  <Button
                    variant="outline"
                    size="sm"
                    className="h-8 gap-1.5 text-2xs"
                    onClick={() => setSchemaOpen((v) => !v)}
                  >
                    <Table2 className="h-3.5 w-3.5" />
                    表结构 ({linkedTables.length})
                  </Button>
                )}
                <Button
                  variant="outline"
                  size="sm"
                  className="h-8 gap-1.5 text-2xs"
                  onClick={() => setPlaygroundOpen(true)}
                >
                  <Play className="h-3.5 w-3.5" />
                  实时调试
                </Button>
                <Button
                  variant="ghost"
                  size="icon"
                  className="h-8 w-8 text-muted-foreground hover:text-destructive"
                  onClick={() => {
                    dispatch({ type: "DELETE_TOOL", id: draft.id });
                    toast.success(`已删除工具 ${draft.name}`);
                  }}
                >
                  <Trash2 className="h-3.5 w-3.5" />
                </Button>
                <Button size="sm" className="h-8 gap-1.5 text-2xs" onClick={() => void handleSave()}>
                  <Save className="h-3.5 w-3.5" />
                  保存草稿
                </Button>
                <Button
                  size="sm"
                  variant="outline"
                  onClick={async () => {
                    if (await handleSave()) dispatch({ type: "SET_PAGE", page: "endpoints", focus: draft.id });
                  }}
                >
                  去发布
                </Button>
              </div>
            </div>

            {/* Editor Body */}
            <div className="flex-1 space-y-5 p-5">
              {/* Row 1: Bound Source + Built-in MCP App */}
              <div className="grid gap-4 md:grid-cols-2">
                <div className="min-w-0 space-y-1.5">
                  <div className="flex items-center justify-between">
                    <Label className="text-2xs">绑定数据源（Source）</Label>
                    <button
                      onClick={() => dispatch({ type: "SET_PAGE", page: "connections" })}
                      className="inline-flex items-center gap-1 text-3xs text-muted-foreground hover:text-foreground"
                    >
                      管理数据源 <ExternalLink className="h-2.5 w-2.5" />
                    </button>
                  </div>
                  <Select
                    value={draft.connectionId}
                    onValueChange={(v) => {
                      const c = workspace.connections.find((x) => x.id === v);
                      if (!c) return;
                      setDraft({
                        ...draft,
                        connectionId: c.id,
                        dialect: c.dialect,
                        kind: c.kind === "http" ? "http" : c.kind === "redis" ? "redis" : "sql",
                        sourceMode:
                          c.kind === "http"
                            ? "http"
                            : c.kind === "redis"
                              ? "redis"
                              : c.role === "source"
                                ? "direct"
                                : "warehouse",
                      });
                      setSchemaOpen(true);
                    }}
                  >
                    <SelectTrigger className="h-9 text-xs">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      {queryableConnections.map((c) => (
                        <SelectItem key={c.id} value={c.id} className="text-xs">
                          <span className="inline-flex items-center gap-2">
                            <DbIcon kind={c.kind} size="xs" />
                            <span className="font-mono">{c.name}</span>
                            {c.role === "source" && (
                              <span className="text-muted-foreground">(直连)</span>
                            )}
                          </span>
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </div>

                <div className="min-w-0 space-y-1.5">
                  <div className="flex items-center justify-between">
                    <Label className="text-2xs">内置交互视图（MCP App · 可选）</Label>
                    {!production && (
                    <button
                      onClick={() => dispatch({ type: "SET_PAGE", page: "apps" })}
                      className="inline-flex items-center gap-1 text-3xs text-muted-foreground hover:text-foreground"
                    >
                      内置组件库 <ExternalLink className="h-2.5 w-2.5" />
                    </button>
                    )}
                  </div>
                  {production ? (
                    <div className="flex h-9 items-center rounded-lg border bg-muted/30 px-3 text-[12px] text-muted-foreground">
                      交互视图 / MCP App 尚未接入生产 API（当前已禁用）
                    </div>
                  ) : (
                  <div className="flex min-w-0 items-center gap-2">
                    <Select
                      value={draft.hasApp && draft.uiConfig ? draft.uiConfig.chartType : "__none__"}
                      onValueChange={(v) => {
                        if (v === "__none__") {
                          setDraft({ ...draft, hasApp: false, appUri: undefined });
                          return;
                        }
                        const chartType = v as AppChartType;
                        const meta = BUILTIN_UI_OPTIONS.find((x) => x.id === chartType)!;
                        const nextUi = draft.uiConfig
                          ? { ...draft.uiConfig, chartType }
                          : defaultToolUiConfig(chartType, availableUiCols, draft.description || draft.name);
                        setDraft({
                          ...draft,
                          hasApp: true,
                          appUri: meta.uri,
                          uiConfig: nextUi,
                        });
                      }}
                    >
                      <SelectTrigger className="h-9 min-w-0 flex-1 text-xs">
                        <SelectValue placeholder="未绑定视图">
                          {draft.hasApp && draft.uiConfig ? (
                            (() => {
                              const opt = BUILTIN_UI_OPTIONS.find((x) => x.id === draft.uiConfig!.chartType);
                              if (!opt) return null;
                              const Icon = opt.icon;
                              return (
                                <span className="inline-flex items-center gap-2 truncate">
                                  <Icon className="h-3.5 w-3.5 shrink-0 text-teal-600" />
                                  <span className="truncate">内置 · {opt.label}</span>
                                </span>
                              );
                            })()
                          ) : (
                            "不绑定（仅返回原始数据）"
                          )}
                        </SelectValue>
                      </SelectTrigger>
                      <SelectContent>
                        <SelectItem value="__none__" className="text-xs">
                          不绑定（仅返回原始数据）
                        </SelectItem>
                        {BUILTIN_UI_OPTIONS.map((opt) => (
                          <SelectItem key={opt.id} value={opt.id} className="text-xs">
                            <span className="inline-flex items-center gap-2">
                              <opt.icon className="h-3.5 w-3.5 text-teal-600" />
                              <span>内置 · {opt.label}</span>
                              <span className="font-mono text-[11px] text-muted-foreground">{opt.uri}</span>
                            </span>
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                    {draft.hasApp && (
                      <Button
                        size="sm"
                        variant="outline"
                        className="h-9 shrink-0"
                        onClick={() => {
                          setPlaygroundOpen(true);
                          setResultTab("app");
                          if (!debugResult) void runDebug(true);
                        }}
                      >
                        <Play className="h-3.5 w-3.5" />
                        调试视图
                      </Button>
                    )}
                  </div>
                  )}
                </div>
              </div>

              {/* Inline Built-in UI Component Config */}
              {!production && draft.hasApp && draft.uiConfig && (
                <div className="rounded-lg border bg-muted/20 p-3.5 space-y-3">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex items-center gap-2">
                      <Badge variant="secondary" className="text-[11.5px]">
                        系统内置组件
                      </Badge>
                      <span className="font-mono text-[11.5px] text-muted-foreground">{draft.appUri}</span>
                    </div>
                    <span className="text-[11.5px] text-muted-foreground">
                      {allResultColumns.length
                        ? `已读取调试结果 ${allResultColumns.length} 列`
                        : "运行「实时调试」后自动使用真实返回字段"}
                    </span>
                  </div>
                  <div className="grid gap-2.5 sm:grid-cols-2 lg:grid-cols-4">
                    <div className="space-y-1">
                      <Label className="text-[11.5px] text-muted-foreground">维度 / X 轴</Label>
                      <Select
                        value={draft.uiConfig.xField}
                        onValueChange={(v) => updateUiConfig({ xField: v })}
                      >
                        <SelectTrigger className="h-8 w-full bg-card font-mono text-[12px]">
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          {[...new Set([draft.uiConfig.xField, ...availableUiCols].filter(Boolean))].map(
                            (col) => (
                              <SelectItem key={col} value={col} className="font-mono text-[12px]">
                                {col}
                              </SelectItem>
                            ),
                          )}
                        </SelectContent>
                      </Select>
                    </div>
                    <div className="space-y-1">
                      <Label className="text-[11.5px] text-muted-foreground">指标 / Y 轴</Label>
                      <Select
                        value={draft.uiConfig.yField}
                        onValueChange={(v) => updateUiConfig({ yField: v })}
                      >
                        <SelectTrigger className="h-8 w-full bg-card font-mono text-[12px]">
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          {[...new Set([draft.uiConfig.yField, ...availableUiCols].filter(Boolean))].map(
                            (col) => (
                              <SelectItem key={col} value={col} className="font-mono text-[12px]">
                                {col}
                              </SelectItem>
                            ),
                          )}
                        </SelectContent>
                      </Select>
                    </div>
                    <div className="space-y-1">
                      <Label className="text-[11.5px] text-muted-foreground">聚合 / 格式</Label>
                      <div className="grid grid-cols-2 gap-1.5">
                        <Select
                          value={draft.uiConfig.agg}
                          onValueChange={(v) => updateUiConfig({ agg: v as AppAggKind })}
                        >
                          <SelectTrigger className="h-8 bg-card text-[12px]">
                            <SelectValue />
                          </SelectTrigger>
                          <SelectContent>
                            <SelectItem value="sum">求和</SelectItem>
                            <SelectItem value="avg">均值</SelectItem>
                            <SelectItem value="count">计数</SelectItem>
                            <SelectItem value="raw">原值</SelectItem>
                          </SelectContent>
                        </Select>
                        <Select
                          value={draft.uiConfig.format}
                          onValueChange={(v) => updateUiConfig({ format: v as AppValueFormat })}
                        >
                          <SelectTrigger className="h-8 bg-card text-[12px]">
                            <SelectValue />
                          </SelectTrigger>
                          <SelectContent>
                            <SelectItem value="currency">¥</SelectItem>
                            <SelectItem value="number">千分位</SelectItem>
                            <SelectItem value="percent">%</SelectItem>
                            <SelectItem value="plain">原样</SelectItem>
                          </SelectContent>
                        </Select>
                      </div>
                    </div>
                    <div className="space-y-1">
                      <Label className="text-[11.5px] text-muted-foreground">标题 / 配色</Label>
                      <div className="flex gap-1.5">
                        <Input
                          value={draft.uiConfig.title}
                          onChange={(e) => updateUiConfig({ title: e.target.value })}
                          className="h-8 flex-1 bg-card text-[12px]"
                        />
                        <Select
                          value={draft.uiConfig.palette}
                          onValueChange={(v) => updateUiConfig({ palette: v as AppPaletteKey })}
                        >
                          <SelectTrigger className="h-8 w-20 bg-card text-[12px]">
                            <SelectValue />
                          </SelectTrigger>
                          <SelectContent>
                            {(Object.keys(APP_PALETTES) as AppPaletteKey[]).map((key) => (
                              <SelectItem key={key} value={key} className="text-[12px]">
                                {APP_PALETTES[key].label}
                              </SelectItem>
                            ))}
                          </SelectContent>
                        </Select>
                      </div>
                    </div>
                  </div>
                </div>
              )}

              {/* Row 2: Description */}
              <div className="space-y-1.5">
                <Label className="text-2xs">工具语义描述（description · 决定 Agent 是否正确调用）</Label>
                <Textarea
                  value={draft.description}
                  onChange={(e) => setDraft({ ...draft, description: e.target.value })}
                  rows={2}
                  className="text-xs"
                />
              </div>

              {/* Collapsible Linked Schema Explorer (click to insert!) */}
              {schemaOpen && linkedTables.length > 0 && (
                <div className="rounded-md border bg-muted/25 p-3 space-y-2">
                  <div className="flex items-center justify-between">
                    <span className="text-2xs font-medium">
                      联动表结构 · <span className="font-mono">{selectedConn?.name}</span>
                      （点击表名或字段直接插入 SQL）
                    </span>
                    <Button
                      variant="ghost"
                      size="icon"
                      className="h-6 w-6"
                      onClick={() => setSchemaOpen(false)}
                    >
                      <X className="h-3.5 w-3.5" />
                    </Button>
                  </div>
                  <div className="grid gap-2 md:grid-cols-2">
                    {linkedTables.map((t) => (
                      <div key={t.label} className="rounded border bg-background p-2.5 space-y-1.5">
                        <div className="flex items-center justify-between gap-2">
                          <button
                            onClick={() => handleInsertIntoSql(t.label)}
                            className="font-mono text-2xs font-semibold text-foreground hover:underline"
                          >
                            {t.label}
                          </button>
                          <span className="text-3xs text-muted-foreground tabular-nums">
                            {t.rowCount.toLocaleString()} 行
                          </span>
                        </div>
                        <div className="flex flex-wrap gap-1">
                          {t.columns.map((col) => (
                            <button
                              key={col}
                              onClick={() => handleInsertIntoSql(col)}
                              className="rounded border bg-muted/40 px-1.5 py-0.5 font-mono text-3xs text-muted-foreground hover:border-primary/40 hover:text-foreground"
                            >
                              {col}
                            </button>
                          ))}
                        </div>
                      </div>
                    ))}
                  </div>
                </div>
              )}

              {/* Row 3: Wide SQL / Redis / HTTP Editor */}
              <div className="space-y-1.5">
                <div className="flex items-center justify-between">
                  <Label className="text-2xs">
                    {draft.kind === "http"
                      ? "HTTP 请求模板"
                      : draft.kind === "redis"
                        ? "Redis / Valkey 命令模板"
                        : `参数化 SQL 模板（statement · ${draft.dialect}）`}
                  </Label>
                  {draft.kind === "sql" ? <div className="flex items-center gap-2">
                    <span className="text-3xs text-muted-foreground">用 <code>:name</code> 绑定值</span>
                    <DropdownMenu>
                      <DropdownMenuTrigger asChild>
                        <Button variant="outline" size="sm" className="h-7 gap-1 text-xs"><Filter className="size-3"/>插入条件<ChevronDown className="size-3"/></Button>
                      </DropdownMenuTrigger>
                      <DropdownMenuContent align="end" className="w-[352px] max-w-[90vw]">
                        <DropdownMenuLabel>选中 SQL 后包裹条件，或在光标处插入筛选</DropdownMenuLabel>
                        {draft.params.length===0 && <DropdownMenuItem disabled>请先添加参数</DropdownMenuItem>}
                        {draft.params.map((p,i)=><DropdownMenuItem key={i} disabled={!/^[A-Za-z_]\w*$/.test(p.name)} onSelect={()=>wrapCondition.current?.(p.name)}>
                          <code>{"{{if ."+p.name+"}}"}</code><span className="ml-auto text-muted-foreground">{p.type==="boolean"?"为真":p.type==="number"?"非零":"非空"}</span>
                        </DropdownMenuItem>)}
                        <DropdownMenuSeparator/>
                        <div className="px-2 py-1.5 text-xs text-muted-foreground">也可手写比较条件和分支</div>
                        <pre className="whitespace-pre-wrap px-2 pb-2 text-xs">{'{{if eq .sort "sales"}} ORDER BY sales DESC\n{{else}} ORDER BY id {{end}}'}</pre>
                      </DropdownMenuContent>
                    </DropdownMenu>
                  </div> : <span className="text-xs text-muted-foreground">使用 {"{{param}}"} 模板变量</span>}
                </div>
                <CodeEditor
                  onWrapReady={(wrap)=>{wrapCondition.current=wrap;}}
                  value={draft.content}
                  onChange={(val) => setDraft({ ...draft, content: val })}
                  language={draft.kind === "sql" ? "sql" : "plaintext"}
                  height={250}
                />
                {parsed && (templateError ? <div role="alert" className="flex items-center gap-2 text-xs text-destructive">
                  {templateError}
                  {!!parsed.missing.length && <Button variant="outline" size="sm" className="h-6" onClick={()=>setDraft({...draft,params:[...draft.params,...parsed.missing.map(name=>({name,type:"string" as const,required:false,defaultValue:"",description:""}))]})}>补齐参数</Button>}
                </div> : parsed.controls.length>0 && <div className="flex items-center gap-2 text-xs text-muted-foreground">
                  条件参数 <code>{parsed.controls.join(", ")}</code>
                  <Button variant="link" size="sm" className="h-6 px-1 text-xs" onClick={()=>setPlaygroundOpen(true)}>预览条件 SQL</Button>
                </div>)}
              </div>

              {/* Row 4: Clean Table Parameter Definition (matching Studio!) */}
              <div className="space-y-2">
                <div className="flex items-center justify-between">
                  <div>
                    <div className="text-xs font-medium">入参定义与参数绑定 ({draft.params.length})</div>
                    <div className="text-3xs text-muted-foreground">
                      {draft.kind==="sql"?"条件与占位符共用入参。未传时使用默认值，显式清空可跳过非空条件。":"按模板中的变量名称定义入参。"}
                    </div>
                  </div>
                  <Button variant="outline" size="sm" className="h-7 gap-1 text-2xs" onClick={addParam}>
                    <Plus className="h-3 w-3" /> 添加参数
                  </Button>
                </div>

                <div className="overflow-x-auto rounded-md border">
                  <table className="w-full text-left text-2xs">
                    <thead className="border-b bg-muted/40 text-3xs text-muted-foreground">
                      <tr>
                        <th className="p-2 w-[160px]">参数名</th>
                        <th className="p-2 w-[110px]">类型</th>
                        <th className="p-2 w-[60px] text-center">必填</th>
                        <th className="p-2 w-[140px]">默认值</th>
                        <th className="p-2">语义说明（给 LLM 看）</th>
                        <th className="p-2 w-10"></th>
                      </tr>
                    </thead>
                    <tbody className="divide-y">
                      {draft.params.map((p, idx) => (
                        <tr key={idx}>
                          <td className="p-1.5">
                            <Input
                              value={p.name}
                              onChange={(e) => updateParam(idx, { name: e.target.value })}
                              className="h-7 font-mono text-2xs"
                            />
                          </td>
                          <td className="p-1.5">
                            <Select
                              value={p.type}
                              onValueChange={(v) => updateParam(idx, { type: v as ToolParam["type"] })}
                            >
                              <SelectTrigger className="h-7 text-2xs">
                                <SelectValue />
                              </SelectTrigger>
                              <SelectContent>
                                <SelectItem value="string">string</SelectItem>
                                <SelectItem value="number">number</SelectItem>
                                <SelectItem value="boolean">boolean</SelectItem>
                                <SelectItem value="date">date</SelectItem>
                              </SelectContent>
                            </Select>
                          </td>
                          <td className="p-1.5 text-center">
                            <Switch
                              checked={p.required}
                              onCheckedChange={(v) => updateParam(idx, { required: v })}
                            />
                          </td>
                          <td className="p-1.5">
                            <Input
                              value={p.defaultValue}
                              onChange={(e) => updateParam(idx, { defaultValue: e.target.value })}
                              className="h-7 font-mono text-2xs"
                              placeholder="可选"
                            />
                          </td>
                          <td className="p-1.5">
                            <Input
                              value={p.description}
                              onChange={(e) => updateParam(idx, { description: e.target.value })}
                              className="h-7 text-2xs"
                              placeholder="如：门店编码、统计天数"
                            />
                          </td>
                          <td className="p-1.5">
                            <Button
                              variant="ghost"
                              size="icon"
                              className="h-7 w-7 text-muted-foreground hover:text-destructive"
                              onClick={() => removeParam(idx)}
                            >
                              <X className="h-3.5 w-3.5" />
                            </Button>
                          </td>
                        </tr>
                      ))}
                      {draft.params.length === 0 && (
                        <tr>
                          <td colSpan={6} className="p-4 text-center text-muted-foreground">
                            暂无参数
                          </td>
                        </tr>
                      )}
                    </tbody>
                  </table>
                </div>
              </div>

              {/* Row 5: Output Data Config (Agent vs MCP App channels + optional query echo) */}
              <div className="rounded-lg border bg-card p-3.5 space-y-3">
                <div>
                  <div className="text-[13px] font-medium">返回数据配置</div>
                  <div className="text-[12px] text-muted-foreground">
                    区分「给 Agent 的上下文」与「给 MCP App 图表渲染的数据」，避免重复占 Token。
                  </div>
                </div>

                {/* Channel 1: For Agent (LLM) */}
                <div className="rounded-md border bg-muted/20 p-3 space-y-2.5">
                  <div className="text-[12px] font-medium text-foreground">
                    给 Agent（LLM）看 · <span className="font-mono text-[11.5px] font-normal text-muted-foreground">content</span>
                  </div>
                  <div className="grid gap-3 sm:grid-cols-2">
                    <div className="space-y-1">
                      <Label className="text-[12px] text-muted-foreground">返回模式</Label>
                      <Select
                        value={
                          outputConfig.summaryMode === "compact"
                            ? "summary"
                            : outputConfig.includeStructured === false
                              ? "text"
                              : "structured"
                        }
                        onValueChange={(v) => {
                          if (v === "structured") {
                            updateOutputConfig({ includeStructured: true, summaryMode: "full" });
                          } else if (v === "text") {
                            updateOutputConfig({ includeStructured: false, summaryMode: "full" });
                          } else {
                            updateOutputConfig({ includeStructured: true, summaryMode: "compact" });
                          }
                        }}
                      >
                        <SelectTrigger className="h-8 w-full bg-card text-[12.5px]">
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          <SelectItem value="structured">标准精简（推荐 · 零重复）</SelectItem>
                          <SelectItem value="summary">仅摘要（省 Token）</SelectItem>
                          <SelectItem value="text">仅文本 JSON（兼容旧客户端）</SelectItem>
                        </SelectContent>
                      </Select>
                    </div>
                    <div className="space-y-1">
                      <Label className="text-[12px] text-muted-foreground">Agent 行数上限</Label>
                      <Select
                        value={String(outputConfig.maxRows ?? 50)}
                        onValueChange={(v) => updateOutputConfig({ maxRows: Number(v) })}
                      >
                        <SelectTrigger className="h-8 w-full bg-card text-[12.5px] tabular-nums">
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          {[10, 20, 50, 100, 200].map((n) => (
                            <SelectItem key={n} value={String(n)}>
                              最多 {n} 行
                            </SelectItem>
                          ))}
                        </SelectContent>
                      </Select>
                    </div>
                  </div>
                </div>

                {/* Channel 2: For MCP App UI rendering */}
                {!production && draft.hasApp && (
                  <div className="flex flex-wrap items-center justify-between gap-3 rounded-md border bg-teal-600/5 border-teal-600/20 px-3 py-2.5">
                    <div className="space-y-0.5">
                      <div className="text-[12px] font-medium text-foreground">
                        给 MCP App 渲染 · <span className="font-mono text-[11.5px] font-normal text-muted-foreground">structuredContent</span>
                      </div>
                      <div className="text-[12px] text-muted-foreground">
                        图表独立使用此行数上限，与 Agent 上下文解耦。
                      </div>
                    </div>
                    <Select
                      value={String(outputConfig.uiMaxRows ?? 200)}
                      onValueChange={(v) => updateOutputConfig({ uiMaxRows: Number(v) })}
                    >
                      <SelectTrigger className="h-8 w-32 bg-card text-[12.5px] tabular-nums">
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        {[50, 100, 200, 500].map((n) => (
                          <SelectItem key={n} value={String(n)}>
                            最多 {n} 行
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  </div>
                )}

                {/* Echo actual executed query toggle */}
                <div className="flex items-center justify-between gap-4 border-t pt-2.5">
                  <div className="space-y-0.5">
                    <div className="text-[12.5px] font-medium text-foreground">
                      返回实际执行语句（{draft.kind === "sql" ? "SQL" : draft.kind === "http" ? "HTTP" : "命令"}）
                    </div>
                    <div className="text-[12px] text-muted-foreground">
                      默认关闭（避免暴露内部表名或增加 Token）。开启后在返回值中附带参数绑定后的{" "}
                      <span className="font-mono text-[11.5px]">query</span> 字段，便于审计与核对口径。
                    </div>
                  </div>
                  <Switch
                    checked={Boolean(outputConfig.includeQuery)}
                    onCheckedChange={(v) => updateOutputConfig({ includeQuery: v })}
                  />
                </div>
                {allResultColumns.length > 0 && (
                  <div className="space-y-1.5 border-t pt-2.5">
                    <div className="flex items-center justify-between text-[12px] text-muted-foreground">
                      <span>返回字段裁剪（点击切换 · 保留 {effectiveFields.length}/{allResultColumns.length}）</span>
                      {outputConfig.selectedFields && (
                        <button
                          onClick={() => updateOutputConfig({ selectedFields: undefined })}
                          className="text-teal-700 hover:underline dark:text-teal-300"
                        >
                          全部保留
                        </button>
                      )}
                    </div>
                    <div className="flex flex-wrap gap-1.5">
                      {allResultColumns.map((col) => {
                        const checked = effectiveFields.includes(col.name);
                        return (
                          <button
                            key={col.name}
                            onClick={() => toggleOutputField(col.name)}
                            className={cn(
                              "inline-flex items-center gap-1 rounded-md border px-2 py-0.5 font-mono text-[11.5px] transition-colors",
                              checked
                                ? "border-teal-600/50 bg-teal-600/10 text-teal-800 dark:text-teal-300"
                                : "border-border bg-muted/30 text-muted-foreground line-through opacity-70",
                            )}
                          >
                            <span>{col.name}</span>
                            <span className="text-[10.5px] opacity-70">{col.type}</span>
                          </button>
                        );
                      })}
                    </div>
                  </div>
                )}
              </div>

              {/* Collapsible Advanced Options */}
              <Collapsible>
                <CollapsibleTrigger asChild>
                  <Button variant="ghost" size="sm" className="h-7 px-2 text-2xs text-muted-foreground">
                    <ChevronRight className="mr-1 h-3.5 w-3.5" /> 高级配置与只读护栏
                  </Button>
                </CollapsibleTrigger>
                <CollapsibleContent className="mt-2 rounded-md border bg-muted/25 p-3 flex items-center justify-between">
                  <div>
                    <div className="text-2xs font-medium">强制只读 SQL / 命令护栏</div>
                    <div className="text-3xs text-muted-foreground">
                      拒绝 DML / DDL（INSERT/UPDATE/DELETE/DROP）以保护企业源库
                    </div>
                  </div>
                  <Switch
                    checked={draft.readOnlyGuard !== false}
                    onCheckedChange={(v) => setDraft({ ...draft, readOnlyGuard: v })}
                  />
                </CollapsibleContent>
              </Collapsible>
            </div>
          </>
        ) : (
          <div className="flex flex-1 flex-col items-center justify-center gap-3 p-12 text-center">
            <Wrench className="h-6 w-6 text-muted-foreground" />
            <div className="text-sm font-medium">选择或新建一个 MCP 工具</div>
            <p className="text-2xs text-muted-foreground">
              支持直连企业只读库（零 ETL）、Redis 命令、HTTP API 或查询平台内置存储的分析库。
            </p>
            <Button
              size="sm"
              onClick={() => {
                const first = queryableConnections[0];
                if (first) handleNewToolFromConnection(first.id);
                else dispatch({ type: "SET_PAGE", page: "connections" });
              }}
            >
              <Plus className="mr-1.5 h-3.5 w-3.5" /> 新建工具
            </Button>
          </div>
        )}
      </section>

      {/* Right Slide-Over Playground Drawer — mirrors database-mcp-studio */}
      <Sheet open={playgroundOpen} onOpenChange={setPlaygroundOpen}>
        <SheetContent className="w-full sm:max-w-xl flex flex-col p-0">
          <SheetHeader className="border-b px-5 py-3.5">
            <SheetTitle className="flex items-center justify-between pr-8 text-sm">
              <span className="inline-flex items-center gap-2">
                <Play className="h-4 w-4" />
                实时调试台 (Playground)
              </span>
              <span className="font-mono text-3xs font-normal text-muted-foreground">
                JSON-RPC tools/call
              </span>
            </SheetTitle>
            <SheetDescription className="text-2xs">
              执行草稿：{draft?.name} · 来源 {selectedConn?.name}
            </SheetDescription>
          </SheetHeader>

          <div className="flex-1 overflow-y-auto px-5 py-4 space-y-4">
            <div className="space-y-2.5">
              <div className="flex items-center justify-between">
                <span className="text-xs font-medium">调用参数</span>
                <button
                  onClick={() => {
                    if (!paramJsonMode) {
                      setParamJsonText(JSON.stringify(Object.fromEntries((draft?.params??[]).map(p=>[p.name,paramValues[p.name]??p.defaultValue])), null, 2));
                    }else{
                      try{
                        const raw=JSON.parse(paramJsonText);
                        if(!raw||typeof raw!=="object"||Array.isArray(raw)) throw Error();
                        setParamValues(Object.fromEntries(Object.entries(raw).map(([k,v])=>[k,String(v??"")])));
                      }catch{toast.error("请输入 JSON 对象");return;}
                    }
                    setParamJsonMode((v) => !v);
                  }}
                  className="text-2xs font-medium text-muted-foreground hover:text-foreground"
                >
                  {paramJsonMode ? "表单模式" : "JSON 模式"}
                </button>
              </div>

              {paramJsonMode ? (
                <CodeEditor value={paramJsonText} onChange={setParamJsonText} language="json" height={110} />
              ) : (
                <div className="space-y-2">
                  {draft?.params.map((p) => (
                    <div key={p.name} className="space-y-1">
                      <div className="flex items-center justify-between">
                        <Label className="font-mono text-2xs">
                          {p.name} {p.required && <span className="text-rose-500">*</span>}
                        </Label>
                        <span className="font-mono text-3xs text-muted-foreground">{p.type}</span>
                      </div>
                      <Input
                        aria-label={p.name} value={paramValues[p.name] ?? p.defaultValue ?? ""}
                        onChange={(e) => setParamValues({ ...paramValues, [p.name]: e.target.value })}
                        placeholder={p.description}
                        className="h-8 font-mono text-xs"
                      />
                    </div>
                  ))}
                </div>
              )}

              {preview?.error && <div role="alert" className="text-xs text-destructive">{preview.error}</div>}
              {preview?.result && preview.result.total>0 && <section className="rounded-md border bg-muted/30 p-3 text-xs">
                <div className="mb-2 flex justify-between font-medium">条件展开预览<span className="text-muted-foreground">命中 {preview.result.hits} / {preview.result.total}</span></div>
                <pre className="max-h-52 overflow-auto whitespace-pre-wrap break-words font-mono leading-5">{preview.result.sql.trim()}</pre>
              </section>}
              <Button disabled={!!preview?.error} className="w-full gap-1.5" onClick={() => void runDebug()}>
                <Play className="h-3.5 w-3.5" /> 运行 Tool 测试
              </Button>
            </div>

            {debugResult && (
              <div className="rounded-lg border border-emerald-500/30 bg-emerald-500/5 p-3 space-y-2.5">
                <Tabs
                  value={resultTab}
                  onValueChange={(v) => setResultTab(v as "table" | "json" | "sql" | "app")}
                >
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <Badge
                      variant="outline"
                      className="border-emerald-500/30 bg-emerald-500/10 font-mono text-[11.5px] text-emerald-700 dark:text-emerald-300 tabular-nums"
                    >
                      200 OK · {debugResult.latencyMs} ms
                    </Badge>
                    <TabsList className="h-7">
                      <TabsTrigger value="table" className="text-[12px]">
                        表格
                      </TabsTrigger>
                      <TabsTrigger value="json" className="text-[12px]">
                        JSON
                      </TabsTrigger>
                      {debugResult.renderedSql && (
                        <TabsTrigger value="sql" className="text-[12px]">
                          SQL
                        </TabsTrigger>
                      )}
                      {!production && draft?.hasApp && (
                        <TabsTrigger value="app" className="text-[12px]">
                          UI 预览
                        </TabsTrigger>
                      )}
                    </TabsList>
                  </div>
                  <div className="mt-2 flex items-center justify-between text-[11.5px] text-muted-foreground tabular-nums">
                    <span>
                      Agent {effectiveRows.length} 行
                      {draft?.hasApp ? ` · UI ${uiEffectiveRows.length} 行` : ""} · 源{" "}
                      {debugResult.rows.length} 行 · {effectiveFields.length} 列
                      {outputConfig.includeQuery ? " · 含语句" : ""}
                    </span>
                    <CopyButton
                      text={JSON.stringify(responsePayload, null, 2)}
                      label="复制响应"
                      size="xs"
                    />
                  </div>
                  <TabsContent value="table" className="mt-2 overflow-x-auto rounded border bg-background">
                    <table className="w-full text-left font-mono text-[12px]">
                      <thead className="border-b bg-muted/40 text-muted-foreground">
                        <tr>
                          {effectiveFields.map((k) => (
                            <th key={k} className="whitespace-nowrap px-2.5 py-1.5">
                              {k}
                            </th>
                          ))}
                        </tr>
                      </thead>
                      <tbody className="divide-y">
                        {effectiveRows.map((r, i) => (
                          <tr key={i}>
                            {effectiveFields.map((k) => (
                              <td key={k} className="whitespace-nowrap px-2.5 py-1.5 tabular-nums">
                                {r[k] === null ? "NULL" : String(r[k])}
                              </td>
                            ))}
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </TabsContent>
                  <TabsContent value="json" className="mt-2">
                    <pre className="max-h-[260px] overflow-auto rounded border bg-background p-2.5 font-mono text-[11.5px]">
                      {JSON.stringify(responsePayload, null, 2)}
                    </pre>
                  </TabsContent>
                  {debugResult.renderedSql && (
                    <TabsContent value="sql" className="mt-2">
                      <pre className="max-h-[220px] overflow-auto whitespace-pre-wrap break-all rounded border bg-background p-2.5 font-mono text-[11.5px]">
                        {debugResult.renderedSql}
                      </pre>
                    </TabsContent>
                  )}
                  {!production && draft?.hasApp && draft.uiConfig && (
                    <TabsContent value="app" className="mt-2 space-y-2">
                      <div className="flex flex-wrap items-center gap-1">
                        {BUILTIN_UI_OPTIONS.map((opt) => (
                          <button
                            key={opt.id}
                            onClick={() => updateUiConfig({ chartType: opt.id })}
                            className={cn(
                              "inline-flex h-7 items-center gap-1 rounded-md border px-2 text-[11.5px] transition-colors",
                              draft.uiConfig?.chartType === opt.id
                                ? "border-teal-600 bg-teal-600/10 font-medium text-teal-800 dark:text-teal-300"
                                : "bg-background text-muted-foreground hover:text-foreground",
                            )}
                          >
                            <opt.icon className="h-3 w-3" />
                            {opt.label}
                          </button>
                        ))}
                      </div>
                      <div className="overflow-hidden rounded-lg border bg-white">
                        <iframe
                          key={liveUiHtml}
                          title={draft.name + "-ui"}
                          sandbox="allow-scripts"
                          srcDoc={liveUiHtml}
                          className="h-[250px] w-full border-0"
                        />
                      </div>
                    </TabsContent>
                  )}
                </Tabs>
              </div>
            )}

            {debugResult && (
              <Collapsible open={outputColsOpen} onOpenChange={setOutputColsOpen}>
                <CollapsibleTrigger asChild>
                  <button className="flex w-full items-center gap-1.5 rounded-md border px-3 py-2 text-[12px] font-medium hover:bg-muted/35">
                    {outputColsOpen ? (
                      <ChevronDown className="h-3.5 w-3.5" />
                    ) : (
                      <ChevronRight className="h-3.5 w-3.5" />
                    )}
                    输出字段推断 ({allResultColumns.length})
                  </button>
                </CollapsibleTrigger>
                <CollapsibleContent className="mt-1.5 rounded-md border px-3 py-1.5">
                  <dl className="divide-y font-mono text-[12px]">
                    {allResultColumns.map((col) => (
                      <div key={col.name} className="flex items-center justify-between gap-2 py-1">
                        <dt className="truncate">{col.name}</dt>
                        <dd className="shrink-0 text-muted-foreground">{col.type}</dd>
                      </div>
                    ))}
                  </dl>
                </CollapsibleContent>
              </Collapsible>
            )}

            <div className="min-w-0 space-y-1.5">
              <div className="flex items-center justify-between">
                <span className="text-2xs font-medium text-muted-foreground">YAML 片段预览</span>
                <CopyButton text={yamlSnippet} label="复制" size="xs" />
              </div>
              <CodeEditor value={yamlSnippet} language="yaml" height={180} readOnly wordWrap="off" />
            </div>
          </div>
        </SheetContent>
      </Sheet>
    </div>
  );
}
