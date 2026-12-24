import { useEffect, useMemo, useRef, useState } from "react";
import { CheckCircle2, Download, FileArchive, FileCode2, Upload } from "lucide-react";
import { toast } from "sonner";
import YAML from "yaml";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Tabs, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { CodeEditor } from "@/components/code-editor";
import { CopyButton, PageHeader } from "@/components/studio-bits";
import { useStudio } from "@/lib/store";
import { api } from "@/lib/api";

type SectionKey = "all" | "sources" | "pipelines" | "models" | "tools" | "endpoints";

export function YamlPage() {
  const { workspace, production, refreshWorkspace } = useStudio();
  const [section, setSection] = useState<SectionKey>("all");
  const [previewOk, setPreviewOk] = useState(false);
  const [validatedText, setValidatedText] = useState<string | null>(null);
  const [report, setReport] = useState<{ notes: string[]; dryRun: { label: string; value: string }[] } | null>(null);
  const [busy, setBusy] = useState(false);
  const [serverYaml, setServerYaml] = useState<string>("");
  const reqSeqRef = useRef(0);

  const generatedYaml = useMemo(() => {
    const connName = (id: string) => workspace.connections.find((c) => c.id === id)?.name || id;

    const fullDoc = {
      apiVersion: "ads.io/v1",
      kind: "WorkspaceBundle",
      metadata: { workspace: workspace.slug, name: workspace.name },
      storage: {
        controlPlane: workspace.controlPlane,
        defaultEngine:
          workspace.connections.find((c) => c.role === "destination" && c.isDefaultDestination)?.name ||
          "local_duckdb",
        duckdb: workspace.duckdbStorage ?? {
          mode: "local",
          localPath:
            workspace.connections.find((c) => c.role === "destination" && c.kind === "duckdb")
              ?.endpointLabel || `/data/${workspace.slug}/warehouse.duckdb`,
          parquetDir: `/data/${workspace.slug}/parquet/`,
        },
        externalMedia: (workspace.externalEngines ?? [])
          .filter((e) => e.category === "storage")
          .map((e) => ({
            name: e.name,
            kind: e.kind,
            endpoint: e.endpoint,
            enabled: e.enabled,
            authRef: e.authRef || undefined,
          })),
      },
      agentPolicy: {
        autonomy: workspace.autonomyPolicy,
        controlMcp: `/control-mcp/${workspace.slug}`,
      },
      sources: workspace.connections
        .filter((c) => c.role === "source")
        .map((c) => ({
          name: c.name,
          kind: c.kind,
          dialect: c.dialect,
          endpoint: c.endpointLabel,
          readOnly: true,
          allowDirectQuery: c.allowDirectQuery,
          allowSync: c.allowSync,
          cdcSupported: c.cdcSupported,
          secretRef: `vault://${workspace.slug}/${c.id}`,
        })),
      pipelines: workspace.pipelines.map((p) => ({
        id: p.id,
        name: p.name,
        scenario: p.scenario || (p.modeSummary === "cdc" ? "cdc_database" : "single_table_batch"),
        source: connName(p.sourceId),
        destination: connName(p.destinationId),
        schedule: p.schedule,
        replicationUser: p.replicationUser,
        microBatch: p.microBatchLabel,
        streams: p.streams.map((s) => ({
          source: `${s.sourceSchema}.${s.sourceTable}`,
          target: s.targetTable,
          syncMode: s.syncMode,
          primaryKey: s.primaryKey,
          cursorField: s.cursorField,
          whereClause: s.whereClause || undefined,
          splitKey: s.splitKey || undefined,
          schemaEvolution: s.schemaEvolution,
          deletePolicy: s.deletePolicy,
          columnMappings: s.columnMappings?.length
            ? s.columnMappings.map((m) => ({
                source: m.sourceColumn,
                target: m.targetColumn,
                type: m.targetType,
                transform: m.transform,
                expression: m.expression || undefined,
              }))
            : undefined,
        })),
      })),
      workflows: workspace.flows ?? [],
      schedules: workspace.schedules ?? {},
      models: workspace.models.map((m) => ({
        id: m.id,
        revision: m.revision,
        status: m.status,
        upstreamAssetIds: m.upstreamAssetIds,
        name: m.name,
        destination: connName(m.destinationId),
        dialect: m.dialect,
        materialization: m.materialization,
        triggerMode: m.triggerMode || "on_upstream",
        cron: m.triggerMode === "cron" ? m.cron : undefined,
        params: m.params?.length ? m.params : undefined,
        sql: m.sql,
      })),
      tools: workspace.tools.map((t) => ({
        name: t.name,
        kind: t.kind,
        sourceMode: t.sourceMode,
        source: connName(t.connectionId),
        readOnlyGuard: t.readOnlyGuard !== false,
        description: t.description,
        parameters: t.params.map((p) => ({
          name: p.name,
          type: p.type,
          required: p.required,
          default: p.defaultValue || undefined,
        })),
        statement: t.content,
        appUri: t.hasApp ? t.appUri : undefined,
      })),
      apps: workspace.apps.map((a) => ({
        name: a.name,
        uri: a.uri,
        mimeType: a.mimeType,
        prefersBorder: a.prefersBorder,
        isPrebuilt: a.isPrebuilt ?? false,
      })),
      endpoints: workspace.endpoints.map((ep) => ({
        name: ep.slug,
        url: `/mcp/${workspace.slug}/${ep.slug}`,
        authMode: ep.authMode,
        tools: ep.toolIds.map((id) => workspace.tools.find((t) => t.id === id)?.name || id),
        prebuiltTools: ep.prebuiltToolKeys.map((key) => {
          const [connId, baseKey] = key.split("::");
          const conn = workspace.connections.find((c) => c.id === connId);
          return {
            tool: baseKey,
            connection: conn?.name ?? connId,
            ...(conn?.database ? { database: conn.database } : {}),
          };
        }),
        apps: ep.appIds.map((id) => workspace.apps.find((a) => a.id === id)?.uri || id),
      })),
    };

    if (section === "sources") return YAML.stringify({ apiVersion: "ads.io/v1", sources: fullDoc.sources });
    if (section === "pipelines")
      return YAML.stringify({ apiVersion: "ads.io/v1", pipelines: fullDoc.pipelines });
    if (section === "models") return YAML.stringify({ apiVersion: "ads.io/v1", models: fullDoc.models });
    if (section === "tools")
      return YAML.stringify({ apiVersion: "ads.io/v1", tools: fullDoc.tools, apps: fullDoc.apps });
    if (section === "endpoints")
      return YAML.stringify({ apiVersion: "ads.io/v1", endpoints: fullDoc.endpoints });
    return YAML.stringify(fullDoc);
  }, [workspace, section]);

  const [text, setText] = useState(generatedYaml);

  useEffect(() => {
    if (!production) {
      setText(generatedYaml);
      setPreviewOk(false);
      setReport(null);
    }
  }, [generatedYaml, production, workspace.id]);

  useEffect(() => {
    if (!production) return;
    let stopped = false;
    api
      .getWorkspaceYAML(workspace.id)
      .then((res) => {
        if (stopped) return;
        setText(res.yaml);
        setServerYaml(res.yaml);
        setPreviewOk(false);
        setValidatedText(null);
        setReport(null);
      })
      .catch((e) => toast.error(e instanceof Error ? e.message : String(e)));
    return () => {
      stopped = true;
    };
  }, [production, workspace.id, workspace.slug]);

  const handleTextChange = (next: string) => {
    setText(next);
    if (next !== validatedText) {
      setPreviewOk(false);
      setReport(null);
    }
  };

  const isValidated = previewOk && validatedText === text;

  const handlePreview = async () => {
    const snapshot = text;
    const seq = ++reqSeqRef.current;
    if (production) {
      try {
        const res = await api.validateYAML(workspace.id, snapshot);
        if (seq !== reqSeqRef.current) return;
        const ok = Boolean(res.valid);
        setPreviewOk(ok);
        setValidatedText(ok ? snapshot : null);
        setReport({ notes: res.notes || [], dryRun: res.dryRun || [] });
        toast.success(res.notes?.[0] || "ads.io/v1 资源校验通过");
      } catch (e) {
        if (seq !== reqSeqRef.current) return;
        setPreviewOk(false);
        setValidatedText(null);
        setReport(null);
        toast.error(e instanceof Error ? e.message : String(e));
      }
      return;
    }
    try {
      YAML.parse(snapshot);
      setPreviewOk(true);
      setValidatedText(snapshot);
      toast.success("全平台 YAML Spec 语法与跨模块引用校验通过");
    } catch (e) {
      setPreviewOk(false);
      setValidatedText(null);
      toast.error(`YAML 解析失败：${(e as Error).message}`);
    }
  };

  const handleApply = async () => {
    if (!production) {
      await handlePreview();
      return;
    }
    if (!isValidated) {
      toast.error("文本已变更或尚未校验，请先点击「Preview 校验」");
      return;
    }
    const snapshot = text;
    const seq = ++reqSeqRef.current;
    setBusy(true);
    try {
      const res = await api.applyYAML(workspace.id, { yaml: snapshot });
      if (seq !== reqSeqRef.current) return;
      setPreviewOk(true);
      setValidatedText(snapshot);
      setServerYaml(snapshot);
      setReport({ notes: (res.notes as string[]) || [], dryRun: (res.dryRun as { label: string; value: string }[]) || [] });
      await refreshWorkspace(workspace.id);
      toast.success("YAML 资源已应用并记录审计");
    } catch (e) {
      if (seq !== reqSeqRef.current) return;
      setPreviewOk(false);
      setValidatedText(null);
      toast.error(e instanceof Error ? e.message : String(e));
      await refreshWorkspace(workspace.id).catch(() => undefined);
    } finally {
      setBusy(false);
    }
  };

  const srcCount = workspace.connections.filter((c) => c.role === "source").length;

  return (
    <div className="space-y-5">
      <PageHeader
        title="YAML 配置"
        description={
          production
            ? "正式版 ads.io/v1 资源校验与应用；生产 API 当前仅支持工作流与 SQL 模型资源的声明式变更，其余资源段仅随工作空间只读展示。"
            : "整个 Agent Data Studio 工作空间的统一声明式 Spec（存储介质配置 + Agent 策略 + 数据源 + 同步管道 + SQL 加工 + 工具 + 视图 + 端点），Git 版本化与 Control MCP 共享同一份定义。"
        }
        actions={
          <>
            <CopyButton text={text} label="复制 YAML" size="sm" />
            <Button
              variant="outline"
              size="sm"
              className="gap-1.5"
              onClick={() => {
                const blob = new Blob([text], { type: "application/x-yaml;charset=utf-8" });
                const url = URL.createObjectURL(blob);
                const a = document.createElement("a");
                a.href = url;
                a.download = `${workspace.slug}.${production || section === "all" ? "bundle" : section}.yaml`;
                a.click();
                URL.revokeObjectURL(url);
                toast.success("已下载 YAML 配置文件");
              }}
            >
              <FileArchive className="h-3.5 w-3.5" /> 导出 YAML
            </Button>
            <Button
              variant="outline"
              size="sm"
              className="gap-1.5"
              onClick={async () => {
                const baseline = production ? serverYaml : generatedYaml;
                if (baseline && text !== baseline && !confirm("编辑器中有未提交的修改，确定用最新草稿覆盖当前内容？")) {
                  return;
                }
                if (production) {
                  try {
                    const res = await api.getWorkspaceYAML(workspace.id);
                    setText(res.yaml);
                    setServerYaml(res.yaml);
                    setPreviewOk(false);
                    setValidatedText(null);
                    setReport(null);
                    toast.info("已同步服务端最新 ads.io/v1 草稿");
                  } catch (e) {
                    toast.error(e instanceof Error ? e.message : String(e));
                  }
                  return;
                }
                setText(generatedYaml);
                setPreviewOk(false);
                setValidatedText(null);
                toast.info("已同步最新工作空间草稿");
              }}
            >
              <Download className="h-3.5 w-3.5" /> 同步最新草稿
            </Button>
          </>
        }
      />

      {production && (
        <div className="rounded-lg border border-amber-500/30 bg-amber-500/5 px-3.5 py-2.5 text-[12px] leading-[18px] text-amber-800 dark:text-amber-300">
          生产模式当前仅校验与应用 <span className="font-mono">workflows</span> 与 <span className="font-mono">models</span> 段；
          sources / syncJobs / tools / endpoints 等段落只读展示，不会因应用 YAML 而修改。
        </div>
      )}
      <div className="flex flex-wrap items-center justify-between gap-3">
        {!production && (
          <Tabs value={section} onValueChange={(v) => setSection(v as SectionKey)}>
            <TabsList>
              <TabsTrigger value="all">全部模块</TabsTrigger>
              <TabsTrigger value="sources">数据源 ({srcCount})</TabsTrigger>
              <TabsTrigger value="pipelines">同步管道 ({workspace.pipelines.length})</TabsTrigger>
              <TabsTrigger value="models">SQL 加工 ({workspace.models.length})</TabsTrigger>
              <TabsTrigger value="tools">工具与视图 ({workspace.tools.length})</TabsTrigger>
              <TabsTrigger value="endpoints">端点 ({workspace.endpoints.length})</TabsTrigger>
            </TabsList>
          </Tabs>
        )}

        <div className="flex items-center gap-2">
          <Button variant="outline" size="sm" className="h-8 text-2xs" onClick={() => void handlePreview()} disabled={busy}>
            Preview 校验
          </Button>
          <Button
            size="sm"
            className="h-8 gap-1.5 text-2xs"
            disabled={busy || (production && !isValidated)}
            title={production && !isValidated ? "请先通过 Preview 校验后再应用" : undefined}
            onClick={() => void handleApply()}
          >
            <Upload className="h-3.5 w-3.5" /> {production ? "校验并应用" : "应用至草稿"}
          </Button>
        </div>
      </div>

      <Card>
        <CardHeader className="pb-3">
          <CardTitle className="flex flex-wrap items-center gap-2 font-mono text-sm">
            <FileCode2 className="h-4 w-4" />
            {workspace.slug}.{production || section === "all" ? "bundle" : section}.yaml
            <Badge variant="outline" className="font-mono text-3xs">
              ads.io/v1
            </Badge>
            <Badge variant="secondary" className="font-mono text-3xs">
              duckdb / {workspace.controlPlane}
            </Badge>
          </CardTitle>
          <CardDescription className="text-2xs">
            源库凭据仅保留 <span className="font-mono">vault://</span>{" "}
            占位符，永不导出明文密码；导入只作用于当前工作空间边界。
          </CardDescription>
        </CardHeader>
        <CardContent className="space-y-3">
          {isValidated && (
            <div className="space-y-2 rounded-md border border-emerald-500/25 bg-emerald-500/10 px-3 py-2 text-2xs text-emerald-700 dark:text-emerald-300">
              <div className="flex items-center gap-2">
                <CheckCircle2 className="h-4 w-4 shrink-0" />
                {report?.notes?.[0] || `全链路引用校验通过：${srcCount} 个数据源 · ${workspace.models.length} 个 SQL 加工 · ${workspace.flows?.length ?? 0} 个工作流`}
              </div>
              {report && report.dryRun.length > 0 && (
                <div className="grid max-h-60 gap-1.5 overflow-auto sm:grid-cols-2">
                  {report.dryRun.map((item, idx) => (
                    <div key={`${item.label}-${idx}`} className="rounded border border-emerald-500/20 bg-background/60 px-2 py-1 text-foreground">
                      <span className="text-muted-foreground">{item.label}：</span>
                      <span className="font-mono tabular-nums">{item.value}</span>
                    </div>
                  ))}
                </div>
              )}
            </div>
          )}
          {!isValidated && validatedText !== null && text !== validatedText && (
            <div className="rounded-md border border-amber-500/30 bg-amber-500/5 px-3 py-1.5 text-2xs text-amber-700 dark:text-amber-300">
              内容已修改，上次校验结果已失效，请重新点击「Preview 校验」。
            </div>
          )}
          <CodeEditor value={text} onChange={handleTextChange} language="yaml" height={480} />
        </CardContent>
      </Card>
    </div>
  );
}
