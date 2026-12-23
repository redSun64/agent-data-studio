import YAML from "yaml";
import type { Connection, EndpointDef, Pipeline, SqlModel, ToolDef } from "@/types/studio";

export function toConnectionSpec(conn: Connection): string {
  return YAML.stringify({
    apiVersion: "ads.io/v1",
    kind: "Connection",
    metadata: { name: conn.name, id: conn.id, role: conn.role },
    spec: {
      connector: conn.kind,
      dialect: conn.dialect,
      endpoint: conn.endpointLabel,
      database: conn.database,
      schema: conn.schema,
      readOnly: true,
      allowDirectQuery: conn.allowDirectQuery,
      allowSync: conn.allowSync,
      viaJdbcBridge: conn.viaBridge ?? false,
      cdcCapable: conn.cdcSupported,
      secretRef: conn.secretRef || `vault://workspace/${conn.id}`,
    },
  });
}

export function toPipelineSpec(pipeline: Pipeline, sourceName: string, destName: string): string {
  return YAML.stringify({
    apiVersion: "ads.io/v1",
    kind: "Pipeline",
    metadata: {
      name: pipeline.name,
      id: pipeline.id,
      revision: pipeline.revision,
      scenario: pipeline.scenario || (pipeline.modeSummary === "cdc" ? "cdc_database" : "single_table_batch"),
    },
    spec: {
      source: sourceName,
      destination: destName,
      schedule: pipeline.schedule,
      replicationUser: pipeline.replicationUser,
      microBatch: pipeline.microBatchLabel,
      transform: pipeline.transformSnippet
        ? { engine: "bloblang", script: pipeline.transformSnippet }
        : undefined,
      streams: pipeline.streams
        .filter((s) => s.enabled)
        .map((s) => ({
          source: `${s.sourceSchema}.${s.sourceTable}`,
          target: s.targetTable,
          syncMode: s.syncMode,
          cursorField: s.cursorField,
          primaryKey: s.primaryKey,
          whereClause: s.whereClause || undefined,
          splitKey: s.splitKey || undefined,
          schemaEvolution: s.schemaEvolution,
          deletePolicy: s.deletePolicy,
          columnMappings: s.columnMappings?.length
            ? s.columnMappings.map((m) => ({
                source: `${m.sourceColumn} (${m.sourceType})`,
                target: `${m.targetColumn} (${m.targetType})`,
                enabled: m.enabled,
                transform: m.transform,
                expression: m.expression || undefined,
              }))
            : undefined,
          masking: s.maskRules.length ? s.maskRules : undefined,
        })),
    },
  });
}

export function toModelSpec(model: SqlModel, destName: string): string {
  return YAML.stringify({
    apiVersion: "ads.io/v1",
    kind: "SqlModel",
    metadata: { name: model.name, id: model.id, revision: model.revision },
    spec: {
      destination: destName,
      dialect: model.dialect,
      materialization: model.materialization,
      triggerMode: model.triggerMode || "on_upstream",
      cron: model.triggerMode === "cron" ? model.cron : undefined,
      params: model.params?.length
        ? model.params.map((p) => ({ name: p.name, value: p.value, source: p.source }))
        : undefined,
      upstream: model.upstreamAssetIds,
      sql: model.sql,
    },
  });
}

export function toToolSpec(tool: ToolDef, connName: string): string {
  return YAML.stringify({
    apiVersion: "ads.io/v1",
    kind: "Tool",
    metadata: { name: tool.name, id: tool.id, revision: tool.revision, sourceMode: tool.sourceMode },
    spec: {
      description: tool.description,
      connection: connName,
      dialect: tool.dialect,
      type: tool.kind,
      parameters: tool.params.map((p) => ({
        name: p.name,
        type: p.type,
        required: p.required,
        default: p.defaultValue || undefined,
        description: p.description,
      })),
      query: tool.content,
      appResource: tool.hasApp ? tool.appUri : undefined,
    },
  });
}

export function toEndpointSpec(ep: EndpointDef, wsSlug: string, toolNames: string[]): string {
  return YAML.stringify({
    apiVersion: "ads.io/v1",
    kind: "McpEndpoint",
    metadata: { name: ep.slug, workspace: wsSlug },
    spec: {
      url: `/mcp/${wsSlug}/${ep.slug}`,
      authMode: ep.authMode,
      tools: toolNames,
      publishedVersion: ep.publishedVersion,
    },
  });
}
