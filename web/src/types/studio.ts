export type ControlPlaneKind = "sqlite" | "postgres";
export type AutonomyPolicy = "review_required" | "safe_auto_apply" | "sandbox_auto";

export type ConnectorKind =
  | "mysql"
  | "postgres"
  | "sqlserver"
  | "oracle"
  | "dm"
  | "kingbase"
  | "oceanbase"
  | "redis"
  | "http"
  | "csv"
  | "duckdb"
  | "s3_parquet"
  | "clickhouse";

export type SqlDialect =
  "duckdb" | "postgres" | "mysql" | "clickhouse" | "sqlserver" | "oracle" | "redis" | "none";

export type SyncMode = "full_overwrite" | "full_append" | "incremental_append" | "incremental_upsert" | "cdc";

export type SchemaEvolutionPolicy = "evolve_columns" | "ignore" | "freeze_alert";
export type DeletePolicy = "soft_delete" | "hard_delete" | "ignore";

export interface ColumnSchema {
  name: string;
  type: string;
  nullable: boolean;
  primaryKey?: boolean;
  comment?: string;
}

export interface TableSchema {
  name: string;
  schema: string;
  rowCountEstimate: number;
  sizeMb: number;
  comment?: string;
  columns: ColumnSchema[];
  sampleRows: Record<string, string | number | boolean | null>[];
}

export interface Connection {
  id: string;
  name: string;
  role: "source" | "destination";
  kind: ConnectorKind;
  dialect: SqlDialect;
  endpointLabel: string;
  database?: string;
  schema?: string;
  status: "connected" | "warning" | "error" | "standby";
  cdcSupported: boolean;
  cdcNote?: string;
  viaBridge?: boolean;
  readOnly?: boolean;
  allowDirectQuery?: boolean;
  allowSync?: boolean;
  separateCdcAccount?: boolean;
  sslMode?: string;
  poolSize?: number;
  queryTimeoutSec?: number;
  sshTunnel?: boolean;
  username?: string;
  sshHost?: string;
  bridgeUrl?: string;
  jdbcDriver?: string;
  httpAuth?: string;
  isDefaultDestination?: boolean;
  tierLabel?: string;
  family?: string;
  purpose?: "direct" | "sync";
  secretRef?: string;
  hasPassword?: boolean;
  statusMessage?: string;
  revision?: number;
  compressionRatio?: string;
  lastCheckedAt: string;
  tables: TableSchema[];
}

export type PipelineScenario = "cdc_database" | "single_table_batch" | "file_import";

export type ColumnTransformKind = "passthrough" | "mask_phone" | "mask_email" | "sha256" | "expr" | "drop";

export interface ColumnMapping {
  sourceColumn: string;
  sourceType: string;
  targetColumn: string;
  targetType: string;
  enabled: boolean;
  transform: ColumnTransformKind;
  expression?: string;
}

export interface StreamMaskRule {
  column: string;
  strategy: "sha256" | "mask_phone" | "mask_email" | "drop";
}

export interface StreamConfig {
  id: string;
  sourceSchema: string;
  sourceTable: string;
  targetTable: string;
  enabled: boolean;
  syncMode: SyncMode;
  cursorField?: string;
  primaryKey?: string;
  whereClause?: string;
  splitKey?: string;
  columnMappings?: ColumnMapping[];
  schemaEvolution: SchemaEvolutionPolicy;
  deletePolicy: DeletePolicy;
  maskRules: StreamMaskRule[];
  checkpointLabel: string;
  lastSyncedAt: string;
  sourceRowCount: number;
  targetRowCount: number;
  lagSeconds: number;
}

export interface PipelineMetricPoint {
  time: string;
  rowsPerSec: number;
  lagMs: number;
}

export interface DlqRecord {
  id: string;
  pipelineId: string;
  streamName: string;
  reason: string;
  rawPayload: string;
  occurredAt: string;
  retries: number;
}

export interface Pipeline {
  replicationUser?: string;
  id: string;
  name: string;
  description: string;
  scenario?: PipelineScenario;
  sourceId: string;
  destinationId: string;
  status: "running" | "idle" | "paused" | "warning" | "draft";
  modeSummary: SyncMode;
  schedule: string;
  microBatchLabel: string;
  revision: number;
  rowsSynced24h: number;
  maxLagSeconds: number;
  dlqCount: number;
  lastRunAt: string;
  transformSnippet: string;
  streams: StreamConfig[];
  metrics: PipelineMetricPoint[];
  createdBy: "human" | "agent";
}

export interface DataAsset {
  description?: string;
  folder?: string;
  id: string;
  name: string;
  schema: string;
  connectionId: string;
  storageEngine: ConnectorKind;
  dialect: SqlDialect;
  origin: "pipeline" | "sql_model" | "direct" | "file";
  pipelineId?: string;
  modelId?: string;
  rowCount: number;
  currentVersion?: number;
  rawSizeMb: number;
  compressedSizeMb: number;
  freshnessLabel: string;
  columns: ColumnSchema[];
  sampleRows: Record<string, string | number | boolean | null>[];
  hasMetaColumns: boolean;
}

export type RunTriggerKind = "schedule" | "manual" | "backfill" | "agent" | "unknown";
export type RunInstanceStatus = "queued" | "running" | "success" | "failed" | "canceled" | "unknown";

export interface RunInstance {
  id: string;
  targetType: "pipeline" | "sql_model" | "workflow" | "import" | "tool" | "release" | "unknown";
  flow?: Flow;
  results?: StepResult[];
  targetId: string;
  targetName: string;
  trigger: RunTriggerKind;
  bizDate: string;
  status: RunInstanceStatus;
  startedAt: string;
  durationMs: number;
  rowsRead: number;
  rowsWritten: number;
  dlqCount: number;
  logExcerpt: string;
  error?: string;
  finishedAt?: string;
  workflowId?: string;
  workflowRevision?: number;
  timezone?: string;
  idempotencyKey?: string;
  retryOf?: string;
  retryCount?: number;
  cancelRequested?: boolean;
  currentStepId?: string;
}

export type SqlTriggerMode = "on_upstream" | "cron" | "manual";

export interface SqlModelParam {
  name: string;
  value: string;
  source: "auto_parsed" | "manual";
}

export interface ModelTest {
  type: "unique" | "not_null";
  column: string;
}

export interface SqlModel {
  id: string;
  timezone?: string;
  name: string;
  description: string;
  folder?: string;
  destinationId: string;
  dialect: SqlDialect;
  materialization: "table" | "view" | "incremental";
  triggerMode?: SqlTriggerMode;
  cron?: string;
  params?: SqlModelParam[];
  upstreamAssetIds: string[];
  sql: string;
  status: "published" | "draft" | "modified";
  lastBuiltAt: string;
  lastDurationMs: number;
  rowCount: number;
  revision: number;
  tests?: ModelTest[];
  publishedAssetId?: string;
  lastBuildId?: string;
  error?: string;
}

export interface SyncFilterVal {
  raw: string;
  kind: "string" | "number" | "bool" | "var";
  value?: unknown;
}

export interface SyncFilterNode {
  type: "group" | "cond";
  op: string;
  children?: SyncFilterNode[];
  column?: string;
  value?: string;
  isVar?: boolean;
  varName?: string;
  values?: SyncFilterVal[];
}

export interface SyncFilterRule {
  version: number;
  mode: "builder" | "expr";
  expr?: string;
  tree?: SyncFilterNode;
  hasBizDatePlaceholder?: boolean;
  columns?: string[];
}

export interface SyncJobDef {
  id: string;
  workspaceId?: string;
  connectionId: string;
  name: string;
  description: string;
  sourceSchema: string;
  sourceTable: string;
  targetTable: string;
  primaryKey: string;
  cursorField: string;
  mode: "full" | "incremental";
  storageMode: "local" | "s3";
  whereClause?: string;
  whereClauseLegacy?: string;
  filterRule?: SyncFilterRule | null;
  filterStatus?: "none" | "active" | "legacy_pending";
  filterChangePolicy?: "keep" | "reset" | "backfill";
  columnMappings?: ColumnMapping[];
  s3Endpoint?: string;
  s3Bucket?: string;
  s3Prefix?: string;
  s3Region?: string;
  s3PathStyle?: boolean;
  s3AccessRef?: string;
  s3SecretRef?: string;
  status: string;
  lastRunAt: string;
  lastError: string;
  confirmedWatermark: string;
  currentAssetId: string;
  rowsSynced24h?: number;
  lastDurationMs?: number;
  failedBatchCount?: number;
  revision: number;
}

export interface SyncBatchDef {
  id: string;
  jobId: string;
  runKey: string;
  status: string;
  stage?: string;
  progressRows?: number;
  durationMs?: number;
  startedAt?: string;
  finishedAt?: string;
  stagingPath: string;
  storageMode: string;
  files: { path?: string; key?: string; sizeBytes: number }[];
  manifestPath: string;
  watermarkStart: string;
  watermarkEnd: string;
  rowCount: number;
  assetVersionId?: string;
  ducklakeSnapshotId?: number;
  dltStatePath: string;
  logText: string;
  error: string;
  createdAt: string;
  updatedAt: string;
}

export interface SyncProgressEvent {
  jobId: string;
  runKey: string;
  stage: string;
  status: string;
  rows: number;
  durationMs: number;
  message: string;
}

export interface ModelDiagnostic {
  uniqueId?: string;
  resource?: string;
  kind?: string;
  status?: string;
  message?: string;
  file?: string;
}

export interface ModelBuildDef {
  id: string;
  modelId: string;
  runKey: string;
  status: string;
  exitCode: number;
  startedAt: string;
  finishedAt?: string;
  durationMs: number;
  logText: string;
  compiledSql: string;
  error?: string;
  candidateDir?: string;
  outputFiles: string[];
  inputVersions: Record<string, string>;
  publishedVersionIds: Record<string, string>;
  publishedAt?: string;
}

export interface ToolParam {
  name: string;
  type: "string" | "number" | "boolean" | "date";
  required: boolean;
  defaultValue: string;
  description: string;
}

export interface ToolOutputConfig {
  maxRows?: number;
  uiMaxRows?: number;
  selectedFields?: string[];
  includeStructured?: boolean;
  summaryMode?: "full" | "compact";
  includeQuery?: boolean;
}

export interface ToolDef {
  id: string;
  name: string;
  description: string;
  sourceMode: "direct" | "warehouse" | "http" | "redis";
  connectionId: string;
  dialect: SqlDialect;
  kind: "sql" | "http" | "redis";
  content: string;
  params: ToolParam[];
  hasApp: boolean;
  appUri?: string;
  outputConfig?: ToolOutputConfig;
  uiConfig?: McpAppVisualConfig;
  readOnlyGuard?: boolean;
  status: "published" | "draft" | "modified";
  revision: number;
  callsToday: number;
  avgLatencyMs: number;
  createdBy: "human" | "agent";
}

export type AppChartType = "row" | "bar" | "line" | "pie" | "funnel" | "kpi" | "progress" | "table";
export type AppAggKind = "sum" | "avg" | "count" | "raw";
export type AppValueFormat = "plain" | "number" | "currency" | "percent";
export type AppPaletteKey = "teal" | "blue" | "emerald" | "slate";

export interface McpAppVisualConfig {
  chartType: AppChartType;
  sourceAssetId?: string;
  xField: string;
  yField: string;
  agg: AppAggKind;
  sort: "desc" | "asc" | "none";
  limit: number;
  format: AppValueFormat;
  palette: AppPaletteKey;
  title: string;
  showTitle: boolean;
  showValues: boolean;
  subLabel?: string;
}

export interface McpAppAsset {
  id: string;
  name: string;
  uri: string;
  description: string;
  mimeType: string;
  csp: string;
  permissions: string;
  prefersBorder: boolean;
  isPrebuilt?: boolean;
  mode?: "visual" | "html";
  visual?: McpAppVisualConfig;
  html: string;
  updatedAt: string;
}

export interface PrebuiltToolOption {
  key: string;
  sourceKind: ConnectorKind;
  name: string;
  description: string;
  readOnly: boolean;
  /** 执行 SQL 的预置工具：展示所属分析数据源的落库库名 */
  requiresDatabase?: boolean;
}

export interface EndpointToken {
  id: string;
  label: string;
  prefix: string;
  createdAt: string;
  lastUsedAt: string;
  revoked: boolean;
}

export interface EndpointDef {
  id: string;
  slug: string;
  name: string;
  description: string;
  authMode: "token" | "none";
  toolIds: string[];
  /** 连接级预置工具键：`<connectionId>::<baseKey>` */
  prebuiltToolKeys: string[];
  appIds: string[];
  tokens: EndpointToken[];
  callsToday: number;
  avgLatencyMs: number;
  publishedVersion: string;
}

export interface ReleaseDef {
  snapshot?: { tools: ToolDef[]; endpoints: EndpointDef[]; apps: McpAppAsset[] };
  id: string;
  version: string;
  summary: string;
  author: string;
  createdAt: string;
  toolCount: number;
  endpointCount: number;
  isCurrent: boolean;
}

export interface ChangeRequest {
  id: string;
  targetId?: string;
  baseRevision?: number;
  yamlBefore: string;
  yamlAfter: string;
  title: string;
  summary: string;
  agentName: string;
  targetType: "pipeline" | "tool" | "model" | "endpoint" | "workflow" | "yaml";
  action: "create" | "update" | "delete";
  risk: "low" | "medium" | "high";
  status: "pending" | "approved" | "rejected";
  createdAt: string;
  validationPassed: boolean;
  validationNotes: string[];
  dryRunReport: {
    label: string;
    value: string;
  }[];
  applyKind?: "add_refund_stream" | "add_ch_tool" | "add_simulated_tool";
}

export interface AuditEvent {
  id: string;
  category: "sync" | "cdc" | "mcp" | "admin" | "run";
  level: "info" | "warn" | "error";
  actor: string;
  action: string;
  target: string;
  durationMs?: number;
  detail: string;
  timestamp: string;
}

export interface WorkspaceApiKey {
  id: string;
  label: string;
  prefix: string;
  scopes: string[];
  createdAt: string;
  lastUsedAt: string;
  revoked: boolean;
}

export type StepKind = "sync" | "ready" | "model" | "check" | "query";
export interface Step {
  id: string;
  kind: StepKind;
  ref: string;
  taskId?: string;
  label: string;
  parents: string[];
  x: number;
  y: number;
  min?: number;
  sql?: string;
  outputName?: string;
  autoParseDeps?: boolean;
  autoParents?: string[];
  ignoredAutoDeps?: string[];
  externalDeps?: string[];
  dependsOnPrev?: boolean;
}
export interface Flow {
  id: string;
  workspaceId?: string;
  name: string;
  description?: string;
  steps: Step[];
  time: string;
  cron?: string;
  timezone?: string;
  bizDateOffsetDays?: number;
  publishedCron?: string;
  publishedTime?: string;
  publishedTimezone?: string;
  publishedBizDateOffsetDays?: number;
  scheduleRevision?: number;
  status?: string;
  revision: number;
  draftRevision?: number;
  publishedRevision?: number;
  publishedAt?: string;
  hasUnpublishedDraft?: boolean;
  enabled: boolean;
  createdBy?: string;
  lastRunAt?: string;
  createdAt?: string;
  updatedAt?: string;
}
export interface StepResult {
  id: string;
  status: "success" | "failed" | "waiting" | "reused";
  detail: string;
  ms: number;
}
export type ExternalEngineKind =
  | "flink"
  | "spark"
  | "clickhouse"
  | "s3_parquet"
  | "postgres"
  | "dbt"
  | "dagster"
  | "custom";

export interface ExternalEngineConfig {
  id: string;
  name: string;
  kind: ExternalEngineKind;
  category: "compute" | "storage" | "orchestrator";
  endpoint: string;
  description: string;
  enabled: boolean;
  status: "connected" | "standby" | "warning";
  authRef?: string;
  paramsYaml?: string;
  lastCheckedAt: string;
}

export interface DuckdbStorageConfig {
  mode: "local" | "s3";
  localPath: string;
  parquetDir: string;
  s3Endpoint?: string;
  s3BucketPrefix?: string;
  s3Region?: string;
  s3PathStyle?: boolean;
  s3AuthRef?: string;
}

export interface Workspace {
  flows?: Flow[];
  queries?: { id?: string; name: string; sql: string; connectionId: string }[];
  schedules?: Record<string, { time: string; enabled: boolean }>;
  assetFolders?: string[];
  ducklakeEnabled?: boolean;
  ducklakeCatalogId?: string;
  ducklakeLastError?: string;
  duckdbStorage?: DuckdbStorageConfig;
  externalEngines?: ExternalEngineConfig[];
  id: string;
  slug: string;
  name: string;
  description: string;
  controlPlane: ControlPlaneKind;
  autonomyPolicy: AutonomyPolicy;
  connections: Connection[];
  pipelines: Pipeline[];
  runInstances: RunInstance[];
  dlqRecords: DlqRecord[];
  assets: DataAsset[];
  models: SqlModel[];
  tools: ToolDef[];
  apps: McpAppAsset[];
  endpoints: EndpointDef[];
  releases: ReleaseDef[];
  changeRequests: ChangeRequest[];
  auditEvents: AuditEvent[];
  apiKeys: WorkspaceApiKey[];
  syncJobs?: SyncJobDef[];
}

export type NavPageId =
  | "sql"
  | "flows"
  | "runs"
  | "schedule"
  | "settings"
  | "import"
  | "overview"
  | "connections"
  | "pipelines"
  | "assets"
  | "catalog"
  | "models"
  | "tools"
  | "apps"
  | "endpoints"
  | "yaml"
  | "agent"
  | "logs";
