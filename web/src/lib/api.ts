import type { ColumnMapping } from "@/types/studio";

const API_BASE = "/api";

let accessToken = "";
export function setAccessToken(token: string) {
  accessToken = token;
}
export function restoreAccessToken() {
  try {
    accessToken = sessionStorage.getItem("ads:admin-token") || localStorage.getItem("ads:admin-token") || "";
  } catch {
    // The in-memory token works even if the browser blocks storage.
  }
}
export function rememberAccessToken() {
  try {
    if (accessToken) sessionStorage.setItem("ads:admin-token", accessToken);
    else sessionStorage.removeItem("ads:admin-token");
    localStorage.removeItem("ads:admin-token");
  } catch {
    // No persistent storage required.
  }
}

let productionMode = false;
export function setProductionMode(v: boolean) {
  productionMode = v;
}
export function isProduction() {
  return productionMode;
}

export interface ApiErrorPayload {
  error?: { code?: string; message?: string };
}

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  const headers = new Headers(init.headers);
  if (init.body && !(init.body instanceof FormData) && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }
  if (accessToken && !headers.has("Authorization")) headers.set("Authorization", `Bearer ${accessToken}`);
  const resp = await fetch(API_BASE + path, { ...init, headers });
  const text = await resp.text();
  let data: unknown = undefined;
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = undefined;
    }
  }
  if (!resp.ok) {
    const payload = data as ApiErrorPayload | undefined;
    const message = payload?.error?.message || text || `请求失败 (${resp.status})`;
    const err = new Error(message) as Error & { code?: string; status?: number };
    err.code = payload?.error?.code;
    err.status = resp.status;
    throw err;
  }
  return data as T;
}

export interface BackendWorkspaceSummary {
  id: string;
  slug: string;
  name: string;
  description: string;
  controlPlane: string;
  autonomyPolicy: string;
  assetFolders?: string[];
  ducklakeEnabled?: boolean;
  ducklakeCatalogId?: string;
  ducklakeLastError?: string;
  createdAt?: string;
  updatedAt?: string;
}

export interface DuckLakeStatus {
  enabled: boolean;
  catalogId: string;
  catalogPath: string;
  dataPath: string;
  blocked: boolean;
  blockedReason: string;
  pendingPublications: number;
  faultInjectionEnabled: boolean;
  publications: Record<string, unknown>[];
}

export interface CDCJob {
  id: string;
  workspaceId: string;
  connectionId: string;
  name: string;
  description?: string;
  sourceSchema: string;
  sourceTable: string;
  targetSchema: string;
  targetTable: string;
  primaryKeys: string[];
  columns?: { name: string; type: string; nullable?: boolean }[];
  columnMappings?: ColumnMapping[];
  status: string;
  slotName?: string;
  publicationName?: string;
  persistedPosition: string;
  appliedPosition: string;
  publishedPosition: string;
  currentAssetId: string;
  currentVersionId: string;
  confirmedBatchKey: string;
  lastError: string;
  lastRunAt: string;
}

export interface CDCBatch {
  id: string;
  batchKey: string;
  mode: string;
  positionStart: string;
  positionEnd: string;
  rowCount: number;
  deleteCount: number;
  status: string;
  snapshotId?: number;
  error?: string;
  createdAt?: string;
}

export const api = {
  health: () => request<{ status: string; mode: string; version: string; commit: string }>("/health"),
  listWorkspaces: () => request<{ workspaces: BackendWorkspaceSummary[] }>("/workspaces"),
  createWorkspace: (input: { slug: string; name: string; description?: string }) =>
    request<BackendWorkspaceSummary>("/workspaces", { method: "POST", body: JSON.stringify(input) }),
  getWorkspace: (ws: string) => request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}`),
  patchWorkspace: (ws: string, input: Record<string, unknown>) =>
    request<BackendWorkspaceSummary>(`/workspaces/${encodeURIComponent(ws)}`, {
      method: "PATCH",
      body: JSON.stringify(input),
    }),
  renameAssetFolder: (ws: string, from: string, to: string) =>
    request<BackendWorkspaceSummary>(`/workspaces/${encodeURIComponent(ws)}/folders/rename`, {
      method: "POST",
      body: JSON.stringify({ from, to }),
    }),
  deleteAssetFolder: (ws: string, name: string) =>
    request<BackendWorkspaceSummary>(`/workspaces/${encodeURIComponent(ws)}/folders/delete`, {
      method: "POST",
      body: JSON.stringify({ name }),
    }),

  previewImport: (ws: string, file: File) => {
    const form = new FormData();
    form.append("file", file, file.name);
    return request<{
      fileName: string;
      sheets: {
        name: string;
        headers: string[];
        columns: { name: string; type: string; nullable?: boolean }[];
        rows: Record<string, string | number | boolean | null>[];
        rowCount: number;
        columnCount: number;
      }[];
    }>(`/workspaces/${encodeURIComponent(ws)}/import/preview`, { method: "POST", body: form });
  },
  importFile: (ws: string, form: FormData) =>
    request<{ asset: Record<string, unknown>; version: Record<string, unknown> }>(
      `/workspaces/${encodeURIComponent(ws)}/import`,
      { method: "POST", body: form },
    ),
  query: (
    ws: string,
    sql: string,
    bindings: Record<string, string | number> = {},
    connectionId?: string,
  ) =>
    request<{
      columns: { name: string; type: string; nullable: boolean }[];
      rows: Record<string, string | number | boolean | null>[];
      inputs: string[];
      rowCount: number;
      durationMs: number;
    }>(`/workspaces/${encodeURIComponent(ws)}/query`, {
      method: "POST",
      body: JSON.stringify({ sql, bindings, connectionId }),
    }),

  createTool: (ws: string, tool: unknown) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/tools`, {
      method: "POST",
      body: JSON.stringify(tool),
    }),
  updateTool: (ws: string, id: string, tool: unknown) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/tools/${encodeURIComponent(id)}`, {
      method: "PATCH",
      body: JSON.stringify(tool),
    }),
  deleteTool: (ws: string, id: string) =>
    request<{ deleted: boolean }>(`/workspaces/${encodeURIComponent(ws)}/tools/${encodeURIComponent(id)}`, {
      method: "DELETE",
    }),
  debugTool: (ws: string, tool: unknown, input: Record<string, unknown>) =>
    request<{
      columns: { name: string; type: string; nullable: boolean }[];
      rows: Record<string, string | number | boolean | null>[];
      inputs: string[];
      rowCount: number;
      latencyMs: number;
      renderedSql: string;
      sql: string;
      bindings: Record<string, unknown>;
      hits: number;
      total: number;
      truncated: boolean;
    }>(`/workspaces/${encodeURIComponent(ws)}/tools/debug`, {
      method: "POST",
      body: JSON.stringify({ tool, input }),
    }),

  createEndpoint: (ws: string, endpoint: unknown) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/endpoints`, {
      method: "POST",
      body: JSON.stringify(endpoint),
    }),
  updateEndpoint: (ws: string, id: string, patch: Record<string, unknown>) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/endpoints/${encodeURIComponent(id)}`, {
      method: "PATCH",
      body: JSON.stringify(patch),
    }),
  deleteEndpoint: (ws: string, id: string) =>
    request<{ deleted: boolean }>(`/workspaces/${encodeURIComponent(ws)}/endpoints/${encodeURIComponent(id)}`, {
      method: "DELETE",
    }),
  issueEndpointToken: (ws: string, endpointId: string, label: string) =>
    request<{ token: string; endpointToken: Record<string, unknown>; note: string }>(
      `/workspaces/${encodeURIComponent(ws)}/endpoints/${encodeURIComponent(endpointId)}/tokens`,
      { method: "POST", body: JSON.stringify({ label }) },
    ),
  revokeEndpointToken: (ws: string, endpointId: string, tokenId: string) =>
    request<{ revoked: boolean }>(
      `/workspaces/${encodeURIComponent(ws)}/endpoints/${encodeURIComponent(endpointId)}/tokens/${encodeURIComponent(tokenId)}`,
      { method: "DELETE" },
    ),
  publishRelease: (ws: string, summary: string) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/releases`, {
      method: "POST",
      body: JSON.stringify({ summary }),
    }),
  rollbackRelease: (ws: string, releaseId: string) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/releases/${encodeURIComponent(releaseId)}/rollback`, {
      method: "POST",
    }),
  patchAsset: (ws: string, assetId: string, patch: { description?: string; folder?: string }) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/assets/${encodeURIComponent(assetId)}`, {
      method: "PATCH",
      body: JSON.stringify(patch),
    }),

  listConnections: (ws: string) =>
    request<{ connections: Record<string, unknown>[] }>(`/workspaces/${encodeURIComponent(ws)}/connections`),
  createConnection: (ws: string, conn: unknown) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/connections`, {
      method: "POST",
      body: JSON.stringify(conn),
    }),
  updateConnection: (ws: string, id: string, conn: unknown) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/connections/${encodeURIComponent(id)}`, {
      method: "PATCH",
      body: JSON.stringify(conn),
    }),
  deleteConnection: (ws: string, id: string) =>
    request<{ deleted: boolean }>(`/workspaces/${encodeURIComponent(ws)}/connections/${encodeURIComponent(id)}`, { method: "DELETE" }),
  testConnection: (ws: string, conn: unknown) =>
    request<{ ok: boolean; message: string; tables: Record<string, unknown>[] }>(
      `/workspaces/${encodeURIComponent(ws)}/connections/test`,
      { method: "POST", body: JSON.stringify(conn) },
    ),
  testSavedConnection: (ws: string, id: string) =>
    request<{ ok: boolean; message: string; connection: Record<string, unknown>; tables: Record<string, unknown>[] }>(
      `/workspaces/${encodeURIComponent(ws)}/connections/${encodeURIComponent(id)}/test`,
      { method: "POST" },
    ),

  listSyncJobs: (ws: string) =>
    request<{ syncJobs: Record<string, unknown>[] }>(`/workspaces/${encodeURIComponent(ws)}/sync-jobs`),
  createSyncJob: (ws: string, job: unknown) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/sync-jobs`, {
      method: "POST",
      body: JSON.stringify(job),
    }),
  updateSyncJob: (ws: string, id: string, job: unknown) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/sync-jobs/${encodeURIComponent(id)}`, {
      method: "PATCH",
      body: JSON.stringify(job),
    }),
  deleteSyncJob: (ws: string, id: string) =>
    request<{ deleted: boolean }>(`/workspaces/${encodeURIComponent(ws)}/sync-jobs/${encodeURIComponent(id)}`, { method: "DELETE" }),
  runSyncJob: (ws: string, id: string, runKey?: string, asyncMode = false, bizDate?: string, timezone?: string) =>
    request<{ accepted?: boolean; jobId?: string; job?: Record<string, unknown>; batch?: Record<string, unknown>; asset?: Record<string, unknown>; version?: Record<string, unknown>; reused?: boolean }>(
      `/workspaces/${encodeURIComponent(ws)}/sync-jobs/${encodeURIComponent(id)}/run${asyncMode ? "?async=1" : ""}`,
      { method: "POST", body: JSON.stringify({ runKey: runKey || undefined, bizDate: bizDate || undefined, timezone: timezone || undefined }) },
    ),
  previewSyncFilter: (
    ws: string,
    payload: {
      connectionId: string;
      sourceSchema: string;
      sourceTable: string;
      filterRule?: unknown;
      whereClause?: string;
      bizDate?: string;
      timezone?: string;
      previewMode?: "filter_only" | "effective";
      cursorField?: string;
      watermark?: string;
      limit?: number;
    },
  ) =>
    request<{
      columns: { name: string; type: string; nullable: boolean }[];
      rows: Record<string, unknown>[];
      maskedSql: string;
      rowCount: number;
      limit: number;
      elapsedMs: number;
      previewMode?: string;
      runContext: { bizDate: string; bizDateCompact: string; bizStart: string; bizEnd: string; timezone: string };
    }>(`/workspaces/${encodeURIComponent(ws)}/sync-jobs/preview-filter`, {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  confirmLegacySyncFilter: (ws: string, id: string, action: "enable" | "discard") =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/sync-jobs/${encodeURIComponent(id)}/confirm-legacy-filter`, {
      method: "POST",
      body: JSON.stringify({ action }),
    }),
  cancelSyncJob: (ws: string, id: string) =>
    request<{ canceled: boolean; jobId: string; message: string }>(
      `/workspaces/${encodeURIComponent(ws)}/sync-jobs/${encodeURIComponent(id)}/cancel`,
      { method: "POST" },
    ),
  resetSyncJobState: (ws: string, id: string) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/sync-jobs/${encodeURIComponent(id)}/reset-state`, {
      method: "POST",
    }),
  listSyncBatches: (ws: string, jobId: string) =>
    request<{ batches: Record<string, unknown>[] }>(
      `/workspaces/${encodeURIComponent(ws)}/sync-jobs/${encodeURIComponent(jobId)}/batches`,
    ),
  getSyncBatchLog: (ws: string, jobId: string, batchId: string) =>
    request<{ batchId: string; runKey: string; logText: string; error: string; stage: string; status: string }>(
      `/workspaces/${encodeURIComponent(ws)}/sync-jobs/${encodeURIComponent(jobId)}/batches/${encodeURIComponent(batchId)}/log`,
    ),
  listSavedQueries: (ws: string) =>
    request<{ queries: { id: string; name: string; sql: string; connectionId: string }[] }>(
      `/workspaces/${encodeURIComponent(ws)}/saved-queries`,
    ),
  saveQuery: (ws: string, q: { name: string; sql: string; connectionId?: string }) =>
    request<{ id: string; name: string; sql: string; connectionId: string }>(
      `/workspaces/${encodeURIComponent(ws)}/saved-queries`,
      { method: "POST", body: JSON.stringify(q) },
    ),
  deleteSavedQuery: (ws: string, queryId: string) =>
    request<{ deleted: boolean }>(
      `/workspaces/${encodeURIComponent(ws)}/saved-queries/${encodeURIComponent(queryId)}`,
      { method: "DELETE" },
    ),

  listModels: (ws: string) =>
    request<{ models: Record<string, unknown>[] }>(`/workspaces/${encodeURIComponent(ws)}/models`),
  createModel: (ws: string, model: unknown) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/models`, {
      method: "POST",
      body: JSON.stringify(model),
    }),
  updateModel: (ws: string, id: string, model: unknown) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/models/${encodeURIComponent(id)}`, {
      method: "PATCH",
      body: JSON.stringify(model),
    }),
  deleteModel: (ws: string, id: string) =>
    request<{ deleted: boolean }>(`/workspaces/${encodeURIComponent(ws)}/models/${encodeURIComponent(id)}`, { method: "DELETE" }),
  previewModel: (ws: string, req: unknown) =>
    request<{
      columns: { name: string; type: string; nullable: boolean }[];
      rows: Record<string, string | number | boolean | null>[];
      inputs: string[];
      rowCount: number;
      durationMs: number;
      truncated?: boolean;
      compiledSql?: string;
    }>(`/workspaces/${encodeURIComponent(ws)}/models/preview`, { method: "POST", body: JSON.stringify(req) }),
  buildModel: (ws: string, id: string, runKey?: string) =>
    request<{ build: Record<string, unknown>; diagnostics: Record<string, unknown>[]; compiledSql: string }>(
      `/workspaces/${encodeURIComponent(ws)}/models/${encodeURIComponent(id)}/build`,
      { method: "POST", body: JSON.stringify({ runKey: runKey || undefined }) },
    ),
  listModelBuilds: (ws: string, modelId?: string) =>
    request<{ builds: Record<string, unknown>[] }>(
      `/workspaces/${encodeURIComponent(ws)}/model-builds${modelId ? `?modelId=${encodeURIComponent(modelId)}` : ""}`,
    ),

  // ---------- Phase 3: workflows, durable runs, YAML, change requests ----------
  listWorkflows: (ws: string) =>
    request<{ workflows: Record<string, unknown>[] }>(`/workspaces/${encodeURIComponent(ws)}/workflows`),
  createWorkflow: (ws: string, workflow: unknown) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/workflows`, {
      method: "POST",
      body: JSON.stringify(workflow),
    }),
  updateWorkflow: (ws: string, id: string, workflow: unknown) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/workflows/${encodeURIComponent(id)}`, {
      method: "PATCH",
      body: JSON.stringify(workflow),
    }),
  deleteWorkflow: (ws: string, id: string) =>
    request<{ deleted: boolean }>(`/workspaces/${encodeURIComponent(ws)}/workflows/${encodeURIComponent(id)}`, { method: "DELETE" }),
  saveWorkflowDraft: (ws: string, id: string, workflow: unknown) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/workflows/${encodeURIComponent(id)}/draft`, {
      method: "POST",
      body: JSON.stringify(workflow),
    }),
  publishWorkflow: (ws: string, id: string, workflow?: unknown) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/workflows/${encodeURIComponent(id)}/publish`, {
      method: "POST",
      body: JSON.stringify(workflow ?? {}),
    }),
  updateWorkflowSchedule: (
    ws: string,
    id: string,
    patch: {
      cron?: string;
      time?: string;
      timezone?: string;
      bizDateOffsetDays?: number;
      enabled?: boolean;
      scheduleRevision?: number;
    },
  ) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/workflows/${encodeURIComponent(id)}/schedule`, {
      method: "PATCH",
      body: JSON.stringify(patch),
    }),
  getImpact: (ws: string, kind: "sync" | "model" | "asset", id: string) =>
    request<{
      kind: string;
      id: string;
      items: { kind: string; id: string; name: string; depth: number; relation: string; paths?: string[][] }[];
      byKind: Record<string, number>;
      counts: { total: number };
      complete: boolean;
      truncated: boolean;
      warnings: string[];
      note: string;
    }>(`/workspaces/${encodeURIComponent(ws)}/impact?kind=${encodeURIComponent(kind)}&id=${encodeURIComponent(id)}`),
  // ---------- P1 Node-level Scheduled Tasks & Instances ----------
  listTasks: (ws: string) =>
    request<{ tasks: Record<string, unknown>[] }>(`/workspaces/${encodeURIComponent(ws)}/tasks`),
  createTask: (ws: string, task: unknown) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/tasks`, {
      method: "POST",
      body: JSON.stringify(task),
    }),
  publishTask: (
    ws: string,
    taskId: string,
    opts?: { expectedScheduleRevision?: number; expectedDraftRevision?: number; idempotencyKey?: string },
  ) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/tasks/${encodeURIComponent(taskId)}/publish`, {
      method: "POST",
      body: JSON.stringify(opts || {}),
    }),
  listCutovers: (ws: string) =>
    request<{ cutovers: { workflowId: string; mode: string; cutoverAt?: string; actor?: string }[] }>(
      `/workspaces/${encodeURIComponent(ws)}/cutovers`,
    ),
  getTaskPublishPreview: (ws: string, taskIds: string[]) =>
    request<{
      taskIds: string[];
      canPublish: boolean;
      conflicts: { taskId?: string; taskName?: string; code?: string; message: string }[];
      items: {
        taskId: string;
        name: string;
        kind: string;
        outputName: string;
        publishedRevision: number;
        draftRevision: number;
        scheduleRevision: number;
        hasDraft: boolean;
        liveCron: string;
        draftCron: string;
        liveTimezone: string;
        draftTimezone: string;
        liveBizOffset: number;
        draftBizOffset: number;
        liveDependencies: number;
        draftDependencies: number;
        depDiff?: {
          added?: { taskId?: string; name?: string; outputName: string; depType: string }[];
          removed?: { taskId?: string; name?: string; outputName: string; depType: string }[];
          replaced?: {
            from: { taskId?: string; name?: string; outputName: string; depType: string };
            to: { taskId?: string; name?: string; outputName: string; depType: string };
          }[];
        };
        scheduleChanged?: boolean;
        depsChanged?: boolean;
        willReplan?: boolean;
        futureInstances?: {
          keep?: { id: string; plannedAtUtc: string; action: string }[];
          replace?: { id: string; plannedAtUtc: string; action: string }[];
          keepCount?: number;
          replaceCount?: number;
          cancelCount?: number;
        };
        enabled: boolean;
        affectedWorkflows: { workflowId: string; workflowName: string; mode: string; enabled: boolean }[];
        sharedConsumers: { taskId: string; name: string; enabled: boolean; publishedRevision?: number }[];
        nextRuns: string[];
        effectiveFrom: string;
      }[];
    }>(
      `/workspaces/${encodeURIComponent(ws)}/task-publish-preview?taskIds=${encodeURIComponent(taskIds.join(","))}`,
    ),
  batchPublishTasks: (
    ws: string,
    payload: {
      taskIds: string[];
      expectedScheduleRevisions?: Record<string, number>;
      expectedDraftRevisions?: Record<string, number>;
      idempotencyKey?: string;
    },
  ) =>
    request<{
      items: { taskId: string; name: string; publishedRevision: number; effectiveFrom: string; status: string }[];
      published: Record<string, unknown>[];
      releaseId?: string;
      dagsterLoadedReleaseId?: string;
      dagsterSyncStatus?: string;
      dagsterSyncError?: string;
      scheduleSyncWarnings?: string[];
      reused?: boolean;
      conflicts?: { taskId?: string; taskName?: string; code?: string; message: string }[];
      error?: { code?: string; message?: string };
    }>(`/workspaces/${encodeURIComponent(ws)}/tasks/batch-publish`, {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  previewTaskRun: (
    ws: string,
    taskIds: string[],
    bizDate?: string,
    mode: "default" | "use_existing" | "with_upstream" = "default",
    logicalPeriod?: string,
  ) => {
    const qs = new URLSearchParams();
    qs.set("taskIds", taskIds.join(","));
    if (bizDate) qs.set("bizDate", bizDate);
    if (logicalPeriod) qs.set("logicalPeriod", logicalPeriod);
    qs.set("mode", mode);
    return request<{
      engine?: string;
      taskIds: string[];
      mode: string;
      bizDate: string;
      logicalPeriod?: string;
      frequency?: string;
      timezone?: string;
      plannedAtUtc?: string;
      plannedAtLocal?: string;
      executionOrder: string[];
      sharedUpstreams: string[];
      missing: unknown[];
      warnings?: string[];
      items: {
        taskId: string;
        name: string;
        kind: string;
        outputName: string;
        role: string;
        plannedAtUtc: string;
        plannedAtLocal?: string;
        logicalPeriod?: string;
        bizDate: string;
        timezone?: string;
        existingInstanceId?: string;
        boundVersionId?: string;
        reused?: boolean;
        waitReason?: string;
        publishedRev: number;
        hasDraft: boolean;
      }[];
    }>(`/workspaces/${encodeURIComponent(ws)}/tasks/run-preview?${qs.toString()}`);
  },
  batchRunTasks: (
    ws: string,
    payload: {
      taskIds: string[];
      bizDate?: string;
      logicalPeriod?: string;
      mode?: "default" | "use_existing" | "with_upstream";
      idempotencyKey?: string;
    },
  ) =>
    request<{
      instances?: Record<string, unknown>[];
      count?: number;
      runIds?: string[];
      dagsterRunId?: string;
      executedTasks?: string[];
      warnings?: string[];
      reused?: boolean;
    }>(
      `/workspaces/${encodeURIComponent(ws)}/tasks/batch-run`,
      { method: "POST", body: JSON.stringify(payload) },
    ),
  trialTask: (
    ws: string,
    payload: { taskId?: string; taskIds?: string[]; bizDate?: string; logicalPeriod?: string; mode?: "single" | "with_upstream" | "flow" },
  ) =>
    request<{
      trialId: string;
      taskId: string;
      taskName: string;
      mode?: string;
      executionOrder?: string[];
      items?: {
        taskId: string;
        taskName: string;
        status: string;
        durationMs: number;
        bizDate?: string;
        logicalPeriod?: string;
        plannedAtUtc?: string;
        outputAssetId?: string;
        outputVersionId?: string;
        rowCount?: number;
        blockedBy?: string;
        error?: string;
        logText?: string;
      }[];
      status: string;
      durationMs: number;
      bizDate: string;
      logicalPeriod?: string;
      plannedAtUtc: string;
      outputAssetId?: string;
      outputVersionId?: string;
      logText?: string;
      error?: string;
      isolated: boolean;
    }>(`/workspaces/${encodeURIComponent(ws)}/tasks/trial`, {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  getTask: (ws: string, taskId: string) =>
    request<{ task: Record<string, unknown>; consumers: Record<string, unknown>[] }>(
      `/workspaces/${encodeURIComponent(ws)}/tasks/${encodeURIComponent(taskId)}`,
    ),
  updateTask: (ws: string, taskId: string, body: Record<string, unknown>) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/tasks/${encodeURIComponent(taskId)}`, {
      method: "PATCH",
      body: JSON.stringify(body),
    }),
  searchTaskOutputs: (ws: string, q = "") =>
    request<{
      outputs: {
        source: "task" | "asset";
        taskId?: string;
        outputId?: string;
        assetId?: string;
        outputName: string;
        name: string;
        kind: string;
        cron?: string;
        enabled?: boolean;
      }[];
    }>(`/workspaces/${encodeURIComponent(ws)}/task-outputs${q ? `?q=${encodeURIComponent(q)}` : ""}`),
  pauseTask: (ws: string, taskId: string, expectedScheduleRevision?: number) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/tasks/${encodeURIComponent(taskId)}/pause`, {
      method: "POST",
      body: JSON.stringify(expectedScheduleRevision ? { expectedScheduleRevision } : {}),
    }),
  resumeTask: (ws: string, taskId: string, expectedScheduleRevision?: number) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/tasks/${encodeURIComponent(taskId)}/resume`, {
      method: "POST",
      body: JSON.stringify(expectedScheduleRevision ? { expectedScheduleRevision } : {}),
    }),
  runTask: (
    ws: string,
    taskId: string,
    bizDate?: string,
    idempotencyKey?: string,
    mode: "default" | "use_existing" | "with_upstream" = "default",
    logicalPeriod?: string,
  ) =>
    request<{
      instance?: Record<string, unknown>;
      created?: boolean;
      reused?: boolean;
      runIds?: string[];
      dagsterRunId?: string;
      warnings?: string[];
    }>(
      `/workspaces/${encodeURIComponent(ws)}/tasks/${encodeURIComponent(taskId)}/run`,
      { method: "POST", body: JSON.stringify({ bizDate, logicalPeriod, idempotencyKey, mode }) },
    ),
  listTaskInstances: (ws: string, params: { taskId?: string; bizDate?: string; status?: string; trigger?: string } = {}) => {
    const qs = new URLSearchParams();
    if (params.taskId) qs.set("taskId", params.taskId);
    if (params.bizDate) qs.set("bizDate", params.bizDate);
    if (params.status && params.status !== "all") qs.set("status", params.status);
    if (params.trigger && params.trigger !== "all") qs.set("trigger", params.trigger);
    const suffix = qs.toString() ? `?${qs.toString()}` : "";
    return request<{ instances: Record<string, unknown>[] }>(`/workspaces/${encodeURIComponent(ws)}/instances${suffix}`);
  },
  getTaskInstanceDAG: (ws: string, instanceId: string, limit = 50) =>
    request<{
      rootId: string;
      nodes: Record<string, unknown>[];
      edges: {
        direction?: "upstream" | "downstream";
        fromInstanceId?: string;
        fromTaskId?: string;
        fromAssetId?: string;
        fromOutputName: string;
        toInstanceId: string;
        depType: string;
        expectedPlannedAtUtc?: string;
        satisfied: boolean;
        boundVersionId?: string;
        reason?: string;
      }[];
      upstreamCount?: number;
      downstreamCount?: number;
      limit?: number;
      truncated?: boolean;
    }>(`/workspaces/${encodeURIComponent(ws)}/instances/${encodeURIComponent(instanceId)}/dag?limit=${limit}`),
  retryTaskInstance: (ws: string, instanceId: string) =>
    request<{ instance: Record<string, unknown> }>(
      `/workspaces/${encodeURIComponent(ws)}/instances/${encodeURIComponent(instanceId)}/retry`,
      { method: "POST" },
    ),
  getDagsterStatus: (ws: string) =>
    request<{
      engine: string;
      enabled: boolean;
      healthy: boolean;
      healthError?: string;
      state?: { activeReleaseId?: string; loadedReleaseId?: string; lastSyncAt?: string; lastSyncError?: string };
      loadedMeta?: { releaseId?: string; loadStatus?: string };
    }>(`/workspaces/${encodeURIComponent(ws)}/dagster/status`),
  getDagsterPlan: (ws: string, params: { taskId?: string; bizDate?: string; lookbackHours?: number; lookaheadHours?: number } = {}) => {
    const qs = new URLSearchParams();
    if (params.taskId) qs.set("taskId", params.taskId);
    if (params.bizDate) qs.set("bizDate", params.bizDate);
    if (params.lookbackHours) qs.set("lookbackHours", String(params.lookbackHours));
    if (params.lookaheadHours) qs.set("lookaheadHours", String(params.lookaheadHours));
    const suffix = qs.toString() ? `?${qs.toString()}` : "";
    return request<{ plans: Record<string, unknown>[]; engine: string }>(`/workspaces/${encodeURIComponent(ws)}/dagster/plan${suffix}`);
  },
  listDagsterReleases: (ws: string) =>
    request<{ releases: Record<string, unknown>[] }>(`/workspaces/${encodeURIComponent(ws)}/dagster/releases`),
  getDagsterRunLogs: (ws: string, runId: string) =>
    request<{ runId: string; events: { type: string; message: string; level: string; timestamp: string; stepKey: string }[] }>(
      `/workspaces/${encodeURIComponent(ws)}/dagster/runs/${encodeURIComponent(runId)}/logs`,
    ),
  retryDagsterRun: (ws: string, runId: string) =>
    request<{ parentRunId: string; dagsterRunId: string }>(
      `/workspaces/${encodeURIComponent(ws)}/dagster/runs/${encodeURIComponent(runId)}/retry`,
      { method: "POST" },
    ),
  getAssetDetail: (ws: string, assetId: string) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/assets/${encodeURIComponent(assetId)}`),
  getDagsterMigrationInventory: (ws: string) =>
    request<{ workflows: Record<string, unknown>[]; tasks: Record<string, unknown>[] }>(
      `/workspaces/${encodeURIComponent(ws)}/dagster/migration-inventory`,
    ),
  getWorkflowShadowDiff: (ws: string, workflowId: string) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/workflows/${encodeURIComponent(workflowId)}/shadow-diff`),
  cutoverWorkflow: (ws: string, workflowId: string, mode: "legacy" | "shadow" | "node") =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/workflows/${encodeURIComponent(workflowId)}/cutover`, {
      method: "POST",
      body: JSON.stringify({ mode }),
    }),
  pauseWorkflow: (ws: string, id: string) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/workflows/${encodeURIComponent(id)}/pause`, {
      method: "POST",
    }),
  getWorkflowPublishPreview: (ws: string, id: string) =>
    request<{
      workflowId: string;
      publishedRevision: number;
      draftRevision: number;
      scheduleChanged: boolean;
      oldCron: string;
      newCron: string;
      timezone: string;
      addedSteps: string[] | null;
      removedSteps: string[] | null;
      modifiedSteps: string[] | null;
      nextRuns: string[] | null;
      conflicts: string[] | null;
      blockers: string[] | null;
      canPublish: boolean;
    }>(`/workspaces/${encodeURIComponent(ws)}/workflows/${encodeURIComponent(id)}/publish-preview`),
  runWorkflow: (
    ws: string,
    id: string,
    req: {
      bizDate?: string;
      timezone?: string;
      trigger?: string;
      idempotencyKey?: string;
      backfillBatchId?: string;
      isTrial?: boolean;
    } = {},
  ) =>
    request<{ run: Record<string, unknown>; created: boolean; reused: boolean }>(
      `/workspaces/${encodeURIComponent(ws)}/workflows/${encodeURIComponent(id)}/run`,
      { method: "POST", body: JSON.stringify(req) },
    ),
  listRuns: (
    ws: string,
    params: { status?: string; targetType?: string; q?: string; limit?: number; offset?: number } = {},
  ) => {
    const qs = new URLSearchParams();
    if (params.status && params.status !== "all") qs.set("status", params.status);
    if (params.targetType && params.targetType !== "all") qs.set("targetType", params.targetType);
    if (params.q?.trim()) qs.set("q", params.q.trim());
    if (params.limit) qs.set("limit", String(params.limit));
    if (params.offset) qs.set("offset", String(params.offset));
    const suffix = qs.toString() ? `?${qs.toString()}` : "";
    return request<{
      runs: Record<string, unknown>[];
      total: number;
      limit: number;
      offset: number;
      hasMore: boolean;
    }>(`/workspaces/${encodeURIComponent(ws)}/runs${suffix}`);
  },
  getRun: (ws: string, runId: string) =>
    request<{ run: Record<string, unknown>; steps: Record<string, unknown>[] }>(
      `/workspaces/${encodeURIComponent(ws)}/runs/${encodeURIComponent(runId)}`,
    ),
  listRunSteps: (ws: string, runId: string) =>
    request<{ steps: Record<string, unknown>[] }>(
      `/workspaces/${encodeURIComponent(ws)}/runs/${encodeURIComponent(runId)}/steps`,
    ),
  listRunLogs: (ws: string, runId: string, after = 0) =>
    request<{ logs: Record<string, unknown>[]; nextAfter: number }>(
      `/workspaces/${encodeURIComponent(ws)}/runs/${encodeURIComponent(runId)}/logs?after=${after}`,
    ),
  cancelRun: (ws: string, runId: string) =>
    request<{ run: Record<string, unknown>; cancelRequested: boolean }>(
      `/workspaces/${encodeURIComponent(ws)}/runs/${encodeURIComponent(runId)}/cancel`,
      { method: "POST" },
    ),
  retryRun: (ws: string, runId: string) =>
    request<{ run: Record<string, unknown> }>(
      `/workspaces/${encodeURIComponent(ws)}/runs/${encodeURIComponent(runId)}/retry`,
      { method: "POST" },
    ),
  listAudit: (ws: string) =>
    request<{ events: Record<string, unknown>[] }>(`/workspaces/${encodeURIComponent(ws)}/audit`),
  listChangeRequests: (ws: string) =>
    request<{ changeRequests: Record<string, unknown>[] }>(`/workspaces/${encodeURIComponent(ws)}/change-requests`),
  createChangeRequest: (ws: string, cr: unknown) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/change-requests`, {
      method: "POST",
      body: JSON.stringify(cr),
    }),
  approveChangeRequest: (ws: string, id: string) =>
    request<{ changeRequest: Record<string, unknown>; applied: Record<string, unknown> }>(
      `/workspaces/${encodeURIComponent(ws)}/change-requests/${encodeURIComponent(id)}/approve`,
      { method: "POST" },
    ),
  rejectChangeRequest: (ws: string, id: string, reason = "") =>
    request<{ changeRequest: Record<string, unknown> }>(
      `/workspaces/${encodeURIComponent(ws)}/change-requests/${encodeURIComponent(id)}/reject`,
      { method: "POST", body: JSON.stringify({ reason }) },
    ),
  getWorkspaceYAML: (ws: string) =>
    request<{ yaml: string; apiVersion: string; kind: string }>(`/workspaces/${encodeURIComponent(ws)}/yaml`),
  validateYAML: (ws: string, yaml: string, baseRevisions?: Record<string, number>) =>
    request<{ valid: boolean; notes: string[]; dryRun: { label: string; value: string }[]; changes?: Record<string, unknown>[] }>(
      `/workspaces/${encodeURIComponent(ws)}/yaml/validate`,
      { method: "POST", body: JSON.stringify({ yaml, baseRevisions }) },
    ),
  applyYAML: (ws: string, req: { yaml: string; baseRevisions?: Record<string, number>; review?: boolean; title?: string; summary?: string }) =>
    request<Record<string, unknown>>(`/workspaces/${encodeURIComponent(ws)}/yaml/apply`, {
      method: "POST",
      body: JSON.stringify(req),
    }),
  issueAPIKey: (ws: string, label: string, scopes: string[]) =>
    request<{ apiKey: Record<string, unknown>; token: string; note: string }>(
      `/workspaces/${encodeURIComponent(ws)}/api-keys`,
      { method: "POST", body: JSON.stringify({ label, scopes }) },
    ),
  revokeAPIKey: (ws: string, keyId: string) =>
    request<{ revoked: boolean }>(`/workspaces/${encodeURIComponent(ws)}/api-keys/${encodeURIComponent(keyId)}`, {
      method: "DELETE",
    }),
  systemInfo: () => request<Record<string, unknown>>("/system/info"),
  ducklakeStatus: (ws: string) =>
    request<DuckLakeStatus>(`/workspaces/${encodeURIComponent(ws)}/ducklake/status`),
  ducklakeRecover: (ws: string) =>
    request<DuckLakeStatus>(`/workspaces/${encodeURIComponent(ws)}/ducklake/recover`, { method: "POST" }),
  ducklakeUnblock: (ws: string, reason = "manual unblock from settings") =>
    request<DuckLakeStatus>(`/workspaces/${encodeURIComponent(ws)}/ducklake/unblock`, {
      method: "POST",
      body: JSON.stringify({ reason }),
    }),
  listCDCJobs: (ws: string) =>
    request<{ cdcJobs: CDCJob[] }>(`/workspaces/${encodeURIComponent(ws)}/cdc-jobs`),
  createCDCJob: (
    ws: string,
    input: {
      name?: string;
      connectionId: string;
      sourceSchema: string;
      sourceTable: string;
      targetTable?: string;
      primaryKeys?: string[];
      columnMappings?: ColumnMapping[];
      start?: boolean;
    },
  ) =>
    request<CDCJob>(`/workspaces/${encodeURIComponent(ws)}/cdc-jobs`, {
      method: "POST",
      body: JSON.stringify(input),
    }),
  startCDCJob: (ws: string, jobId: string) =>
    request<CDCJob>(`/workspaces/${encodeURIComponent(ws)}/cdc-jobs/${encodeURIComponent(jobId)}/start`, {
      method: "POST",
    }),
  stopCDCJob: (ws: string, jobId: string) =>
    request<CDCJob>(`/workspaces/${encodeURIComponent(ws)}/cdc-jobs/${encodeURIComponent(jobId)}/stop`, {
      method: "POST",
    }),
  resetCDCJob: (ws: string, jobId: string) =>
    request<CDCJob>(`/workspaces/${encodeURIComponent(ws)}/cdc-jobs/${encodeURIComponent(jobId)}/reset`, {
      method: "POST",
    }),
  deleteCDCJob: (ws: string, jobId: string) =>
    request<void>(`/workspaces/${encodeURIComponent(ws)}/cdc-jobs/${encodeURIComponent(jobId)}`, {
      method: "DELETE",
    }),
  listCDCBatches: (ws: string, jobId: string) =>
    request<{ batches: CDCBatch[] }>(
      `/workspaces/${encodeURIComponent(ws)}/cdc-jobs/${encodeURIComponent(jobId)}/batches`,
    ),
};

export function eventsUrl(ws: string, after?: number): string {
  const params = new URLSearchParams();
  if (accessToken) params.set("token", accessToken);
  if (after && after > 0) params.set("after", String(after));
  const q = params.toString();
  return `${API_BASE}/workspaces/${encodeURIComponent(ws)}/events${q ? `?${q}` : ""}`;
}
