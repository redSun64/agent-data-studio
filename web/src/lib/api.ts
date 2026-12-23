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
  createdAt?: string;
  updatedAt?: string;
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
};
