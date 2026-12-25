import { toast } from "sonner";
import React, { createContext, useCallback, useContext, useEffect, useMemo, useReducer, useRef, useState } from "react";
import { SEED_WORKSPACES } from "@/data/seed";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { api, eventsUrl, setProductionMode, setAccessToken, rememberAccessToken, restoreAccessToken } from "@/lib/api";
import type {
  AutonomyPolicy,
  ChangeRequest,
  Connection,
  ControlPlaneKind,
  EndpointDef,
  McpAppAsset,
  NavPageId,
  Pipeline,
  RunInstance,
  SqlModel,
  ToolDef,
  Workspace,
} from "@/types/studio";

const STORAGE_KEY = "agent-data-studio:prototype:v6";

export interface StudioState {
  focus?: string;
  workspaces: Workspace[];
  activeWorkspaceId: string;
  activePage: NavPageId;
  selectedPipelineId: string | null;
  selectedToolId: string | null;
  toolFilterConnectionId: string;
  changeDrawerOpen: boolean;
}

type Action =
  | { type: "SET_PAGE"; page: NavPageId; focus?: string }
  | { type: "PATCH"; workspaceId: string; changes: Partial<Workspace> }
  | { type: "SET_WORKSPACE"; workspaceId: string }
  | { type: "SET_CHANGE_DRAWER"; open: boolean }
  | { type: "SELECT_PIPELINE"; id: string | null }
  | { type: "SELECT_TOOL"; id: string | null }
  | { type: "SET_TOOL_FILTER_CONN"; connectionId: string }
  | { type: "JUMP_TO_TOOLS_FOR_CONN"; connectionId: string }
  | { type: "CREATE_TOOL_AND_OPEN"; tool: ToolDef }
  | { type: "SET_AUTONOMY_POLICY"; policy: AutonomyPolicy }
  | { type: "ADD_CONNECTION" | "UPDATE_CONNECTION"; connection: Connection }
  | { type: "DELETE_CONNECTION"; id: string }
  | { type: "SET_DEFAULT_DESTINATION"; id: string }
  | { type: "ADD_PIPELINE"; pipeline: Pipeline }
  | { type: "UPDATE_PIPELINE"; pipeline: Pipeline }
  | { type: "TOGGLE_PIPELINE_STATUS"; id: string }
  | { type: "RUN_PIPELINE_SYNC"; id: string }
  | {
      type: "TRIGGER_BACKFILL";
      pipelineId: string;
      streams: string[];
      startDate: string;
      endDate: string;
      concurrency: number;
    }
  | { type: "RERUN_INSTANCE"; instanceId: string }
  | { type: "RESET_STREAM_STATE"; pipelineId: string; streamId: string }
  | { type: "HANDLE_DLQ"; dlqId: string; action: "replay" | "discard" }
  | { type: "SAVE_MODEL"; model: SqlModel; asset: Workspace["assets"][number]; workspaceId: string }
  | { type: "ADD_MODEL"; model: SqlModel }
  | { type: "DELETE_MODEL"; id: string }
  | { type: "UPSERT_TOOL"; tool: ToolDef }
  | { type: "DELETE_TOOL"; id: string }
  | { type: "UPSERT_APP"; app: McpAppAsset }
  | { type: "DELETE_APP"; id: string }
  | { type: "UPSERT_ENDPOINT"; endpoint: EndpointDef }
  | { type: "DELETE_ENDPOINT"; endpointId: string }
  | { type: "SET_ENDPOINT_AUTH"; endpointId: string; authMode: "token" | "none" }
  | { type: "TOGGLE_ENDPOINT_TOOL"; endpointId: string; toolId: string }
  | { type: "TOGGLE_ENDPOINT_PREBUILT"; endpointId: string; key: string }
  | { type: "TOGGLE_ENDPOINT_APP"; endpointId: string; appId: string }
  | { type: "ISSUE_ENDPOINT_TOKEN"; endpointId: string; label: string }
  | { type: "REVOKE_ENDPOINT_TOKEN"; endpointId: string; tokenId: string }
  | { type: "ISSUE_API_KEY"; label: string; scopes: string[] }
  | { type: "REVOKE_API_KEY"; keyId: string }
  | { type: "PUBLISH_RELEASE"; summary: string }
  | { type: "ROLLBACK_RELEASE"; releaseId: string }
  | { type: "REVIEW_CHANGE_REQUEST"; id: string; decision: "approved" | "rejected" }
  | { type: "ADD_CHANGE_REQUEST"; cr: ChangeRequest }
  | { type: "HYDRATE_PRODUCTION"; workspaces: Workspace[]; activeWorkspaceId: string }
  | { type: "REPLACE_WORKSPACE"; workspace: Workspace }
  | { type: "RESET_DEMO" };

function uniqueName(base: string, tools: ToolDef[]) {
  let name = base,
    n = 1;
  while (tools.some((t) => t.name === name)) name = base + "_" + ++n;
  return name;
}
function nowTime(): string {
  const d = new Date();
  return `${String(d.getHours()).padStart(2, "0")}:${String(d.getMinutes()).padStart(2, "0")}:${String(d.getSeconds()).padStart(2, "0")}`;
}

function updateActiveWs(state: StudioState, updater: (ws: Workspace) => Workspace): StudioState {
  return {
    ...state,
    workspaces: state.workspaces.map((ws) => (ws.id === state.activeWorkspaceId ? updater(ws) : ws)),
  };
}

function reducer(state: StudioState, action: Action): StudioState {
  switch (action.type) {
    case "PATCH":
      if (state.activeWorkspaceId !== action.workspaceId) return state;
      return updateActiveWs(state, (w) => ({ ...w, ...action.changes }));
    case "SET_PAGE":
      return {
        ...state,
        activePage: action.page,
        focus: action.focus,
        selectedPipelineId: action.page === "pipelines" ? state.selectedPipelineId : null,
      };
    case "SET_WORKSPACE":
      return {
        ...state,
        activeWorkspaceId: action.workspaceId,
        focus: undefined,
        activePage: "overview",
        changeDrawerOpen: false,
        selectedPipelineId: null,
        selectedToolId: null,
        toolFilterConnectionId: "all",
      };
    case "SET_CHANGE_DRAWER":
      return { ...state, changeDrawerOpen: action.open };
    case "SELECT_PIPELINE":
      return { ...state, selectedPipelineId: action.id };
    case "SELECT_TOOL":
      return { ...state, selectedToolId: action.id };
    case "SET_TOOL_FILTER_CONN":
      return { ...state, toolFilterConnectionId: action.connectionId };
    case "JUMP_TO_TOOLS_FOR_CONN": {
      const ws = state.workspaces.find((w) => w.id === state.activeWorkspaceId);
      const firstTool = ws?.tools.find((t) => t.connectionId === action.connectionId);
      return {
        ...state,
        activePage: "tools",
        toolFilterConnectionId: action.connectionId,
        selectedToolId: firstTool?.id || null,
      };
    }
    case "CREATE_TOOL_AND_OPEN":
      return {
        ...updateActiveWs(state, (ws) => ({
          ...ws,
          tools: [{ ...action.tool, name: uniqueName(action.tool.name, ws.tools) }, ...ws.tools],
          auditEvents: [
            {
              id: `ev-${Date.now()}`,
              category: "admin",
              level: "info",
              actor: "demo-user",
              action: "create_tool_draft",
              target: action.tool.name,
              detail: `快速新建工具草稿 (${action.tool.sourceMode} / ${action.tool.dialect})`,
              timestamp: nowTime(),
            },
            ...ws.auditEvents,
          ],
        })),
        activePage: "tools",
        toolFilterConnectionId: action.tool.connectionId,
        selectedToolId: action.tool.id,
        focus: undefined,
      };
    case "SET_AUTONOMY_POLICY":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        autonomyPolicy: action.policy,
        auditEvents: [
          {
            id: `ev-${Date.now()}`,
            category: "admin",
            level: "info",
            actor: "demo-user",
            action: "update_autonomy_policy",
            target: action.policy,
            detail: `Agent 自主权策略已切换为 ${action.policy}`,
            timestamp: nowTime(),
          },
          ...ws.auditEvents,
        ],
      }));
    case "UPDATE_CONNECTION":
    case "ADD_CONNECTION":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        connections:
          action.type === "UPDATE_CONNECTION"
            ? ws.connections.map((c) => (c.id === action.connection.id ? action.connection : c))
            : [action.connection, ...ws.connections],
        auditEvents: [
          {
            id: `ev-${Date.now()}`,
            category: "admin",
            level: "info",
            actor: "demo-user",
            action: action.type === "UPDATE_CONNECTION" ? "update_connection" : "create_connection",
            target: action.connection.name,
            detail: `${action.type === "UPDATE_CONNECTION" ? "编辑" : "新增"}${action.connection.role === "source" ? "源端" : "目标端"}连接 (${action.connection.kind})`,
            timestamp: nowTime(),
          },
          ...ws.auditEvents,
        ],
      }));
    case "DELETE_CONNECTION":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        connections: ws.connections.filter((c) => c.id !== action.id),
      }));
    case "SET_DEFAULT_DESTINATION":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        connections: ws.connections.map((c) =>
          c.role === "destination"
            ? {
                ...c,
                isDefaultDestination: c.id === action.id,
                status: c.id === action.id && c.status === "standby" ? "connected" : c.status,
              }
            : c,
        ),
      }));
    case "ADD_PIPELINE":
      return updateActiveWs(state, (ws) => {
        const dest = ws.connections.find((c) => c.id === action.pipeline.destinationId);
        const newAssets = action.pipeline.streams
          .filter((s) => s.enabled)
          .map((s) => {
            const t = ws.connections
              .find((c) => c.id === action.pipeline.sourceId)
              ?.tables.find((t) => t.name === s.sourceTable);
            const maps = (s.columnMappings ?? []).filter((m) => m.enabled && m.transform !== "drop");
            const columns = maps.map((m) => ({ name: m.targetColumn, type: m.targetType, nullable: true }));
            const sampleRows = (t?.sampleRows ?? []).map((row) =>
              Object.fromEntries(
                maps.map((m) => [
                  m.targetColumn,
                  m.transform === "passthrough" ? (row[m.sourceColumn] ?? null) : "***",
                ]),
              ),
            );
            return {
              id: action.pipeline.id + "-" + s.targetTable,
              name: s.targetTable,
              schema: dest?.schema || "main",
              connectionId: action.pipeline.destinationId,
              storageEngine: dest!.kind,
              dialect: dest!.dialect,
              origin: "pipeline" as const,
              pipelineId: action.pipeline.id,
              rowCount: s.sourceRowCount,
              rawSizeMb: 0,
              compressedSizeMb: 0,
              freshnessLabel: "刚刚",
              hasMetaColumns: false,
              columns,
              sampleRows,
            };
          });
        return {
          ...ws,
          pipelines: [action.pipeline, ...ws.pipelines],
          assets: [...newAssets, ...ws.assets],
          auditEvents: [
            {
              id: `ev-${Date.now()}`,
              category: "sync",
              level: "info",
              actor: action.pipeline.createdBy === "agent" ? "control-mcp" : "demo-user",
              action: "create_pipeline",
              target: action.pipeline.name,
              detail: `创建 ${action.pipeline.modeSummary} 管道，包含 ${action.pipeline.streams.length} 张表`,
              timestamp: nowTime(),
            },
            ...ws.auditEvents,
          ],
        };
      });
    case "UPDATE_PIPELINE":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        pipelines: ws.pipelines.map((p) =>
          p.id === action.pipeline.id ? { ...action.pipeline, revision: p.revision + 1 } : p,
        ),
        auditEvents: [
          {
            id: `ev-${Date.now()}`,
            category: "admin",
            level: "info",
            actor: "demo-user",
            action: "update_pipeline",
            target: action.pipeline.name,
            detail: `保存管道配置 rev ${action.pipeline.revision + 1}（${action.pipeline.streams.length} 张表）`,
            timestamp: nowTime(),
          },
          ...ws.auditEvents,
        ],
      }));
    case "TOGGLE_PIPELINE_STATUS":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        pipelines: ws.pipelines.map((p) => {
          if (p.id !== action.id) return p;
          const next = p.status === "paused" ? "running" : "paused";
          return { ...p, status: next };
        }),
      }));
    case "RUN_PIPELINE_SYNC":
      return updateActiveWs(state, (ws) => {
        const target = ws.pipelines.find((p) => p.id === action.id);
        const added = 480 + Math.floor(Math.random() * 640);
        const runItem: RunInstance = {
          id: `run-${Date.now().toString().slice(-6)}`,
          targetType: "pipeline",
          targetId: action.id,
          targetName: target?.name || action.id,
          trigger: "manual",
          bizDate: "2026-12-22",
          status: "success",
          startedAt: nowTime(),
          durationMs: 420 + Math.floor(Math.random() * 380),
          rowsRead: added,
          rowsWritten: added,
          dlqCount: 0,
          logExcerpt: `[INFO] ${nowTime()} manual sync triggered\n[INFO] read ${added} rows & committed idempotent micro-batch\n[INFO] source/target reconcile matched`,
        };
        return {
          ...ws,
          pipelines: ws.pipelines.map((p) => {
            if (p.id !== action.id) return p;
            return {
              ...p,
              status: p.modeSummary === "cdc" ? "running" : "idle",
              rowsSynced24h: p.rowsSynced24h + added,
              lastRunAt: "刚刚",
              maxLagSeconds: p.modeSummary === "cdc" ? 1.2 : 0,
              streams: p.streams.map((s) => ({
                ...s,
                lastSyncedAt: "刚刚",
                targetRowCount: s.sourceRowCount,
                lagSeconds: p.modeSummary === "cdc" ? 1.2 : 0,
              })),
              metrics: [
                ...p.metrics.slice(-5),
                {
                  time: nowTime().slice(0, 5),
                  rowsPerSec: Math.round(added / 2),
                  lagMs: p.modeSummary === "cdc" ? 1180 : 0,
                },
              ],
            };
          }),
          runInstances: [runItem, ...ws.runInstances],
          auditEvents: [
            {
              id: `ev-${Date.now()}`,
              category: "sync",
              level: "info",
              actor: "demo-user",
              action: "trigger_sync",
              target: target?.name || action.id,
              durationMs: runItem.durationMs,
              detail: "手动触发微批同步完成，源/目标行数已对齐",
              timestamp: nowTime(),
            },
            ...ws.auditEvents,
          ],
        };
      });
    case "TRIGGER_BACKFILL":
      return updateActiveWs(state, (ws) => {
        const target = ws.pipelines.find((p) => p.id === action.pipelineId);
        const rows = action.streams.length * 14500 * Math.max(1, action.concurrency);
        const runItem: RunInstance = {
          id: `bf-${Date.now().toString().slice(-6)}`,
          targetType: "pipeline",
          targetId: action.pipelineId,
          targetName: target?.name || action.pipelineId,
          trigger: "backfill",
          bizDate: `${action.startDate} ~ ${action.endDate}`,
          status: "success",
          startedAt: nowTime(),
          durationMs: 3240 + Math.floor(Math.random() * 1400),
          rowsRead: rows,
          rowsWritten: rows,
          dlqCount: 0,
          logExcerpt: `[INFO] ${nowTime()} backfill started concurrency=${action.concurrency}\n[INFO] streams: ${action.streams.join(", ")}\n[INFO] window: ${action.startDate}..${action.endDate} -> idempotent upsert ${rows.toLocaleString()} rows`,
        };
        return {
          ...ws,
          pipelines: ws.pipelines.map((p) =>
            p.id === action.pipelineId
              ? { ...p, rowsSynced24h: p.rowsSynced24h + rows, lastRunAt: "刚刚" }
              : p,
          ),
          runInstances: [runItem, ...ws.runInstances],
          auditEvents: [
            {
              id: `ev-${Date.now()}`,
              category: "sync",
              level: "info",
              actor: "demo-user",
              action: "trigger_backfill",
              target: target?.name || action.pipelineId,
              durationMs: runItem.durationMs,
              detail: `补数据 ${action.startDate} ~ ${action.endDate}（${action.streams.length} 表 / 并发 ${action.concurrency}）`,
              timestamp: nowTime(),
            },
            ...ws.auditEvents,
          ],
        };
      });
    case "RERUN_INSTANCE":
      return updateActiveWs(state, (ws) => {
        const orig = ws.runInstances.find((r) => r.id === action.instanceId);
        if (!orig) return ws;
        const rerun: RunInstance = {
          ...orig,
          id: `rr-${Date.now().toString().slice(-6)}`,
          trigger: "manual",
          status: "success",
          startedAt: nowTime(),
          durationMs: Math.max(380, Math.round(orig.durationMs * 0.72)),
          rowsWritten: orig.rowsRead || 1280,
          rowsRead: orig.rowsRead || 1280,
          dlqCount: 0,
          logExcerpt: `[INFO] ${nowTime()} rerun of ${orig.id}\n[INFO] recovered & wrote ${orig.rowsRead || 1280} rows successfully`,
        };
        return {
          ...ws,
          runInstances: [rerun, ...ws.runInstances],
          auditEvents: [
            {
              id: `ev-${Date.now()}`,
              category: "sync",
              level: "info",
              actor: "demo-user",
              action: "rerun_instance",
              target: orig.targetName,
              durationMs: rerun.durationMs,
              detail: `重跑实例 ${orig.id} → ${rerun.id} 成功`,
              timestamp: nowTime(),
            },
            ...ws.auditEvents,
          ],
        };
      });
    case "RESET_STREAM_STATE":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        pipelines: ws.pipelines.map((p) => {
          if (p.id !== action.pipelineId) return p;
          return {
            ...p,
            revision: p.revision + 1,
            streams: p.streams.map((s) =>
              s.id === action.streamId
                ? {
                    ...s,
                    checkpointLabel: `snapshot-reset @ ${nowTime()}`,
                    lastSyncedAt: "待重刷",
                    targetRowCount: 0,
                  }
                : s,
            ),
          };
        }),
        auditEvents: [
          {
            id: `ev-${Date.now()}`,
            category: "cdc",
            level: "warn",
            actor: "demo-user",
            action: "reset_stream_state",
            target: action.streamId,
            detail: "已重置该表 Checkpoint 位点，下次执行将重新触发快照",
            timestamp: nowTime(),
          },
          ...ws.auditEvents,
        ],
      }));
    case "HANDLE_DLQ":
      return updateActiveWs(state, (ws) => {
        const target = ws.dlqRecords.find((d) => d.id === action.dlqId);
        if (!target) return ws;
        return {
          ...ws,
          dlqRecords: ws.dlqRecords.filter((d) => d.id !== action.dlqId),
          pipelines: ws.pipelines.map((p) =>
            p.id === target.pipelineId ? { ...p, dlqCount: Math.max(0, p.dlqCount - 1) } : p,
          ),
          auditEvents: [
            {
              id: `ev-${Date.now()}`,
              category: "sync",
              level: "info",
              actor: "demo-user",
              action: action.action === "replay" ? "dlq_replay" : "dlq_discard",
              target: target.streamName,
              detail: action.action === "replay" ? "已重放死信记录并写入目标表" : "已人工丢弃死信记录",
              timestamp: nowTime(),
            },
            ...ws.auditEvents,
          ],
        };
      });
    case "SAVE_MODEL":
      if (state.activeWorkspaceId !== action.workspaceId) return state;
      return updateActiveWs(state, (ws) => {
        const exists = ws.models.some((m) => m.id === action.model.id);
        const runItem: RunInstance = {
          id: `mdl-${Date.now().toString().slice(-6)}`,
          targetType: "sql_model",
          targetId: action.model.id,
          targetName: action.model.name,
          trigger: "manual",
          bizDate:
            action.model.params?.find((p) => p.name === "bizdate")?.value ??
            new Date().toLocaleDateString("sv-SE"),
          status: "success",
          startedAt: nowTime(),
          durationMs: action.model.lastDurationMs,
          rowsRead: ws.assets
            .filter((a) => action.model.upstreamAssetIds.includes(a.id))
            .reduce((n, a) => n + a.sampleRows.length, 0),
          rowsWritten: action.model.rowCount,
          dlqCount: 0,
          logExcerpt: `[INFO] ${nowTime()} materialized ${action.model.materialization} ${action.model.name} (${action.model.dialect})\n[INFO] duration=${action.model.lastDurationMs}ms`,
        };
        return {
          ...ws,
          assets: [action.asset, ...ws.assets.filter((a) => a.id !== action.asset.id)],
          models: exists
            ? ws.models.map((m) => (m.id === action.model.id ? action.model : m))
            : [action.model, ...ws.models],
          runInstances: [runItem, ...ws.runInstances],
          auditEvents: [
            {
              id: `ev-${Date.now()}`,
              category: "admin",
              level: "info",
              actor: "demo-user",
              action: "save_sql_model",
              target: action.model.name,
              durationMs: action.model.lastDurationMs,
              detail: `保存并物化 SQL Model (${action.model.materialization})`,
              timestamp: nowTime(),
            },
            ...ws.auditEvents,
          ],
        };
      });
    case "ADD_MODEL":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        models: [action.model, ...ws.models],
      }));
    case "DELETE_MODEL":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        models: ws.models.filter((m) => m.id !== action.id),
      }));
    case "UPSERT_TOOL":
      return updateActiveWs(state, (ws) => {
        const exists = ws.tools.some((t) => t.id === action.tool.id);
        return {
          ...ws,
          tools: exists
            ? ws.tools.map((t) => (t.id === action.tool.id ? action.tool : t))
            : [action.tool, ...ws.tools],
          auditEvents: [
            {
              id: `ev-${Date.now()}`,
              category: "admin",
              level: "info",
              actor: "demo-user",
              action: exists ? "update_tool_draft" : "create_tool_draft",
              target: action.tool.name,
              detail: `保存工具草稿 (${action.tool.sourceMode} / ${action.tool.dialect})`,
              timestamp: nowTime(),
            },
            ...ws.auditEvents,
          ],
        };
      });
    case "DELETE_TOOL":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        tools: ws.tools.filter((t) => t.id !== action.id),
        endpoints: ws.endpoints.map((ep) => ({
          ...ep,
          toolIds: ep.toolIds.filter((tid) => tid !== action.id),
        })),
      }));
    case "UPSERT_APP":
      return updateActiveWs(state, (ws) => {
        const exists = ws.apps.some((a) => a.id === action.app.id);
        return {
          ...ws,
          apps: exists
            ? ws.apps.map((a) => (a.id === action.app.id ? action.app : a))
            : [action.app, ...ws.apps],
          auditEvents: [
            {
              id: `ev-${Date.now()}`,
              category: "admin",
              level: "info",
              actor: "demo-user",
              action: exists ? "update_mcp_app" : "create_mcp_app",
              target: action.app.uri,
              detail: `保存 MCP App 资源 ${action.app.name}`,
              timestamp: nowTime(),
            },
            ...ws.auditEvents,
          ],
        };
      });
    case "DELETE_APP":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        apps: ws.apps.filter((a) => a.id !== action.id),
        endpoints: ws.endpoints.map((ep) => ({
          ...ep,
          appIds: ep.appIds.filter((aid) => aid !== action.id),
        })),
      }));
    case "UPSERT_ENDPOINT":
      return updateActiveWs(state, (ws) => {
        const exists = ws.endpoints.some((ep) => ep.id === action.endpoint.id);
        return {
          ...ws,
          endpoints: exists
            ? ws.endpoints.map((ep) => (ep.id === action.endpoint.id ? action.endpoint : ep))
            : [action.endpoint, ...ws.endpoints],
        };
      });
    case "DELETE_ENDPOINT":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        endpoints: ws.endpoints.filter((ep) => ep.id !== action.endpointId),
      }));
    case "SET_ENDPOINT_AUTH":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        endpoints: ws.endpoints.map((ep) =>
          ep.id === action.endpointId ? { ...ep, authMode: action.authMode } : ep,
        ),
      }));
    case "TOGGLE_ENDPOINT_PREBUILT":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        endpoints: ws.endpoints.map((ep) => {
          if (ep.id !== action.endpointId) return ep;
          const has = ep.prebuiltToolKeys.includes(action.key);
          return {
            ...ep,
            prebuiltToolKeys: has
              ? ep.prebuiltToolKeys.filter((k) => k !== action.key)
              : [...ep.prebuiltToolKeys, action.key],
          };
        }),
      }));
    case "TOGGLE_ENDPOINT_APP":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        endpoints: ws.endpoints.map((ep) => {
          if (ep.id !== action.endpointId) return ep;
          const has = ep.appIds.includes(action.appId);
          return {
            ...ep,
            appIds: has ? ep.appIds.filter((id) => id !== action.appId) : [...ep.appIds, action.appId],
          };
        }),
      }));
    case "TOGGLE_ENDPOINT_TOOL":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        endpoints: ws.endpoints.map((ep) => {
          if (ep.id !== action.endpointId) return ep;
          const has = ep.toolIds.includes(action.toolId);
          return {
            ...ep,
            toolIds: has ? ep.toolIds.filter((id) => id !== action.toolId) : [...ep.toolIds, action.toolId],
          };
        }),
      }));
    case "ISSUE_ENDPOINT_TOKEN":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        endpoints: ws.endpoints.map((ep) =>
          ep.id === action.endpointId
            ? {
                ...ep,
                tokens: [
                  {
                    id: `tk-${Date.now()}`,
                    label: action.label,
                    prefix: `ads_live_${Math.random().toString(16).slice(2, 6)}…`,
                    createdAt: "2026-12-22",
                    lastUsedAt: "未使用",
                    revoked: false,
                  },
                  ...ep.tokens,
                ],
              }
            : ep,
        ),
      }));
    case "REVOKE_ENDPOINT_TOKEN":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        endpoints: ws.endpoints.map((ep) =>
          ep.id === action.endpointId
            ? { ...ep, tokens: ep.tokens.map((t) => (t.id === action.tokenId ? { ...t, revoked: true } : t)) }
            : ep,
        ),
      }));
    case "ISSUE_API_KEY":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        apiKeys: [
          {
            id: `ak-${Date.now()}`,
            label: action.label,
            prefix: `ads_ctl_${Math.random().toString(16).slice(2, 6)}…`,
            scopes: action.scopes,
            createdAt: "2026-12-22",
            lastUsedAt: "未使用",
            revoked: false,
          },
          ...ws.apiKeys,
        ],
      }));
    case "REVOKE_API_KEY":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        apiKeys: ws.apiKeys.map((k) => (k.id === action.keyId ? { ...k, revoked: true } : k)),
      }));
    case "PUBLISH_RELEASE":
      return updateActiveWs(state, (ws) => {
        const nextNum = Math.max(0, ...ws.releases.map((r) => Number(r.version.split(".")[1]) || 0)) + 1;
        const version = `v1.${nextNum}.0`;
        const publishedTools = ws.tools.map((t) =>
          ws.endpoints.some((ep) => ep.toolIds.includes(t.id)) ? { ...t, status: "published" as const } : t,
        );
        return {
          ...ws,
          tools: publishedTools,
          endpoints: ws.endpoints.map((ep) => ({ ...ep, publishedVersion: version })),
          releases: [
            {
              id: `rel-${Date.now()}`,
              snapshot: { tools: publishedTools, endpoints: ws.endpoints, apps: ws.apps },
              version,
              summary: action.summary,
              author: "demo-user",
              createdAt: `2026-12-22 ${nowTime().slice(0, 5)}`,
              toolCount: publishedTools.filter((t) => t.status === "published").length,
              endpointCount: ws.endpoints.length,
              isCurrent: true,
            },
            ...ws.releases.map((r) => ({ ...r, isCurrent: false })),
          ],
          auditEvents: [
            {
              id: `ev-${Date.now()}`,
              category: "admin",
              level: "info",
              actor: "demo-user",
              action: "publish_release",
              target: version,
              durationMs: 165,
              detail: action.summary,
              timestamp: nowTime(),
            },
            ...ws.auditEvents,
          ],
        };
      });
    case "ROLLBACK_RELEASE":
      return updateActiveWs(state, (ws) => {
        const target = ws.releases.find((r) => r.id === action.releaseId);
        if (!target) return ws;
        return {
          ...ws,
          tools: target.snapshot?.tools ?? ws.tools,
          apps: target.snapshot?.apps ?? ws.apps,
          endpoints: (target.snapshot?.endpoints ?? ws.endpoints).map((ep) => ({
            ...ep,
            tokens: ws.endpoints.find((e) => e.id === ep.id)?.tokens ?? [],
            publishedVersion: target.version,
          })),
          releases: ws.releases.map((r) => ({ ...r, isCurrent: r.id === action.releaseId })),
          auditEvents: [
            {
              id: `ev-${Date.now()}`,
              category: "admin",
              level: "warn",
              actor: "demo-user",
              action: "rollback_release",
              target: target.version,
              detail: `回滚端点运行时至历史不可变快照 ${target.version}`,
              timestamp: nowTime(),
            },
            ...ws.auditEvents,
          ],
        };
      });
    case "REVIEW_CHANGE_REQUEST":
      return updateActiveWs(state, (ws) => {
        const cr = ws.changeRequests.find((c) => c.id === action.id);
        if (!cr || cr.status !== "pending") return ws;
        let nextPipelines = ws.pipelines;
        let nextTools = ws.tools;
        let nextAssets = ws.assets;

        if (action.decision === "approved") {
          if (cr.applyKind === "add_refund_stream") {
            nextPipelines = ws.pipelines.map((p) => {
              if (p.id !== "pl-orders-cdc") return p;
              if (p.streams.some((s) => s.sourceTable === "order_refunds")) return p;
              return {
                ...p,
                revision: p.revision + 1,
                streams: [
                  ...p.streams,
                  {
                    id: "st-refunds",
                    sourceSchema: "erp_core",
                    sourceTable: "order_refunds",
                    targetTable: "raw_order_refunds",
                    enabled: true,
                    syncMode: "cdc",
                    cursorField: "updated_at",
                    primaryKey: "refund_id",
                    schemaEvolution: "evolve_columns",
                    deletePolicy: "soft_delete",
                    maskRules: [],
                    checkpointLabel: "snapshot → binlog ready",
                    lastSyncedAt: "刚刚",
                    sourceRowCount: 148920,
                    targetRowCount: 148920,
                    lagSeconds: 1.4,
                  },
                ],
              };
            });
            if (!ws.assets.some((a) => a.name === "raw_order_refunds")) {
              nextAssets = [
                {
                  id: "asset-raw-refunds",
                  name: "raw_order_refunds",
                  schema: "main",
                  connectionId: "dst-local-duckdb",
                  storageEngine: "duckdb",
                  dialect: "duckdb",
                  origin: "pipeline",
                  pipelineId: "pl-orders-cdc",
                  rowCount: 148920,
                  rawSizeMb: 68,
                  compressedSizeMb: 11.2,
                  freshnessLabel: "刚刚",
                  hasMetaColumns: true,
                  columns: [
                    { name: "refund_id", type: "BIGINT", nullable: false, primaryKey: true },
                    { name: "order_id", type: "BIGINT", nullable: false },
                    { name: "refund_cents", type: "BIGINT", nullable: false },
                    { name: "reason_code", type: "VARCHAR", nullable: false },
                    { name: "_ads_op", type: "VARCHAR", nullable: false },
                    { name: "_ads_synced_at", type: "TIMESTAMP", nullable: false },
                  ],
                  sampleRows: [
                    {
                      refund_id: 44102,
                      order_id: 9018812,
                      refund_cents: 12900,
                      reason_code: "size_mismatch",
                      _ads_op: "I",
                      _ads_synced_at: "2026-12-22 10:59:10",
                    },
                  ],
                },
                ...ws.assets,
              ];
            }
          } else if (
            cr.applyKind === "add_ch_tool" &&
            !ws.tools.some((t) => t.name === "query_store_refund_rate")
          ) {
            nextTools = [
              {
                id: `tool-refund-${Date.now()}`,
                name: "query_store_refund_rate",
                description: "按门店汇总近 N 天退款单量与退款率（由 Agent 生成并审批入库）。",
                sourceMode: "warehouse",
                connectionId: "dst-local-duckdb",
                dialect: "duckdb",
                kind: "sql",
                hasApp: false,
                status: "draft",
                revision: 1,
                callsToday: 0,
                avgLatencyMs: 0,
                createdBy: "agent",
                params: [
                  {
                    name: "days",
                    type: "number",
                    required: true,
                    defaultValue: "30",
                    description: "统计天数",
                  },
                ],
                content: `SELECT\n  store_code,\n  COUNT(*) AS order_cnt,\n  ROUND(AVG(amount_yuan), 2) AS avg_amount\nFROM main.raw_orders\nWHERE _ads_synced_at >= CURRENT_DATE - CAST(:days AS INTEGER)\nGROUP BY 1\nORDER BY order_cnt DESC\nLIMIT 20;`,
              },
              ...ws.tools,
            ];
          } else if (cr.applyKind === "add_simulated_tool") {
            const toolName = "query_vip_repurchase_summary";
            if (!ws.tools.some((t) => t.name === toolName)) {
              nextTools = [
                {
                  id: `tool-sim-${Date.now()}`,
                  name: toolName,
                  description: "（Agent 演练生成）统计指定大区高等级会员复购表现。",
                  sourceMode: "warehouse",
                  connectionId: "dst-local-duckdb",
                  dialect: "duckdb",
                  kind: "sql",
                  hasApp: false,
                  status: "draft",
                  revision: 1,
                  callsToday: 0,
                  avgLatencyMs: 0,
                  createdBy: "agent",
                  params: [
                    {
                      name: "region",
                      type: "string",
                      required: true,
                      defaultValue: "华东",
                      description: "大区",
                    },
                  ],
                  content: `SELECT\n  c.tier,\n  COUNT(DISTINCT c.customer_id) AS vip_cnt,\n  COUNT(o.order_id) AS order_cnt,\n  ROUND(SUM(o.amount_yuan), 2) AS total_gmv\nFROM main.raw_customers c\nJOIN main.raw_orders o ON c.customer_id = o.customer_id\nWHERE c.region = :region\nGROUP BY 1\nORDER BY total_gmv DESC;`,
                },
                ...ws.tools,
              ];
            }
          }
        }

        return {
          ...ws,
          pipelines: nextPipelines,
          tools: nextTools,
          assets: nextAssets,
          changeRequests: ws.changeRequests.map((item) =>
            item.id === action.id ? { ...item, status: action.decision } : item,
          ),
          auditEvents: [
            {
              id: `ev-${Date.now()}`,
              category: "admin",
              level: "info",
              actor: "demo-user",
              action: action.decision === "approved" ? "approve_change_request" : "reject_change_request",
              target: cr.id,
              detail: `${action.decision === "approved" ? "批准并应用" : "驳回"} Agent 变更：${cr.title}`,
              timestamp: nowTime(),
            },
            ...ws.auditEvents,
          ],
        };
      });
    case "ADD_CHANGE_REQUEST":
      return updateActiveWs(state, (ws) => ({
        ...ws,
        changeRequests: [action.cr, ...ws.changeRequests],
        auditEvents: [
          {
            id: `ev-${Date.now()}`,
            category: "admin",
            level: "info",
            actor: action.cr.agentName,
            action: "submit_change_request",
            target: action.cr.id,
            detail: `提交变更申请：${action.cr.title}`,
            timestamp: nowTime(),
          },
          ...ws.auditEvents,
        ],
      }));
    case "HYDRATE_PRODUCTION":
      return {
        ...state,
        workspaces: action.workspaces,
        activeWorkspaceId: action.activeWorkspaceId,
        activePage: "overview",
        focus: undefined,
        selectedPipelineId: null,
        selectedToolId: null,
        toolFilterConnectionId: "all",
        changeDrawerOpen: false,
      };
    case "REPLACE_WORKSPACE":
      return {
        ...state,
        workspaces: state.workspaces.some((w) => w.id === action.workspace.id)
          ? state.workspaces.map((w) => (w.id === action.workspace.id ? action.workspace : w))
          : [...state.workspaces, action.workspace],
      };
    case "RESET_DEMO":
      return {
        workspaces: SEED_WORKSPACES,
        activeWorkspaceId: SEED_WORKSPACES[0].id,
        activePage: "overview",
        selectedPipelineId: null,
        selectedToolId: null,
        toolFilterConnectionId: "all",
        changeDrawerOpen: false,
      };
    default:
      return state;
  }
}

function normalizeWorkspace(ws: Workspace): Workspace {
  const seedMatch = SEED_WORKSPACES.find((s) => s.id === ws.id) || SEED_WORKSPACES[0];
  const connections = ws.connections ?? seedMatch.connections;
  const current = connections.some((c) => c.role === "destination" && c.kind === "duckdb")
    ? connections
    : [...connections, ...seedMatch.connections.filter((c) => c.isDefaultDestination)];
  const legacyPreset = ["ODS / 贴源层", "DIM / 维度层", "DWD / 明细层", "ADS / 应用层"];
  const isLegacyPreset = (list?: string[]) =>
    Boolean(list?.length === legacyPreset.length && list.every((f, i) => f === legacyPreset[i]));
  const legacyFolderMap: Record<string, string | undefined> = {
    "ODS / 贴源层": "销售分析",
    "DIM / 维度层": "会员与门店",
    "DWD / 明细层": "销售分析",
    "ADS / 应用层": "销售分析",
  };
  const remapLegacyFolder = (name?: string, assetName?: string) => {
    if (!name) return undefined;
    if (isLegacyPreset(ws.assetFolders)) {
      if (assetName?.includes("customer") || assetName?.startsWith("dim_")) return "会员与门店";
      return legacyFolderMap[name] ?? name;
    }
    return name;
  };
  const rawFolders = isLegacyPreset(ws.assetFolders)
    ? (seedMatch.assetFolders ?? [])
    : (ws.assetFolders ?? seedMatch.assetFolders ?? []);
  const assets = (ws.assets ?? seedMatch.assets)
    .filter(
      (a) =>
        a.origin !== "direct" && current.some((c) => c.role === "destination" && c.id === a.connectionId),
    )
    .map((a) => {
      const seedAsset = seedMatch.assets.find((sa) => sa.id === a.id || sa.name === a.name);
      return {
        ...a,
        folder: remapLegacyFolder(a.folder, a.name),
        description: a.description?.trim() || seedAsset?.description,
      };
    });
  const models = (ws.models ?? seedMatch.models).map((m) => {
    const linked = assets.find((a) => a.modelId === m.id);
    const seedModel = seedMatch.models.find((sm) => sm.id === m.id);
    return {
      ...m,
      folder: m.folder
        ? remapLegacyFolder(m.folder, m.name)
        : (linked?.folder ?? seedModel?.folder),
    };
  });
  const normalizedConnections = current.map((c) => ({
    ...c,
    isDefaultDestination: c.role === "destination" ? c.kind === "duckdb" : c.isDefaultDestination,
    readOnly: c.role === "source" ? true : c.readOnly,
    allowDirectQuery: c.allowDirectQuery ?? c.role === "source",
    allowSync: c.allowSync ?? (c.role === "destination" || !["http", "redis"].includes(c.kind)),
  }));
  return {
    ...seedMatch,
    ...ws,
    assetFolders: rawFolders,
    externalEngines: (ws.externalEngines ?? seedMatch.externalEngines ?? []).filter(
      (e) => e.category === "storage",
    ),
    connections: normalizedConnections,
    pipelines: ws.pipelines ?? seedMatch.pipelines,
    runInstances: ws.runInstances ?? seedMatch.runInstances ?? [],
    dlqRecords: ws.dlqRecords ?? seedMatch.dlqRecords,
    assets,
    models,
    tools: (ws.tools ?? seedMatch.tools).map((t) => {
      const seedTool = seedMatch.tools.find((st) => st.id === t.id);
      // Only upgrade the unedited v4 demo. Preserve saved statements and release snapshots.
      const oldSalesSql = seedTool?.content.replace(
        "WHERE sale_date >= CURRENT_DATE - CAST(:days AS INTEGER)\n  {{if .region}} AND region = :region {{end}}",
        "WHERE region = :region\n  AND sale_date >= CURRENT_DATE - CAST(:days AS INTEGER)",
      );
      return {
        ...t,
        content: seedTool && t.id === "tool-daily-trend" && t.revision === 4 && t.content === oldSalesSql
          ? seedTool.content : t.content,
        params: t.params ?? [],
        outputConfig: t.outputConfig ?? seedTool?.outputConfig ?? { maxRows: 50, includeStructured: true, summaryMode: "full" },
        uiConfig: t.uiConfig ?? seedTool?.uiConfig,
        appUri:
          t.appUri === "ui://prebuilt/sql-chart" && (t.uiConfig ?? seedTool?.uiConfig)
            ? `ui://builtin/${(t.uiConfig ?? seedTool?.uiConfig)!.chartType}-chart`
            : t.appUri,
      };
    }),
    apps: (ws.apps ?? seedMatch.apps ?? []).map((app) => {
      const seedApp = seedMatch.apps?.find((sa) => sa.id === app.id);
      return {
        ...app,
        mode: app.mode ?? seedApp?.mode ?? (app.visual ? "visual" : "html"),
        visual: app.visual ?? seedApp?.visual,
      };
    }),
    endpoints: (ws.endpoints ?? seedMatch.endpoints).map((ep) => ({
      ...ep,
      toolIds: ep.toolIds ?? [],
      prebuiltToolKeys: ep.prebuiltToolKeys ?? [],
      appIds: ep.appIds ?? [],
      tokens: ep.tokens ?? [],
    })),
    releases: ws.releases ?? seedMatch.releases,
    changeRequests: ws.changeRequests ?? seedMatch.changeRequests,
    auditEvents: ws.auditEvents ?? seedMatch.auditEvents,
    apiKeys: ws.apiKeys ?? seedMatch.apiKeys,
  };
}

function emptyProductionState(): StudioState {
  return {
    workspaces: [],
    activeWorkspaceId: "",
    activePage: "overview",
    selectedPipelineId: null,
    selectedToolId: null,
    toolFilterConnectionId: "all",
    changeDrawerOpen: false,
  };
}

function loadInitialState(): StudioState {
  try {
    const raw = localStorage.getItem(STORAGE_KEY);
    if (raw) {
      const parsed = JSON.parse(raw) as StudioState;
      if (parsed?.workspaces?.length) {
        return {
          ...parsed,
          toolFilterConnectionId: parsed.toolFilterConnectionId || "all",
          workspaces: parsed.workspaces.map(normalizeWorkspace),
        };
      }
    }
  } catch {
    // ignore corrupt local state
  }
  return {
    workspaces: SEED_WORKSPACES,
    activeWorkspaceId: SEED_WORKSPACES[0].id,
    activePage: "overview",
    selectedPipelineId: null,
    selectedToolId: null,
    toolFilterConnectionId: "all",
    changeDrawerOpen: false,
  };
}

export interface IssuedToken {
  endpointId: string;
  label: string;
  token: string;
}

const VALID_PAGES = new Set<NavPageId>([
  "overview", "connections", "sql", "assets", "catalog", "models", "pipelines", "import", "flows",
  "schedule", "runs", "tools", "apps", "endpoints", "yaml", "agent", "logs", "settings",
]);

function readRouteFromUrl(): { ws?: string; page?: NavPageId; focus?: string } {
  if (typeof window === "undefined") return {};
  const params = new URLSearchParams(window.location.search);
  const ws = params.get("ws")?.trim() || undefined;
  const rawPage = params.get("page")?.trim() as NavPageId | undefined;
  const page = rawPage && VALID_PAGES.has(rawPage) ? rawPage : undefined;
  const focus = params.get("focus")?.trim() || undefined;
  return { ws, page, focus };
}

function writeRouteToUrl(ws: string, page: NavPageId, focus?: string, replace = false) {
  if (typeof window === "undefined") return;
  const url = new URL(window.location.href);
  url.searchParams.delete("token");
  if (ws) url.searchParams.set("ws", ws);
  url.searchParams.set("page", page);
  if (focus) url.searchParams.set("focus", focus);
  else url.searchParams.delete("focus");
  const next = url.pathname + url.search + url.hash;
  if (next === window.location.pathname + window.location.search + window.location.hash) return;
  if (replace) window.history.replaceState(null, "", next);
  else window.history.pushState(null, "", next);
}

const VALID_RUN_STATUS = new Set(["queued", "running", "success", "failed", "canceled", "unknown"]);
const VALID_RUN_TARGET = new Set(["pipeline", "sql_model", "workflow", "import", "tool", "release", "unknown"]);
const VALID_RUN_TRIGGER = new Set(["schedule", "manual", "backfill", "agent", "unknown"]);

function mapFlowRecord(raw: any) {
  const steps = (Array.isArray(raw?.steps) ? raw.steps : []).map((s: any) => ({
    ...s,
    id: String(s.id || ""),
    kind: s.kind || "query",
    ref: String(s.ref || ""),
    label: String(s.label || s.id || ""),
    parents: Array.isArray(s.parents) ? s.parents : [],
    x: Number(s.x || 0),
    y: Number(s.y || 0),
  }));
  const cron = String(raw?.cron || "");
  const time = String(raw?.time || "03:00");
  return {
    ...raw,
    id: String(raw?.id || ""),
    name: String(raw?.name || "未命名工作流"),
    steps,
    time,
    cron,
    timezone: raw?.timezone || "Asia/Shanghai",
    bizDateOffsetDays: Number(raw?.bizDateOffsetDays ?? 0),
    publishedCron: raw?.publishedCron ? String(raw.publishedCron) : undefined,
    publishedTime: raw?.publishedTime ? String(raw.publishedTime) : undefined,
    publishedTimezone: raw?.publishedTimezone ? String(raw.publishedTimezone) : undefined,
    publishedBizDateOffsetDays:
      raw?.publishedBizDateOffsetDays === undefined || raw?.publishedBizDateOffsetDays === null
        ? undefined
        : Number(raw.publishedBizDateOffsetDays),
    scheduleRevision: raw?.scheduleRevision ? Number(raw.scheduleRevision) : undefined,
    enabled: Boolean(raw?.enabled),
    status: raw?.status || (raw?.enabled ? "published" : "draft"),
    revision: Number(raw?.revision || 1),
    draftRevision: raw?.draftRevision ? Number(raw.draftRevision) : undefined,
    publishedRevision: raw?.publishedRevision ? Number(raw.publishedRevision) : undefined,
    publishedAt: raw?.publishedAt ? String(raw.publishedAt) : undefined,
    hasUnpublishedDraft: Boolean(raw?.hasUnpublishedDraft),
    createdAt: raw?.createdAt || "",
    updatedAt: raw?.updatedAt || "",
    lastRunAt: raw?.lastRunAt || "",
  };
}

export function mapRunInstance(raw: Record<string, unknown>): RunInstance {
  const run = raw as Record<string, any>;
  return {
    ...run,
    id: String(run.id || ""),
    targetId: String(run.targetId || ""),
    targetName: String(run.targetName || ""),
    targetType: (VALID_RUN_TARGET.has(String(run.targetType || "")) ? run.targetType : "unknown") as RunInstance["targetType"],
    trigger: (VALID_RUN_TRIGGER.has(String(run.trigger || "")) ? run.trigger : "unknown") as RunInstance["trigger"],
    bizDate: run.bizDate || "",
    status: (VALID_RUN_STATUS.has(String(run.status || "")) ? run.status : "unknown") as RunInstance["status"],
    startedAt: run.startedAt || "",
    durationMs: Number(run.durationMs || 0),
    rowsRead: Number(run.rowsRead || 0),
    rowsWritten: Number(run.rowsWritten || 0),
    dlqCount: Number(run.dlqCount || 0),
    logExcerpt: run.logExcerpt || "",
    error: run.error || "",
    flow: run.flow ? mapFlowRecord(run.flow) : undefined,
    results: Array.isArray(run.results)
      ? run.results.map((x: any) => ({ id: String(x.id || ""), status: x.status || "waiting", detail: String(x.detail || ""), ms: Number(x.ms || 0) }))
      : undefined,
  };
}

function mapBackendWorkspace(raw: Record<string, unknown>): Workspace {
  const r = raw as Record<string, any>;
  const fallbackConn = {
    id: "local-duckdb",
    name: "平台内置存储",
    role: "destination" as const,
    kind: "duckdb" as const,
    dialect: "duckdb" as const,
    endpointLabel: "/data",
    database: "warehouse",
    schema: "main",
    status: "connected" as const,
    cdcSupported: false,
    readOnly: false,
    allowDirectQuery: false,
    allowSync: true,
    isDefaultDestination: true,
    tierLabel: "默认",
    lastCheckedAt: new Date().toISOString(),
    tables: [],
  };
  const assets = (Array.isArray(r.assets) ? r.assets : []).map((a: any) => ({
    ...a,
    connectionId: a.connectionId || "local-duckdb",
    storageEngine: "duckdb",
    dialect: "duckdb",
    folder: a.folder || undefined,
    description: a.description || undefined,
    rawSizeMb: Number(a.rawSizeMb || 0),
    compressedSizeMb: Number(a.compressedSizeMb || 0),
    rowCount: Number(a.rowCount || 0),
    currentVersion: Number(a.currentVersion || 0),
    columns: Array.isArray(a.columns) ? a.columns : [],
    sampleRows: Array.isArray(a.sampleRows) ? a.sampleRows : [],
    freshnessLabel: a.freshnessLabel || "已发布",
  }));
  const tools = (Array.isArray(r.tools) ? r.tools : []).map((t: any) => ({
    ...t,
    connectionId: t.connectionId || "local-duckdb",
    dialect: t.dialect || "duckdb",
    kind: t.kind || "sql",
    sourceMode: t.sourceMode || "warehouse",
    params: Array.isArray(t.params) ? t.params : [],
    outputConfig: t.outputConfig ?? { maxRows: 50, includeStructured: true, summaryMode: "full" },
    hasApp: Boolean(t.hasApp),
    readOnlyGuard: t.readOnlyGuard !== false,
    status: t.status || "draft",
    revision: Number(t.revision || 1),
    callsToday: Number(t.callsToday || 0),
    avgLatencyMs: Number(t.avgLatencyMs || 0),
    createdBy: t.createdBy || "human",
  }));
  const endpoints = (Array.isArray(r.endpoints) ? r.endpoints : []).map((ep: any) => ({
    ...ep,
    toolIds: Array.isArray(ep.toolIds) ? ep.toolIds : [],
    prebuiltToolKeys: Array.isArray(ep.prebuiltToolKeys) ? ep.prebuiltToolKeys : [],
    appIds: Array.isArray(ep.appIds) ? ep.appIds : [],
    tokens: (Array.isArray(ep.tokens) ? ep.tokens : []).map((tk: any) => ({
      ...tk,
      lastUsedAt: tk.lastUsedAt || "未使用",
      revoked: Boolean(tk.revoked),
    })),
    callsToday: Number(ep.callsToday || 0),
    avgLatencyMs: Number(ep.avgLatencyMs || 0),
    publishedVersion: ep.publishedVersion || "未发布",
  }));
  const mapFlow = mapFlowRecord;
  const runInstances = (Array.isArray(r.runInstances) ? r.runInstances : []).map((run: any) => mapRunInstance(run));
  const flows = (Array.isArray(r.flows) ? r.flows : []).map(mapFlow);
  const changeRequests = (Array.isArray(r.changeRequests) ? r.changeRequests : []).map((cr: any) => ({
    ...cr,
    id: String(cr.id || ""),
    title: String(cr.title || ""),
    summary: String(cr.summary || ""),
    agentName: String(cr.agentName || "agent"),
    targetType: cr.targetType || "workflow",
    action: cr.action || "update",
    risk: cr.risk || "low",
    status: cr.status || "pending",
    createdAt: cr.createdAt || "",
    validationPassed: Boolean(cr.validationPassed),
    validationNotes: Array.isArray(cr.validationNotes) ? cr.validationNotes : [],
    dryRunReport: Array.isArray(cr.dryRunReport) ? cr.dryRunReport : [],
    yamlBefore: String(cr.yamlBefore || ""),
    yamlAfter: String(cr.yamlAfter || ""),
  }));
  const connections = (Array.isArray(r.connections) && r.connections.length ? r.connections : [fallbackConn]).map((c: any) => ({
    ...c,
    role: c.role || "source",
    kind: c.kind || "postgres",
    dialect: c.dialect || "duckdb",
    endpointLabel: c.endpointLabel || "",
    status: c.status || "standby",
    lastCheckedAt: c.lastCheckedAt || "未测试",
    cdcSupported: Boolean(c.cdcSupported),
    readOnly: c.readOnly !== false,
    allowDirectQuery: Boolean(c.allowDirectQuery),
    allowSync: Boolean(c.allowSync),
    isDefaultDestination: Boolean(c.isDefaultDestination),
    tables: (Array.isArray(c.tables) ? c.tables : []).map((t: any) => ({
      ...t,
      rowCountEstimate: Number(t.rowCountEstimate || 0),
      sizeMb: Number(t.sizeMb || 0),
      columns: (Array.isArray(t.columns) ? t.columns : []).map((col: any) => ({
        name: col.name,
        type: String(col.type || "VARCHAR"),
        nullable: col.nullable !== false,
        primaryKey: Boolean(col.primaryKey),
        comment: col.comment,
      })),
      sampleRows: Array.isArray(t.sampleRows) ? t.sampleRows : [],
    })),
  }));
  const models = (Array.isArray(r.models) ? r.models : []).map((m: any) => ({
    ...m,
    id: String(m.id),
    name: String(m.name || ""),
    description: String(m.description || ""),
    folder: m.folder || undefined,
    destinationId: m.destinationId || "local-duckdb",
    dialect: m.dialect || "duckdb",
    materialization: m.materialization || "table",
    sql: String(m.sql || ""),
    params: Array.isArray(m.params) ? m.params : [],
    tests: Array.isArray(m.tests) ? m.tests : [],
    upstreamAssetIds: Array.isArray(m.upstreamAssetIds) ? m.upstreamAssetIds : [],
    status: m.status || "draft",
    revision: Number(m.revision || 1),
    lastBuiltAt: m.lastBuiltAt || "",
    lastDurationMs: Number(m.lastDurationMs || 0),
    rowCount: Number(m.rowCount || 0),
    publishedAssetId: m.publishedAssetId || undefined,
    lastBuildId: m.lastBuildId || undefined,
    error: m.error || undefined,
  }));
  const syncJobs = (Array.isArray(r.syncJobs) ? r.syncJobs : []).map((j: any) => ({
    ...j,
    id: String(j.id),
    connectionId: String(j.connectionId || ""),
    name: String(j.name || ""),
    description: String(j.description || ""),
    sourceSchema: j.sourceSchema || "public",
    sourceTable: String(j.sourceTable || ""),
    targetTable: String(j.targetTable || ""),
    primaryKey: String(j.primaryKey || ""),
    cursorField: String(j.cursorField || ""),
    mode: j.mode === "full" ? "full" : "incremental",
    storageMode: j.storageMode === "s3" ? "s3" : "local",
    whereClause: j.whereClause || "",
    whereClauseLegacy: j.whereClauseLegacy || "",
    filterRule: j.filterRule || null,
    filterStatus: j.filterStatus || (j.filterRule ? "active" : j.whereClauseLegacy ? "legacy_pending" : "none"),
    filterChangePolicy: j.filterChangePolicy || undefined,
    columnMappings: Array.isArray(j.columnMappings) ? j.columnMappings : [],
    status: j.status || "idle",
    lastRunAt: j.lastRunAt || "",
    lastError: j.lastError || "",
    confirmedWatermark: j.confirmedWatermark || "",
    currentAssetId: j.currentAssetId || "",
    rowsSynced24h: Number(j.rowsSynced24h || 0),
    lastDurationMs: Number(j.lastDurationMs || 0),
    failedBatchCount: Number(j.failedBatchCount || 0),
    revision: Number(j.revision || 1),
  }));
  return {
    ...(r as any),
    id: String(r.id || "default"),
    slug: String(r.slug || "default"),
    name: String(r.name || "默认工作空间"),
    description: String(r.description || ""),
    controlPlane: (r.controlPlane as Workspace["controlPlane"]) || "sqlite",
    autonomyPolicy: (r.autonomyPolicy as Workspace["autonomyPolicy"]) || "review_required",
    assetFolders: Array.isArray(r.assetFolders) ? r.assetFolders : [],
    ducklakeEnabled: Boolean(r.ducklakeEnabled),
    ducklakeCatalogId: r.ducklakeCatalogId ? String(r.ducklakeCatalogId) : undefined,
    ducklakeLastError: r.ducklakeLastError ? String(r.ducklakeLastError) : undefined,
    connections,
    assets,
    models,
    syncJobs,
    pipelines: [],
    dlqRecords: [],
    runInstances,
    tools,
    apps: [],
    endpoints,
    releases: Array.isArray(r.releases) ? r.releases.map((x: any) => ({ ...x, snapshot: undefined })) : [],
    changeRequests,
    auditEvents: Array.isArray(r.auditEvents)
      ? r.auditEvents.map((ev: any) => ({
          ...ev,
          level: ev.level || "info",
          durationMs: ev.durationMs === undefined ? undefined : Number(ev.durationMs),
          timestamp: ev.timestamp || ev.createdAt || "",
        }))
      : [],
    apiKeys: Array.isArray(r.apiKeys) ? r.apiKeys : [],
    queries: Array.isArray(r.queries)
      ? r.queries.map((q: any) => ({
          id: q.id ? String(q.id) : undefined,
          name: String(q.name || ""),
          sql: String(q.sql || ""),
          connectionId: String(q.connectionId || ""),
        }))
      : [],
    flows,
    schedules: r.schedules && typeof r.schedules === "object" ? r.schedules : {},
    externalEngines: [],
    duckdbStorage: {
      mode: "local",
      localPath: "/data/warehouse.duckdb",
      parquetDir: "/data/workspaces/",
    },
  };
}

function summaryWorkspace(raw: Record<string, unknown>): Workspace {
  return mapBackendWorkspace(raw);
}

interface StudioContextValue {
  state: StudioState;
  workspace: Workspace;
  dispatch: React.Dispatch<Action>;
  pendingCrCount: number;
  getEndpoint: (id: string) => EndpointDef | undefined;
  production: boolean;
  mode: "checking" | "production" | "prototype";
  refreshWorkspace: (workspaceId?: string) => Promise<Workspace | undefined>;
  issuedToken: IssuedToken | null;
  clearIssuedToken: () => void;
  sseStatus: "connected" | "reconnecting" | "offline";
  lastSyncedAt: string;
  registerLeaveGuard: (fn: (() => boolean) | null) => void;
}

const StudioContext = createContext<StudioContextValue | null>(null);

export function StudioProvider({ children }: { children: React.ReactNode }) {
  const forcedProduction = typeof window !== "undefined" && (window as unknown as { __ADS_MODE__?: string }).__ADS_MODE__ === "production";
  const [state, baseDispatch] = useReducer(reducer, forcedProduction, () => (forcedProduction ? emptyProductionState() : loadInitialState()));
  const [mode, setMode] = useState<"checking" | "production" | "prototype">(forcedProduction ? "checking" : "prototype");
  const [boot, setBoot] = useState<"checking" | "ready" | "error" | "unauthorized">(forcedProduction ? "checking" : "ready");
  const [bootError, setBootError] = useState("");
  const [tokenInput, setTokenInput] = useState("");
  const [issuedToken, setIssuedToken] = useState<IssuedToken | null>(null);
  const [sseStatus, setSseStatus] = useState<"connected" | "reconnecting" | "offline">("connected");
  const [lastSyncedAt, setLastSyncedAt] = useState<string>("");
  const leaveGuardRef = useRef<(() => boolean) | null>(null);
  const refreshSeqRef = useRef(0);
  const applyingPopStateRef = useRef(false);
  const registerLeaveGuard = useCallback((fn: (() => boolean) | null) => {
    leaveGuardRef.current = fn;
  }, []);
  const stateRef = useRef(state);
  stateRef.current = state;
  const modeRef = useRef(mode);
  modeRef.current = mode;
  const production = mode === "production";

  const bootAttempt = useRef(0);
  const bootProduction = useCallback(async () => {
    const attempt = ++bootAttempt.current;
    setBoot("checking");
    setBootError("");
    try {
      const health = await api.health();
      if (health.mode !== "production") throw new Error("服务端未处于生产模式，已停止加载演示数据");
      const list = await api.listWorkspaces();
      const summaries = list.workspaces || [];
      if (!summaries.length) throw new Error("服务端没有可用工作空间");
      const route = readRouteFromUrl();
      const matched = route.ws
        ? summaries.find((w) => w.id === route.ws || w.slug === route.ws)
        : undefined;
      if (route.ws && !matched) {
        toast.warning(`未找到工作空间「${route.ws}」，已切换到默认空间`);
      }
      const target = matched || summaries[0];
      const firstFull = await api.getWorkspace(target.id);
      if (attempt !== bootAttempt.current) return;
      rememberAccessToken();
      setProductionMode(true);
      const full = mapBackendWorkspace(firstFull);
      const rest = summaries.filter((w) => w.id !== target.id).map((w) => summaryWorkspace(w as unknown as Record<string, unknown>));
      baseDispatch({ type: "HYDRATE_PRODUCTION", workspaces: [full, ...rest], activeWorkspaceId: full.id });
      if (route.page) {
        baseDispatch({ type: "SET_PAGE", page: route.page, focus: route.focus });
      }
      setLastSyncedAt(new Date().toISOString());
      setMode("production");
      setBoot("ready");
    } catch (e) {
      if (attempt !== bootAttempt.current) return;
      const status = (e as { status?: number })?.status;
      setProductionMode(true);
      setMode("checking");
      if (status === 401) {
        setAccessToken("");
        rememberAccessToken();
        setBoot("unauthorized");
        setBootError("需要工作空间访问令牌或管理员令牌");
      } else {
        setBoot("error");
        setBootError(e instanceof Error ? e.message : String(e));
      }
    }
  }, []);

  useEffect(() => {
    if (!forcedProduction) {
      setProductionMode(false);
      setMode("prototype");
      setBoot("ready");
      return;
    }
    restoreAccessToken();
    void bootProduction();
    return () => { bootAttempt.current++; };
  }, [bootProduction, forcedProduction]);

  const submitToken = () => {
    const token = tokenInput.trim();
    if (!token) {
      setBootError("请输入访问令牌");
      return;
    }
    setAccessToken(token);
    setTokenInput("");
    void bootProduction();
  };

  useEffect(() => {
    if (mode !== "prototype") return;
    try {
      localStorage.setItem(STORAGE_KEY, JSON.stringify(state));
    } catch {
      toast.error("本地存储空间不足，最近修改无法持久保存");
    }
  }, [state, mode]);

  const refreshWorkspace = useCallback(async (workspaceId?: string) => {
    const id = workspaceId || stateRef.current.activeWorkspaceId;
    const seq = ++refreshSeqRef.current;
    const raw = await api.getWorkspace(id);
    // Discard stale out-of-order responses or responses for a workspace we already left.
    if (seq < refreshSeqRef.current) return undefined;
    if (stateRef.current.activeWorkspaceId && id !== stateRef.current.activeWorkspaceId) return undefined;
    const mapped = mapBackendWorkspace(raw);
    baseDispatch({ type: "REPLACE_WORKSPACE", workspace: mapped });
    setLastSyncedAt(new Date().toISOString());
    return mapped;
  }, []);

  // Production SSE subscription with automatic reconnect and visible status.
  const activeWsId = state.workspaces.find((w) => w.id === state.activeWorkspaceId)?.id;
  useEffect(() => {
    if (mode !== "production" || !activeWsId || typeof EventSource === "undefined") return;
    let es: EventSource | null = null;
    let closed = false;
    let timer: ReturnType<typeof setTimeout> | null = null;
    let refreshing = false;
    let queued = false;
    const scheduleRefresh = () => {
      if (closed) return;
      if (refreshing) {
        queued = true;
        return;
      }
      if (timer) return;
      timer = setTimeout(async () => {
        timer = null;
        refreshing = true;
        try {
          await refreshWorkspace(activeWsId);
        } catch {
          setSseStatus("reconnecting");
        }
        refreshing = false;
        if (queued && !closed) {
          queued = false;
          scheduleRefresh();
        }
      }, 350);
    };
    const connect = () => {
      if (closed) return;
      es = new EventSource(eventsUrl(activeWsId));
      es.onopen = () => {
        if (!closed) setSseStatus("connected");
      };
      for (const eventName of ["ready", "run", "workflow", "change_request", "model", "sync", "tool"]) {
        es.addEventListener(eventName, scheduleRefresh);
      }
      // run_log and audit can burst rapidly; throttle harder via event-only notification.
      es.addEventListener("sync_progress", (evt) => {
        try {
          const parsed = JSON.parse((evt as MessageEvent).data);
          window.dispatchEvent(new CustomEvent("ads:sync-progress", { detail: parsed }));
          if (parsed?.stage === "confirmed" || parsed?.stage === "failed" || parsed?.stage === "canceled") {
            scheduleRefresh();
          }
        } catch {
          // ignore malformed progress payload
        }
      });
      es.onerror = () => {
        if (!closed) {
          setSseStatus(es?.readyState === EventSource.CLOSED ? "offline" : "reconnecting");
        }
      };
    };
    connect();
    return () => {
      closed = true;
      if (timer) clearTimeout(timer);
      es?.close();
    };
  }, [mode, activeWsId, refreshWorkspace]);

  // Sync navigation state to URL query parameters (shareable links & refresh restore).
  const activeWsSlug = state.workspaces.find((w) => w.id === state.activeWorkspaceId)?.slug || state.activeWorkspaceId;
  useEffect(() => {
    if (boot !== "ready" || mode === "checking") return;
    if (applyingPopStateRef.current) {
      applyingPopStateRef.current = false;
      return;
    }
    writeRouteToUrl(activeWsSlug, state.activePage, state.focus, true);
  }, [boot, mode, activeWsSlug, state.activePage, state.focus]);

  useEffect(() => {
    if (typeof window === "undefined") return;
    const onPop = () => {
      if (leaveGuardRef.current && !leaveGuardRef.current()) {
        writeRouteToUrl(activeWsSlug, stateRef.current.activePage, stateRef.current.focus, false);
        return;
      }
      const route = readRouteFromUrl();
      applyingPopStateRef.current = true;
      if (route.ws) {
        const target = stateRef.current.workspaces.find((w) => w.slug === route.ws || w.id === route.ws);
        if (target && target.id !== stateRef.current.activeWorkspaceId) {
          baseDispatch({ type: "SET_WORKSPACE", workspaceId: target.id });
          if (modeRef.current === "production") void refreshWorkspace(target.id).catch(() => undefined);
        }
      }
      if (route.page) {
        baseDispatch({ type: "SET_PAGE", page: route.page, focus: route.focus });
      }
    };
    window.addEventListener("popstate", onPop);
    return () => window.removeEventListener("popstate", onPop);
  }, [activeWsSlug, refreshWorkspace]);

  const workspace = state.workspaces.find((w) => w.id === state.activeWorkspaceId) || state.workspaces[0];

  const productionDispatch = (action: Action) => {
    const ws = stateRef.current.workspaces.find((w) => w.id === stateRef.current.activeWorkspaceId) || stateRef.current.workspaces[0];
    const fail = (e: unknown) => {
      const status = (e as { status?: number })?.status;
      if (status === 401) {
        setProductionMode(true);
        setMode("checking");
        setBoot("unauthorized");
        setBootError("令牌无效或已失效，请重新认证后继续");
        return;
      }
      toast.error(e instanceof Error ? e.message : String(e));
    };
    switch (action.type) {
      case "SET_PAGE":
      case "SET_CHANGE_DRAWER":
      case "SELECT_PIPELINE":
      case "SELECT_TOOL":
      case "SET_TOOL_FILTER_CONN":
      case "JUMP_TO_TOOLS_FOR_CONN":
        baseDispatch(action);
        return;
      case "SET_WORKSPACE": {
        baseDispatch(action);
        void refreshWorkspace(action.workspaceId).catch(fail);
        return;
      }
      case "CREATE_TOOL_AND_OPEN": {
        void (async () => {
          try {
            const unique = uniqueName(action.tool.name, ws.tools);
            const payload = { ...action.tool, name: unique };
            const saved = await api.createTool(ws.id, payload);
            await refreshWorkspace(ws.id);
            const savedId = String(saved.id);
            baseDispatch({ type: "SET_PAGE", page: "tools" });
            baseDispatch({ type: "SET_TOOL_FILTER_CONN", connectionId: String(saved.connectionId || payload.connectionId) });
            baseDispatch({ type: "SELECT_TOOL", id: savedId });
            toast.success(`已创建工具草稿：${unique}`);
          } catch (e) {
            fail(e);
          }
        })();
        return;
      }
      case "UPSERT_TOOL": {
        void (async () => {
          try {
            const exists = ws.tools.some((t) => t.id === action.tool.id);
            if (exists) await api.updateTool(ws.id, action.tool.id, action.tool);
            else await api.createTool(ws.id, action.tool);
            await refreshWorkspace(ws.id);
          } catch (e) {
            fail(e);
            await refreshWorkspace(ws.id).catch(() => undefined);
          }
        })();
        return;
      }
      case "DELETE_TOOL": {
        void (async () => {
          try {
            await api.deleteTool(ws.id, action.id);
            await refreshWorkspace(ws.id);
          } catch (e) {
            fail(e);
          }
        })();
        return;
      }
      case "SET_ENDPOINT_AUTH": {
        void (async () => {
          try {
            await api.updateEndpoint(ws.id, action.endpointId, { authMode: action.authMode });
            await refreshWorkspace(ws.id);
            toast.success(`端点鉴权已更新为：${action.authMode === "token" ? "Bearer Token" : "公开访问"}`);
          } catch (e) {
            fail(e);
            await refreshWorkspace(ws.id).catch(() => undefined);
          }
        })();
        return;
      }
      case "UPSERT_ENDPOINT": {
        void (async () => {
          try {
            const exists = ws.endpoints.some((ep) => ep.id === action.endpoint.id);
            if (exists) {
              await api.updateEndpoint(ws.id, action.endpoint.id, {
                name: action.endpoint.name,
                description: action.endpoint.description,
                authMode: action.endpoint.authMode,
                toolIds: action.endpoint.toolIds,
                prebuiltToolKeys: [],
                appIds: [],
              });
            } else {
              await api.createEndpoint(ws.id, {
                id: action.endpoint.id,
                slug: action.endpoint.slug,
                name: action.endpoint.name,
                description: action.endpoint.description,
                authMode: action.endpoint.authMode,
                toolIds: action.endpoint.toolIds,
              });
            }
            await refreshWorkspace(ws.id);
          } catch (e) {
            fail(e);
            await refreshWorkspace(ws.id).catch(() => undefined);
          }
        })();
        return;
      }
      case "TOGGLE_ENDPOINT_TOOL": {
        void (async () => {
          try {
            const ep = ws.endpoints.find((item) => item.id === action.endpointId);
            if (!ep) return;
            const has = ep.toolIds.includes(action.toolId);
            const toolIds = has ? ep.toolIds.filter((id) => id !== action.toolId) : [...ep.toolIds, action.toolId];
            await api.updateEndpoint(ws.id, ep.id, { toolIds });
            await refreshWorkspace(ws.id);
          } catch (e) {
            fail(e);
          }
        })();
        return;
      }
      case "DELETE_ENDPOINT": {
        void (async () => {
          try {
            await api.deleteEndpoint(ws.id, action.endpointId);
            await refreshWorkspace(ws.id);
            toast.info("端点已删除");
          } catch (e) {
            fail(e);
          }
        })();
        return;
      }
      case "ISSUE_ENDPOINT_TOKEN": {
        void (async () => {
          try {
            const res = await api.issueEndpointToken(ws.id, action.endpointId, action.label);
            setIssuedToken({ endpointId: action.endpointId, label: action.label, token: res.token });
            await refreshWorkspace(ws.id);
            toast.success(`已签发新 Token：${action.label}（仅显示一次，请立即保存）`);
          } catch (e) {
            fail(e);
          }
        })();
        return;
      }
      case "REVOKE_ENDPOINT_TOKEN": {
        void (async () => {
          try {
            await api.revokeEndpointToken(ws.id, action.endpointId, action.tokenId);
            await refreshWorkspace(ws.id);
            toast.info("已吊销凭据，立即生效");
          } catch (e) {
            fail(e);
          }
        })();
        return;
      }
      case "PUBLISH_RELEASE": {
        void (async () => {
          try {
            await api.publishRelease(ws.id, action.summary);
            await refreshWorkspace(ws.id);
            toast.success("已发布不可变版本快照");
          } catch (e) {
            fail(e);
          }
        })();
        return;
      }
      case "ROLLBACK_RELEASE": {
        void (async () => {
          try {
            await api.rollbackRelease(ws.id, action.releaseId);
            await refreshWorkspace(ws.id);
            toast.success("已切换到历史快照");
          } catch (e) {
            fail(e);
          }
        })();
        return;
      }
      case "SET_AUTONOMY_POLICY": {
        void (async () => {
          try {
            await api.patchWorkspace(ws.id, { autonomyPolicy: action.policy });
            await refreshWorkspace(ws.id);
            toast.success("自主权策略已更新");
          } catch (e) {
            fail(e);
          }
        })();
        return;
      }
      case "ISSUE_API_KEY": {
        void (async () => {
          try {
            const res = await api.issueAPIKey(ws.id, action.label, action.scopes);
            await refreshWorkspace(ws.id);
            toast.success(`已签发 Control API Key：${action.label}，令牌仅显示一次：${res.token}`, { duration: 20000 });
          } catch (e) {
            fail(e);
          }
        })();
        return;
      }
      case "REVOKE_API_KEY": {
        void (async () => {
          try {
            await api.revokeAPIKey(ws.id, action.keyId);
            await refreshWorkspace(ws.id);
            toast.info("Control API Key 已吊销，立即生效");
          } catch (e) {
            fail(e);
          }
        })();
        return;
      }
      case "REVIEW_CHANGE_REQUEST": {
        void (async () => {
          try {
            if (action.decision === "approved") await api.approveChangeRequest(ws.id, action.id);
            else await api.rejectChangeRequest(ws.id, action.id, "人工驳回");
            await refreshWorkspace(ws.id);
            toast.success(action.decision === "approved" ? "已批准并应用变更" : "已驳回变更申请");
          } catch (e) {
            fail(e);
          }
        })();
        return;
      }
      case "TOGGLE_ENDPOINT_PREBUILT":
      case "TOGGLE_ENDPOINT_APP":
      case "UPSERT_APP":
      case "DELETE_APP":
        toast.error("预置工具包与 MCP Apps 将在后续版本开放");
        return;
      case "RESET_DEMO":
        toast.error("生产模式数据由后端持久化，不能重置演示数据");
        return;
      case "PATCH":
      case "ADD_MODEL":
      case "SAVE_MODEL":
      case "DELETE_MODEL":
        toast.error("SQL Model 物化与目录编辑将在二期通过 dbt-duckdb 接入");
        return;
      default:
        toast.error("该操作将在后续阶段开放");
    }
  };

  const dispatch: React.Dispatch<Action> = (action) => {
    if (
      (action.type === "SET_PAGE" &&
        (action.page !== stateRef.current.activePage ||
          (action.focus ?? "") !== (stateRef.current.focus ?? ""))) ||
      (action.type === "SET_WORKSPACE" && action.workspaceId !== stateRef.current.activeWorkspaceId)
    ) {
      if (leaveGuardRef.current && !leaveGuardRef.current()) {
        return;
      }
    }
    if (action.type === "SET_PAGE") {
      const ws = stateRef.current.workspaces.find((w) => w.id === stateRef.current.activeWorkspaceId);
      writeRouteToUrl(ws?.slug || stateRef.current.activeWorkspaceId, action.page, action.focus, false);
    } else if (action.type === "SET_WORKSPACE") {
      const ws = stateRef.current.workspaces.find((w) => w.id === action.workspaceId);
      writeRouteToUrl(ws?.slug || action.workspaceId, stateRef.current.activePage, undefined, false);
    }
    if (modeRef.current === "production") productionDispatch(action);
    else baseDispatch(action);
  };

  const pendingCrCount = workspace?.changeRequests?.filter((c) => c.status === "pending").length ?? 0;
  const getEndpoint = (id: string) => workspace?.endpoints.find((e) => e.id === id);
  const clearIssuedToken = useCallback(() => setIssuedToken(null), []);

  const ctxValue = useMemo<StudioContextValue>(
    () => ({
      state,
      workspace,
      dispatch,
      pendingCrCount,
      getEndpoint,
      production,
      mode,
      refreshWorkspace,
      issuedToken,
      clearIssuedToken,
      sseStatus,
      lastSyncedAt,
      registerLeaveGuard,
    }),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [state, workspace, production, mode, refreshWorkspace, issuedToken, clearIssuedToken, pendingCrCount, sseStatus, lastSyncedAt, registerLeaveGuard],
  );

  if (forcedProduction && boot === "checking") {
    return <div className="flex h-screen items-center justify-center text-[13px] text-muted-foreground">正在连接数据工作台…</div>;
  }
  if (forcedProduction && boot === "unauthorized") {
    return (
      <div className="flex h-screen items-center justify-center bg-muted/20 p-6">
        <form
          className="w-full max-w-md space-y-4 rounded-xl border bg-card p-6 shadow-sm"
          onSubmit={(e) => {
            e.preventDefault();
            submitToken();
          }}
        >
          <div>
            <h1 className="text-[18px] font-semibold tracking-[-0.01em]">访问工作空间需要认证</h1>
            <p className="mt-1 text-[13px] leading-[20px] text-muted-foreground">{bootError || "请输入管理员令牌或工作空间 API Key。生产模式不会加载任何本地演示数据。"}</p>
          </div>
          <Input
            autoFocus
            type="password"
            aria-label="访问令牌"
            autoComplete="off"
            value={tokenInput}
            onChange={(e) => setTokenInput(e.target.value)}
            placeholder="管理员令牌或 ads_ctl_ 工作空间 API Key"
            className="h-9 w-full rounded-md border bg-background px-3 font-mono text-[12.5px] outline-none focus-visible:ring-2 focus-visible:ring-ring"
          />
          <div className="flex items-center justify-between gap-2">
            <Button
              type="button"
              variant="ghost"
              className="text-[12px] text-muted-foreground hover:text-foreground"
              onClick={() => {
                setAccessToken("");
                rememberAccessToken();
                setTokenInput("");
                void bootProduction();
              }}
            >
              清除本地令牌
            </Button>
            <Button type="submit" className="h-8 rounded-md bg-primary px-3.5 text-[13px] font-medium text-primary-foreground">
              验证并连接
            </Button>
          </div>
        </form>
      </div>
    );
  }
  if (forcedProduction && boot === "error") {
    return (
      <div className="flex h-screen items-center justify-center bg-muted/20 p-6">
        <div className="w-full max-w-md space-y-4 rounded-xl border border-destructive/30 bg-card p-6 shadow-sm">
          <div>
            <h1 className="text-[18px] font-semibold tracking-[-0.01em]">无法连接数据工作台服务</h1>
            <p className="mt-1 text-[13px] leading-[20px] text-muted-foreground">
              请检查网络或服务状态后重试。本地草稿已保留。
            </p>
          </div>
          <pre className="max-h-32 overflow-auto whitespace-pre-wrap rounded-md border bg-muted/40 p-2.5 font-mono text-[12px] text-muted-foreground">{bootError}</pre>
          <div className="flex justify-end gap-2">
            <Button
              onClick={() => void bootProduction()}
              className="h-8 rounded-md bg-primary px-3.5 text-[13px] font-medium text-primary-foreground"
            >
              重试
            </Button>
          </div>
        </div>
      </div>
    );
  }
  if (mode === "checking") {
    return <div className="flex h-screen items-center justify-center text-[13px] text-muted-foreground">正在连接数据工作台…</div>;
  }

  return <StudioContext.Provider value={ctxValue}>{children}</StudioContext.Provider>;
}

export function useStudio() {
  const ctx = useContext(StudioContext);
  if (!ctx) throw new Error("useStudio must be used inside StudioProvider");
  return ctx;
}
