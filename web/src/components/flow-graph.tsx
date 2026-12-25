import { useEffect, useMemo, useRef } from "react";
import {
  Background,
  BackgroundVariant,
  Controls,
  Handle,
  MarkerType,
  Position,
  ReactFlow,
  useNodesState,
  type Node,
  type NodeProps,
} from "@xyflow/react";
import "@xyflow/react/dist/style.css";
import { Clock, Code2, GitBranch, ShieldCheck, SquareTerminal } from "lucide-react";
import { labels, outputNameOf, statuses } from "@/lib/flows";
import { cn } from "@/lib/utils";
import type { Step, StepKind, StepResult } from "@/types/studio";

export { statuses } from "@/lib/flows";

export const NODE_META: Record<
  StepKind,
  {
    icon: React.ComponentType<{ className?: string }>;
    headerBg: string;
    iconTone: string;
    labelTone: string;
  }
> = {
  sync: {
    icon: GitBranch,
    headerBg: "bg-sky-500/8 dark:bg-sky-400/10",
    iconTone: "text-sky-600 dark:text-sky-400",
    labelTone: "text-sky-700 dark:text-sky-300",
  },
  ready: {
    icon: Clock,
    headerBg: "bg-cyan-500/8 dark:bg-cyan-400/10",
    iconTone: "text-cyan-600 dark:text-cyan-400",
    labelTone: "text-cyan-700 dark:text-cyan-300",
  },
  model: {
    icon: SquareTerminal,
    headerBg: "bg-teal-500/10 dark:bg-teal-400/12",
    iconTone: "text-teal-600 dark:text-teal-400",
    labelTone: "text-teal-700 dark:text-teal-300",
  },
  check: {
    icon: ShieldCheck,
    headerBg: "bg-amber-500/10 dark:bg-amber-400/12",
    iconTone: "text-amber-600 dark:text-amber-400",
    labelTone: "text-amber-700 dark:text-amber-300",
  },
  query: {
    icon: Code2,
    headerBg: "bg-violet-500/8 dark:bg-violet-400/10",
    iconTone: "text-violet-600 dark:text-violet-400",
    labelTone: "text-violet-700 dark:text-violet-300",
  },
};

type TaskNodeData = {
  step: Step;
  slug: string;
  active: boolean;
  result?: StepResult;
  connectable: boolean;
};

function DataWorksTaskNode({ data }: NodeProps) {
  const { step, slug, active, result, connectable } = data as unknown as TaskNodeData;
  const meta = NODE_META[step.kind];
  const Icon = meta.icon;
  const outName = outputNameOf(slug, step);
  const extCount = step.externalDeps?.length ?? 0;

  const statusTone =
    result?.status === "failed"
      ? "bg-rose-500/12 text-rose-700 dark:text-rose-300"
      : result?.status === "success"
        ? "bg-emerald-500/12 text-emerald-700 dark:text-emerald-300"
        : result?.status === "reused"
          ? "bg-sky-500/12 text-sky-700 dark:text-sky-300"
          : result?.status === "waiting"
            ? "bg-zinc-500/12 text-zinc-600 dark:text-zinc-400"
            : "";

  const subtitle = result
    ? `${result.detail}${result.ms > 0 ? ` · ${result.ms}ms` : ""}`
    : step.kind === "check"
      ? `质量阈值 ≥ ${step.min ?? 1} 行`
      : step.kind === "ready"
        ? "就绪校验 · 延迟 ≤ 60s"
        : step.kind === "sync"
          ? "批同步任务"
          : step.kind === "query"
            ? (step.sql || "SELECT 1").replace(/\s+/g, " ")
            : "DuckDB 物化模型";

  return (
    <div className="relative w-[228px]">
      <Handle
        type="target"
        position={Position.Left}
        isConnectable={connectable}
        className="!-left-1 !h-2 !w-2 !border-[1.5px] !border-card !bg-teal-600"
      />

      <div
        className={cn(
          "overflow-hidden rounded-lg border bg-card text-card-foreground",
          result?.status === "failed"
            ? "border-rose-500/70"
            : active
              ? "border-teal-600 ring-2 ring-teal-600/20"
              : "border-border shadow-[0_1px_2px_rgb(0_0_0/0.04)] hover:border-foreground/30",
        )}
      >
        <div className={cn("flex items-center justify-between gap-2 border-b px-2.5 py-1.5", meta.headerBg)}>
          <span className={cn("inline-flex items-center gap-1.5 text-[12px] font-medium", meta.labelTone)}>
            <Icon className={cn("h-3 w-3 shrink-0", meta.iconTone)} />
            {labels[step.kind]}
          </span>
          {result ? (
            <span className={cn("rounded px-1.5 py-px text-[12px] font-medium", statusTone)}>
              {statuses[result.status]}
            </span>
          ) : null}
        </div>

        <div className="space-y-1 px-3 py-2.5 text-left">
          <div className="truncate text-[13px] leading-[18px] font-semibold text-foreground">
            {step.label}
          </div>
          <div className="truncate text-[12px] leading-[18px] text-muted-foreground tabular-nums">
            {subtitle}
          </div>
          <div className="flex items-center gap-1 pt-0.5 text-[12px] leading-[18px] text-muted-foreground/85">
            <span className="truncate" title={`节点输出名：${outName}`}>
              输出 <span className="font-mono text-[11px]">{outName}</span>
            </span>
            {extCount > 0 && (
              <span className="shrink-0 rounded bg-muted px-1 text-[12px] text-foreground">
                +{extCount}
              </span>
            )}
            {step.dependsOnPrev && (
              <span className="shrink-0 rounded bg-amber-500/12 px-1 text-[12px] text-amber-700 dark:text-amber-300">
                自依赖
              </span>
            )}
          </div>
        </div>
      </div>

      <Handle
        type="source"
        position={Position.Right}
        isConnectable={connectable}
        className="!-right-1 !h-2 !w-2 !border-[1.5px] !border-card !bg-teal-600"
      />
    </div>
  );
}

const NODE_TYPES = { task: DataWorksTaskNode };

function buildNodes(
  steps: Step[],
  slug: string,
  active: string | undefined,
  results: StepResult[] | undefined,
  connectable: boolean,
): Node[] {
  return steps.map((s) => ({
    id: s.id,
    type: "task",
    position: { x: s.x, y: s.y },
    data: {
      step: s,
      slug,
      active: active === s.id,
      result: results?.find((r) => r.id === s.id),
      connectable,
    },
  }));
}

export function Graph({
  steps,
  slug = "workspace",
  active,
  select,
  change,
  onConnectEdge,
  onDisconnectEdge,
  results,
}: {
  steps: Step[];
  slug?: string;
  active?: string;
  select?: (key: string) => void;
  change?: (s: Step[]) => void;
  onConnectEdge?: (source: string, target: string) => void;
  onDisconnectEdge?: (source: string, target: string) => void;
  results?: StepResult[];
}) {
  const connectable = Boolean(change || onConnectEdge || onDisconnectEdge);
  const draggingRef = useRef(false);
  const skipFitRef = useRef(false);
  const sigRef = useRef("");
  const rfRef = useRef<{ fitView: (opts?: { padding?: number; maxZoom?: number }) => unknown } | null>(null);
  const [nodes, setNodes, onNodesChange] = useNodesState<Node>(
    buildNodes(steps, slug, active, results, connectable),
  );

  // Sync external updates (auto-layout, add/remove node, selection, results) without interrupting drag.
  // Refit the viewport when layout positions/topology change so 3+ node flows fit inside the
  // center column at 1280×900 without being clipped behind the right inspector panel.
  useEffect(() => {
    if (draggingRef.current) return;
    setNodes(buildNodes(steps, slug, active, results, connectable));
    const sig = steps.map((s) => `${s.id}:${s.x}:${s.y}`).join("|");
    const changed = sig !== sigRef.current;
    sigRef.current = sig;
    if (changed && !skipFitRef.current) {
      requestAnimationFrame(() => {
        rfRef.current?.fitView({ padding: 0.08, maxZoom: 1.05 });
      });
    }
    skipFitRef.current = false;
  }, [steps, slug, active, results, connectable, setNodes]);

  const edges = useMemo(() => {
    const statusOf = (id: string) => results?.find((r) => r.id === id)?.status;
    return steps.flatMap((s) =>
      s.parents.map((p) => {
        const targetStatus = statusOf(s.id);
        const sourceStatus = statusOf(p);
        const isAuto = Boolean(s.autoParseDeps !== false && s.autoParents?.includes(p));
        const stroke =
          targetStatus === "failed"
            ? "#e11d48"
            : sourceStatus === "success" && targetStatus === "success"
              ? "#0d9488"
              : active === s.id || active === p
                ? "#0d9488"
                : "var(--muted-foreground)";
        return {
          id: `${p}_${s.id}`,
          source: p,
          target: s.id,
          type: "smoothstep",
          animated: false,
          label: isAuto ? "SQL" : undefined,
          labelStyle: isAuto ? { fontSize: 10, fill: "var(--muted-foreground)" } : undefined,
          labelBgStyle: isAuto ? { fill: "var(--card)", fillOpacity: 0.9 } : undefined,
          labelBgPadding: [4, 2] as [number, number],
          labelBgBorderRadius: 4,
          style: {
            stroke,
            strokeWidth: active === s.id || active === p ? 2 : 1.5,
            strokeDasharray: targetStatus === "waiting" ? "5 4" : undefined,
            opacity: active && active !== s.id && active !== p ? 0.45 : 0.9,
          },
          markerEnd: {
            type: MarkerType.ArrowClosed,
            width: 14,
            height: 14,
            color: stroke,
          },
        };
      }),
    );
  }, [steps, active, results]);

  return (
    <div className="h-full min-h-[280px] w-full overflow-hidden rounded-lg border bg-muted/15">
      <ReactFlow
        nodeTypes={NODE_TYPES}
        nodes={nodes}
        edges={edges}
        fitView
        fitViewOptions={{ padding: 0.08, maxZoom: 1.05 }}
        minZoom={0.25}
        maxZoom={1.6}
        onInit={(inst) => {
          rfRef.current = inst as unknown as { fitView: (opts?: { padding?: number; maxZoom?: number }) => unknown };
        }}
        snapToGrid
        snapGrid={[12, 12]}
        nodesDraggable={connectable}
        nodesConnectable={connectable}
        deleteKeyCode={null}
        onPaneClick={() => select?.("")}
        onNodeClick={(_, n) => select?.(n.id)}
        onNodesChange={onNodesChange}
        onNodeDragStart={() => {
          draggingRef.current = true;
        }}
        onNodeDragStop={(_, node) => {
          draggingRef.current = false;
          skipFitRef.current = true;
          change?.(
            steps.map((s) =>
              s.id === node.id ? { ...s, x: Math.round(node.position.x), y: Math.round(node.position.y) } : s,
            ),
          );
        }}
        onConnect={({ source, target }) => {
          if (!source || !target || source === target) return;
          if (onConnectEdge) {
            onConnectEdge(source, target);
            return;
          }
          change?.(
            steps.map((s) =>
              s.id === target ? { ...s, parents: [...new Set([...s.parents, source])] } : s,
            ),
          );
        }}
        onEdgeDoubleClick={(_, e) => {
          if (onDisconnectEdge) {
            onDisconnectEdge(e.source, e.target);
            return;
          }
          change?.(
            steps.map((s) =>
              s.id === e.target ? { ...s, parents: s.parents.filter((p) => p !== e.source) } : s,
            ),
          );
        }}
      >
        <Background variant={BackgroundVariant.Dots} gap={18} size={1} color="var(--border)" />
        <Controls showInteractive={false} />
      </ReactFlow>
    </div>
  );
}
