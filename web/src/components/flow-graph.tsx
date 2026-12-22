import { ReactFlow, Background, Controls, Position, MarkerType } from "@xyflow/react";
import "@xyflow/react/dist/style.css";
import type { Step, StepResult } from "@/types/studio";
export { statuses } from "@/lib/flows";
import { labels, statuses } from "@/lib/flows";

export function Graph({
  steps,
  active,
  select,
  change,
  results,
}: {
  steps: Step[];
  active?: string;
  select?: (key: string) => void;
  change?: (s: Step[]) => void;
  results?: StepResult[];
}) {
  return (
    <div className="h-full min-h-64 rounded-lg border bg-muted/20">
      <ReactFlow
        key={steps.map((s) => s.id).join()}
        fitView
        fitViewOptions={{ padding: 0.2, maxZoom: 1.1 }}
        minZoom={0.2}
        nodes={steps.map((s) => {
          const status = results?.find((r) => r.id === s.id)?.status;
          return {
            id: s.id,
            position: { x: s.x, y: s.y },
            sourcePosition: Position.Right,
            targetPosition: Position.Left,
            style: {
              width: 188,
              padding: "10px 14px",
              background: "var(--card)",
              color: "var(--foreground)",
              borderRadius: 9,
              border:
                "1px solid " +
                (status === "failed" ? "#dc5454" : active === s.id ? "#0d9488" : "var(--border)"),
              boxShadow: active === s.id ? "0 0 0 3px #0d948824" : "0 2px 4px #00000009",
            },
            data: {
              label: (
                <div className="text-left">
                  <div className={status === "failed" ? "text-red-500" : "text-teal-600"}>
                    {labels[s.kind]} {status && " · " + statuses[status]}
                  </div>
                  <div className="truncate mt-1 text-xs font-medium">{s.label}</div>
                </div>
              ),
            },
          };
        })}
        edges={steps.flatMap((s) =>
          s.parents.map((p) => ({
            id: p + "_" + s.id,
            source: p,
            target: s.id,
            type: "smoothstep",
            markerEnd: { type: MarkerType.ArrowClosed },
          })),
        )}
        nodesDraggable={!!change}
        nodesConnectable={!!change}
        deleteKeyCode={null}
        onNodeClick={(_, n) => select?.(n.id)}
        onNodesChange={(changes) => {
          const positions = changes.toArray().filter((c) => c.type === "position" && c.position);
          if (positions.length)
            change?.(
              steps.map((s) => {
                const c = positions.find((p) => p.id === s.id);
                return c?.type === "position" ? { ...s, ...c.position } : s;
              }),
            );
        }}
        onConnect={({ source, target }) =>
          change?.(
            steps.map((s) => (s.id === target ? { ...s, parents: [...new Set([...s.parents, source])] } : s)),
          )
        }
        onEdgeDoubleClick={(_, e) =>
          change?.(
            steps.map((s) =>
              s.id === e.target ? { ...s, parents: s.parents.filter((p) => p !== e.source) } : s,
            ),
          )
        }
      >
        <Background />
        <Controls showInteractive={false} />
      </ReactFlow>
    </div>
  );
}
