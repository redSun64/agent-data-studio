import { AlertTriangle, ArrowRight } from "lucide-react";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";

export interface ImpactResponse {
  kind: string;
  id: string;
  items: { kind: string; id: string; name: string; depth: number; relation: string; paths?: string[][] }[];
  byKind: Record<string, number>;
  counts: { total: number };
  complete: boolean;
  truncated: boolean;
  warnings: string[];
  note: string;
}

const KIND_LABELS: Record<string, string> = {
  asset: "资产表",
  model: "SQL 模型",
  workflow: "工作流",
  tool: "MCP 工具",
};

export function ImpactDialog({
  open,
  title,
  description,
  impact,
  loading,
  confirmLabel = "确认继续",
  destructive = true,
  onCancel,
  onConfirm,
  onJump,
}: {
  open: boolean;
  title: string;
  description: string;
  impact: ImpactResponse | null;
  loading?: boolean;
  confirmLabel?: string;
  destructive?: boolean;
  onCancel: () => void;
  onConfirm: () => void;
  onJump?: (kind: string, id: string) => void;
}) {
  return (
    <Dialog open={open} onOpenChange={(v) => { if (!v) onCancel(); }}>
      <DialogContent className="max-w-xl">
        <DialogHeader>
          <DialogTitle>{title}</DialogTitle>
          <DialogDescription>{description}</DialogDescription>
        </DialogHeader>

        {loading ? (
          <div className="py-6 text-center text-[12.5px] text-muted-foreground">正在分析直接与间接下游影响…</div>
        ) : impact ? (
          <div className="space-y-3 text-[12.5px]">
            {!impact.complete && (
              <div className="flex items-start gap-2 rounded-md border border-amber-500/40 bg-amber-500/10 p-2.5 text-[12px] text-amber-900 dark:text-amber-200">
                <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
                <div>
                  <div className="font-medium">影响分析不完整，请勿视为“无影响”</div>
                  <div className="mt-0.5">{(impact.warnings ?? []).join("；")}</div>
                </div>
              </div>
            )}

            <div className="flex flex-wrap gap-2">
              {(["asset", "model", "workflow", "tool"] as const).map((k) => (
                <Badge key={k} variant="outline" className="tabular-nums">
                  {KIND_LABELS[k]}：{impact.byKind?.[k] ?? 0}
                </Badge>
              ))}
            </div>

            {impact.items.length === 0 ? (
              <div className="rounded-md border border-dashed p-4 text-center text-[12px] text-muted-foreground">
                {impact.complete ? "未检测到受影响的下游对象。" : "覆盖不完整，未返回匹配下游对象。"}
              </div>
            ) : (
              <div className="max-h-64 space-y-1.5 overflow-y-auto rounded-md border p-2">
                {impact.items.map((it) => (
                  <div key={`${it.kind}:${it.id}`} className="rounded-md border bg-muted/20 p-2">
                    <div className="flex items-center justify-between gap-2">
                      <div className="flex min-w-0 items-center gap-2">
                        <Badge variant="secondary" className="shrink-0 text-[10.5px]">
                          {KIND_LABELS[it.kind] ?? it.kind}
                        </Badge>
                        <span className="truncate font-medium">{it.name}</span>
                        <span className="shrink-0 text-[11px] text-muted-foreground">
                          {it.depth <= 1 ? "直接" : `间接(${it.depth}层)`}
                        </span>
                      </div>
                      {onJump && (
                        <Button size="xs" variant="ghost" onClick={() => onJump(it.kind, it.id)}>
                          查看 <ArrowRight className="h-3 w-3" />
                        </Button>
                      )}
                    </div>
                    {it.paths && it.paths.length > 0 && (
                      <div className="mt-1 space-y-0.5 font-mono text-[10.5px] text-muted-foreground">
                        {it.paths.slice(0, 2).map((p, idx) => (
                          <div key={idx} className="truncate">路径：{p.join(" → ")}</div>
                        ))}
                      </div>
                    )}
                  </div>
                ))}
              </div>
            )}
            <p className="text-[11px] text-muted-foreground">{impact.note}</p>
          </div>
        ) : null}

        <DialogFooter>
          <Button variant="outline" size="sm" onClick={onCancel}>
            取消
          </Button>
          <Button
            variant={destructive ? "destructive" : "default"}
            size="sm"
            disabled={loading}
            onClick={onConfirm}
          >
            {confirmLabel}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
