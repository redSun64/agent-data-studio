import { useEffect, useState } from "react";
import { AlertTriangle, CheckCircle2, RefreshCw } from "lucide-react";
import { toast } from "sonner";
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
import { api } from "@/lib/api";

interface WorkflowCutoverDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  wsId: string;
  workflowId: string;
  workflowName: string;
  onChanged?: () => void;
}

export function WorkflowCutoverDialog({
  open,
  onOpenChange,
  wsId,
  workflowId,
  workflowName,
  onChanged,
}: WorkflowCutoverDialogProps) {
  const [loading, setLoading] = useState(false);
  const [switching, setSwitching] = useState(false);
  const [diff, setDiff] = useState<Record<string, unknown> | null>(null);
  const [error, setError] = useState("");

  const load = async () => {
    setLoading(true);
    setError("");
    try {
      const res = await api.getWorkflowShadowDiff(wsId, workflowId);
      setDiff(res);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    if (open && workflowId) void load();
  }, [open, wsId, workflowId]);

  const switchMode = async (mode: "legacy" | "shadow" | "node") => {
    setSwitching(true);
    setError("");
    try {
      await api.cutoverWorkflow(wsId, workflowId, mode);
      toast.success(
        mode === "node"
          ? `已切换「${workflowName}」至节点级调度（旧整表工作流已停用）`
          : mode === "shadow"
            ? `已启用「${workflowName}」影子对比模式`
            : `已回滚「${workflowName}」至旧整表工作流调度`,
      );
      await load();
      onChanged?.();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setSwitching(false);
    }
  };

  const matched = (diff?.matchedTasks as { name?: string; taskName?: string; stepLabel?: string; outputName?: string }[]) || [];
  const unmigrated = (diff?.unmigratedSteps as string[]) || [];
  const blockedReasons = (diff?.blockedReasons as string[]) || [];
  const mode = String(diff?.currentMode || (diff?.cutover as { mode?: string } | undefined)?.mode || "legacy");
  const canCutover = Boolean(diff?.canCutover ?? (matched.length > 0 && unmigrated.length === 0 && blockedReasons.length === 0));

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-xl">
        <DialogHeader>
          <DialogTitle className="flex items-center gap-2">
            <span>新旧调度切换 · {workflowName}</span>
            <Badge variant={mode === "node" ? "default" : "outline"} className="text-[11px]">
              当前：{mode === "node" ? "节点级" : mode === "shadow" ? "影子对比" : "旧工作流"}
            </Badge>
          </DialogTitle>
          <DialogDescription>
            切流前必须通过影子映射核对（全部步骤已映射、已发布且启用）；回滚时仅暂停本工作流独享节点，保留被其他任务引用的共享上游。
          </DialogDescription>
        </DialogHeader>

        <div className="space-y-3 text-[12.5px]">
          {error && (
            <div className="rounded-lg border border-destructive/40 bg-destructive/10 px-3 py-2 text-[12px] text-destructive">
              {error}
            </div>
          )}

          {loading ? (
            <div className="py-6 text-center text-muted-foreground">正在计算影子对比…</div>
          ) : diff ? (
            <>
              <div className="grid grid-cols-3 gap-2 text-center">
                <div className="rounded-lg border bg-muted/20 p-2.5">
                  <div className="text-[15px] font-semibold tabular-nums">{matched.length}</div>
                  <div className="text-[11px] text-muted-foreground">已映射节点</div>
                </div>
                <div className="rounded-lg border bg-muted/20 p-2.5">
                  <div className="text-[15px] font-semibold tabular-nums">{unmigrated.length}</div>
                  <div className="text-[11px] text-muted-foreground">未迁移步骤</div>
                </div>
                <div className="rounded-lg border bg-muted/20 p-2.5">
                  <div className="flex items-center justify-center gap-1 text-[13px] font-semibold">
                    {canCutover ? (
                      <>
                        <CheckCircle2 className="h-4 w-4 text-teal-600" /> 可切流
                      </>
                    ) : (
                      <>
                        <AlertTriangle className="h-4 w-4 text-amber-600" /> 被阻断
                      </>
                    )}
                  </div>
                  <div className="text-[11px] text-muted-foreground">切流校验</div>
                </div>
              </div>

              {blockedReasons.length > 0 && (
                <div className="space-y-1 rounded-lg border border-amber-500/40 bg-amber-500/10 p-3 text-[12px] text-amber-900 dark:text-amber-200">
                  <div className="font-semibold">阻断原因</div>
                  {blockedReasons.map((r) => (
                    <div key={r}>• {r}</div>
                  ))}
                </div>
              )}

              {unmigrated.length > 0 && (
                <div className="space-y-1 rounded-lg border p-3">
                  <div className="text-[12px] font-medium">未迁移步骤</div>
                  <div className="flex flex-wrap gap-1.5">
                    {unmigrated.map((u) => (
                      <Badge key={u} variant="outline" className="font-mono text-[11px]">
                        {u}
                      </Badge>
                    ))}
                  </div>
                </div>
              )}

              {matched.length > 0 && (
                <div className="space-y-1 rounded-lg border p-3">
                  <div className="text-[12px] font-medium">已映射节点任务</div>
                  <div className="space-y-1">
                    {matched.map((m, i) => (
                      <div key={i} className="flex items-center justify-between font-mono text-[11.5px]">
                        <span>{m.stepLabel || m.name || "—"}</span>
                        <span className="text-muted-foreground">→ {m.taskName || m.name || m.outputName || "—"}</span>
                      </div>
                    ))}
                  </div>
                </div>
              )}
            </>
          ) : null}
        </div>

        <DialogFooter className="flex-wrap justify-between gap-2 sm:justify-between">
          <Button size="sm" variant="ghost" disabled={loading} onClick={() => void load()}>
            <RefreshCw className="h-3.5 w-3.5" /> 刷新对比
          </Button>
          <div className="flex flex-wrap items-center gap-2">
            <Button size="sm" variant="outline" disabled={switching} onClick={() => void switchMode("shadow")}>
              影子对比
            </Button>
            <Button size="sm" variant="outline" disabled={switching} onClick={() => void switchMode("legacy")}>
              回滚旧工作流
            </Button>
            <Button size="sm" disabled={switching || !canCutover} onClick={() => void switchMode("node")}>
              切流至节点级
            </Button>
          </div>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
