import { useEffect, useState } from "react";
import { ArrowRight, GitBranch, Terminal } from "lucide-react";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { api } from "@/lib/api";

interface AssetProvenance {
  sourceTask?: {
    taskId: string;
    name: string;
    kind: string;
    refId: string;
    outputName: string;
    enabled: boolean;
    publishedRevision: number;
  };
  latestCompletedExecution?: NonNullable<AssetProvenance["recentExecutions"]>[number];
  currentLogicalPeriod?: string;
  lastSuccessAt?: string;
  lastSuccessRowCount?: number;
  lastSuccessVersionId?: string;
  lastDagsterRunId?: string;
  lastReleaseId?: string;
  directUpstreams?: { taskId?: string; outputName: string; depType: string; source: string }[];
  directDownstreams?: { taskId: string; name: string; outputName: string; depType: string; source: string }[];
  recentExecutions?: {
    execKey: string;
    dagsterRunId: string;
    releaseId: string;
    logicalPeriod: string;
    bizDate: string;
    status: string;
    rowCount: number;
    outputVersionId: string;
    finishedAt?: string;
    durationMs: number;
    logText?: string;
    error?: string;
  }[];
}

function stripAnsi(s: string): string {
  return s.replace(/\u001b\[[0-9;]*[a-zA-Z]/g, "");
}

export function AssetProvenanceBar({
  wsId,
  assetId,
  onOpenModel,
  onOpenOps,
}: {
  wsId: string;
  assetId: string;
  onOpenModel?: (modelId: string) => void;
  onOpenOps?: () => void;
}) {
  const [prov, setProv] = useState<AssetProvenance | null>(null);
  const [logExec, setLogExec] = useState<NonNullable<AssetProvenance["recentExecutions"]>[number] | null>(null);

  useEffect(() => {
    let cancelled = false;
    setProv(null);
    setLogExec(null);
    void api
      .getAssetDetail(wsId, assetId)
      .then((res) => {
        if (!cancelled) setProv(res as unknown as AssetProvenance);
      })
      .catch(() => {
        if (!cancelled) setProv(null);
      });
    return () => {
      cancelled = true;
    };
  }, [wsId, assetId]);

  if (!prov || (!prov.sourceTask && !(prov.recentExecutions && prov.recentExecutions.length > 0))) {
    return null;
  }

  return (
    <div className="mb-3 rounded-lg border bg-muted/20 px-3.5 py-2.5 text-[12px]">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2">
          <GitBranch className="h-3.5 w-3.5 text-muted-foreground" />
          <span className="font-medium">产出与调度血缘</span>
          {prov.sourceTask && (
            <Badge variant="outline" className="text-[11px]">
              来源：{prov.sourceTask.name} ({prov.sourceTask.kind})
            </Badge>
          )}
          {prov.lastSuccessVersionId && (
            <span className="font-mono text-[11px] text-muted-foreground tabular-nums">
              当前正式 {prov.currentLogicalPeriod} · {prov.lastSuccessVersionId}
              {prov.lastSuccessRowCount != null && <> · {prov.lastSuccessRowCount.toLocaleString()} 行</>}
            </span>
          )}
          {prov.lastSuccessAt && (
            <span className="font-mono text-[11px] text-muted-foreground tabular-nums">
              {prov.lastSuccessAt.slice(0, 19).replace("T", " ")}Z
            </span>
          )}
        </div>
        <div className="flex flex-wrap items-center gap-1.5">
          {prov.sourceTask?.kind === "model" && onOpenModel && (
            <Button size="xs" variant="outline" onClick={() => onOpenModel(prov.sourceTask!.refId)}>
              跳转模型 <ArrowRight className="h-3 w-3" />
            </Button>
          )}
          {prov.recentExecutions?.[0] && (
            <Button size="xs" variant="outline" onClick={() => setLogExec(prov.recentExecutions![0])}>
              <Terminal className="h-3 w-3" /> 最近日志
            </Button>
          )}
          {onOpenOps && (
            <Button size="xs" variant="outline" onClick={onOpenOps}>
              调度实例
            </Button>
          )}
        </div>
      </div>
      {prov.latestCompletedExecution && (
        <div className="mt-2 flex flex-wrap items-center gap-2">
          <span>最近完成</span>
          <span className="font-mono">{prov.latestCompletedExecution.logicalPeriod} · {prov.latestCompletedExecution.outputVersionId || "未生成新版本"}</span>
          {prov.latestCompletedExecution.outputVersionId && prov.latestCompletedExecution.outputVersionId !== prov.lastSuccessVersionId && (
            <Badge variant="outline">历史版本</Badge>
          )}
        </div>
      )}
      {((prov.directUpstreams?.length ?? 0) > 0 || (prov.directDownstreams?.length ?? 0) > 0) && (
        <div className="mt-1.5 flex flex-wrap gap-x-4 gap-y-1 text-[11px] text-muted-foreground">
          {(prov.directUpstreams?.length ?? 0) > 0 && (
            <span>
              上游依赖：{prov.directUpstreams!.map((u) => u.outputName).join("、")}
            </span>
          )}
          {(prov.directDownstreams?.length ?? 0) > 0 && (
            <span>
              下游消费：{prov.directDownstreams!.map((d) => d.name).join("、")}
            </span>
          )}
          {prov.lastReleaseId && <span className="font-mono">release: {prov.lastReleaseId}</span>}
          {prov.lastDagsterRunId && <span className="font-mono">run: {prov.lastDagsterRunId.slice(0, 12)}</span>}
        </div>
      )}

      <Dialog open={Boolean(logExec)} onOpenChange={(o) => !o && setLogExec(null)}>
        <DialogContent className="max-w-3xl">
          <DialogHeader>
            <DialogTitle className="font-mono text-[13.5px]">
              最近执行日志 · {logExec?.logicalPeriod || logExec?.bizDate} · {logExec?.status}
            </DialogTitle>
            <DialogDescription className="font-mono text-[11px]">
              release={logExec?.releaseId} · run={logExec?.dagsterRunId} · version={logExec?.outputVersionId || "—"}
            </DialogDescription>
          </DialogHeader>
          <pre className="max-h-[400px] overflow-auto rounded-lg border bg-muted/30 p-3 font-mono text-[11.5px] whitespace-pre-wrap">
            {logExec?.error ? `错误：${stripAnsi(logExec.error)}\n\n` : ""}
            {logExec?.logText ? stripAnsi(logExec.logText) : "无日志文本"}
          </pre>
        </DialogContent>
      </Dialog>
    </div>
  );
}
