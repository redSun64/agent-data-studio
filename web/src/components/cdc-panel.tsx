import { useCallback, useEffect, useState } from "react";
import { Activity, Pause, Play, RotateCcw, Trash2 } from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { api, type CDCBatch, type CDCJob } from "@/lib/api";

function statusTone(status: string) {
  if (status === "running") return "bg-emerald-500/12 text-emerald-700 dark:text-emerald-300 border-emerald-500/25";
  if (status === "error") return "bg-rose-500/12 text-rose-700 dark:text-rose-300 border-rose-500/25";
  return "bg-zinc-500/12 text-zinc-700 dark:text-zinc-300 border-zinc-500/25";
}

function shortPosition(pos: string) {
  if (!pos) return "尚未开始";
  try {
    const p = JSON.parse(pos) as { file?: string; pos?: number; lsn?: string };
    if (p.lsn) return `LSN ${p.lsn}`;
    if (p.file) return `${p.file}:${p.pos ?? 0}`;
  } catch {
    // fall through
  }
  return pos;
}

export function CdcJobsPanel({
  workspaceId,
  reloadKey = 0,
}: {
  workspaceId: string;
  reloadKey?: number;
}) {
  const [jobs, setJobs] = useState<CDCJob[]>([]);
  const [loading, setLoading] = useState(false);
  const [busyId, setBusyId] = useState("");
  const [selectedId, setSelectedId] = useState("");
  const [batches, setBatches] = useState<CDCBatch[]>([]);

  const loadJobs = useCallback(async () => {
    if (!workspaceId) return;
    setLoading(true);
    try {
      const r = await api.listCDCJobs(workspaceId);
      setJobs(r.cdcJobs || []);
      setSelectedId((cur) => (cur && r.cdcJobs?.some((j) => j.id === cur) ? cur : r.cdcJobs?.[0]?.id || ""));
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setLoading(false);
    }
  }, [workspaceId]);

  useEffect(() => {
    void loadJobs();
  }, [loadJobs, reloadKey]);

  const loadBatches = useCallback(
    async (jobId: string) => {
      if (!workspaceId || !jobId) {
        setBatches([]);
        return;
      }
      try {
        const r = await api.listCDCBatches(workspaceId, jobId);
        setBatches(r.batches || []);
      } catch {
        setBatches([]);
      }
    },
    [workspaceId],
  );

  useEffect(() => {
    if (selectedId) void loadBatches(selectedId);
  }, [selectedId, loadBatches, jobs]);

  useEffect(() => {
    const t = window.setInterval(() => {
      void loadJobs();
      if (selectedId) void loadBatches(selectedId);
    }, 3000);
    return () => window.clearInterval(t);
  }, [loadJobs, loadBatches, selectedId]);

  const runAction = async (job: CDCJob, action: "start" | "stop" | "reset" | "delete") => {
    setBusyId(job.id);
    try {
      if (action === "start") await api.startCDCJob(workspaceId, job.id);
      else if (action === "stop") await api.stopCDCJob(workspaceId, job.id);
      else if (action === "reset") await api.resetCDCJob(workspaceId, job.id);
      else {
        if (!confirm(`删除实时同步任务「${job.name}」？已发布的 DuckLake 资产会保留。`)) return;
        await api.deleteCDCJob(workspaceId, job.id);
        if (selectedId === job.id) setSelectedId("");
      }
      await loadJobs();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setBusyId("");
    }
  };

  const selectedJob = jobs.find((j) => j.id === selectedId);

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2 rounded-xl border bg-card px-4 py-3">
        <div className="flex items-center gap-2 text-[12.5px] text-muted-foreground">
          <Activity className="h-4 w-4 text-teal-600" />
          基于 MySQL Binlog / PostgreSQL 逻辑复制持续采集，按源表创建实时同步任务：选择数据源 → 选择表与主键 → 确认启动。
        </div>
        <Button variant="outline" size="sm" onClick={() => void loadJobs()} disabled={loading}>
          刷新
        </Button>
      </div>

      <div className="grid gap-3 lg:grid-cols-[minmax(0,1fr)_minmax(0,1fr)]">
        <div className="min-w-0 rounded-xl border bg-card">
          <div className="border-b px-4 py-3 text-[12px] text-muted-foreground">
            实时同步任务 ({jobs.length})
          </div>
          <div className="max-h-[520px] divide-y overflow-y-auto">
            {jobs.length === 0 ? (
              <div className="p-8 text-center text-[12.5px] text-muted-foreground">
                暂无实时同步任务，点击右上角「新建实时同步」创建
              </div>
            ) : (
              jobs.map((j) => (
                <button
                  key={j.id}
                  type="button"
                  onClick={() => setSelectedId(j.id)}
                  className={`block w-full px-4 py-2.5 text-left transition-colors hover:bg-muted/40 ${
                    selectedId === j.id ? "bg-muted/50" : ""
                  }`}
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="truncate text-[13px] font-medium">{j.name}</span>
                    <Badge variant="outline" className={statusTone(j.status)}>
                      {j.status === "running" ? "运行中" : j.status === "error" ? "异常" : "已停止"}
                    </Badge>
                  </div>
                  <div className="mt-1 font-mono text-[11.5px] text-muted-foreground">
                    {j.sourceSchema}.{j.sourceTable} → {j.targetSchema}.{j.targetTable}
                  </div>
                  <div className="mt-0.5 font-mono text-[11px] text-muted-foreground">
                    位点 {shortPosition(j.publishedPosition)}
                  </div>
                  {j.lastError && <div className="mt-1 text-[11.5px] text-rose-600 dark:text-rose-400">{j.lastError}</div>}
                </button>
              ))
            )}
          </div>
        </div>

        <div className="min-w-0 rounded-xl border bg-card">
          <div className="border-b px-4 py-3 text-[12px] text-muted-foreground">
            批次与位点 {selectedJob ? `· ${batches.length}` : ""}
          </div>
          {!selectedJob ? (
            <div className="p-8 text-center text-[12.5px] text-muted-foreground">选择左侧任务查看位点与批次</div>
          ) : (
            <div className="space-y-2 p-4">
              <div className="grid grid-cols-2 gap-2 text-[12px]">
                <div className="min-w-0">
                  <div className="text-muted-foreground">已发布位点</div>
                  <div className="truncate font-mono" title={selectedJob.publishedPosition}>
                    {shortPosition(selectedJob.publishedPosition)}
                  </div>
                </div>
                <div className="min-w-0">
                  <div className="text-muted-foreground">主键</div>
                  <div className="truncate font-mono">{selectedJob.primaryKeys.join(", ") || "—"}</div>
                </div>
              </div>
              <div className="flex flex-wrap gap-2">
                <Button size="sm" variant="outline" disabled={busyId === selectedJob.id || selectedJob.status === "running"} onClick={() => void runAction(selectedJob, "start")}>
                  <Play className="h-3.5 w-3.5" /> 启动
                </Button>
                <Button size="sm" variant="outline" disabled={busyId === selectedJob.id || selectedJob.status !== "running"} onClick={() => void runAction(selectedJob, "stop")}>
                  <Pause className="h-3.5 w-3.5" /> 停止
                </Button>
                <Button size="sm" variant="outline" disabled={busyId === selectedJob.id || selectedJob.status === "running"} onClick={() => void runAction(selectedJob, "reset")}>
                  <RotateCcw className="h-3.5 w-3.5" /> 复位位点
                </Button>
                <Button size="sm" variant="ghost" disabled={busyId === selectedJob.id || selectedJob.status === "running"} onClick={() => void runAction(selectedJob, "delete")}>
                  <Trash2 className="h-3.5 w-3.5" /> 删除
                </Button>
              </div>
              <div className="max-h-64 divide-y overflow-y-auto rounded-md border">
                {batches.length === 0 ? (
                  <div className="p-4 text-center text-[12px] text-muted-foreground">暂无批次</div>
                ) : (
                  batches.map((b) => (
                    <div key={b.id} className="px-2.5 py-1.5 text-[11.5px]">
                      <div className="flex items-center justify-between gap-2">
                        <span className="font-mono">{b.mode}</span>
                        <span className="text-muted-foreground">
                          {b.status} · +{b.rowCount} / -{b.deleteCount}
                        </span>
                      </div>
                      <div className="truncate font-mono text-[11px] text-muted-foreground">{shortPosition(b.positionEnd)}</div>
                      {b.error && <div className="text-rose-600 dark:text-rose-400">{b.error}</div>}
                    </div>
                  ))
                )}
              </div>
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
