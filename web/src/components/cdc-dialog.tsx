import { useCallback, useEffect, useMemo, useState } from "react";
import { Activity, Pause, Play, Plus, RotateCcw, Trash2 } from "lucide-react";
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
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { api, type CDCBatch, type CDCJob } from "@/lib/api";
import type { Connection } from "@/types/studio";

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

export function CdcJobsDialog({
  open,
  onOpenChange,
  workspaceId,
  connections,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  workspaceId: string;
  connections: Connection[];
}) {
  const cdcSources = useMemo(
    () =>
      connections.filter(
        (c) =>
          c.role === "source" &&
          c.purpose === "sync" &&
          Boolean(c.allowSync) &&
          !c.allowDirectQuery &&
          (c.family === "mysql" || c.family === "postgresql"),
      ),
    [connections],
  );
  const [jobs, setJobs] = useState<CDCJob[]>([]);
  const [loading, setLoading] = useState(false);
  const [busyId, setBusyId] = useState("");
  const [selectedId, setSelectedId] = useState("");
  const [batches, setBatches] = useState<CDCBatch[]>([]);
  const [connId, setConnId] = useState("");
  const [sourceSchema, setSourceSchema] = useState("");
  const [sourceTable, setSourceTable] = useState("");
  const [targetTable, setTargetTable] = useState("");
  const [creating, setCreating] = useState(false);

  const selectedConn = cdcSources.find((c) => c.id === connId);

  useEffect(() => {
    if (!open) return;
    if (!connId && cdcSources[0]) setConnId(cdcSources[0].id);
  }, [open, cdcSources, connId]);

  useEffect(() => {
    if (!connId) return;
    const c = cdcSources.find((x) => x.id === connId);
    if (!c) return;
    setSourceSchema(c.schema || c.database || (c.family === "postgresql" ? "public" : ""));
  }, [connId, cdcSources]);

  const loadJobs = useCallback(async () => {
    if (!workspaceId) return;
    setLoading(true);
    try {
      const r = await api.listCDCJobs(workspaceId);
      setJobs(r.cdcJobs || []);
      setSelectedId((cur) => cur || r.cdcJobs?.[0]?.id || "");
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setLoading(false);
    }
  }, [workspaceId]);

  useEffect(() => {
    if (open) void loadJobs();
  }, [open, loadJobs]);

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
    if (open && selectedId) void loadBatches(selectedId);
  }, [open, selectedId, loadBatches, jobs]);

  // Poll while the dialog is open so positions and status stay fresh.
  useEffect(() => {
    if (!open) return;
    const t = window.setInterval(() => {
      void loadJobs();
      if (selectedId) void loadBatches(selectedId);
    }, 3000);
    return () => window.clearInterval(t);
  }, [open, loadJobs, loadBatches, selectedId]);

  const createJob = async () => {
    if (!connId) return toast.error("请选择同步用途的 MySQL / PostgreSQL 连接");
    if (!sourceTable.trim()) return toast.error("请填写源表名");
    setCreating(true);
    try {
      const created = await api.createCDCJob(workspaceId, {
        name: `${(targetTable || sourceTable).trim()}_cdc`,
        connectionId: connId,
        sourceSchema: sourceSchema.trim(),
        sourceTable: sourceTable.trim(),
        targetTable: (targetTable || sourceTable).trim(),
        start: true,
      });
      toast.success("CDC 管道已创建并启动，正在建立一致快照");
      setSourceTable("");
      setTargetTable("");
      setSelectedId(created.id);
      await loadJobs();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setCreating(false);
    }
  };

  const runAction = async (job: CDCJob, action: "start" | "stop" | "reset" | "delete") => {
    setBusyId(job.id);
    try {
      if (action === "start") await api.startCDCJob(workspaceId, job.id);
      else if (action === "stop") await api.stopCDCJob(workspaceId, job.id);
      else if (action === "reset") await api.resetCDCJob(workspaceId, job.id);
      else {
        if (!confirm(`删除 CDC 任务「${job.name}」？已发布的 DuckLake 资产会保留。`)) return;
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

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-h-[86vh] w-[94vw] overflow-y-auto sm:max-w-4xl">
        <DialogHeader>
          <DialogTitle className="flex items-center gap-2">
            <Activity className="h-4 w-4 text-teal-600" /> CDC 实时同步
          </DialogTitle>
          <DialogDescription>
            通过 MySQL Binlog / PostgreSQL 逻辑复制持续采集，微批写入 DuckLake 并保留历史快照与位点对账。需使用同步入仓用途连接。
          </DialogDescription>
        </DialogHeader>

        <div className="grid gap-4">
          <div className="rounded-lg border p-3">
            <div className="mb-2 text-[13px] font-medium">新建 CDC 管道</div>
            <div className="grid gap-3 sm:grid-cols-2">
              <div className="min-w-0 space-y-1">
                <Label className="text-[12px]">源连接</Label>
                <Select value={connId} onValueChange={setConnId}>
                  <SelectTrigger className="w-full min-w-0 [&_[data-slot=select-value]]:truncate">
                    <SelectValue placeholder="选择 MySQL / PostgreSQL 同步连接" />
                  </SelectTrigger>
                  <SelectContent>
                    {cdcSources.map((c) => (
                      <SelectItem key={c.id} value={c.id}>
                        {c.name} · {c.family === "mysql" ? "MySQL/MariaDB" : "PostgreSQL"}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
              <div className="min-w-0 space-y-1">
                <Label className="text-[12px]">源 Schema / 数据库</Label>
                <Input value={sourceSchema} onChange={(e) => setSourceSchema(e.target.value)} placeholder="public 或数据库名" />
              </div>
              <div className="min-w-0 space-y-1">
                <Label className="text-[12px]">源表</Label>
                <Input value={sourceTable} onChange={(e) => setSourceTable(e.target.value)} placeholder="orders" />
              </div>
              <div className="min-w-0 space-y-1">
                <Label className="text-[12px]">目标表（DuckLake）</Label>
                <Input
                  value={targetTable}
                  onChange={(e) => setTargetTable(e.target.value)}
                  placeholder={sourceTable || "orders"}
                />
              </div>
            </div>
            <div className="mt-3 flex items-center justify-between gap-2">
              <div className="text-[12px] text-muted-foreground">
                {selectedConn
                  ? "要求：MySQL binlog_format=ROW / binlog_row_image=FULL；PostgreSQL wal_level=logical 且表具备主键。"
                  : "暂无同步用途的 MySQL / PostgreSQL 连接，请先在「连接」中创建。"}
              </div>
              <Button size="sm" disabled={creating || !connId || !sourceTable.trim()} onClick={() => void createJob()}>
                <Plus /> {creating ? "创建中…" : "创建并启动"}
              </Button>
            </div>
          </div>

          <div className="grid gap-3 lg:grid-cols-[minmax(0,1fr)_minmax(0,1fr)]">
            <div className="rounded-lg border">
              <div className="flex items-center justify-between border-b px-3 py-2 text-[12px] text-muted-foreground">
                <span>CDC 任务 ({jobs.length})</span>
                <Button variant="ghost" size="sm" onClick={() => void loadJobs()} disabled={loading}>
                  刷新
                </Button>
              </div>
              <div className="max-h-72 divide-y overflow-y-auto">
                {jobs.length === 0 ? (
                  <div className="p-6 text-center text-[12.5px] text-muted-foreground">暂无 CDC 任务</div>
                ) : (
                  jobs.map((j) => (
                    <button
                      key={j.id}
                      type="button"
                      onClick={() => setSelectedId(j.id)}
                      className={`block w-full px-3 py-2 text-left transition-colors hover:bg-muted/40 ${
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

            <div className="rounded-lg border">
              <div className="border-b px-3 py-2 text-[12px] text-muted-foreground">
                批次与位点 {selectedId ? `· ${batches.length}` : ""}
              </div>
              {(() => {
                const job = jobs.find((j) => j.id === selectedId);
                if (!job) return <div className="p-6 text-center text-[12.5px] text-muted-foreground">选择左侧任务查看位点与批次</div>;
                return (
                  <div className="space-y-2 p-3">
                    <div className="grid grid-cols-2 gap-2 text-[12px]">
                      <div>
                        <div className="text-muted-foreground">已发布位点</div>
                        <div className="truncate font-mono" title={job.publishedPosition}>{shortPosition(job.publishedPosition)}</div>
                      </div>
                      <div>
                        <div className="text-muted-foreground">主键</div>
                        <div className="font-mono">{job.primaryKeys.join(", ") || "—"}</div>
                      </div>
                    </div>
                    <div className="flex flex-wrap gap-2">
                      <Button size="sm" variant="outline" disabled={busyId === job.id || job.status === "running"} onClick={() => void runAction(job, "start")}>
                        <Play className="h-3.5 w-3.5" /> 启动
                      </Button>
                      <Button size="sm" variant="outline" disabled={busyId === job.id || job.status !== "running"} onClick={() => void runAction(job, "stop")}>
                        <Pause className="h-3.5 w-3.5" /> 停止
                      </Button>
                      <Button size="sm" variant="outline" disabled={busyId === job.id || job.status === "running"} onClick={() => void runAction(job, "reset")}>
                        <RotateCcw className="h-3.5 w-3.5" /> 复位位点
                      </Button>
                      <Button size="sm" variant="ghost" disabled={busyId === job.id || job.status === "running"} onClick={() => void runAction(job, "delete")}>
                        <Trash2 className="h-3.5 w-3.5" /> 删除
                      </Button>
                    </div>
                    <div className="max-h-48 divide-y overflow-y-auto rounded-md border">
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
                );
              })()}
            </div>
          </div>
        </div>

        <DialogFooter>
          <Button variant="outline" size="sm" onClick={() => onOpenChange(false)}>
            关闭
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
