import { useEffect, useMemo, useState } from "react";
import { Plus, Play, RefreshCw, Save, Trash2 } from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Head } from "@/components/workbench";
import { api } from "@/lib/api";
import { useStudio } from "@/lib/store";
import type { SyncBatchDef, SyncJobDef } from "@/types/studio";

const emptyJob = (connectionId = ""): SyncJobDef => ({
  id: "",
  connectionId,
  name: "",
  description: "",
  sourceSchema: "public",
  sourceTable: "orders",
  targetTable: "raw_orders",
  primaryKey: "order_id",
  cursorField: "updated_at",
  mode: "incremental",
  storageMode: "local",
  s3Endpoint: "",
  s3Bucket: "",
  s3Prefix: "ads",
  s3Region: "",
  s3PathStyle: true,
  s3AccessRef: "",
  s3SecretRef: "",
  status: "idle",
  lastRunAt: "",
  lastError: "",
  confirmedWatermark: "",
  currentAssetId: "",
  revision: 1,
});

export function SyncPanel() {
  const { state, workspace, refreshWorkspace } = useStudio();
  const syncConns = workspace.connections.filter(
    (c) => c.role === "source" && c.allowSync === true && c.allowDirectQuery !== true,
  );
  const jobs = workspace.syncJobs ?? [];
  const focusConn = state.focus?.startsWith("sync/") ? state.focus.slice(5) : "";
  const [selectedId, setSelectedId] = useState<string>(jobs[0]?.id ?? "");
  const selected = jobs.find((j) => j.id === selectedId);
  const [draft, setDraft] = useState<SyncJobDef>(() => {
    if (selected) return { ...selected };
    return emptyJob(focusConn || syncConns[0]?.id || "");
  });
  const [runKey, setRunKey] = useState("");
  const [batches, setBatches] = useState<SyncBatchDef[]>([]);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    if (selected) setDraft({ ...selected });
    else if (focusConn) setDraft(emptyJob(focusConn));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selectedId, state.focus, jobs.length]);

  useEffect(() => {
    if (!selectedId) {
      setBatches([]);
      return;
    }
    void api
      .listSyncBatches(workspace.id, selectedId)
      .then((r) => setBatches((r.batches || []) as unknown as SyncBatchDef[]))
      .catch(() => undefined);
  }, [selectedId, workspace.id, jobs]);

  const currentAsset = useMemo(
    () => workspace.assets.find((a) => a.id === draft.currentAssetId),
    [workspace.assets, draft.currentAssetId],
  );

  const setField = (k: keyof SyncJobDef, v: unknown) => setDraft((d) => ({ ...d, [k]: v }));

  const reload = async (jobId?: string) => {
    const ws = await refreshWorkspace(workspace.id);
    if (jobId) setSelectedId(jobId);
    return ws;
  };

  const save = async () => {
    if (!draft.connectionId) {
      toast.error("请先创建并选择一个同步入仓数据源");
      return;
    }
    setBusy(true);
    try {
      const payload = { ...draft };
      let saved: any;
      if (draft.id) saved = await api.updateSyncJob(workspace.id, draft.id, payload);
      else saved = await api.createSyncJob(workspace.id, payload);
      await reload(String(saved.id));
      toast.success(`已保存同步任务 ${saved.name}`);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  };

  const run = async () => {
    if (!draft.id) {
      toast.error("请先保存同步任务");
      return;
    }
    setBusy(true);
    try {
      const res = await api.runSyncJob(workspace.id, draft.id, runKey.trim() || undefined);
      await reload();
      const ws = await refreshWorkspace(workspace.id);
      if (ws) {
        const batchesRes = await api.listSyncBatches(workspace.id, draft.id);
        setBatches((batchesRes.batches || []) as unknown as SyncBatchDef[]);
      }
      toast.success(`同步完成：runKey=${String((res.batch as any)?.runKey || "")}，${(res.batch as any)?.rowCount ?? 0} 行${res.reused ? "（复用已暂存批次）" : ""}`);
    } catch (e) {
      await reload().catch(() => undefined);
      const batchesRes = await api.listSyncBatches(workspace.id, draft.id).catch(() => ({ batches: [] }));
      setBatches((batchesRes.batches || []) as unknown as SyncBatchDef[]);
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  };

  const remove = async () => {
    if (!draft.id) return;
    if (!confirm("删除同步任务 " + draft.name + "？已发布资产版本会保留。")) return;
    try {
      await api.deleteSyncJob(workspace.id, draft.id);
      setSelectedId("");
      setDraft(emptyJob(syncConns[0]?.id || ""));
      await reload();
      toast.success("同步任务已删除");
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    }
  };

  const refreshBatches = async () => {
    if (!draft.id) return;
    try {
      const res = await api.listSyncBatches(workspace.id, draft.id);
      setBatches((res.batches || []) as unknown as SyncBatchDef[]);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    }
  };

  return (
    <>
      <Head
        title="数据集成"
        description="选择同步入仓数据源，手动运行 dlt 全量/水位增量同步；批次先暂存并校验，原始层资产发布成功后才确认水位。"
      >
        <Button
          size="sm"
          variant="outline"
          onClick={() => {
            setSelectedId("");
            setDraft(emptyJob(focusConn || syncConns[0]?.id || ""));
          }}
        >
          <Plus /> 新建同步任务
        </Button>
      </Head>

      {syncConns.length === 0 && (
        <Card className="mb-4 border-amber-500/30 bg-amber-500/5">
          <CardContent className="py-3 text-[13px] text-amber-800 dark:text-amber-300">
            尚无同步入仓用途的数据源。分析直连连接不能执行同步，请到「数据源」的「同步数据源」页签新建 PostgreSQL 连接。
          </CardContent>
        </Card>
      )}

      <div className="grid gap-4 lg:grid-cols-[240px_minmax(0,1fr)]">
        <Card className="h-fit">
          <CardContent className="space-y-1 p-2">
            <div className="px-2 py-1.5 text-[12px] font-semibold text-muted-foreground">同步任务</div>
            {jobs.map((j) => (
              <button
                key={j.id}
                onClick={() => {
                  setSelectedId(j.id);
                  setDraft({ ...j });
                }}
                className={`flex w-full flex-col rounded-lg px-2.5 py-2 text-left text-[12.5px] transition-colors ${
                  selectedId === j.id ? "bg-teal-600/10 text-teal-800 dark:text-teal-300" : "hover:bg-muted"
                }`}
              >
                <span className="truncate font-medium">{j.name}</span>
                <span className="truncate text-[11.5px] text-muted-foreground">
                  {j.sourceSchema}.{j.sourceTable} → {j.targetTable}
                </span>
              </button>
            ))}
            {jobs.length === 0 && <div className="px-2 py-4 text-center text-[12px] text-muted-foreground">暂无同步任务</div>}
          </CardContent>
        </Card>

        <div className="space-y-4">
          <Card>
            <CardContent className="space-y-3 pt-4">
              <div className="grid gap-3 sm:grid-cols-2">
                <label className="space-y-1 text-[12px] text-muted-foreground">
                  同步连接（仅同步用途）
                  <select
                    className="h-9 w-full rounded-md border bg-background px-2 text-[13px] text-foreground"
                    value={draft.connectionId}
                    onChange={(e) => setField("connectionId", e.target.value)}
                  >
                    <option value="">请选择同步数据源</option>
                    {syncConns.map((c) => (
                      <option key={c.id} value={c.id}>
                        {c.name} · {c.endpointLabel}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="space-y-1 text-[12px] text-muted-foreground">
                  任务名称
                  <Input value={draft.name} onChange={(e) => setField("name", e.target.value)} placeholder="orders_sync" />
                </label>
                <label className="space-y-1 text-[12px] text-muted-foreground">
                  源 Schema
                  <Input value={draft.sourceSchema} onChange={(e) => setField("sourceSchema", e.target.value)} />
                </label>
                <label className="space-y-1 text-[12px] text-muted-foreground">
                  源表
                  <Input value={draft.sourceTable} onChange={(e) => setField("sourceTable", e.target.value)} placeholder="orders" />
                </label>
                <label className="space-y-1 text-[12px] text-muted-foreground">
                  目标表（平台原始资产名）
                  <Input value={draft.targetTable} onChange={(e) => setField("targetTable", e.target.value)} placeholder="raw_orders" />
                </label>
                <label className="space-y-1 text-[12px] text-muted-foreground">
                  主键
                  <Input value={draft.primaryKey} onChange={(e) => setField("primaryKey", e.target.value)} placeholder="order_id" />
                </label>
                <label className="space-y-1 text-[12px] text-muted-foreground">
                  同步模式
                  <select
                    className="h-9 w-full rounded-md border bg-background px-2 text-[13px] text-foreground"
                    value={draft.mode}
                    onChange={(e) => setField("mode", e.target.value)}
                  >
                    <option value="incremental">水位增量（游标 &gt;= 已确认水位，主键合并）</option>
                    <option value="full">全量（主键合并）</option>
                  </select>
                </label>
                <label className="space-y-1 text-[12px] text-muted-foreground">
                  水位游标字段
                  <Input value={draft.cursorField} onChange={(e) => setField("cursorField", e.target.value)} placeholder="updated_at" />
                </label>
              </div>

              <div className="grid gap-3 border-t pt-3 sm:grid-cols-2">
                <label className="space-y-1 text-[12px] text-muted-foreground">
                  暂存 / 发布存储
                  <select
                    className="h-9 w-full rounded-md border bg-background px-2 text-[13px] text-foreground"
                    value={draft.storageMode}
                    onChange={(e) => setField("storageMode", e.target.value)}
                  >
                    <option value="local">本地 Parquet 目录</option>
                    <option value="s3">S3 兼容对象存储</option>
                  </select>
                </label>
                {draft.storageMode === "s3" && (
                  <>
                    <label className="space-y-1 text-[12px] text-muted-foreground">
                      S3 Endpoint
                      <Input value={draft.s3Endpoint || ""} onChange={(e) => setField("s3Endpoint", e.target.value)} placeholder="http://minio:9000" />
                    </label>
                    <label className="space-y-1 text-[12px] text-muted-foreground">
                      Bucket
                      <Input value={draft.s3Bucket || ""} onChange={(e) => setField("s3Bucket", e.target.value)} placeholder="ads-lake" />
                    </label>
                    <label className="space-y-1 text-[12px] text-muted-foreground">
                      Prefix
                      <Input value={draft.s3Prefix || ""} onChange={(e) => setField("s3Prefix", e.target.value)} placeholder="ads" />
                    </label>
                    <label className="space-y-1 text-[12px] text-muted-foreground">
                      Region
                      <Input value={draft.s3Region || ""} onChange={(e) => setField("s3Region", e.target.value)} placeholder="us-east-1" />
                    </label>
                    <label className="space-y-1 text-[12px] text-muted-foreground">
                      AccessKey 引用（env:/secret://）
                      <Input value={draft.s3AccessRef || ""} onChange={(e) => setField("s3AccessRef", e.target.value)} placeholder="env:ADS_S3_ACCESS_KEY" />
                    </label>
                    <label className="space-y-1 text-[12px] text-muted-foreground">
                      SecretKey 引用（env:/secret://）
                      <Input value={draft.s3SecretRef || ""} onChange={(e) => setField("s3SecretRef", e.target.value)} placeholder="env:ADS_S3_SECRET_KEY" />
                    </label>
                  </>
                )}
              </div>

              <div className="flex flex-wrap items-center gap-2 border-t pt-3">
                <Button size="sm" disabled={busy} onClick={() => void save()}>
                  <Save /> 保存任务
                </Button>
                <Button size="sm" variant="outline" disabled={busy || !draft.id} onClick={() => void run()}>
                  <Play /> {busy ? "运行中…" : "运行同步"}
                </Button>
                <Input
                  className="w-52 font-mono text-[12px]"
                  value={runKey}
                  onChange={(e) => setRunKey(e.target.value)}
                  placeholder="runKey（选填，重放同键复用批次）"
                />
                {draft.id && (
                  <Button size="sm" variant="ghost" disabled={busy} onClick={() => void remove()}>
                    <Trash2 /> 删除
                  </Button>
                )}
              </div>
            </CardContent>
          </Card>

          {draft.id && (
            <Card>
              <CardContent className="space-y-3 pt-4 text-[12.5px]">
                <div className="grid gap-3 sm:grid-cols-4">
                  <div>
                    <div className="text-[12px] text-muted-foreground">最近运行</div>
                    <div className="mt-0.5 font-medium">{draft.lastRunAt || "尚未运行"}</div>
                  </div>
                  <div>
                    <div className="text-[12px] text-muted-foreground">状态</div>
                    <Badge variant={draft.status === "success" ? "secondary" : draft.status === "failed" ? "destructive" : "outline"}>
                      {draft.status}
                    </Badge>
                  </div>
                  <div>
                    <div className="text-[12px] text-muted-foreground">已确认水位</div>
                    <div className="mt-0.5 font-mono text-[12px]">{draft.confirmedWatermark || "—"}</div>
                  </div>
                  <div>
                    <div className="text-[12px] text-muted-foreground">当前可用原始版本</div>
                    <div className="mt-0.5">
                      {currentAsset ? `${currentAsset.name} · v${currentAsset.currentVersion ?? 1} · ${currentAsset.rowCount} 行` : "尚无已发布版本"}
                    </div>
                  </div>
                </div>
                {draft.lastError && (
                  <p role="alert" className="rounded-lg border border-destructive/30 bg-destructive/5 px-3 py-2 text-[12px] text-destructive">
                    {draft.lastError}
                  </p>
                )}
                <div className="flex items-center justify-between border-t pt-2">
                  <span className="font-medium">批次与暂存清单</span>
                  <Button size="xs" variant="outline" onClick={() => void refreshBatches()}>
                    <RefreshCw /> 刷新批次
                  </Button>
                </div>
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>runKey</TableHead>
                      <TableHead>状态</TableHead>
                      <TableHead>行数</TableHead>
                      <TableHead>水位</TableHead>
                      <TableHead>文件数</TableHead>
                      <TableHead>错误</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {batches.map((b) => (
                      <TableRow key={b.id}>
                        <TableCell className="font-mono text-[11.5px]">{b.runKey}</TableCell>
                        <TableCell>
                          <Badge variant={b.status === "confirmed" ? "secondary" : b.status === "failed" || b.status === "publish_blocked" ? "destructive" : "outline"}>
                            {b.status}
                          </Badge>
                        </TableCell>
                        <TableCell className="tabular-nums">{b.rowCount}</TableCell>
                        <TableCell className="font-mono text-[11.5px]">{b.watermarkEnd || "—"}</TableCell>
                        <TableCell className="tabular-nums">{b.files?.length ?? 0}</TableCell>
                        <TableCell className="max-w-64 truncate text-destructive" title={b.error}>{b.error || "—"}</TableCell>
                      </TableRow>
                    ))}
                    {batches.length === 0 && (
                      <TableRow>
                        <TableCell colSpan={6} className="py-5 text-center text-muted-foreground">暂无同步批次</TableCell>
                      </TableRow>
                    )}
                  </TableBody>
                </Table>
              </CardContent>
            </Card>
          )}
        </div>
      </div>
    </>
  );
}
