import { useEffect, useMemo, useState } from "react";
import { RefreshCw, Search, Terminal } from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Tabs, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { PageHeader } from "@/components/studio-bits";
import { api } from "@/lib/api";
import { useStudio } from "@/lib/store";
import { formatTimestamp } from "@/lib/schedule";

interface RunLogRow {
  id: string;
  seq: number;
  level: string;
  stepId?: string;
  message: string;
  createdAt: string;
}

export function LogsPage() {
  const { workspace, production, refreshWorkspace, dispatch } = useStudio();
  const [cat, setCat] = useState("all");
  const [query, setQuery] = useState("");
  const [runId, setRunId] = useState("");
  const [runLogs, setRunLogs] = useState<RunLogRow[]>([]);
  const [loadingLogs, setLoadingLogs] = useState(false);

  const workflowRuns = useMemo(
    () => workspace.runInstances.filter((r) => r.targetType === "workflow").slice(0, 50),
    [workspace.runInstances],
  );
  const selectedRun = workflowRuns.find((r) => r.id === runId) || workflowRuns[0];

  useEffect(() => {
    if (!runId && workflowRuns[0]?.id) setRunId(workflowRuns[0].id);
  }, [runId, workflowRuns]);

  useEffect(() => {
    if (!production || !selectedRun?.id) return;
    let stopped = false;
    const load = async () => {
      setLoadingLogs(true);
      try {
        const res = await api.listRunLogs(workspace.id, selectedRun.id);
        if (!stopped) setRunLogs((res.logs as unknown as RunLogRow[]) || []);
      } catch {
        // keep last logs; SSE/REST state refresh reports connection issues
      } finally {
        if (!stopped) setLoadingLogs(false);
      }
    };
    void load();
    const active = selectedRun.status === "running" || (selectedRun.status as string) === "queued";
    const timer = window.setInterval(load, active ? 1500 : 5000);
    return () => {
      stopped = true;
      window.clearInterval(timer);
    };
  }, [production, workspace.id, selectedRun?.id, selectedRun?.status]);

  const filtered = workspace.auditEvents.filter((ev) => {
    if (cat !== "all" && ev.category !== cat) return false;
    if (query.trim()) {
      const q = query.toLowerCase();
      return (
        ev.actor.toLowerCase().includes(q) ||
        ev.action.toLowerCase().includes(q) ||
        ev.target.toLowerCase().includes(q) ||
        ev.detail.toLowerCase().includes(q)
      );
    }
    return true;
  });

  return (
    <div className="space-y-6">
      <PageHeader
        title="运行日志与审计"
        description="统一追踪持久工作流运行日志、同步运行、MCP 业务调用以及 Agent/人工管理变更；凭据与密钥在落盘前脱敏。"
      />

      {production && (
        <div className="rounded-lg border bg-card">
          <div className="flex flex-wrap items-center justify-between gap-2 border-b px-4 py-3">
            <div className="flex items-center gap-2 text-[13px] font-semibold">
              <Terminal className="h-4 w-4" />
              持久运行日志
              {selectedRun && (
                <Badge variant="outline" className="font-mono text-3xs">
                  {selectedRun.status} · {selectedRun.bizDate}
                </Badge>
              )}
            </div>
            <div className="flex items-center gap-2">
              <Select value={selectedRun?.id || ""} onValueChange={setRunId}>
                <SelectTrigger className="h-7 w-64 text-xs">
                  <SelectValue placeholder="选择运行实例" />
                </SelectTrigger>
                <SelectContent>
                  {workflowRuns.map((r) => (
                    <SelectItem key={r.id} value={r.id} className="text-xs">
                      {r.targetName} · {r.bizDate} · {r.status}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
              <Button
                size="sm"
                variant="outline"
                className="h-7 gap-1 text-2xs"
                disabled={loadingLogs || !selectedRun}
                onClick={async () => {
                  if (!selectedRun) return;
                  try {
                    const res = await api.listRunLogs(workspace.id, selectedRun.id);
                    setRunLogs((res.logs as unknown as RunLogRow[]) || []);
                    await refreshWorkspace(workspace.id);
                  } catch (e) {
                    toast.error(e instanceof Error ? e.message : String(e));
                  }
                }}
              >
                <RefreshCw className="h-3 w-3" /> 刷新
              </Button>
            </div>
          </div>
          <div className="max-h-80 overflow-auto">
            {runLogs.length === 0 ? (
              <div className="flex flex-col items-center gap-2 p-6 text-center text-xs text-muted-foreground">
                <span>
                  {workflowRuns.length === 0
                    ? "暂无工作流运行日志；独立同步批次日志请前往「数据集成」。"
                    : "当前运行尚无日志"}
                </span>
                {workflowRuns.length === 0 && (
                  <div className="flex items-center gap-2">
                    <Button size="xs" variant="outline" onClick={() => dispatch({ type: "SET_PAGE", page: "pipelines" })}>
                      查看同步批次
                    </Button>
                    <Button size="xs" variant="outline" onClick={() => dispatch({ type: "SET_PAGE", page: "flows" })}>
                      去工作流
                    </Button>
                  </div>
                )}
              </div>
            ) : (
              <pre className="whitespace-pre-wrap p-3 font-mono text-2xs leading-relaxed">
                {runLogs
                  .map(
                    (l) =>
                      `#${String(l.seq).padStart(4, "0")} ${l.createdAt} [${l.level.toUpperCase()}]${l.stepId ? ` (${l.stepId})` : ""} ${l.message}`,
                  )
                  .join("\n")}
              </pre>
            )}
          </div>
        </div>
      )}

      <div className="flex flex-wrap items-center justify-between gap-3">
        <Tabs value={cat} onValueChange={setCat}>
          <TabsList>
            <TabsTrigger value="all">全部 ({workspace.auditEvents.length})</TabsTrigger>
            <TabsTrigger value="run">工作流运行</TabsTrigger>
            <TabsTrigger value="sync">同步运行</TabsTrigger>
            <TabsTrigger value="cdc">CDC 任务</TabsTrigger>
            <TabsTrigger value="mcp">MCP 调用</TabsTrigger>
            <TabsTrigger value="admin">管理与审批</TabsTrigger>
          </TabsList>
        </Tabs>

        <div className="relative w-full sm:w-64">
          <Search className="pointer-events-none absolute left-2.5 top-2 h-4 w-4 text-muted-foreground" />
          <Input
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder="过滤对象 / 动作 / 操作人"
            className="h-8 pl-8 text-xs"
          />
        </div>
      </div>

      <div className="overflow-x-auto rounded-lg border bg-card">
        <table className="w-full text-left text-xs">
          <thead className="border-b bg-muted/40 text-2xs text-muted-foreground">
            <tr>
              <th className="p-3 w-24">时间</th>
              <th className="p-3 w-20">类型</th>
              <th className="p-3">操作人 / 来源</th>
              <th className="p-3">动作</th>
              <th className="p-3">目标</th>
              <th className="p-3">详情</th>
              <th className="p-3 w-20 text-right">耗时</th>
            </tr>
          </thead>
          <tbody className="divide-y">
            {filtered.map((ev) => (
              <tr key={ev.id} className="hover:bg-muted/20">
                <td className="p-3 font-mono text-3xs text-muted-foreground tabular-nums whitespace-nowrap" title={ev.timestamp}>
                  {formatTimestamp(ev.timestamp)}
                </td>
                <td className="p-3">
                  <Badge
                    variant="outline"
                    className={
                      ev.level === "warn"
                        ? "border-amber-500/30 bg-amber-500/10 text-amber-700 dark:text-amber-300 text-3xs uppercase"
                        : ev.level === "error"
                        ? "border-rose-500/30 bg-rose-500/10 text-rose-700 dark:text-rose-300 text-3xs uppercase"
                        : "text-3xs uppercase"
                    }
                  >
                    {ev.category}
                  </Badge>
                </td>
                <td className="p-3 font-mono text-2xs whitespace-nowrap">{ev.actor}</td>
                <td className="p-3 font-mono text-2xs whitespace-nowrap">{ev.action}</td>
                <td className="p-3 font-mono text-2xs whitespace-nowrap text-muted-foreground">{ev.target}</td>
                <td className="p-3 text-2xs text-muted-foreground">{ev.detail}</td>
                <td className="p-3 text-right font-mono text-3xs tabular-nums text-muted-foreground">
                  {ev.durationMs != null ? `${ev.durationMs} ms` : "—"}
                </td>
              </tr>
            ))}
            {filtered.length === 0 && (
              <tr>
                <td colSpan={7} className="p-8 text-center text-muted-foreground">未找到匹配日志</td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}

