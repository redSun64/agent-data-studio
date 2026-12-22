import { useState } from "react";
import { Search } from "lucide-react";
import { Badge } from "@/components/ui/badge";
import { Input } from "@/components/ui/input";
import { Tabs, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { PageHeader } from "@/components/studio-bits";
import { useStudio } from "@/lib/store";

export function LogsPage() {
  const { workspace } = useStudio();
  const [cat, setCat] = useState("all");
  const [query, setQuery] = useState("");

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
        description="统一追踪同步运行、CDC Checkpoint 推进、MCP 业务调用以及 Agent/人工管理变更；永不记录密钥明文。"
      />

      <div className="flex flex-wrap items-center justify-between gap-3">
        <Tabs value={cat} onValueChange={setCat}>
          <TabsList>
            <TabsTrigger value="all">全部 ({workspace.auditEvents.length})</TabsTrigger>
            <TabsTrigger value="sync">同步运行</TabsTrigger>
            <TabsTrigger value="cdc">CDC 位点</TabsTrigger>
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
                <td className="p-3 font-mono text-3xs text-muted-foreground tabular-nums whitespace-nowrap">{ev.timestamp}</td>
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
