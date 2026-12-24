import { useEffect, useMemo, useRef, useState } from "react";
import {
  Activity,
  Bot,
  Clock,
  CornerDownLeft,
  Database,
  FileCode2,
  GitBranch,
  Layers,
  LayoutDashboard,
  Radio,
  Search,
  Settings,
  SquareTerminal,
  Table2,
  Workflow,
  Wrench,
} from "lucide-react";
import { Dialog, DialogContent, DialogDescription, DialogTitle } from "@/components/ui/dialog";
import { useStudio } from "@/lib/store";
import { cn } from "@/lib/utils";
import type { NavPageId } from "@/types/studio";

interface CommandItem {
  id: string;
  group: string;
  label: string;
  meta?: string;
  icon: React.ComponentType<{ className?: string }>;
  onSelect: () => void;
}

export function CommandPalette({
  open,
  onOpenChange,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
}) {
  const { workspace, production, dispatch } = useStudio();
  const [query, setQuery] = useState("");
  const [activeIndex, setActiveIndex] = useState(0);
  const inputRef = useRef<HTMLInputElement>(null);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        onOpenChange(!open);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [open, onOpenChange]);

  useEffect(() => {
    if (open) {
      setQuery("");
      setActiveIndex(0);
      window.setTimeout(() => inputRef.current?.focus(), 0);
    }
  }, [open]);

  const jump = (page: NavPageId, focus?: string) => {
    dispatch({ type: "SET_PAGE", page, focus });
    onOpenChange(false);
  };

  const items = useMemo<CommandItem[]>(() => {
    const list: CommandItem[] = [
      { id: "nav-overview", group: "页面", label: "工作台", icon: LayoutDashboard, onSelect: () => jump("overview") },
      { id: "nav-connections", group: "页面", label: "数据源", icon: Database, onSelect: () => jump("connections") },
      { id: "nav-catalog", group: "页面", label: "数据目录", icon: Table2, onSelect: () => jump("catalog") },
      { id: "nav-sql", group: "页面", label: "SQL 编辑器", icon: SquareTerminal, onSelect: () => jump("sql") },
      { id: "nav-models", group: "页面", label: "数据建模", icon: Layers, onSelect: () => jump("models") },
      { id: "nav-import", group: "页面", label: "文件导入", meta: "CSV / XLSX", icon: Layers, onSelect: () => jump("import") },
      { id: "nav-pipelines", group: "页面", label: "数据集成", icon: GitBranch, onSelect: () => jump("pipelines") },
      { id: "nav-flows", group: "页面", label: "工作流", icon: Workflow, onSelect: () => jump("flows") },
      { id: "nav-schedule", group: "页面", label: "调度管理", icon: Clock, onSelect: () => jump("schedule") },
      { id: "nav-runs", group: "页面", label: "运行实例", icon: Activity, onSelect: () => jump("runs") },
      { id: "nav-tools", group: "页面", label: "工具开发", icon: Wrench, onSelect: () => jump("tools") },
      { id: "nav-endpoints", group: "页面", label: "端点与发布", icon: Radio, onSelect: () => jump("endpoints") },
      { id: "nav-agent", group: "页面", label: "AI 协同与 Control MCP", icon: Bot, onSelect: () => jump("agent") },
      { id: "nav-yaml", group: "页面", label: "YAML 配置", icon: FileCode2, onSelect: () => jump("yaml") },
      { id: "nav-logs", group: "页面", label: "运行日志", icon: Activity, onSelect: () => jump("logs") },
      { id: "nav-settings", group: "页面", label: "工作空间设置", icon: Settings, onSelect: () => jump("settings") },
    ];

    for (const c of workspace.connections.filter((x) => x.role === "source")) {
      list.push({
        id: `conn-${c.id}`,
        group: "数据源",
        label: c.name,
        meta: c.database || c.endpointLabel,
        icon: Database,
        onSelect: () => jump("connections", c.id),
      });
    }

    for (const a of workspace.assets.slice(0, 60)) {
      list.push({
        id: `asset-${a.id}`,
        group: "数据资产",
        label: a.name,
        meta: `${a.schema}.${a.name} · ${a.rowCount.toLocaleString()} 行`,
        icon: Table2,
        onSelect: () => jump("catalog", a.id),
      });
    }

    for (const j of workspace.syncJobs ?? []) {
      list.push({
        id: `sync-${j.id}`,
        group: "同步任务",
        label: j.name,
        meta: `${j.sourceTable} → ${j.targetTable}`,
        icon: GitBranch,
        onSelect: () => jump("pipelines", `sync/${j.id}`),
      });
    }

    for (const f of workspace.flows ?? []) {
      list.push({
        id: `flow-${f.id}`,
        group: "工作流",
        label: f.name,
        meta: f.enabled ? "已启用" : "草稿",
        icon: Workflow,
        onSelect: () => jump("flows", f.id),
      });
    }

    for (const t of workspace.tools.slice(0, 40)) {
      list.push({
        id: `tool-${t.id}`,
        group: "MCP 工具",
        label: t.name,
        meta: t.status === "published" ? "已发布" : "草稿",
        icon: Wrench,
        onSelect: () => {
          dispatch({ type: "SELECT_TOOL", id: t.id });
          jump("tools", t.id);
        },
      });
    }

    for (const ep of workspace.endpoints) {
      list.push({
        id: `ep-${ep.id}`,
        group: "MCP 端点",
        label: ep.name,
        meta: ep.slug,
        icon: Radio,
        onSelect: () => jump("endpoints"),
      });
    }

    if (!production) {
      list.push({
        id: "nav-apps",
        group: "页面",
        label: "交互视图",
        icon: Layers,
        onSelect: () => jump("apps"),
      });
    }

    return list;
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [workspace, production]);

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    if (!q) return items.slice(0, 20);
    return items
      .filter((it) => `${it.group} ${it.label} ${it.meta ?? ""}`.toLowerCase().includes(q))
      .slice(0, 30);
  }, [items, query]);

  useEffect(() => {
    setActiveIndex(0);
  }, [query]);

  const grouped = useMemo(() => {
    const map = new Map<string, { item: CommandItem; index: number }[]>();
    filtered.forEach((item, index) => {
      const bucket = map.get(item.group) ?? [];
      bucket.push({ item, index });
      map.set(item.group, bucket);
    });
    return [...map.entries()];
  }, [filtered]);

  const handleKeyDown = (e: React.KeyboardEvent<HTMLInputElement>) => {
    if (e.key === "ArrowDown") {
      e.preventDefault();
      setActiveIndex((i) => (filtered.length ? (i + 1) % filtered.length : 0));
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      setActiveIndex((i) => (filtered.length ? (i - 1 + filtered.length) % filtered.length : 0));
    } else if (e.key === "Enter") {
      e.preventDefault();
      filtered[activeIndex]?.onSelect();
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent
        className="max-w-lg gap-0 overflow-hidden p-0 shadow-lg"
        showCloseButton={false}
      >
        <DialogTitle className="sr-only">快速跳转命令面板</DialogTitle>
        <DialogDescription className="sr-only">
          搜索页面、数据源、数据表、同步任务、工作流或工具并按回车跳转
        </DialogDescription>
        <div className="flex items-center gap-2.5 border-b px-3.5 py-3">
          <Search className="h-4 w-4 shrink-0 text-muted-foreground" />
          <input
            ref={inputRef}
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            onKeyDown={handleKeyDown}
            placeholder="跳转页面、表、任务或工具"
            className="w-full bg-transparent text-[14px] text-foreground outline-none placeholder:text-muted-foreground"
            aria-label="搜索页面或资源"
          />
          <kbd className="ads-kbd shrink-0">Esc</kbd>
        </div>

        <div className="max-h-80 overflow-y-auto p-2">
          {filtered.length === 0 ? (
            <div className="px-3 py-8 text-center text-[13px] text-muted-foreground">
              未找到匹配「{query}」的页面或资源
            </div>
          ) : (
            grouped.map(([group, entries]) => (
              <div key={group} className="mb-2 last:mb-0">
                <div className="px-2.5 py-1 text-[11.5px] font-medium text-muted-foreground">
                  {group}
                </div>
                <div className="space-y-0.5">
                  {entries.map(({ item, index }) => {
                    const Icon = item.icon;
                    const active = index === activeIndex;
                    return (
                      <button
                        key={item.id}
                        type="button"
                        onMouseEnter={() => setActiveIndex(index)}
                        onClick={item.onSelect}
                        className={cn(
                          "flex h-9 w-full items-center gap-2.5 rounded-lg px-2.5 text-left text-[13px] transition-colors",
                          active ? "bg-muted text-foreground" : "text-foreground/85 hover:bg-muted/60",
                        )}
                      >
                        <Icon className="h-4 w-4 shrink-0 text-muted-foreground" />
                        <span className="min-w-0 flex-1 truncate font-medium">{item.label}</span>
                        {item.meta && (
                          <span className="max-w-44 truncate font-mono text-[11.5px] text-muted-foreground tabular-nums">
                            {item.meta}
                          </span>
                        )}
                        {active && <CornerDownLeft className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />}
                      </button>
                    );
                  })}
                </div>
              </div>
            ))
          )}
        </div>

        <div className="flex items-center justify-between border-t bg-muted/25 px-3.5 py-2 text-[11.5px] text-muted-foreground">
          <span className="inline-flex items-center gap-1.5">
            <kbd className="ads-kbd">↑</kbd>
            <kbd className="ads-kbd">↓</kbd>
            选择
          </span>
          <span className="inline-flex items-center gap-1.5">
            <kbd className="ads-kbd">↵</kbd>
            打开
          </span>
        </div>
      </DialogContent>
    </Dialog>
  );
}
