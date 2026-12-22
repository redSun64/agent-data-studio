import { Copy, Check, FileCode2, Sparkles } from "lucide-react";
import { useState } from "react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from "@/components/ui/sheet";
import { CodeEditor } from "@/components/code-editor";
import { cn } from "@/lib/utils";
import type { ConnectorKind, SqlDialect, SyncMode } from "@/types/studio";

export function StatusDot({
  status,
  label,
}: {
  status: "connected" | "running" | "published" | "idle" | "warning" | "error" | "standby" | "paused" | "draft" | "modified";
  label?: string;
}) {
  const colorMap: Record<string, string> = {
    connected: "bg-emerald-500",
    running: "bg-emerald-500",
    published: "bg-emerald-500",
    idle: "bg-sky-500",
    warning: "bg-amber-500",
    modified: "bg-amber-500",
    draft: "bg-zinc-400",
    standby: "bg-zinc-400",
    paused: "bg-zinc-400",
    error: "bg-rose-500",
  };
  const textMap: Record<string, string> = {
    connected: "已连接",
    running: "运行中",
    published: "已发布",
    idle: "就绪",
    warning: "需注意",
    modified: "有未发布改动",
    draft: "草稿",
    standby: "待启用",
    paused: "已暂停",
    error: "异常",
  };
  return (
    <span className="inline-flex items-center gap-1.5 text-[13px] font-medium text-foreground whitespace-nowrap">
      <span className={cn("h-2 w-2 rounded-full shrink-0", colorMap[status] || "bg-zinc-400")} />
      {label ?? textMap[status] ?? status}
    </span>
  );
}

const CONNECTOR_LABEL: Record<ConnectorKind, string> = {
  mysql: "MySQL",
  postgres: "PostgreSQL",
  sqlserver: "SQL Server",
  oracle: "Oracle",
  dm: "达梦 DM8",
  kingbase: "人大金仓",
  oceanbase: "OceanBase",
  redis: "Redis / Valkey",
  http: "HTTP API",
  csv: "CSV / Excel",
  duckdb: "DuckDB + Parquet",
  s3_parquet: "RustFS / S3 Parquet",
  clickhouse: "ClickHouse",
};

export function ConnectorTag({ kind }: { kind: ConnectorKind }) {
  return (
    <Badge variant="outline" className="font-mono text-3xs font-normal tracking-tight">
      {CONNECTOR_LABEL[kind] ?? kind}
    </Badge>
  );
}

const SYNC_MODE_META: Record<SyncMode, { label: string; tone: string }> = {
  cdc: { label: "CDC 实时", tone: "bg-emerald-500/12 text-emerald-700 dark:text-emerald-300 border-emerald-500/25" },
  incremental_upsert: { label: "增量 Upsert", tone: "bg-sky-500/12 text-sky-700 dark:text-sky-300 border-sky-500/25" },
  incremental_append: { label: "增量追加", tone: "bg-sky-500/12 text-sky-700 dark:text-sky-300 border-sky-500/25" },
  full_overwrite: { label: "全量覆盖", tone: "bg-zinc-500/12 text-zinc-700 dark:text-zinc-300 border-zinc-500/25" },
  full_append: { label: "全量追加", tone: "bg-zinc-500/12 text-zinc-700 dark:text-zinc-300 border-zinc-500/25" },
};

export function SyncModeBadge({ mode }: { mode: SyncMode }) {
  const meta = SYNC_MODE_META[mode];
  return (
    <span
      className={cn(
        "inline-flex h-5.5 items-center rounded-md border px-2 text-[12px] leading-[18px] font-medium whitespace-nowrap",
        meta.tone,
      )}
    >
      {meta.label}
    </span>
  );
}

export function DialectBadge({ dialect }: { dialect: SqlDialect }) {
  if (dialect === "none") return <Badge variant="secondary" className="font-mono text-3xs">REST</Badge>;
  return <Badge variant="secondary" className="font-mono text-3xs uppercase">{dialect}</Badge>;
}

export function SourceModeBadge({ mode }: { mode: "direct" | "warehouse" | "http" | "redis" }) {
  if (mode === "direct") {
    return (
      <span className="inline-flex items-center rounded-md border border-amber-500/25 bg-amber-500/10 px-1.5 py-0.5 text-3xs font-medium text-amber-700 dark:text-amber-300 whitespace-nowrap">
        直连 · 零 ETL
      </span>
    );
  }
  if (mode === "redis") {
    return (
      <span className="inline-flex items-center rounded-md border border-rose-500/25 bg-rose-500/10 px-1.5 py-0.5 text-3xs font-medium text-rose-700 dark:text-rose-300 whitespace-nowrap">
        Redis 直连
      </span>
    );
  }
  if (mode === "http") {
    return (
      <span className="inline-flex items-center rounded-md border border-violet-500/25 bg-violet-500/10 px-1.5 py-0.5 text-3xs font-medium text-violet-700 dark:text-violet-300 whitespace-nowrap">
        HTTP API
      </span>
    );
  }
  return (
    <span className="inline-flex items-center rounded-md border border-emerald-500/25 bg-emerald-500/10 px-1.5 py-0.5 text-3xs font-medium text-emerald-700 dark:text-emerald-300 whitespace-nowrap">
      分析库
    </span>
  );
}

export function PageHeader({
  title,
  description,
  actions,
}: {
  title: string;
  description: string;
  actions?: React.ReactNode;
}) {
  return (
    <div className="mb-5 flex flex-wrap items-center justify-between gap-3 border-b pb-3.5">
      <div className="min-w-0 space-y-0.5">
        <h1 className="text-[22px] leading-[30px] font-semibold tracking-[-0.02em] text-foreground">
          {title}
        </h1>
        <p className="text-[13px] leading-[20px] font-normal text-muted-foreground">{description}</p>
      </div>
      {actions ? <div className="flex flex-wrap items-center gap-2">{actions}</div> : null}
    </div>
  );
}

export function CopyButton({ text, label = "复制", size = "sm" }: { text: string; label?: string; size?: "sm" | "xs" | "icon" }) {
  const [copied, setCopied] = useState(false);
  const handleCopy = async () => {
    try {
      await navigator.clipboard.writeText(text);
    } catch {
      // fallback silently in restricted contexts
    }
    setCopied(true);
    toast.success("已复制到剪贴板");
    setTimeout(() => setCopied(false), 1600);
  };
  return (
    <Button variant="outline" size={size === "xs" ? "sm" : size} className={size === "xs" ? "h-7 gap-1 px-2 text-2xs" : "gap-1.5"} onClick={handleCopy}>
      {copied ? <Check className="h-3.5 w-3.5 text-emerald-500" /> : <Copy className="h-3.5 w-3.5" />}
      {size !== "icon" && label}
    </Button>
  );
}

export function SpecDrawer({
  open,
  onOpenChange,
  title,
  yaml,
  agentPrompt,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  title: string;
  yaml: string;
  agentPrompt?: string;
}) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent className="w-full sm:max-w-xl flex flex-col gap-4">
        <SheetHeader>
          <SheetTitle className="flex items-center gap-2">
            <FileCode2 className="h-4 w-4" />
            {title} · 声明式 Spec
          </SheetTitle>
          <SheetDescription>
            UI 与 Agent（Control MCP）共享同一份 Spec 定义，可直接复制给 Agent 进行评审或修改。
          </SheetDescription>
        </SheetHeader>
        <div className="flex-1 space-y-3 overflow-y-auto px-4 pb-4">
          <div className="flex items-center justify-between">
            <span className="font-mono text-2xs text-muted-foreground">YAML (ads.io/v1)</span>
            <CopyButton text={yaml} label="复制 YAML" size="xs" />
          </div>
          <CodeEditor value={yaml} language="yaml" height={340} readOnly />
          {agentPrompt && (
            <div className="rounded-lg border bg-muted/40 p-3 space-y-2">
              <div className="flex items-center justify-between">
                <span className="inline-flex items-center gap-1.5 text-2xs font-medium">
                  <Sparkles className="h-3.5 w-3.5" />
                  给 Agent 的任务提示词
                </span>
                <CopyButton text={agentPrompt} label="复制提示词" size="xs" />
              </div>
              <pre className="whitespace-pre-wrap font-mono text-3xs leading-relaxed text-muted-foreground">
                {agentPrompt}
              </pre>
            </div>
          )}
        </div>
      </SheetContent>
    </Sheet>
  );
}
