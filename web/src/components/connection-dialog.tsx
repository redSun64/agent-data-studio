import { useMemo, useRef, useState } from "react";
import { Check, Grid2X2, List, Search } from "lucide-react";
import { toast } from "sonner";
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
import { Switch } from "@/components/ui/switch";
import { Pick } from "@/components/workbench";
import { DbIcon } from "@/components/db-icon";
import { useStudio } from "@/lib/store";
import { api } from "@/lib/api";
import { defaultTlsForKind, secretRefEnvName, tlsModesForKind } from "@/lib/connections";
import { id } from "@/lib/query";
import { cn } from "@/lib/utils";
import type { Connection, ConnectorKind, SqlDialect } from "@/types/studio";

type CategoryId = "all" | "relational" | "domestic" | "cdc" | "nosql" | "api";

const CATEGORIES: { id: CategoryId; label: string }[] = [
  { id: "all", label: "全部" },
  { id: "relational", label: "关系型" },
  { id: "domestic", label: "国产信创" },
  { id: "cdc", label: "支持 CDC" },
  { id: "nosql", label: "缓存 / 键值" },
  { id: "api", label: "API 服务" },
];

type Driver = {
  kind: ConnectorKind;
  label: string;
  port: number;
  dialect: SqlDialect;
  family?: "postgresql" | "mysql" | "sqlserver";
  production?: boolean;
  compatibility?: boolean;
  boundary?: string;
  bridge?: boolean;
  directOnly?: boolean;
  categories: Exclude<CategoryId, "all">[];
  aliases: string[];
  capability: string;
};

const drivers: Driver[] = [
  {
    kind: "mysql",
    label: "MySQL / MariaDB",
    port: 3306,
    dialect: "mysql",
    family: "mysql",
    production: true,
    categories: ["relational"],
    aliases: ["mariadb", "mysql", "maria", "innodb"],
    capability: "原生驱动 · 直连 / 同步",
    boundary: "覆盖 MySQL 与 MariaDB 通用协议；驱动特有函数与专属 DDL 未做专门适配",
  },
  {
    kind: "postgres",
    label: "PostgreSQL",
    port: 5432,
    dialect: "postgres",
    family: "postgresql",
    production: true,
    categories: ["relational"],
    aliases: ["pg", "pgsql", "postgres", "postgresql"],
    capability: "原生驱动 · 直连 / 同步",
  },
  {
    kind: "kingbase",
    label: "Kingbase / 人大金仓",
    port: 54321,
    dialect: "postgres",
    family: "postgresql",
    production: true,
    compatibility: true,
    categories: ["relational", "domestic"],
    aliases: ["kingbase", "kes", "kb", "金仓", "人大金仓", "国产"],
    capability: "PostgreSQL 兼容模式 · 直连 / 同步",
    boundary: "仅支持 Kingbase PostgreSQL 兼容模式；Oracle 兼容语法未接入",
  },
  {
    kind: "oceanbase",
    label: "OceanBase（MySQL 模式）",
    port: 2881,
    dialect: "mysql",
    family: "mysql",
    production: true,
    compatibility: true,
    categories: ["relational", "domestic"],
    aliases: ["ob", "oceanbase", "国产", "分布式", "mysql 模式"],
    capability: "MySQL 兼容模式 · 直连 / 同步",
    boundary: "仅支持 OceanBase MySQL 模式；Oracle 模式与专属系统视图未接入",
  },
  {
    kind: "sqlserver",
    label: "SQL Server",
    port: 1433,
    dialect: "sqlserver",
    family: "sqlserver",
    production: true,
    categories: ["relational"],
    aliases: ["mssql", "sqlserver", "sql server", "ms"],
    capability: "原生驱动 · 直连 / 同步",
    boundary: "直连/工具强制校验只读账号权限；dlt 同步暂不支持 verify-full 证书校验模式",
  },
  {
    kind: "dm",
    label: "达梦 DM8（原型·未接入）",
    port: 5236,
    dialect: "oracle",
    bridge: true,
    categories: ["relational", "domestic"],
    aliases: ["dm", "dm8", "dameng", "达梦", "国产", "jdbc"],
    capability: "原型目录 · 未接入真实执行",
  },
  {
    kind: "oracle",
    label: "Oracle（原型·未接入）",
    port: 1521,
    dialect: "oracle",
    bridge: true,
    categories: ["relational"],
    aliases: ["oracle", "ora", "jdbc"],
    capability: "原型目录 · 未接入真实执行",
  },
  {
    kind: "redis",
    label: "Redis / Valkey（原型·未接入）",
    port: 6379,
    dialect: "redis",
    directOnly: true,
    categories: ["nosql"],
    aliases: ["redis", "valkey", "kv", "cache", "缓存", "键值"],
    capability: "原型目录 · 未接入真实执行",
  },
  {
    kind: "http",
    label: "HTTP API（原型·未接入）",
    port: 0,
    dialect: "none",
    directOnly: true,
    categories: ["api"],
    aliases: ["http", "https", "rest", "api", "接口", "openapi"],
    capability: "原型目录 · 未接入真实执行",
  },
];

// 外部数据源分为两类：分析直连（只读 SQL / MCP，数据库必填）与同步入仓（数据库可选）
export const driverName = (kind: ConnectorKind) => drivers.find((x) => x.kind === kind)?.label ?? kind;

type Props = {
  existing?: Connection;
  purpose?: "cdc_database" | "single_table_batch";
  /** 数据源页显式选择的用途：分析直连 / 同步入仓 */
  usage?: "analytics" | "sync";
  onClose: () => void;
  onSaved?: (c: Connection) => void;
};

export function ConnectionDialog(props: Props) {
  const { production } = useStudio();
  const [driver, choose] = useState(drivers.find((d) => d.kind === props.existing?.kind));
  const [pickedKind, setPickedKind] = useState<ConnectorKind | undefined>(props.existing?.kind);
  const [category, setCategory] = useState<CategoryId>("all");
  const [searchText, setSearchText] = useState("");
  const [view, setView] = useState<"grid" | "list">("grid");
  const listRef = useRef<HTMLDivElement>(null);

  const availableDrivers = useMemo(() => {
    if (production) {
      return drivers.filter((d) => d.production === true);
    }
    if (props.usage === "analytics") return drivers;
    if (props.usage === "sync") return drivers.filter((d) => !d.directOnly);
    return drivers.filter((d) => !props.purpose || !d.directOnly);
  }, [production, props.purpose, props.usage]);

  const visibleCategories = useMemo(
    () =>
      CATEGORIES.map((cat) => ({
        ...cat,
        count:
          cat.id === "all"
            ? availableDrivers.length
            : availableDrivers.filter((d) => d.categories.includes(cat.id as Exclude<CategoryId, "all">))
                .length,
      })).filter((cat) => cat.id === "all" || cat.count > 0),
    [availableDrivers],
  );

  const normalizedQuery = searchText.trim().toLowerCase();
  const filteredDrivers = useMemo(() => {
    if (normalizedQuery) {
      return availableDrivers.filter((d) =>
        [d.label, d.kind, d.capability, ...d.aliases].join(" ").toLowerCase().includes(normalizedQuery),
      );
    }
    if (category === "all") return availableDrivers;
    return availableDrivers.filter((d) => d.categories.includes(category));
  }, [availableDrivers, category, normalizedQuery]);

  const pickedDriver = availableDrivers.find((d) => d.kind === pickedKind);
  const pickedVisible = Boolean(pickedDriver && filteredDrivers.some((d) => d.kind === pickedDriver.kind));

  function handleListKey(e: React.KeyboardEvent<HTMLDivElement>) {
    if (!["ArrowLeft", "ArrowRight", "ArrowUp", "ArrowDown"].includes(e.key)) return;
    const cards = Array.from(listRef.current?.querySelectorAll<HTMLButtonElement>("[data-driver-card]") ?? []);
    if (!cards.length) return;
    e.preventDefault();
    const current = cards.indexOf(document.activeElement as HTMLButtonElement);
    const cols = view === "grid" ? getComputedStyle(e.currentTarget).gridTemplateColumns.split(" ").length : 1;
    const step = e.key === "ArrowDown" ? cols : e.key === "ArrowUp" ? -cols : e.key === "ArrowLeft" ? -1 : 1;
    const next = Math.max(0, Math.min(cards.length - 1, (current < 0 ? 0 : current) + step));
    cards[next]?.focus();
  }

  return (
    <Dialog
      open
      onOpenChange={(o) => {
        if (!o) props.onClose();
      }}
    >
      <DialogContent
        className={cn(
          "max-h-[90dvh] overflow-y-auto",
          driver ? "sm:max-w-lg" : "sm:max-w-3xl",
        )}
      >
        <DialogHeader>
          <DialogTitle className="flex flex-wrap items-center gap-2">
            {driver && <DbIcon kind={driver.kind} size="sm" />}
            <span>
              {props.existing ? "编辑数据源" : "添加数据源"}
              {driver ? " · " + driver.label : ""}
            </span>
            {driver && !props.existing && (
              <Button
                variant="link"
                size="xs"
                className="ml-auto mr-5 h-auto p-0"
                onClick={() => {
                  setPickedKind(driver.kind);
                  choose(undefined);
                }}
              >
                更换类型
              </Button>
            )}
          </DialogTitle>
          <DialogDescription>
            {driver
              ? production
                ? props.usage === "analytics"
                  ? "分析直连数据源：支持 PostgreSQL/Kingbase、MySQL/MariaDB/OceanBase、SQL Server，只读 SQL 与 MCP 工具，必须指定数据库。"
                  : "同步数据源：支持 PostgreSQL/Kingbase、MySQL/MariaDB/OceanBase、SQL Server，仅用于数据集成选表与入仓，不暴露为 MCP 工具。"
                : props.usage === "analytics"
                  ? "分析直连数据源：用于只读 SQL 查询与 MCP 工具，必须指定数据库。"
                  : props.usage === "sync" || props.purpose
                    ? "同步数据源：仅用于数据集成选表与入仓，不暴露为 MCP 工具。"
                    : "仅模拟连接，请勿输入真实凭据。"
              : production
                ? "生产模式仅开放已真实接入的数据源（PostgreSQL/Kingbase、MySQL/MariaDB/OceanBase、SQL Server）；Oracle / 达梦 / Redis / HTTP 仍为原型目录未接入。CSV / Excel 请从「导入文件」上传。"
                : props.usage === "analytics"
                  ? "原型目录：选择分析直连数据库或服务（只读 SQL / MCP 工具）；生产模式仅 PostgreSQL/MySQL/SQL Server 家族已接入。"
                  : props.usage === "sync"
                    ? "原型目录：选择用于数据同步入仓的数据库；生产模式仅 PostgreSQL/MySQL/SQL Server 家族已接入。"
                    : props.purpose
                      ? "按分类筛选展示原型数据源，生产模式仅开放已接入家族。"
                      : "原型目录：按分类选择外部数据库或服务；带「原型·未接入」标记的项仅用于原型演示。"}
          </DialogDescription>
        </DialogHeader>
        {driver ? (
          <Form {...props} driver={driver} back={() => choose(undefined)} />
        ) : (
          <div className="space-y-3">
            {/* Search & View Toggle Toolbar */}
            <div className="flex flex-wrap items-center gap-2 border-b pb-3">
              <div className="relative min-w-52 flex-1">
                <Search
                  className="pointer-events-none absolute top-1/2 left-2.5 h-4 w-4 -translate-y-1/2 text-muted-foreground"
                  aria-hidden="true"
                />
                <Input
                  autoFocus
                  aria-label="搜索数据源类型"
                  className="pl-8"
                  value={searchText}
                  onChange={(e) => setSearchText(e.target.value)}
                  placeholder="搜索数据库或服务（中文、英文、别名如 pg / dm / api）"
                />
              </div>
              <div
                className="inline-flex shrink-0 items-center gap-0.5 rounded-lg border bg-muted/60 p-0.5"
                role="group"
                aria-label="视图切换"
              >
                <Button
                  type="button"
                  size="icon-xs"
                  variant={view === "grid" ? "secondary" : "ghost"}
                  aria-label="网格视图"
                  aria-pressed={view === "grid"}
                  onClick={() => setView("grid")}
                >
                  <Grid2X2 className="h-3.5 w-3.5" />
                </Button>
                <Button
                  type="button"
                  size="icon-xs"
                  variant={view === "list" ? "secondary" : "ghost"}
                  aria-label="列表视图"
                  aria-pressed={view === "list"}
                  onClick={() => setView("list")}
                >
                  <List className="h-3.5 w-3.5" />
                </Button>
              </div>
            </div>

            {/* Category Filter Pills */}
            <div className="flex flex-wrap gap-1.5" role="tablist" aria-label="数据源分类">
              {visibleCategories.map((cat) => {
                const active = !normalizedQuery && category === cat.id;
                return (
                  <button
                    key={cat.id}
                    type="button"
                    role="tab"
                    aria-selected={active}
                    onClick={() => {
                      setCategory(cat.id);
                      setSearchText("");
                    }}
                    className={cn(
                      "inline-flex h-8 items-center gap-1.5 rounded-lg px-2.5 text-[13px] transition-colors",
                      active
                        ? "bg-teal-600/12 font-medium text-teal-800 dark:text-teal-300"
                        : "text-muted-foreground hover:bg-muted hover:text-foreground",
                    )}
                  >
                    <span>{cat.label}</span>
                    <span className="text-[12px] opacity-70 tabular-nums">{cat.count}</span>
                  </button>
                );
              })}
            </div>

            {/* Grid / List Cards */}
            <div
              ref={listRef}
              role="listbox"
              aria-label="数据源类型"
              onKeyDown={handleListKey}
              className={cn(
                "min-h-[220px] max-h-[340px] overflow-y-auto pr-0.5",
                view === "grid"
                  ? "grid content-start gap-2.5 sm:grid-cols-2 md:grid-cols-3"
                  : "flex flex-col gap-1.5",
              )}
            >
              {filteredDrivers.map((d) => {
                const selected = pickedKind === d.kind;
                return (
                  <button
                    key={d.kind}
                    type="button"
                    role="option"
                    data-driver-card
                    aria-selected={selected}
                    onClick={() => setPickedKind(d.kind)}
                    onDoubleClick={() => choose(d)}
                    className={cn(
                      "group relative rounded-xl border text-left transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring",
                      selected
                        ? "border-teal-600 bg-teal-600/8 shadow-[inset_0_0_0_1px_rgb(13_148_136/0.55)]"
                        : "bg-card hover:border-teal-600/45 hover:bg-muted/35",
                      view === "grid"
                        ? "flex min-h-[78px] items-center gap-3 p-3"
                        : "flex items-center gap-3 px-3 py-2.5",
                    )}
                  >
                    <DbIcon kind={d.kind} size={view === "grid" ? "md" : "sm"} />
                    <div className="min-w-0 flex-1">
                      <div className="truncate text-[13px] font-semibold text-foreground">{d.label}</div>
                      <div className="mt-0.5 flex items-center gap-1.5 text-[12px] text-muted-foreground">
                        <span
                          className={cn(
                            "h-1.5 w-1.5 shrink-0 rounded-full",
                            d.production
                              ? "bg-emerald-500"
                              : d.bridge
                                ? "bg-amber-500"
                                : "bg-sky-500/80",
                          )}
                        />
                        <span className="truncate">{d.capability}</span>
                      </div>
                    </div>
                    {selected && (
                      <span
                        className={cn(
                          "inline-flex h-4 w-4 shrink-0 items-center justify-center rounded-full bg-teal-600 text-white",
                          view === "grid" && "absolute top-2 right-2",
                        )}
                      >
                        <Check className="h-2.5 w-2.5 stroke-[3]" />
                      </span>
                    )}
                  </button>
                );
              })}

              {!filteredDrivers.length && (
                <div className="col-span-full flex flex-col items-center justify-center gap-2.5 py-10 text-center text-[13px] text-muted-foreground">
                  <span>没有匹配的数据源类型</span>
                  <Button
                    size="sm"
                    variant="outline"
                    onClick={() => {
                      setSearchText("");
                      setCategory("all");
                    }}
                  >
                    清空筛选
                  </Button>
                </div>
              )}
            </div>

            {/* Footer Selection Bar */}
            <div className="flex flex-wrap items-center justify-between gap-3 border-t pt-3">
              <div className="flex min-w-0 items-center gap-2 text-[13px]">
                {pickedDriver ? (
                  <>
                    <DbIcon kind={pickedDriver.kind} size="sm" />
                    <span className="text-muted-foreground">已选择</span>
                    <strong className="truncate font-semibold">{pickedDriver.label}</strong>
                    {!pickedVisible && (
                      <span className="text-[12px] text-muted-foreground">（不在当前筛选中）</span>
                    )}
                  </>
                ) : (
                  <span className="text-muted-foreground">请选择一个数据源类型</span>
                )}
              </div>
              <div className="flex items-center gap-2">
                <Button size="sm" variant="outline" onClick={props.onClose}>
                  取消
                </Button>
                <Button
                  size="sm"
                  disabled={!pickedDriver}
                  onClick={() => pickedDriver && choose(pickedDriver)}
                >
                  下一步 →
                </Button>
              </div>
            </div>
          </div>
        )}
      </DialogContent>
    </Dialog>
  );
}
function Form({
  driver: d,
  existing: c,
  purpose,
  usage,
  onSaved,
  onClose,
  back,
}: Props & { driver: Driver; back: () => void }) {
  const { workspace: w, dispatch, production, refreshWorkspace } = useStudio();
  const http = d.kind === "http";
  const sql = !d.directOnly;
  const initialMode: "direct" | "sync" = c
    ? c.allowDirectQuery
      ? "direct"
      : "sync"
    : purpose || usage === "sync"
      ? "sync"
      : "direct";
  const [name, setName] = useState(c?.name ?? d.kind + "_prod");
  const [host, setHost] = useState(
    c?.endpointLabel.replace(http ? /$/ : /:\d+$/, "") ??
      (http ? "https://api.example.com/v1" : "192.0.2.18"),
  );
  const [port, setPort] = useState(c?.endpointLabel.match(/:(\d+)$/)?.[1] ?? String(d.port));
  const [db, setDb] = useState(
    c?.database ?? (d.kind === "redis" ? "0" : initialMode === "direct" && sql ? "erp_core" : ""),
  );
  const [schema, setSchema] = useState(
    c?.schema ??
      (d.dialect === "postgres" ? "public" : d.dialect === "sqlserver" ? "dbo" : ""),
  );
  const [user, setUser] = useState(c?.username ?? (c ? "" : "ads_readonly"));
  const mode = initialMode;
  const [ssl, setSsl] = useState(c?.sslMode ?? defaultTlsForKind(d.kind)),
    [pool, setPool] = useState(String(c?.poolSize ?? 8)),
    [timeout, setTimeout] = useState(String(c?.queryTimeoutSec ?? 15));
  const [ssh, setSsh] = useState(c?.sshTunnel ?? false),
    [jump, setJump] = useState(c?.sshHost ?? "");
  const [bridge, setBridge] = useState(c?.bridgeUrl ?? "http://jdbc-bridge:9100"),
    [jar, setJar] = useState(c?.jdbcDriver ?? "");
  const [auth, setAuth] = useState(c?.httpAuth ?? "bearer"),
    [tested, test] = useState(false);
  const [secretRef, setSecretRef] = useState(c?.secretRef ?? (c ? "" : secretRefEnvName(d.kind)));
  const [password, setPassword] = useState("");
  const [testedTables, setTestedTables] = useState<Connection["tables"]>(c?.tables ?? []);
  const [testing, setTesting] = useState(false);
  const direct = mode === "direct";
  const sync = mode === "sync";
  const tools = w.tools.filter((t) => t.connectionId === c?.id),
    pipes = w.pipelines.filter((p) => p.sourceId === c?.id);
  function validate() {
    if (
      !name.trim() ||
      w.connections.some((x) => x.id !== c?.id && x.name.toLowerCase() === name.trim().toLowerCase())
    )
      return "请填写唯一的连接名称";
    if (!host.trim() || (!http && (!/^\d+$/.test(port) || +port < 1 || +port > 65535)))
      return "请检查地址与端口";
    if (http) {
      try {
        const u = new URL(host);
        if (!["http:", "https:"].includes(u.protocol) || u.username || u.password || u.search || u.hash)
          throw Error();
      } catch {
        return "请填写不含凭据和参数的 HTTP 地址";
      }
    } else if (/[@/?#\s]/.test(host)) return "主机只填写域名或 IP";
    if (sql && (production || direct) && !db.trim()) return "请填写数据库 / 服务名";
    if (!Number.isInteger(+timeout) || +timeout < 1 || !Number.isInteger(+pool) || +pool < 1)
      return "请检查连接池与超时";
    if (ssh && !jump.trim()) return "请填写跳板机地址";
  }
  function submit() {
    const error = validate();
    if (error) return toast.error(error);
    const tableSchema =
      schema.trim() ||
      (d.dialect === "postgres" ? "public" : d.dialect === "sqlserver" ? "dbo" : db.trim() || "demo_db");
    const next: Connection = {
      ...c,
      id: c?.id ?? id(),
      name: name.trim(),
      kind: d.kind,
      role: "source",
      dialect: d.dialect,
      endpointLabel: http ? host.trim() : host.trim() + ":" + port,
      database: http ? undefined : db.trim() || (d.kind === "redis" ? "0" : undefined),
      schema: schema.trim() || undefined,
      username: user.trim(),
      allowDirectQuery: direct,
      allowSync: sync,
      readOnly: true,
      status: tested ? "connected" : (c?.status ?? "standby"),
      lastCheckedAt: tested ? "刚刚" : (c?.lastCheckedAt ?? "未测试"),
      cdcSupported: false,
      viaBridge: d.bridge,
      bridgeUrl: d.bridge ? bridge : undefined,
      jdbcDriver: d.bridge ? jar : undefined,
      sshTunnel: ssh,
      sshHost: ssh ? jump : undefined,
      httpAuth: http ? auth : undefined,
      sslMode: ssl,
      poolSize: +pool,
      queryTimeoutSec: +timeout,
      secretRef: secretRef.trim() || undefined,
      purpose: direct ? "direct" : "sync",
      tables:
        production
          ? testedTables
          : c?.tables ??
            (sql
              ? [
                  {
                    name: "demo_records",
                    schema: tableSchema,
                    rowCountEstimate: 24680,
                    sizeMb: 18,
                    columns: [
                      { name: "id", type: "bigint", nullable: false, primaryKey: true },
                      { name: "code", type: "varchar", nullable: false },
                      { name: "amount", type: "decimal", nullable: false },
                      { name: "updated_at", type: "timestamp", nullable: false },
                    ],
                    sampleRows: [{ id: 1001, code: "REC-01", amount: 1280.5, updated_at: "2026-12-22 10:55:00" }],
                  },
                ]
              : []),
    };
    if (production) {
      void (async () => {
        try {
          if (!secretRef.trim()) {
            toast.error("请填写凭据引用（env: 或 secret://）");
            return;
          }
          const payload = {
            ...next,
            host: host.trim(),
            port: +port,
            password,
          };
          const saved = c
            ? await api.updateConnection(w.id, c.id, payload)
            : await api.createConnection(w.id, payload);
          const savedConn: Connection = {
            ...next,
            ...(saved as Partial<Connection>),
            id: String((saved as any)?.id || next.id),
            tables: Array.isArray((saved as any)?.tables)
              ? ((saved as any).tables as Connection["tables"])
              : next.tables,
          };
          await refreshWorkspace(w.id);
          toast.success(c ? "连接已更新" : "已添加 " + next.name);
          onSaved?.(savedConn);
          onClose();
        } catch (e) {
          toast.error(e instanceof Error ? e.message : String(e));
        }
      })();
      return;
    }
    if (
      !tested &&
      (!c ||
        next.endpointLabel !== c.endpointLabel ||
        next.database !== c.database ||
        next.schema !== c.schema ||
        next.username !== (c.username ?? "") ||
        next.sslMode !== (c.sslMode ?? defaultTlsForKind(d.kind)) ||
        next.sshHost !== c.sshHost)
    ) {
      next.status = "standby";
      next.lastCheckedAt = "未测试";
    }
    dispatch({ type: c ? "UPDATE_CONNECTION" : "ADD_CONNECTION", connection: next });
    onSaved?.(next);
    onClose();
    toast.success(c ? "连接已更新" : "已添加 " + next.name);
  }
  return (
    <>
      <div className="space-y-3 text-xs [&_label]:grid [&_label]:gap-1" onChange={() => test(false)}>
        <label>
          连接名称
          <Input value={name} onChange={(e) => setName(e.target.value)} />
        </label>
        {production && d.boundary && (
          <p className="rounded-md border bg-muted/25 px-2.5 py-2 text-[11.5px] leading-[17px] text-muted-foreground">
            能力边界：{d.boundary}
          </p>
        )}
        {!production && !d.production && (
          <p className="rounded-md border bg-amber-500/5 px-2.5 py-2 text-[11.5px] leading-[17px] text-amber-700 dark:text-amber-300">
            该数据源仅存在于原型目录，未接入真实驱动与执行链路；生产模式会隐藏此类型。
          </p>
        )}
        {http ? (
          <>
            <label>
              服务地址
              <Input value={host} onChange={(e) => setHost(e.target.value)} />
            </label>
            <Pick
              label="认证"
              value={auth}
              options={[
                ["bearer", "Bearer Token"],
                ["header", "API Key"],
                ["none", "无需认证"],
              ]}
              onChange={(v) => {
                setAuth(v);
                test(false);
              }}
            />
          </>
        ) : (
          <>
            <div className="grid grid-cols-[1fr_105px] gap-3">
              <label>
                主机
                <Input value={host} onChange={(e) => setHost(e.target.value)} />
              </label>
              <label>
                端口
                <Input value={port} onChange={(e) => setPort(e.target.value)} />
              </label>
            </div>
            <label>
              {d.kind === "redis"
                ? "数据库编号（默认 0）"
                : production || mode === "direct"
                  ? "数据库 / 服务名"
                  : "默认数据库（选填）"}
              <Input
                value={db}
                placeholder={
                  d.kind === "redis"
                    ? "0"
                    : production || mode === "direct"
                      ? "如 erp_core"
                      : "留空则按账号权限浏览全部库"
                }
                onChange={(e) => setDb(e.target.value)}
              />
            </label>
            {sql && (
              <p className="text-[12px] leading-[18px] text-muted-foreground">
                {mode === "direct"
                  ? "分析直连仅用于只读 SQL 与 MCP 工具，必须指定数据库，SQL 在连接绑定的库中执行。"
                  : "同步任务从指定数据库选表，使用该连接的只读账号。"}
              </p>
            )}
            <div className="grid grid-cols-2 gap-3">
              <label>
                用户名
                <Input
                  autoComplete="off"
                  placeholder="只读账号"
                  value={user}
                  onChange={(e) => setUser(e.target.value)}
                />
              </label>
              <label>
                密码（仅测试，不保存）
                <Input
                  type="password"
                  autoComplete="new-password"
                  value={password}
                  onChange={(e) => {
                    setPassword(e.target.value);
                    test(false);
                  }}
                  placeholder="仅测试，不保存"
                />
              </label>
            </div>
            <label>
              凭据引用（env: 变量名 或 secret://路径，服务端仅保存引用）
              <Input
                className="font-mono text-[12px]"
                value={secretRef}
                onChange={(e) => {
                  setSecretRef(e.target.value);
                  test(false);
                }}
                placeholder={secretRefEnvName(d.kind)}
              />
            </label>
          </>
        )}
        {http && auth !== "none" && (
          <label>
            认证信息
            <Input type="password" placeholder="仅测试，不保存" />
          </label>
        )}
        {sql && (
          <div className="space-y-1">
            连接用途
            <div className="flex h-9 items-center rounded-lg border bg-muted/30 px-3 text-[13px] text-muted-foreground">
              {mode === "direct" ? "分析直连 · 只读 SQL 与 MCP" : "同步入仓 · 数据集成（不暴露为工具）"}
            </div>
          </div>
        )}
        {c && (
          <p className="sub">
            保存后沿用原连接 ID · 已关联 {pipes.length} 个同步任务、{tools.length} 个工具
          </p>
        )}
        <details className="border-t pt-3">
          <summary className="cursor-pointer text-muted-foreground">高级设置</summary>
          <div className="pt-3 space-y-3">
            {sql && (
              <label>
                默认 Schema
                <Input value={schema} onChange={(e) => setSchema(e.target.value)} />
              </label>
            )}
            <div className="grid grid-cols-2 gap-3">
              <label>
                查询超时（秒）
                <Input type="number" value={timeout} onChange={(e) => setTimeout(e.target.value)} />
              </label>
              {!http && (
                <label>
                  连接池上限
                  <Input type="number" value={pool} onChange={(e) => setPool(e.target.value)} />
                </label>
              )}
            </div>
            {!http && (
              <>
                <Pick
                  label="SSL / TLS"
                  options={tlsModesForKind(d.kind).map((x) => [x, "SSL · " + x])}
                  value={ssl}
                  onChange={(v) => {
                    setSsl(v);
                    test(false);
                  }}
                />
                <div className="flex gap-3">
                  SSH 隧道
                  <Switch
                    checked={ssh}
                    onCheckedChange={(v) => {
                      setSsh(v);
                      test(false);
                    }}
                  />
                </div>
                {ssh && (
                  <label>
                    跳板机
                    <Input value={jump} onChange={(e) => setJump(e.target.value)} />
                  </label>
                )}
              </>
            )}
            {d.bridge && (
              <>
                <label>
                  JDBC Bridge
                  <Input value={bridge} onChange={(e) => setBridge(e.target.value)} />
                </label>
                <label>
                  驱动文件
                  <Input value={jar} onChange={(e) => setJar(e.target.value)} />
                </label>
              </>
            )}
          </div>
        </details>
      </div>
      <DialogFooter>
        {!c && (
          <Button variant="ghost" onClick={back}>
            上一步
          </Button>
        )}
        <Button
          variant="outline"
          disabled={testing}
          onClick={() => {
            const msg = validate();
            if (msg) return toast.error(msg);
            if (production) {
              setTesting(true);
              void (async () => {
                try {
                  const tableSchema =
                    schema.trim() ||
                    (d.dialect === "postgres" ? "public" : d.dialect === "sqlserver" ? "dbo" : db.trim() || "");
                  const res = await api.testConnection(w.id, {
                    id: c?.id,
                    name: name.trim(),
                    kind: d.kind,
                    dialect: d.dialect,
                    host: host.trim(),
                    port: +port,
                    endpointLabel: http ? host.trim() : host.trim() + ":" + port,
                    database: db.trim(),
                    schema: tableSchema,
                    username: user.trim(),
                    secretRef: secretRef.trim(),
                    password,
                    purpose: direct ? "direct" : "sync",
                    allowDirectQuery: direct,
                    allowSync: sync,
                    sslMode: ssl,
                    queryTimeoutSec: +timeout,
                    poolSize: +pool,
                  });
                  setTestedTables((res.tables || []) as unknown as Connection["tables"]);
                  test(true);
                  toast.success(res.message || "连接测试通过");
                } catch (e) {
                  test(false);
                  toast.error(e instanceof Error ? e.message : String(e));
                } finally {
                  setTesting(false);
                }
              })();
              return;
            }
            test(true);
          }}
        >
          {tested ? (
            <>
              <Check />
              测试通过
            </>
          ) : (
            "测试连接"
          )}
        </Button>
        <Button onClick={submit}>{purpose ? "保存并选用" : c ? "保存修改" : "保存连接"}</Button>
      </DialogFooter>
    </>
  );
}
