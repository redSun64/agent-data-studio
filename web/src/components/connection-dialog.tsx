import {useStudio} from "@/lib/store"
import { useMemo, useState } from "react";
import {
  CheckCircle2,
  Lock,
  RefreshCw,
  Search,
  ShieldCheck,
} from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import {
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
} from "@/components/ui/collapsible";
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
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Switch } from "@/components/ui/switch";
import { Textarea } from "@/components/ui/textarea";
import { DbIcon } from "@/components/db-icon";
import type { Connection, ConnectorKind, SqlDialect } from "@/types/studio";

interface CatalogEntry {
  kind: ConnectorKind;
  role: "source" | "destination";
  group: string;
  label: string;
  desc: string;
  defaultPort?: string;
  dialect: SqlDialect;
  cdcSupported: boolean;
  viaBridge?: boolean;
  tag: string;
  tierLabel?: string;
  compressionRatio?: string;
}

const CATALOG: CatalogEntry[] = [
  // Sources
  { kind: "mysql", role: "source", group: "关系型（原生 CDC）", label: "MySQL", desc: "支持零 ETL 只读直连与 go-mysql 原生 Binlog CDC", defaultPort: "3306", dialect: "mysql", cdcSupported: true, tag: "原生 CDC" },
  { kind: "postgres", role: "source", group: "关系型（原生 CDC）", label: "PostgreSQL", desc: "支持零 ETL 只读直连与 pglogrepl 逻辑复制 CDC", defaultPort: "5432", dialect: "postgres", cdcSupported: true, tag: "原生 CDC" },
  { kind: "dm", role: "source", group: "企业 / 国产数据库", label: "达梦 DM8", desc: "通过 jdbc-bridge 接入，支持只读直连与水位线增量", defaultPort: "5236", dialect: "oracle", cdcSupported: false, viaBridge: true, tag: "jdbc-bridge" },
  { kind: "kingbase", role: "source", group: "企业 / 国产数据库", label: "人大金仓", desc: "KingbaseES 兼容 PG 协议，支持直连与增量", defaultPort: "54321", dialect: "postgres", cdcSupported: false, viaBridge: true, tag: "jdbc-bridge" },
  { kind: "oracle", role: "source", group: "企业 / 国产数据库", label: "Oracle", desc: "通过 jdbc-bridge 接入，支持只读查询与增量同步", defaultPort: "1521", dialect: "oracle", cdcSupported: false, viaBridge: true, tag: "jdbc-bridge" },
  { kind: "sqlserver", role: "source", group: "企业 / 国产数据库", label: "SQL Server", desc: "MSSQL 2016+，支持只读直连与水位线增量", defaultPort: "1433", dialect: "sqlserver", cdcSupported: false, tag: "增量" },
  { kind: "oceanbase", role: "source", group: "企业 / 国产数据库", label: "OceanBase", desc: "兼容 MySQL 租户模式，支持直连查询与同步", defaultPort: "2881", dialect: "mysql", cdcSupported: false, tag: "MySQL 兼容" },
  { kind: "redis", role: "source", group: "缓存 / API / 文件", label: "Redis / Valkey", desc: "直连只读命令工具（HGETALL / GET / MGET 等）", defaultPort: "6379", dialect: "redis", cdcSupported: false, tag: "KV 直连" },
  { kind: "http", role: "source", group: "缓存 / API / 文件", label: "HTTP REST API", desc: "封装内部/第三方 API 为参数化 MCP 工具", dialect: "none", cdcSupported: false, tag: "REST" },
  { kind: "csv", role: "source", group: "缓存 / API / 文件", label: "CSV / Excel 文件", desc: "上传或挂载文件，自动推断 Schema 写入 DuckDB", dialect: "duckdb", cdcSupported: false, tag: "文件导入" },
  // Destinations
  { kind: "duckdb", role: "destination", group: "开箱分析（L0 默认）", label: "DuckDB + Parquet", desc: "零依赖嵌入单机，微批写入 + 列存秒级分析", dialect: "duckdb", cdcSupported: true, tag: "L0 默认", tierLabel: "L0 开箱默认 · 微批写入 Parquet", compressionRatio: "6.4×" },
  { kind: "s3_parquet", role: "destination", group: "湖仓归档（L1）", label: "RustFS / S3 Parquet", desc: "对象存储 Zstd Parquet，供 DuckDB / ClickHouse 共享读取", dialect: "duckdb", cdcSupported: true, tag: "L1 湖仓", tierLabel: "L1 湖仓归档 · Zstd Parquet", compressionRatio: "8.2×" },
  { kind: "clickhouse", role: "destination", group: "亿级扩展（L2）", label: "ClickHouse", desc: "ReplacingMergeTree 扛高频 CDC，聚合秒级响应", defaultPort: "9000", dialect: "clickhouse", cdcSupported: true, tag: "L2 扩展", tierLabel: "L2 亿级扩展 · ReplacingMergeTree", compressionRatio: "9.5×" },
  { kind: "postgres", role: "destination", group: "强事务点查", label: "PostgreSQL（业务目标库）", desc: "与平台控制面隔离的独立 PG，适合强事务小表点查", defaultPort: "5432", dialect: "postgres", cdcSupported: true, tag: "OLTP", tierLabel: "强事务点查 · 独立业务 PG", compressionRatio: "1.1×" },
];

interface Props {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onCreate: (conn: Connection) => void;
}

export function AddConnectionDialog({ open, onOpenChange, onCreate }: Props) {
 const {dispatch}=useStudio()
  const [step, setStep] = useState<0 | 1>(0);
  const role = "source" as const;
  const [search, setSearch] = useState("");
  const [selected, setSelected] = useState<CatalogEntry>(
    CATALOG.find((c) => c.role === "source") || CATALOG[0]
  );

  // Common form state
  const [name, setName] = useState("erp_mysql_readonly");
  const [host, setHost] = useState("192.0.2.18");
  const [port, setPort] = useState("3306");
  const [database, setDatabase] = useState("erp_core");
  const [schema, setSchema] = useState("public");
  const [username, setUsername] = useState("ads_readonly");
  const [password, setPassword] = useState("••••••••••••");
  const [sslMode, setSslMode] = useState("prefer");
  const [readOnly, setReadOnly] = useState(true);
  const [allowDirectQuery, setAllowDirectQuery] = useState(true);
  const [allowSync, setAllowSync] = useState(true);
  const [separateCdcAccount, setSeparateCdcAccount] = useState(false);
  const [cdcUser, setCdcUser] = useState("ads_replicator");
  const [enableCdcPrecheck, setEnableCdcPrecheck] = useState(true);
  const [poolSize, setPoolSize] = useState("8");
  const [timeoutSec, setTimeoutSec] = useState("15");
  const [sshEnabled, setSshEnabled] = useState(false);
  const [sshHost, setSshHost] = useState("");
  const [jdbcBridgeUrl, setJdbcBridgeUrl] = useState("http://jdbc-bridge:9100");
  const [jdbcDriver, setJdbcDriver] = useState("DmJdbcDriver18.jar");
  const [httpBaseUrl, setHttpBaseUrl] = useState("https://api.example.com/v1");
  const [httpAuth, setHttpAuth] = useState("bearer");
  const [httpHeaders, setHttpHeaders] = useState("X-Tenant: default");
  const [duckPath, setDuckPath] = useState("/data/workspace/warehouse.duckdb");
  const [parquetCodec, setParquetCodec] = useState("zstd");
  const [s3Endpoint, setS3Endpoint] = useState("http://rustfs:9000");
  const [s3Bucket, setS3Bucket] = useState("ads-lake");
  const [s3Prefix, setS3Prefix] = useState("retail-ops/");
  const [checkResults, setCheckResults] = useState<{ label: string; ok: boolean; detail: string }[] | null>(null);

  const filtered = useMemo(() => {
    const q = search.trim().toLowerCase();
    return CATALOG.filter((item) => {
      if (item.role !== role) return false;
      if (!q) return true;
      return (
        item.label.toLowerCase().includes(q) ||
        item.desc.toLowerCase().includes(q) ||
        item.kind.toLowerCase().includes(q)
      );
    });
  }, [role, search]);

  const groups = useMemo(() => {
    const map = new Map<string, CatalogEntry[]>();
    for (const item of filtered) {
      map.set(item.group, [...(map.get(item.group) || []), item]);
    }
    return Array.from(map.entries());
  }, [filtered]);

  const pickConnector = (entry: CatalogEntry) => {
    setSelected(entry);
    setPort(entry.defaultPort || "");
    setName(entry.role === "destination" ? `target_${entry.kind}` : `${entry.kind}_${entry.kind === "http" ? "api" : "prod"}`);
    setReadOnly(entry.role === "source");
    setAllowDirectQuery(true);
    const canSync = !["http", "redis"].includes(entry.kind);
    setAllowSync(canSync);
    setSeparateCdcAccount(false);
    setEnableCdcPrecheck(entry.cdcSupported && entry.role === "source" && canSync);
    setCheckResults(null);
    if (entry.kind === "dm") setJdbcDriver("DmJdbcDriver18.jar");
    if (entry.kind === "kingbase") setJdbcDriver("kingbase8-8.6.0.jar");
    if (entry.kind === "oracle") setJdbcDriver("ojdbc11.jar");
    setStep(1);
  };

  const handleRunCheck = () => {
    const results = [
      { label: "网络与 TCP 连通", ok: true, detail: selected.kind === "duckdb" ? `本地路径可读写 (${duckPath})` : `延迟 11 ms` },
      { label: "认证与权限校验", ok: true, detail: readOnly && role === "source" ? "已确认只读权限，无 DROP/DELETE/UPDATE" : "读写权限正常" },
      ...(selected.viaBridge ? [{ label: "jdbc-bridge sidecar", ok: true, detail: `已加载 ${jdbcDriver}` }] : []),
      ...(enableCdcPrecheck && selected.cdcSupported && role === "source"
        ? [
            {
              label: "原生 CDC 日志前提",
              ok: true,
              detail:
                selected.kind === "mysql"
                  ? "binlog_format=ROW, binlog_row_image=FULL, REPLICATION SLAVE ✓"
                  : "wal_level=logical, PUBLICATION ready, Slot 空间充足 ✓",
            },
          ]
        : []),
    ];
    setCheckResults(results);
    toast.success("连接校验与前置检查全部通过");
  };

  const handleSave = () => {
    const endpointLabel =
      selected.kind === "http"
        ? httpBaseUrl
        : selected.kind === "duckdb"
        ? duckPath
        : selected.kind === "s3_parquet"
        ? `${s3Endpoint}/${s3Bucket}/${s3Prefix}`
        : `${host}:${port || selected.defaultPort || "0"}`;
    onCreate({
      id: `conn-${Date.now()}`,
      name: name.trim() || `conn_${selected.kind}`,
      role: selected.role,
      kind: selected.kind,
      dialect: selected.dialect,
      endpointLabel,
      database: selected.kind === "http" || selected.kind === "duckdb" ? undefined : database,
      schema: selected.kind === "postgres" || selected.kind === "dm" ? schema : undefined,
      status: "connected",
      cdcSupported: selected.cdcSupported,
      cdcNote: selected.cdcSupported
        ? selected.kind === "mysql"
          ? "原生 go-mysql Binlog CDC（已校验 binlog_format=ROW）"
          : "原生 pglogrepl 逻辑复制（wal_level=logical）"
        : selected.viaBridge
        ? `经 jdbc-bridge (${jdbcDriver}) 接入，支持直连与水位线增量`
        : undefined,
      viaBridge: selected.viaBridge,
      readOnly,
      allowDirectQuery,
      allowSync,
      separateCdcAccount: allowSync && separateCdcAccount,
      sslMode,
      poolSize: Number(poolSize) || 8,
      queryTimeoutSec: Number(timeoutSec) || 15,
      sshTunnel: sshEnabled,
      tierLabel: selected.tierLabel,
      compressionRatio: selected.compressionRatio,
      lastCheckedAt: "刚刚",
      tables:
        selected.role === "source" && selected.kind !== "http" && selected.kind !== "redis"
          ? [
              {
                name: "demo_records",
                schema: database || "public",
                rowCountEstimate: 24680,
                sizeMb: 18,
                comment: "Discover 发现的示例表",
                columns: [
                  { name: "id", type: "bigint", nullable: false, primaryKey: true },
                  { name: "code", type: "varchar(64)", nullable: false },
                  { name: "amount", type: "decimal(12,2)", nullable: false },
                  { name: "updated_at", type: "timestamp", nullable: false },
                ],
                sampleRows: [{ id: 1001, code: "REC-01", amount: 1280.5, updated_at: "2026-12-22 10:55:00" }],
              },
            ]
          : [],
    });
    setStep(0);
    setCheckResults(null);
    onOpenChange(false);
  };

  const renderIcon = (entry: CatalogEntry) => <DbIcon kind={entry.kind} size="md" />;

  return (
    <Dialog
      open={open}
      onOpenChange={(o) => {
        if (o) {
          setStep(0);
          setCheckResults(null);
        }
        onOpenChange(o);
      }}
    >
      <DialogContent className="sm:max-w-3xl max-h-[88vh] flex flex-col">
        <DialogHeader>
          <DialogTitle className="flex items-center gap-2">
            新建数据源连接
            <Badge variant="outline" className="text-3xs font-normal">
              {step === 0 ? "第 1 步 · 选择连接器" : `第 2 步 · 配置 ${selected.label}`}
            </Badge>
          </DialogTitle>
          <DialogDescription>
            仅模拟连接与预检，请勿输入真实凭据。
          </DialogDescription>
        </DialogHeader>

        <div className="flex-1 overflow-y-auto py-1 pr-1 space-y-4">
          {step === 0 ? (
            <>
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="text-2xs text-muted-foreground">
                  仅需添加外部数据源（Source）；平台内置分析存储（DuckDB + Parquet）已预置就绪。
                </div>
                <div className="relative w-full sm:w-56">
                  <Search className="pointer-events-none absolute left-2.5 top-2 h-3.5 w-3.5 text-muted-foreground" />
                  <Input
                    value={search}
                    onChange={(e) => setSearch(e.target.value)}
                    placeholder="搜索连接器…"
                    className="h-7.5 pl-8 text-xs"
                  />
                </div>
              </div>

              {groups.map(([groupName, entries]) => (
                <div key={groupName} className="space-y-2">
                  <div className="text-3xs font-medium text-muted-foreground">{groupName}</div>
                  <div className="grid gap-2.5 sm:grid-cols-2">
                    {entries.map((entry) => (
                      <button
                        key={`${entry.role}-${entry.kind}`}
                        onClick={() => entry.kind==="csv"?dispatch({type:"SET_PAGE",page:"import"}):pickConnector(entry)}
                        className="flex items-start gap-3 rounded-lg border bg-card p-3 text-left transition-colors hover:border-primary/50 hover:bg-muted/35"
                      >
                        <div className="shrink-0">{renderIcon(entry)}</div>
                        <div className="min-w-0 flex-1 space-y-1">
                          <div className="flex items-center justify-between gap-2">
                            <span className="text-xs font-semibold">{entry.label}</span>
                            <Badge variant={entry.cdcSupported && entry.role === "source" ? "secondary" : "outline"} className="text-3xs">
                              {entry.tag}
                            </Badge>
                          </div>
                          <p className="text-3xs leading-relaxed text-muted-foreground">{entry.desc}</p>
                        </div>
                      </button>
                    ))}
                  </div>
                </div>
              ))}
            </>
          ) : (
            <div className="space-y-4">
              <div className="flex items-center justify-between rounded-md border bg-muted/35 px-3 py-2">
                <div className="flex items-center gap-2 text-xs">
                  {renderIcon(selected)}
                  <span className="font-semibold">{selected.label}</span>
                  <Badge variant="outline" className="font-mono text-3xs uppercase">{selected.dialect}</Badge>
                  <Badge variant="secondary" className="text-3xs">{selected.tag}</Badge>
                </div>
                <Button variant="ghost" size="sm" className="h-7 text-2xs" onClick={() => setStep(0)}>
                  更换连接器
                </Button>
              </div>

              <div className="grid gap-3 sm:grid-cols-2">
                <div className="space-y-1.5 sm:col-span-2">
                  <Label className="text-2xs">连接标识名称（供 SQL / Pipeline / Agent 引用）</Label>
                  <Input value={name} onChange={(e) => setName(e.target.value)} className="h-8 font-mono text-xs" />
                </div>

                {selected.kind === "http" && (
                  <>
                    <div className="space-y-1.5 sm:col-span-2">
                      <Label className="text-2xs">Base URL</Label>
                      <Input value={httpBaseUrl} onChange={(e) => setHttpBaseUrl(e.target.value)} className="h-8 font-mono text-xs" />
                    </div>
                    <div className="space-y-1.5">
                      <Label className="text-2xs">鉴权方式</Label>
                      <Select value={httpAuth} onValueChange={setHttpAuth}>
                        <SelectTrigger className="h-8 text-xs"><SelectValue /></SelectTrigger>
                        <SelectContent>
                          <SelectItem value="none">无鉴权</SelectItem>
                          <SelectItem value="bearer">Bearer Token</SelectItem>
                          <SelectItem value="apikey">API Key Header</SelectItem>
                          <SelectItem value="basic">Basic Auth</SelectItem>
                        </SelectContent>
                      </Select>
                    </div>
                    <div className="space-y-1.5">
                      <Label className="text-2xs">超时（秒）</Label>
                      <Input value={timeoutSec} onChange={(e) => setTimeoutSec(e.target.value)} className="h-8 font-mono text-xs" />
                    </div>
                    <div className="space-y-1.5 sm:col-span-2">
                      <Label className="text-2xs">默认请求头（每行 Key: Value）</Label>
                      <Textarea value={httpHeaders} onChange={(e) => setHttpHeaders(e.target.value)} rows={2} className="font-mono text-xs" />
                    </div>
                  </>
                )}

                {selected.kind === "duckdb" && (
                  <>
                    <div className="space-y-1.5 sm:col-span-2">
                      <Label className="text-2xs">DuckDB 数据库文件路径</Label>
                      <Input value={duckPath} onChange={(e) => setDuckPath(e.target.value)} className="h-8 font-mono text-xs" />
                    </div>
                    <div className="space-y-1.5">
                      <Label className="text-2xs">Parquet 压缩格式</Label>
                      <Select value={parquetCodec} onValueChange={setParquetCodec}>
                        <SelectTrigger className="h-8 text-xs"><SelectValue /></SelectTrigger>
                        <SelectContent>
                          <SelectItem value="zstd">Zstd（推荐，高压缩）</SelectItem>
                          <SelectItem value="snappy">Snappy（极低 CPU）</SelectItem>
                        </SelectContent>
                      </Select>
                    </div>
                    <div className="space-y-1.5">
                      <Label className="text-2xs">只读查询并发池</Label>
                      <Input value={poolSize} onChange={(e) => setPoolSize(e.target.value)} className="h-8 font-mono text-xs" />
                    </div>
                  </>
                )}

                {selected.kind === "s3_parquet" && (
                  <>
                    <div className="space-y-1.5 sm:col-span-2">
                      <Label className="text-2xs">S3 / RustFS Endpoint</Label>
                      <Input value={s3Endpoint} onChange={(e) => setS3Endpoint(e.target.value)} className="h-8 font-mono text-xs" />
                    </div>
                    <div className="space-y-1.5">
                      <Label className="text-2xs">Bucket</Label>
                      <Input value={s3Bucket} onChange={(e) => setS3Bucket(e.target.value)} className="h-8 font-mono text-xs" />
                    </div>
                    <div className="space-y-1.5">
                      <Label className="text-2xs">路径前缀（租户隔离）</Label>
                      <Input value={s3Prefix} onChange={(e) => setS3Prefix(e.target.value)} className="h-8 font-mono text-xs" />
                    </div>
                  </>
                )}

                {!["http", "duckdb", "s3_parquet", "csv"].includes(selected.kind) && (
                  <>
                    <div className="space-y-1.5">
                      <Label className="text-2xs">主机地址 Host</Label>
                      <Input value={host} onChange={(e) => setHost(e.target.value)} className="h-8 font-mono text-xs" />
                    </div>
                    <div className="space-y-1.5">
                      <Label className="text-2xs">端口 Port</Label>
                      <Input value={port} onChange={(e) => setPort(e.target.value)} className="h-8 font-mono text-xs" />
                    </div>
                    <div className="space-y-1.5">
                      <Label className="text-2xs">数据库 / Service Name</Label>
                      <Input value={database} onChange={(e) => setDatabase(e.target.value)} className="h-8 font-mono text-xs" />
                    </div>
                    {(selected.kind === "postgres" || selected.kind === "dm" || selected.kind === "kingbase") && (
                      <div className="space-y-1.5">
                        <Label className="text-2xs">默认 Schema</Label>
                        <Input value={schema} onChange={(e) => setSchema(e.target.value)} className="h-8 font-mono text-xs" />
                      </div>
                    )}
                    <div className="space-y-1.5">
                      <Label className="text-2xs">用户名</Label>
                      <Input value={username} onChange={(e) => setUsername(e.target.value)} className="h-8 font-mono text-xs" />
                    </div>
                    <div className="space-y-1.5">
                      <Label className="flex items-center gap-1 text-2xs">
                        <Lock className="h-3 w-3 text-muted-foreground" /> 密码（仅演示）
                      </Label>
                      <Input type="password" value={password} onChange={(e) => setPassword(e.target.value)} className="h-8 font-mono text-xs" />
                    </div>
                    <div className="space-y-1.5">
                      <Label className="text-2xs">SSL / TLS 模式</Label>
                      <Select value={sslMode} onValueChange={setSslMode}>
                        <SelectTrigger className="h-8 text-xs"><SelectValue /></SelectTrigger>
                        <SelectContent>
                          <SelectItem value="disable">disable（内网）</SelectItem>
                          <SelectItem value="prefer">prefer（默认推荐）</SelectItem>
                          <SelectItem value="require">require（强制加密）</SelectItem>
                          <SelectItem value="verify-full">verify-full（校验证书）</SelectItem>
                        </SelectContent>
                      </Select>
                    </div>
                    <div className="grid grid-cols-2 gap-2">
                      <div className="space-y-1.5">
                        <Label className="text-2xs">连接池上限</Label>
                        <Input value={poolSize} onChange={(e) => setPoolSize(e.target.value)} className="h-8 font-mono text-xs" />
                      </div>
                      <div className="space-y-1.5">
                        <Label className="text-2xs">查询超时 (s)</Label>
                        <Input value={timeoutSec} onChange={(e) => setTimeoutSec(e.target.value)} className="h-8 font-mono text-xs" />
                      </div>
                    </div>
                  </>
                )}
              </div>

              {/* Usage Capabilities (controls downstream dropdown filtering!) */}
              {selected.role === "source" && (
                <div className="space-y-2 rounded-lg border bg-muted/25 p-3">
                  <div className="text-2xs font-medium">连接用途（自动控制下游页面可选范围）</div>
                  <div className="flex items-center justify-between gap-2 pt-1">
                    <div>
                      <div className="text-2xs font-medium">允许直连查询（MCP 工具）</div>
                      <div className="text-3xs text-muted-foreground">出现在「工具与调试」，默认开启只读护栏</div>
                    </div>
                    <Switch checked={allowDirectQuery} onCheckedChange={setAllowDirectQuery} />
                  </div>
                  {!["http", "redis"].includes(selected.kind) && (
                    <div className="flex items-center justify-between gap-2 border-t pt-2">
                      <div>
                        <div className="text-2xs font-medium">允许数据同步（ETL / CDC）</div>
                        <div className="text-3xs text-muted-foreground">出现在「同步管道」源端列表中</div>
                      </div>
                      <Switch checked={allowSync} onCheckedChange={setAllowSync} />
                    </div>
                  )}
                  {allowDirectQuery && selected.kind !== "http" && selected.kind !== "csv" && (
                    <div className="flex items-center justify-between gap-2 border-t pt-2">
                      <div>
                        <div className="flex items-center gap-1.5 text-2xs font-medium">
                          <ShieldCheck className="h-3.5 w-3.5 text-emerald-600" />
                          强制只读 SQL / 命令护栏
                        </div>
                        <div className="text-3xs text-muted-foreground">拦截非只读语句以保护源库</div>
                      </div>
                      <Switch checked={readOnly} onCheckedChange={setReadOnly} />
                    </div>
                  )}
                  {allowSync && selected.cdcSupported && (
                    <>
                      <div className="flex items-center justify-between gap-2 border-t pt-2">
                        <div>
                          <div className="text-2xs font-medium">校验原生 CDC 复制权限</div>
                          <div className="text-3xs text-muted-foreground">
                            {selected.kind === "mysql"
                              ? "检查 binlog_format=ROW、REPLICATION SLAVE"
                              : "检查 wal_level=logical、PUBLICATION 与 Slot"}
                          </div>
                        </div>
                        <Switch checked={enableCdcPrecheck} onCheckedChange={setEnableCdcPrecheck} />
                      </div>
                      <div className="flex items-center justify-between gap-2 border-t pt-2">
                        <div>
                          <div className="text-2xs font-medium">CDC 使用独立复制账号（可选）</div>
                          <div className="text-3xs text-muted-foreground">默认复用同一账号；严苛 DBA 可拆分</div>
                        </div>
                        <Switch checked={separateCdcAccount} onCheckedChange={setSeparateCdcAccount} />
                      </div>
                      {separateCdcAccount && (
                        <div className="grid grid-cols-2 gap-2 pt-1">
                          <Input value={cdcUser} onChange={(e) => setCdcUser(e.target.value)} placeholder="复制账号" className="h-8 font-mono text-xs" />
                          <Input type="password" defaultValue="••••••••" placeholder="复制密码" className="h-8 font-mono text-xs" />
                        </div>
                      )}
                    </>
                  )}
                  {!allowDirectQuery && !allowSync && (
                    <div className="text-3xs text-destructive">请至少启用一项连接用途。</div>
                  )}
                </div>
              )}

              {/* Advanced: jdbc-bridge / SSH */}
              <Collapsible>
                <CollapsibleTrigger asChild>
                  <Button variant="ghost" size="sm" className="h-7 px-2 text-2xs text-muted-foreground">
                    ▸ 高级选项（SSH 隧道 / jdbc-bridge sidecar）
                  </Button>
                </CollapsibleTrigger>
                <CollapsibleContent className="mt-2 space-y-3 rounded-lg border p-3">
                  <div className="flex items-center justify-between">
                    <span className="text-2xs font-medium">启用 SSH 跳板机隧道</span>
                    <Switch checked={sshEnabled} onCheckedChange={setSshEnabled} />
                  </div>
                  {sshEnabled && (
                    <Input value={sshHost} onChange={(e) => setSshHost(e.target.value)} placeholder="bastion.corp.local:22" className="h-8 font-mono text-xs" />
                  )}
                  {selected.viaBridge && (
                    <div className="grid gap-3 sm:grid-cols-2">
                      <div className="space-y-1">
                        <Label className="text-2xs">jdbc-bridge 地址</Label>
                        <Input value={jdbcBridgeUrl} onChange={(e) => setJdbcBridgeUrl(e.target.value)} className="h-8 font-mono text-xs" />
                      </div>
                      <div className="space-y-1">
                        <Label className="text-2xs">驱动 JAR 文件</Label>
                        <Input value={jdbcDriver} onChange={(e) => setJdbcDriver(e.target.value)} className="h-8 font-mono text-xs" />
                      </div>
                    </div>
                  )}
                </CollapsibleContent>
              </Collapsible>

              {checkResults && (
                <div className="space-y-1.5 rounded-lg border border-emerald-500/30 bg-emerald-500/5 p-3">
                  {checkResults.map((r) => (
                    <div key={r.label} className="flex items-start gap-2 text-2xs">
                      <CheckCircle2 className="mt-0.5 h-3.5 w-3.5 shrink-0 text-emerald-500" />
                      <span className="font-medium">{r.label}：</span>
                      <span className="text-muted-foreground">{r.detail}</span>
                    </div>
                  ))}
                </div>
              )}
            </div>
          )}
        </div>

        <DialogFooter className="border-t pt-3">
          {step === 1 && (
            <Button variant="outline" size="sm" className="mr-auto gap-1.5" onClick={handleRunCheck}>
              <RefreshCw className="h-3.5 w-3.5" /> 测试连接 & 预检
            </Button>
          )}
          <Button variant="outline" onClick={() => onOpenChange(false)}>取消</Button>
          {step === 1 && (
            <Button onClick={handleSave} disabled={selected.role === "source" && !allowDirectQuery && !allowSync}>
              保存连接
            </Button>
          )}
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
