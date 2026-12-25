import { useState } from "react";
import { AlertTriangle, Eye, Filter, Plus, Trash2 } from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Textarea } from "@/components/ui/textarea";
import { api } from "@/lib/api";
import { todayInTimezone } from "@/lib/schedule";
import type { ColumnSchema, SyncFilterNode, SyncFilterRule, SyncFilterVal } from "@/types/studio";

const OPS = ["=", "!=", "<>", "<", "<=", ">", ">=", "IN", "NOT IN", "IS NULL", "IS NOT NULL"] as const;
const PLACEHOLDERS = [
  { token: "${biz_start}", desc: "业务日零点" },
  { token: "${biz_end}", desc: "次日零点" },
  { token: "${bizdate}", desc: "YYYY-MM-DD" },
  { token: "${bizdate_compact}", desc: "YYYYMMDD" },
];

function emptyCond(defaultCol = ""): SyncFilterNode {
  return { type: "cond", column: defaultCol, op: "=", value: "", values: [{ raw: "", kind: "string" }] };
}

function normalizeRoot(rule?: SyncFilterRule | null): SyncFilterNode {
  if (rule?.tree && rule.tree.type === "group") return rule.tree;
  if (rule?.tree && rule.tree.type === "cond") {
    return { type: "group", op: "AND", children: [rule.tree] };
  }
  return { type: "group", op: "AND", children: [] };
}

function renderVal(v: SyncFilterVal): string {
  if (v.kind === "var") return v.raw.startsWith("${") ? v.raw : `\${${v.raw}}`;
  if (v.kind === "number" || v.kind === "bool") return v.raw;
  return `'${v.raw.replaceAll("'", "''")}'`;
}

function renderNodeExpr(n?: SyncFilterNode): string {
  if (!n) return "";
  if (n.type === "group") {
    const ch = (n.children ?? []).map(renderNodeExpr).filter(Boolean);
    return ch.join(` ${n.op || "AND"} `);
  }
  if (!n.column) return "";
  if (n.op === "IS NULL" || n.op === "IS NOT NULL") return `${n.column} ${n.op}`;
  if (n.op === "IN" || n.op === "NOT IN") {
    const vs = (n.values ?? []).filter((x) => x.raw !== "").map(renderVal);
    return vs.length ? `${n.column} ${n.op} (${vs.join(", ")})` : "";
  }
  const v = n.values?.[0] ?? (n.isVar && n.varName ? { raw: n.varName, kind: "var" as const } : { raw: n.value ?? "", kind: "string" as const });
  if (v.raw === "") return "";
  return `${n.column} ${n.op} ${renderVal(v)}`;
}

function classifyVal(raw: string): SyncFilterVal {
  const t = raw.trim();
  const varMatch = t.match(/^\$\{([A-Za-z0-9_]+)\}$/);
  if (varMatch) return { raw: varMatch[1], kind: "var" };
  if (/^-?\d+(\.\d+)?$/.test(t)) return { raw: t, kind: "number" };
  if (t.toLowerCase() === "true" || t.toLowerCase() === "false") return { raw: t.toLowerCase(), kind: "bool" };
  return { raw, kind: "string" };
}

export function SyncFilterEditor({
  wsId,
  connectionId,
  sourceSchema,
  sourceTable,
  columns,
  mode,
  cursorField,
  watermark,
  filterRule,
  whereClause,
  filterStatus,
  whereClauseLegacy,
  onChange,
  onConfirmLegacy,
  compact = false,
}: {
  wsId: string;
  connectionId: string;
  sourceSchema: string;
  sourceTable: string;
  columns: ColumnSchema[];
  mode: "full" | "incremental";
  cursorField?: string;
  watermark?: string;
  filterRule?: SyncFilterRule | null;
  whereClause?: string;
  filterStatus?: "none" | "active" | "legacy_pending";
  whereClauseLegacy?: string;
  onChange: (rule: SyncFilterRule | null, whereClause: string) => void;
  onConfirmLegacy?: (action: "enable" | "discard") => Promise<void>;
  compact?: boolean;
}) {
  const [editorMode, setEditorMode] = useState<"builder" | "expr">(filterRule?.mode === "expr" || (!filterRule?.tree && whereClause) ? "expr" : "builder");
  const [previewMode, setPreviewMode] = useState<"filter_only" | "effective">(mode === "incremental" && watermark ? "effective" : "filter_only");
  const [bizDate, setBizDate] = useState(() => {
    const d = new Date(`${todayInTimezone()}T00:00:00Z`);
    d.setUTCDate(d.getUTCDate() - 1);
    return d.toISOString().slice(0, 10);
  });
  const [previewing, setPreviewing] = useState(false);
  const [preview, setPreview] = useState<{
    columns: { name: string; type: string }[];
    rows: Record<string, unknown>[];
    maskedSql: string;
    rowCount: number;
    elapsedMs: number;
    runContext: { bizDate: string; bizStart: string; bizEnd: string; timezone: string };
  } | null>(null);
  const [previewError, setPreviewError] = useState("");
  const [confirmingLegacy, setConfirmingLegacy] = useState(false);

  const root = normalizeRoot(filterRule);
  const children = root.children ?? [];
  const exprText = filterRule?.mode === "expr" ? (filterRule.expr ?? whereClause ?? "") : (whereClause ?? renderNodeExpr(root));

  const updateTree = (nextRoot: SyncFilterNode) => {
    const valid = (nextRoot.children ?? []).filter((c) => c.type === "cond" && c.column);
    if (valid.length === 0) {
      onChange(null, "");
      return;
    }
    const expr = renderNodeExpr({ ...nextRoot, children: valid });
    onChange({ version: 1, mode: "builder", tree: { ...nextRoot, children: valid }, expr }, expr);
  };

  const handlePreview = async () => {
    setPreviewError("");
    setPreviewing(true);
    try {
      const payload =
        editorMode === "expr"
          ? {
              connectionId,
              sourceSchema,
              sourceTable,
              whereClause: exprText.trim(),
              bizDate,
              timezone: "Asia/Shanghai",
              previewMode,
              cursorField: previewMode === "effective" ? cursorField : undefined,
              watermark: previewMode === "effective" ? watermark : undefined,
              limit: 20,
            }
          : {
              connectionId,
              sourceSchema,
              sourceTable,
              filterRule: children.length ? { version: 1, mode: "builder", tree: root } : null,
              bizDate,
              timezone: "Asia/Shanghai",
              previewMode,
              cursorField: previewMode === "effective" ? cursorField : undefined,
              watermark: previewMode === "effective" ? watermark : undefined,
              limit: 20,
            };
      const res = await api.previewSyncFilter(wsId, payload);
      setPreview(res);
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      setPreviewError(msg);
      toast.error(msg);
    } finally {
      setPreviewing(false);
    }
  };

  return (
    <div className="space-y-2.5 rounded-lg border bg-muted/15 p-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-1.5 text-[12px] font-medium">
          <Filter className="h-3.5 w-3.5 text-teal-600" />
          数据过滤（可选）
          {filterStatus === "active" && <Badge variant="secondary" className="text-[10.5px]">已生效</Badge>}
          {filterStatus === "legacy_pending" && (
            <Badge variant="outline" className="border-amber-500/50 text-[10.5px] text-amber-700 dark:text-amber-300">
              旧规则待确认
            </Badge>
          )}
        </div>
        <div className="flex items-center gap-1 rounded-md border bg-background p-0.5 text-[11px]">
          <button
            type="button"
            onClick={() => setEditorMode("builder")}
            className={`rounded px-2 py-0.5 ${editorMode === "builder" ? "bg-muted font-medium text-foreground" : "text-muted-foreground"}`}
          >
            条件构建
          </button>
          <button
            type="button"
            onClick={() => setEditorMode("expr")}
            className={`rounded px-2 py-0.5 ${editorMode === "expr" ? "bg-muted font-medium text-foreground" : "text-muted-foreground"}`}
          >
            受限表达式
          </button>
        </div>
      </div>

      {filterStatus === "legacy_pending" && whereClauseLegacy && (
        <div className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-amber-500/40 bg-amber-500/10 px-3 py-2 text-[11.5px]">
          <div className="flex items-start gap-2">
            <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0 text-amber-600" />
            <div>
              <div className="font-medium text-foreground">检测到历史未执行的 whereClause，当前仍保持原行为不生效</div>
              <div className="mt-0.5 font-mono text-[11px] text-muted-foreground">{whereClauseLegacy}</div>
            </div>
          </div>
          {onConfirmLegacy && (
            <div className="flex items-center gap-1.5">
              <Button
                type="button"
                size="xs"
                variant="outline"
                disabled={confirmingLegacy}
                onClick={async () => {
                  setConfirmingLegacy(true);
                  try {
                    await onConfirmLegacy("discard");
                  } finally {
                    setConfirmingLegacy(false);
                  }
                }}
              >
                忽略清空
              </Button>
              <Button
                type="button"
                size="xs"
                disabled={confirmingLegacy}
                onClick={async () => {
                  setConfirmingLegacy(true);
                  try {
                    await onConfirmLegacy("enable");
                  } finally {
                    setConfirmingLegacy(false);
                  }
                }}
              >
                校验并启用
              </Button>
            </div>
          )}
        </div>
      )}

      {editorMode === "builder" ? (
        <div className="space-y-2">
          {children.length > 0 && (
            <div className="flex items-center gap-2 text-[11.5px]">
              <span className="text-muted-foreground">组合逻辑</span>
              <Select value={root.op || "AND"} onValueChange={(op) => updateTree({ ...root, op })}>
                <SelectTrigger className="h-6 w-20 text-[11px]">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="AND">AND</SelectItem>
                  <SelectItem value="OR">OR</SelectItem>
                </SelectContent>
              </Select>
            </div>
          )}
          {children.map((ch, idx) => {
            const valStr = ch.op === "IN" || ch.op === "NOT IN"
              ? (ch.values ?? []).map((v) => v.raw).join(", ")
              : ch.isVar && ch.varName
                ? `\${${ch.varName}}`
                : ch.values?.[0]?.kind === "var"
                  ? `\${${ch.values[0].raw}}`
                  : ch.value ?? ch.values?.[0]?.raw ?? "";
            const needsVal = ch.op !== "IS NULL" && ch.op !== "IS NOT NULL";
            return (
              <div key={idx} className="flex flex-wrap items-center gap-1.5">
                {columns.length > 0 ? (
                  <Select
                    value={ch.column || ""}
                    onValueChange={(col) => {
                      const next = [...children];
                      next[idx] = { ...ch, column: col };
                      updateTree({ ...root, children: next });
                    }}
                  >
                    <SelectTrigger className="h-7 w-36 font-mono text-[11.5px]">
                      <SelectValue placeholder="选择字段" />
                    </SelectTrigger>
                    <SelectContent>
                      {columns.map((c) => (
                        <SelectItem key={c.name} value={c.name} className="font-mono text-[11.5px]">
                          {c.name}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                ) : (
                  <Input
                    className="h-7 w-36 font-mono text-[11.5px]"
                    placeholder="字段名"
                    value={ch.column || ""}
                    onChange={(e) => {
                      const next = [...children];
                      next[idx] = { ...ch, column: e.target.value };
                      updateTree({ ...root, children: next });
                    }}
                  />
                )}
                <Select
                  value={ch.op || "="}
                  onValueChange={(op) => {
                    const next = [...children];
                    next[idx] = { ...ch, op };
                    updateTree({ ...root, children: next });
                  }}
                >
                  <SelectTrigger className="h-7 w-28 font-mono text-[11.5px]">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    {OPS.map((op) => (
                      <SelectItem key={op} value={op} className="font-mono text-[11.5px]">
                        {op}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
                {needsVal && (
                  <Input
                    className="h-7 min-w-[140px] flex-1 font-mono text-[11.5px]"
                    placeholder={ch.op === "IN" || ch.op === "NOT IN" ? "值1, 值2" : "值或 ${biz_start}"}
                    value={valStr}
                    onChange={(e) => {
                      const raw = e.target.value;
                      const next = [...children];
                      if (ch.op === "IN" || ch.op === "NOT IN") {
                        const vals = raw.split(",").map((s) => classifyVal(s.trim())).filter((v) => v.raw !== "");
                        next[idx] = { ...ch, values: vals, value: raw, isVar: false, varName: undefined };
                      } else {
                        const v = classifyVal(raw);
                        next[idx] = { ...ch, values: [v], value: v.raw, isVar: v.kind === "var", varName: v.kind === "var" ? v.raw : undefined };
                      }
                      updateTree({ ...root, children: next });
                    }}
                  />
                )}
                <Button
                  type="button"
                  size="icon-xs"
                  variant="ghost"
                  onClick={() => {
                    const next = children.filter((_, i) => i !== idx);
                    updateTree({ ...root, children: next });
                  }}
                >
                  <Trash2 className="h-3.5 w-3.5 text-muted-foreground" />
                </Button>
              </div>
            );
          })}
          <Button
            type="button"
            size="xs"
            variant="outline"
            onClick={() => {
              const next = [...children, emptyCond(columns[0]?.name || "")];
              updateTree({ ...root, children: next });
            }}
          >
            <Plus className="h-3 w-3" /> 添加过滤条件
          </Button>
        </div>
      ) : (
        <div className="space-y-1.5">
          <Textarea
            rows={compact ? 2 : 3}
            className="font-mono text-[12px]"
            placeholder="status = 'PAID' AND created_at >= ${biz_start} AND created_at < ${biz_end}"
            value={exprText}
            onChange={(e) => {
              const v = e.target.value;
              if (!v.trim()) onChange(null, "");
              else onChange({ version: 1, mode: "expr", expr: v }, v);
            }}
          />
          <div className="flex flex-wrap items-center gap-1.5">
            {PLACEHOLDERS.map((p) => (
              <button
                key={p.token}
                type="button"
                title={p.desc}
                onClick={() => {
                  const next = exprText ? `${exprText} ${p.token}` : p.token;
                  onChange({ version: 1, mode: "expr", expr: next }, next);
                }}
                className="rounded border bg-background px-1.5 py-0.5 font-mono text-[10.5px] text-muted-foreground hover:text-foreground"
              >
                {p.token}
              </button>
            ))}
            <span className="text-[11px] text-muted-foreground">无需填 WHERE，不支持子查询/注释/任意函数</span>
          </div>
        </div>
      )}

      {!compact && (
        <div className="space-y-2 border-t pt-2.5">
          <div className="flex flex-wrap items-center justify-between gap-2 text-[11px] text-muted-foreground">
            <span>
              {mode === "incremental"
                ? "增量执行自动编译为 (过滤条件) AND (游标 >= 水位)；空批次与失败不推进水位；不会删除后来不再匹配的历史行。"
                : "全量同步仅读取匹配行，替换范围以当前目标表为准。"}
            </span>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <span className="text-[11.5px] text-muted-foreground">预览业务日</span>
            <Input type="date" className="h-7 w-36 text-[11.5px]" value={bizDate} onChange={(e) => setBizDate(e.target.value)} />
            {mode === "incremental" && watermark && cursorField && (
              <Select value={previewMode} onValueChange={(v) => setPreviewMode(v as "filter_only" | "effective")}>
                <SelectTrigger className="h-7 w-40 text-[11.5px]">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="filter_only">仅看过滤条件</SelectItem>
                  <SelectItem value="effective">实际抽取范围（含水位）</SelectItem>
                </SelectContent>
              </Select>
            )}
            <Button type="button" size="xs" variant="outline" disabled={previewing || !connectionId || !sourceTable} onClick={() => void handlePreview()}>
              <Eye className="h-3 w-3" /> {previewing ? "预览中…" : "预览源端结果"}
            </Button>
          </div>
          {preview && (
            <div className="font-mono text-[10.5px] text-muted-foreground">
              窗口 [{preview.runContext.bizStart}, {preview.runContext.bizEnd}) · 时区 {preview.runContext.timezone}
            </div>
          )}
          {previewError && (
            <div className="rounded-md border border-destructive/40 bg-destructive/10 px-2.5 py-1.5 text-[11.5px] text-destructive">
              {previewError}
            </div>
          )}
          {preview && (
            <div className="space-y-2 rounded-md border bg-background p-2.5">
              <div className="flex flex-wrap items-center justify-between gap-2 text-[11px] text-muted-foreground tabular-nums">
                <span className="font-mono break-all">{preview.maskedSql}</span>
                <span>
                  {preview.rowCount} 行 · {preview.elapsedMs}ms · {preview.runContext.bizDate}
                </span>
              </div>
              {preview.rows.length > 0 ? (
                <div className="max-h-48 overflow-auto rounded border">
                  <table className="w-full text-left font-mono text-[11px]">
                    <thead className="sticky top-0 bg-muted">
                      <tr>
                        {preview.columns.map((c) => (
                          <th key={c.name} className="whitespace-nowrap border-b px-2 py-1 font-medium">
                            {c.name}
                          </th>
                        ))}
                      </tr>
                    </thead>
                    <tbody>
                      {preview.rows.map((row, ri) => (
                        <tr key={ri} className="border-b last:border-b-0">
                          {preview.columns.map((c) => (
                            <td key={c.name} className="max-w-[200px] truncate whitespace-nowrap px-2 py-1">
                              {row[c.name] === null || row[c.name] === undefined ? "NULL" : String(row[c.name])}
                            </td>
                          ))}
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              ) : (
                <div className="py-3 text-center text-[11.5px] text-muted-foreground">当前条件在该业务日下匹配 0 行</div>
              )}
            </div>
          )}
        </div>
      )}
    </div>
  );
}
