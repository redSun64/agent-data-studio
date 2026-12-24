import { useMemo, useState } from "react";
import { ArrowRight, ChevronDown, ChevronRight, Plus, RotateCcw, Search } from "lucide-react";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import {
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
} from "@/components/ui/collapsible";
import { Input } from "@/components/ui/input";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { CodeEditor } from "@/components/code-editor";
import type { ColumnMapping, ColumnTransformKind } from "@/types/studio";

export function generateBloblangFromMappings(mappings: ColumnMapping[]): string {
  const lines = ["root = this"];
  for (const m of mappings) {
    if (!m.enabled || m.transform === "drop") {
      lines.push(`root = this.without("${m.sourceColumn}")`);
      continue;
    }
    if (m.transform === "mask_phone") {
      lines.push(
        `root.${m.targetColumn} = if this.${m.sourceColumn} != null { this.${m.sourceColumn}.slice(0,3) + "****" + this.${m.sourceColumn}.slice(-4) } else { null }`
      );
    } else if (m.transform === "mask_email") {
      lines.push(
        `root.${m.targetColumn} = if this.${m.sourceColumn} != null { this.${m.sourceColumn}.replace_all_regexp("^(.).+(@.+)$", "$1***$2") } else { null }`
      );
    } else if (m.transform === "sha256") {
      lines.push(
        `root.${m.targetColumn} = this.${m.sourceColumn}.hash("sha256").encode("hex").slice(0,16)`
      );
    } else if (m.transform === "expr" && m.expression?.trim()) {
      lines.push(`root.${m.targetColumn} = ${m.expression.trim()}`);
    } else if (m.targetColumn !== m.sourceColumn) {
      lines.push(`root.${m.targetColumn} = this.${m.sourceColumn}`);
    }
  }
  return lines.join("\n");
}

const TARGET_TYPES = ["BIGINT", "INT", "DOUBLE", "DECIMAL(18,2)", "VARCHAR", "TEXT", "BOOLEAN", "DATE", "TIMESTAMP"];

const TRANSFORM_LABEL: Record<ColumnTransformKind, string> = {
  passthrough: "透传",
  mask_phone: "手机脱敏",
  mask_email: "邮箱脱敏",
  sha256: "SHA256 哈希",
  expr: "表达式",
  drop: "丢弃",
};

interface Props {
  streamLabel?: string;
  streams?: { id: string; label: string }[];
  activeStreamId?: string;
  onSelectStream?: (id: string) => void;
  mappings: ColumnMapping[];
  defaultMappings?: ColumnMapping[];
  customScript?: string;
  productionMode?: boolean;
  onChange: (next: ColumnMapping[], generatedScript: string) => void;
  onScriptOverride?: (script: string) => void;
}

export function ColumnMappingEditor({
  streamLabel,
  streams,
  activeStreamId,
  onSelectStream,
  mappings,
  defaultMappings,
  customScript,
  productionMode = false,
  onChange,
  onScriptOverride,
}: Props) {
  const [scriptOpen, setScriptOpen] = useState(false);
  const [fieldQuery, setFieldQuery] = useState("");
  const autoScript = useMemo(() => generateBloblangFromMappings(mappings), [mappings]);
  const displayScript = customScript !== undefined ? customScript : autoScript;
  const visibleMappings = useMemo(() => {
    const q = fieldQuery.trim().toLowerCase();
    return mappings
      .map((m, idx) => ({ m, idx }))
      .filter(({ m }) => !q || m.sourceColumn.toLowerCase().includes(q) || m.targetColumn.toLowerCase().includes(q));
  }, [mappings, fieldQuery]);
  const enabledCount = mappings.filter((m) => m.enabled && m.transform !== "drop").length;

  const commit = (next: ColumnMapping[]) => {
    onChange(next, generateBloblangFromMappings(next));
  };

  const updateRow = (idx: number, patch: Partial<ColumnMapping>) => {
    commit(mappings.map((m, i) => (i === idx ? { ...m, ...patch } : m)));
  };

  const handleSameName = () => {
    commit(
      mappings.map((m) => ({
        ...m,
        targetColumn: m.sourceColumn,
        enabled: true,
        transform: m.transform === "drop" ? "passthrough" : m.transform,
      }))
    );
  };

  const handleReset = () => {
    if (defaultMappings) {
      commit(defaultMappings.map((m) => ({ ...m })));
    } else {
      handleSameName();
    }
  };

  const handleAddComputed = () => {
    commit([
      ...mappings,
      {
        sourceColumn: "_computed",
        sourceType: "expr",
        targetColumn: `calc_col_${mappings.length + 1}`,
        targetType: "VARCHAR",
        enabled: true,
        transform: "expr",
        expression: 'env("APP_ENV").or("prod")',
      },
    ]);
  };

  return (
    <div className="space-y-3">
      {/* Toolbar */}
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2">
          {streams && streams.length > 1 && onSelectStream ? (
            <Select value={activeStreamId} onValueChange={onSelectStream}>
              <SelectTrigger className="h-7 w-[220px] font-mono text-2xs">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {streams.map((s) => (
                  <SelectItem key={s.id} value={s.id} className="font-mono text-2xs">
                    {s.label}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          ) : (
            streamLabel && (
              <span className="font-mono text-2xs font-medium text-foreground">{streamLabel}</span>
            )
          )}
          {!productionMode && (
            <Badge variant="outline" className="text-3xs font-normal text-muted-foreground">
              自动注入 <span className="mx-0.5 font-mono text-foreground">_ads_op</span> ·{" "}
              <span className="font-mono text-foreground">_ads_synced_at</span>
            </Badge>
          )}
          {productionMode && (
            <span className="text-[12px] text-muted-foreground tabular-nums">
              已启用 {enabledCount} / {mappings.length} 列
            </span>
          )}
        </div>
        <div className="flex flex-wrap items-center gap-1.5">
          <div className="relative">
            <Search className="pointer-events-none absolute top-1/2 left-2 h-3 w-3 -translate-y-1/2 text-muted-foreground" />
            <Input
              className="h-7 w-40 pl-7 text-[12px]"
              placeholder="搜索字段"
              value={fieldQuery}
              onChange={(e) => setFieldQuery(e.target.value)}
            />
          </div>
          {productionMode && (
            <>
              <Button
                variant="outline"
                size="sm"
                className="h-7 text-3xs"
                onClick={() =>
                  commit(
                    mappings.map((m) => ({
                      ...m,
                      enabled: true,
                      transform: m.transform === "drop" ? "passthrough" : m.transform,
                    })),
                  )
                }
              >
                全选
              </Button>
              <Button
                variant="outline"
                size="sm"
                className="h-7 text-3xs"
                onClick={() => commit(mappings.map((m) => ({ ...m, enabled: false })))}
              >
                清空
              </Button>
            </>
          )}
          <Button variant="outline" size="sm" className="h-7 text-3xs" onClick={handleSameName}>
            同名映射
          </Button>
          <Button variant="outline" size="sm" className="h-7 gap-1 text-3xs" onClick={handleReset}>
            <RotateCcw className="h-3 w-3" /> 重置默认
          </Button>
          {!productionMode && (
            <Button variant="outline" size="sm" className="h-7 gap-1 text-3xs" onClick={handleAddComputed}>
              <Plus className="h-3 w-3" /> 添加计算列
            </Button>
          )}
        </div>
      </div>

      {/* Mapping Table */}
      <div className="ads-grid-scroll max-h-[380px] overflow-auto rounded-lg border bg-card">
        <table className="w-full text-left text-2xs">
          <thead className="sticky top-0 z-10 border-b bg-muted/95 text-3xs text-muted-foreground backdrop-blur">
            <tr>
              <th className="w-10 p-2 text-center">启用</th>
              <th className="p-2">源字段</th>
              <th className="w-7 p-2"></th>
              <th className="p-2 w-[160px]">目标字段名</th>
              <th className="p-2 w-[124px]">目标类型</th>
              <th className="p-2 w-[132px]">转换 / 脱敏</th>
            </tr>
          </thead>
          <tbody className="divide-y">
            {visibleMappings.map(({ m, idx }) => {
              const disabled = !m.enabled || m.transform === "drop";
              return (
                <tr key={`${m.sourceColumn}-${idx}`} className={disabled ? "bg-muted/15 opacity-60" : ""}>
                  <td className="p-2 text-center align-middle">
                    <Checkbox
                      checked={m.enabled && m.transform !== "drop"}
                      onCheckedChange={(v) =>
                        updateRow(idx, {
                          enabled: Boolean(v),
                          transform: Boolean(v) && m.transform === "drop" ? "passthrough" : m.transform,
                        })
                      }
                    />
                  </td>
                  <td className="p-2 align-middle">
                    <div className="flex items-center gap-1.5">
                      <span className="font-mono font-medium">{m.sourceColumn}</span>
                      <Badge variant="secondary" className="font-mono text-3xs font-normal">
                        {m.sourceType}
                      </Badge>
                    </div>
                  </td>
                  <td className="p-2 text-center align-middle text-muted-foreground">
                    <ArrowRight className="mx-auto h-3.5 w-3.5" />
                  </td>
                  <td className="p-1.5 align-middle">
                    <Input
                      value={m.targetColumn}
                      onChange={(e) => updateRow(idx, { targetColumn: e.target.value })}
                      className="h-7 font-mono text-2xs"
                      disabled={disabled}
                    />
                  </td>
                  <td className="p-1.5 align-middle">
                    <Select
                      value={m.targetType}
                      onValueChange={(v) => updateRow(idx, { targetType: v })}
                      disabled={disabled}
                    >
                      <SelectTrigger className="h-7 font-mono text-3xs">
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        {TARGET_TYPES.map((t) => (
                          <SelectItem key={t} value={t} className="font-mono text-3xs">
                            {t}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  </td>
                  <td className="p-1.5 align-middle">
                    <div className="space-y-1">
                      <Select
                        value={m.transform}
                        onValueChange={(v) =>
                          updateRow(idx, {
                            transform: v as ColumnTransformKind,
                            enabled: v !== "drop",
                          })
                        }
                      >
                        <SelectTrigger className="h-7 text-3xs">
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          {(Object.keys(TRANSFORM_LABEL) as ColumnTransformKind[])
                            .filter((k) => !productionMode || k !== "expr")
                            .map((k) => (
                              <SelectItem key={k} value={k} className="text-3xs">
                                {TRANSFORM_LABEL[k]}
                              </SelectItem>
                            ))}
                        </SelectContent>
                      </Select>
                      {!productionMode && m.transform === "expr" && (
                        <Input
                          value={m.expression || ""}
                          onChange={(e) => updateRow(idx, { expression: e.target.value })}
                          placeholder="UPPER(TRIM(this))"
                          className="h-6 font-mono text-3xs"
                        />
                      )}
                    </div>
                  </td>
                </tr>
              );
            })}
            {visibleMappings.length === 0 && (
              <tr>
                <td colSpan={6} className="p-6 text-center text-muted-foreground">
                  {fieldQuery ? "没有匹配的字段。" : "暂无字段映射，请先在源端选择表。"}
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>

      {/* Collapsible Bloblang Advanced Script (prototype only) */}
      {!productionMode && (
      <Collapsible open={scriptOpen} onOpenChange={setScriptOpen}>
        <CollapsibleTrigger asChild>
          <button className="flex items-center gap-1.5 rounded px-1 py-1 text-2xs font-medium text-muted-foreground hover:text-foreground">
            {scriptOpen ? <ChevronDown className="h-3.5 w-3.5" /> : <ChevronRight className="h-3.5 w-3.5" />}
            高级：流中转换脚本（Bento / Bloblang，由映射自动生成）
          </button>
        </CollapsibleTrigger>
        <CollapsibleContent className="mt-2 space-y-1.5">
          <CodeEditor
            value={displayScript}
            onChange={(v) => onScriptOverride?.(v)}
            language="yaml"
            height={160}
            readOnly={!onScriptOverride}
          />
          <p className="text-3xs text-muted-foreground">
            脏数据或类型溢出记录将自动隔离到 DLQ（死信队列），不中断主链路。
          </p>
        </CollapsibleContent>
      </Collapsible>
      )}
    </div>
  );
}
