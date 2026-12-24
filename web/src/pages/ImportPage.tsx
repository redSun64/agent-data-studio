// Load Papa before Monaco registers an AMD loader, otherwise the UMD export is empty.
import Papa from "papaparse";
import { useState } from "react";
import { UploadCloud } from "lucide-react";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Head, Grid, Pick, useDesk } from "@/components/workbench";
import { id, validName } from "@/lib/query";
import { api } from "@/lib/api";
import { useStudio } from "@/lib/store";
import type { ColumnSchema, DataAsset } from "@/types/studio";

type Sheet = {
  sheet: string;
  headers: string[];
  columns: ColumnSchema[];
  rows: Record<string, string | number | boolean | null>[];
  rowCount: number;
  columnCount: number;
};

const PROD_TYPES = ["VARCHAR", "BIGINT", "DOUBLE", "BOOLEAN", "DATE", "TIMESTAMP"];

export function ImportPage() {
  const { w, go, patch } = useDesk();
  const { production, refreshWorkspace, dispatch } = useStudio();
  const [sheets, set] = useState<Sheet[]>([]),
    [idx, select] = useState("0"),
    [name, rename] = useState(""),
    [columns, setColumns] = useState<ColumnSchema[]>([]),
    [mode, change] = useState("new"),
    [busy, loading] = useState(false),
    [activeFile, setActiveFile] = useState<File | null>(null);
  const destinations = w.connections.filter(
    (c) => c.role === "destination" && (c.kind === "duckdb" || c.status !== "standby"),
  );
  const [selectedDestId, setSelectedDestId] = useState("");
  const dest =
    destinations.find((c) => c.id === selectedDestId) ??
    destinations.find((c) => c.isDefaultDestination) ??
    destinations[0];

  function choose(list: Sheet[], k: string) {
    select(k);
    setColumns((list[+k]?.columns ?? []).map((c) => ({ ...c })));
  }

  function localParse(file: File, rawSheets: { sheet: string; data: unknown[][] }[]): Sheet[] {
    const list: Sheet[] = [];
    if (!rawSheets.length || rawSheets.some((s) => s.data.length > 1001 || s.data.some((row) => row.length > 80)))
      throw Error("每张表最多 1000 行数据、80 列");
    for (const s of rawSheets) {
      const first = Array.from(s.data[0] ?? [], (x, i) => String(x ?? "col_" + (i + 1)).trim() || "col_" + (i + 1));
      const data = s.data.slice(1);
      const cols: ColumnSchema[] = first.map((header, i) => {
        const values = data.map((row) => row[i]).filter((x) => x != null && x !== "");
        return {
          name: header,
          type:
            values.length && values.every((x) => /^-?(0|[1-9]\d*)(\.\d+)?$/.test(String(x))) ? "NUMBER" : "TEXT",
          nullable: true,
        };
      });
      const rows = data.map((row) =>
        Object.fromEntries(
          cols.map(({ name: header, type }, i) => {
            const v = row[i];
            return [
              header,
              v == null || v === ""
                ? null
                : v instanceof Date
                  ? v.toISOString()
                  : type === "NUMBER"
                    ? Number(v)
                    : String(v),
            ];
          }),
        ),
      );
      list.push({
        sheet: s.sheet,
        headers: first,
        columns: cols,
        rows,
        rowCount: rows.length,
        columnCount: first.length,
      });
    }
    return list;
  }

  async function read(file?: File) {
    if (!file || busy) return;
    set([]);
    loading(true);
    try {
      let list: Sheet[];
      if (production) {
        const preview = await api.previewImport(w.id, file);
        list = preview.sheets.map((s) => ({
          sheet: s.name,
          headers: s.headers,
          columns: s.columns.map((c) => ({ name: c.name, type: c.type, nullable: c.nullable ?? true })),
          rows: s.rows,
          rowCount: s.rowCount,
          columnCount: s.columnCount,
        }));
      } else {
        if (file.size > 2e6) throw Error("原型支持 2 MB 以内的文件");
        let raw: { sheet: string; data: unknown[][] }[];
        if (/\.xlsx$/i.test(file.name)) raw = await (await import("read-excel-file/browser")).default(file);
        else if (/\.csv$/i.test(file.name)) {
          const r = Papa.parse<string[]>(await file.text(), { skipEmptyLines: "greedy" });
          if (r.errors.some((e) => e.type === "Quotes")) throw Error(r.errors[0].message);
          raw = [{ sheet: file.name, data: r.data }];
        } else throw Error("请选择 CSV 或 XLSX");
        list = localParse(file, raw);
      }
      if (!list.length) throw Error("文件为空");
      setActiveFile(file);
      set(list);
      choose(list, "0");
      rename("imp_" + file.name.replace(/\.[^.]+$/, "").replace(/[^\p{L}\d_]/gu, "_"));
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      loading(false);
    }
  }

  const sheet = sheets[+idx];
  const headers = sheet?.headers ?? [];
  // Map preview rows to current column names/order so column renames stay visible.
  const rows =
    sheet?.rows.map((row) =>
      Object.fromEntries(columns.map((c, i) => [c.name, row[headers[i] ?? c.name] ?? row[c.name] ?? null])),
    ) ?? [];

  const old = w.assets.find(
    (a) => a.connectionId === dest?.id && a.name.toLowerCase() === name.toLowerCase(),
  );
  const typeOptions: [string, string][] = (production ? PROD_TYPES : ["TEXT", "NUMBER"]).map((t) => [t, t]);

  async function save() {
    if (!sheet) return;
    if (
      !dest ||
      !validName(name) ||
      !columns.length ||
      columns.some((h) => !h.name.trim()) ||
      new Set(columns.map((h) => h.name.toLowerCase())).size !== columns.length
    )
      return toast.error("请检查表名或重复列名");
    if (production) {
      if (!activeFile) return toast.error("请重新选择文件");
      loading(true);
      try {
        const form = new FormData();
        form.append("file", activeFile, activeFile.name);
        form.append("sheet", sheet.sheet);
        form.append("table", name);
        form.append("mode", mode);
        form.append("columns", JSON.stringify(columns.map((c) => ({ name: c.name.trim(), type: c.type }))));
        const res = await api.importFile(w.id, form);
        await refreshWorkspace(w.id);
        const asset = res.asset as unknown as DataAsset;
        toast.success("已导入 " + (sheet.rowCount ?? rows.length) + " 行");
        dispatch({ type: "SET_PAGE", page: "assets", focus: asset.id });
      } catch (e) {
        toast.error(e instanceof Error ? e.message : String(e));
      } finally {
        loading(false);
      }
      return;
    }
    if (old && (mode === "new" || old.origin !== "file"))
      return toast.error("表名已占用，请更名或选择已有导入表");
    if (!old && mode !== "new") return toast.error("请输入已有导入表名");
    if (old && mode === "append" && JSON.stringify(old.columns) !== JSON.stringify(columns))
      return toast.error("追加时字段和类型需要一致");
    const sampleRows = mode === "append" ? [...(old?.sampleRows ?? []), ...rows] : rows;
    if (sampleRows.length > 1000 || JSON.stringify(sampleRows).length > 600000)
      return toast.error("请缩小样本至 1000 行、60 万字符以内");
    if (mode === "replace" && !confirm("覆盖 " + name + " 的全部本地数据？")) return;
    const a: DataAsset = {
      id: old?.id ?? id(),
      description: old?.description,
      name,
      schema: dest.schema || "main",
      connectionId: dest.id,
      storageEngine: dest.kind,
      dialect: dest.dialect,
      origin: "file",
      rowCount: sampleRows.length,
      rawSizeMb: 0,
      compressedSizeMb: 0,
      freshnessLabel: "刚刚",
      hasMetaColumns: false,
      columns,
      sampleRows,
    };
    patch({ assets: [a, ...w.assets.filter((x) => x.id !== a.id)] });
    go("assets", a.id);
    toast.success("已导入 " + rows.length + " 行");
  }

  return (
    <>
      <Head
        title="导入文件"
        description={
          production
            ? "上传 CSV 或 Excel (.xlsx)，校验列类型后直接写入 DuckLake 事务表（自动生成不可变快照），随后可在 DuckDB 中查询。"
            : "上传 CSV 或 Excel (.xlsx) 直接写入内置 DuckDB 工作空间（仅在浏览器保存非敏感样本）。"
        }
      >
        <Button size="sm" variant="outline" onClick={() => go("assets")}>
          查看数据资产
        </Button>
      </Head>
      <div className="mx-auto max-w-4xl space-y-5">
        <label
          onDragOver={(e) => e.preventDefault()}
          onDrop={(e) => {
            e.preventDefault();
            read(e.dataTransfer.files[0]);
          }}
          className="flex flex-col items-center gap-3 cursor-pointer rounded-xl border border-dashed bg-muted/25 p-8 hover:bg-muted"
        >
          <UploadCloud className="text-teal-600" />
          {busy ? "正在读取…" : "选择或拖入 CSV、Excel (.xlsx)"}
          <span className="sub">
            {production
              ? "服务端解析并发布至 DuckLake · 最多 20 MB · 请使用非敏感样本"
              : "仅在本浏览器保存 · 最多 2 MB / 1000 行 · 请使用非敏感样本"}
          </span>
          <input
            type="file"
            className="sr-only"
            accept=".xlsx,.csv"
            disabled={busy}
            onChange={(e) => {
              read(e.target.files?.[0]);
              e.target.value = "";
            }}
          />
        </label>
        {sheets.length > 0 && (
          <>
            <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
              <label className="space-y-1 text-[12px] text-muted-foreground">
                <span>工作表</span>
                <Pick
                  label="工作表"
                  value={idx}
                  options={sheets.map((s, i) => [String(i), s.sheet])}
                  onChange={(k) => choose(sheets, k)}
                />
              </label>
              <label className="space-y-1 text-[12px] text-muted-foreground">
                <span>目标存储介质</span>
                <Pick
                  label="目标存储介质"
                  value={dest?.id ?? ""}
                  options={destinations.map((d) => [d.id, d.name + (d.isDefaultDestination ? "（默认）" : "")])}
                  onChange={setSelectedDestId}
                />
              </label>
              <label className="space-y-1 text-[12px] text-muted-foreground">
                <span>目标表名</span>
                <Input value={name} onChange={(e) => rename(e.target.value)} />
              </label>
              <label className="space-y-1 text-[12px] text-muted-foreground">
                <span>写入方式</span>
                <Pick
                  label="写入方式"
                  value={mode}
                  onChange={change}
                  options={[
                    ["new", "新建"],
                    ["append", "追加"],
                    ["replace", "覆盖"],
                  ]}
                />
              </label>
            </div>
            <details open>
              <summary>调整列名与类型（类型修正）</summary>
              <div className="mt-2 grid gap-2 sm:grid-cols-2 lg:grid-cols-3">
                {columns.map((col, i) => (
                  <div key={i} className="flex gap-2">
                    <Input
                      value={col.name}
                      aria-label={`列名 ${i + 1}`}
                      onChange={(e) =>
                        setColumns(
                          columns.map((v, j) => (i === j ? { ...v, name: e.target.value } : v)),
                        )
                      }
                    />
                    <div className="w-32 shrink-0">
                      <Pick
                        label={`类型 ${col.name}`}
                        value={col.type}
                        options={typeOptions}
                        onChange={(v) =>
                          setColumns(columns.map((c, j) => (j === i ? { ...c, type: v } : c)))
                        }
                      />
                    </div>
                  </div>
                ))}
              </div>
            </details>
            <Grid columns={columns} rows={rows} />
            <div className="flex items-center justify-between gap-2">
              <span className="text-[12px] text-muted-foreground tabular-nums">
                共 {sheet?.rowCount ?? rows.length} 行 · {columns.length} 列（预览前 100 行）
              </span>
              <Button disabled={!rows.length || !dest || busy} onClick={() => void save()}>
                确认导入
              </Button>
            </div>
          </>
        )}
      </div>
    </>
  );
}
