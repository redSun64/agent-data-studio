// Load Papa before Monaco registers an AMD loader, otherwise the UMD export is empty.
import Papa from "papaparse";
import { useState } from "react";
import { UploadCloud } from "lucide-react";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Head, Grid, Pick, useDesk } from "@/components/workbench";
import { id, validName } from "@/lib/query";
import type { DataAsset } from "@/types/studio";
type Sheet = { sheet: string; data: unknown[][] };
export function ImportPage() {
  const { w, go, patch } = useDesk();
  const [sheets, set] = useState<Sheet[]>([]),
    [idx, select] = useState("0"),
    [name, rename] = useState(""),
    [headers, fields] = useState<string[]>([]),
    [mode, change] = useState("new"),
    [busy, loading] = useState(false);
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
    fields(Array.from(list[+k]?.data[0] ?? [], (x, i) => String(x ?? "col_" + (i + 1)).trim()));
  }
  async function read(file?: File) {
    if (!file || busy) return;
    set([]);
    loading(true);
    try {
      if (file.size > 2e6) throw Error("原型支持 2 MB 以内的文件");
      let list: Sheet[];
      if (/\.xlsx$/i.test(file.name)) list = await (await import("read-excel-file/browser")).default(file);
      else if (/\.csv$/i.test(file.name)) {
        const r = Papa.parse<string[]>(await file.text(), { skipEmptyLines: "greedy" });
        if (r.errors.some((e) => e.type === "Quotes")) throw Error(r.errors[0].message);
        list = [{ sheet: file.name, data: r.data }];
      } else throw Error("请选择 CSV 或 XLSX");
      if (!list.length || list.some((s) => s.data.length > 1001 || s.data.some((row) => row.length > 80)))
        throw Error("每张表最多 1000 行数据、80 列");
      set(list);
      choose(list, "0");
      rename("imp_" + file.name.replace(/\.[^.]+$/, "").replace(/[^\p{L}\d_]/gu, "_"));
    } catch (e) {
      toast.error(String(e));
    } finally {
      loading(false);
    }
  }
  const data = sheets[+idx]?.data.slice(1) ?? [];
  const columns = headers.map((name, i) => {
    const values = data.map((row) => row[i]).filter((x) => x != null && x !== "");
    return {
      name,
      type:
        values.length && values.every((x) => /^-?(0|[1-9]\d*)(\.\d+)?$/.test(String(x))) ? "NUMBER" : "TEXT",
      nullable: true,
    };
  });
  const rows = data.map((row) =>
    Object.fromEntries(
      columns.map(({ name, type }, i) => {
        const v = row[i];
        return [
          name,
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
  const old = w.assets.find(
    (a) => a.connectionId === dest?.id && a.name.toLowerCase() === name.toLowerCase(),
  );
  function save() {
    if (
      !dest ||
      !validName(name) ||
      !headers.length ||
      headers.some((h) => !h.trim()) ||
      new Set(headers.map((h) => h.toLowerCase())).size !== headers.length ||
      data.some((row) => row.length > headers.length)
    )
      return toast.error("请检查表名、重复列名或缺失的表头");
    if (old && (mode === "new" || old.origin !== "file"))
      return toast.error("表名已占用，请更名或选择已有导入表");
    if (!old && mode !== "new") return toast.error("请输入已有导入表名");
    if (old && mode === "append" && JSON.stringify(old.columns) !== JSON.stringify(columns))
      return toast.error("追加时字段和类型需要一致");
    const sampleRows = mode === "append" ? [...old!.sampleRows, ...rows] : rows;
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
        description="上传 CSV 或 Excel (.xlsx) 直接写入内置 DuckDB 工作空间（仅在浏览器保存非敏感样本）。"
      >
        <Button size="sm" variant="outline" onClick={() => go("pipelines")}>
          返回数据集成
        </Button>
      </Head>
      <div className="mx-auto max-w-4xl space-y-5">
        <label
          onDragOver={(e) => e.preventDefault()}
          onDrop={(e) => {
            e.preventDefault();
            read(e.dataTransfer.files[0]);
          }}
          className="flex flex-col items-center gap-3 border border-dashed rounded-xl bg-muted/25 p-8 hover:bg-muted cursor-pointer"
        >
          <UploadCloud className="text-teal-600" />
          {busy ? "正在读取…" : "选择或拖入 CSV、Excel (.xlsx)"}
          <span className="sub">仅在本浏览器保存 · 最多 2 MB / 1000 行 · 请使用非敏感样本</span>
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
            <details>
              <summary>调整列名</summary>
              <div className="grid grid-cols-3 gap-2 mt-2">
                {headers.map((h, i) => (
                  <Input
                    key={i}
                    value={h}
                    onChange={(e) => fields(headers.map((v, j) => (i === j ? e.target.value : v)))}
                  />
                ))}
              </div>
            </details>
            <Grid columns={columns} rows={rows} />
            <Button disabled={!rows.length || !dest} onClick={save}>
              确认导入
            </Button>
          </>
        )}
      </div>
    </>
  );
}
