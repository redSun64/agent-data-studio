import type {
  AppAggKind,
  AppPaletteKey,
  AppValueFormat,
  ColumnSchema,
  DataAsset,
  McpAppVisualConfig,
} from "@/types/studio";

export const APP_PALETTES: Record<
  AppPaletteKey,
  {
    label: string;
    main: string;
    end: string;
    soft: string;
    stroke: string;
    series: string[];
  }
> = {
  teal: {
    label: "青绿",
    main: "#0d9488",
    end: "#14b8a6",
    soft: "rgba(13,148,136,0.16)",
    stroke: "#0f766e",
    series: ["#0d9488", "#0284c7", "#10b981", "#6366f1", "#f59e0b", "#64748b"],
  },
  blue: {
    label: "科技蓝",
    main: "#2563eb",
    end: "#3b82f6",
    soft: "rgba(37,99,235,0.16)",
    stroke: "#1d4ed8",
    series: ["#2563eb", "#0ea5e9", "#6366f1", "#0d9488", "#f59e0b", "#64748b"],
  },
  emerald: {
    label: "翠绿",
    main: "#059669",
    end: "#10b981",
    soft: "rgba(16,185,129,0.16)",
    stroke: "#047857",
    series: ["#059669", "#0d9488", "#0284c7", "#84cc16", "#f59e0b", "#64748b"],
  },
  slate: {
    label: "石板灰",
    main: "#334155",
    end: "#475569",
    soft: "rgba(71,85,105,0.14)",
    stroke: "#1e293b",
    series: ["#334155", "#64748b", "#0d9488", "#2563eb", "#94a3b8", "#cbd5e1"],
  },
};

function esc(val: unknown): string {
  return String(val ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

function toNum(v: unknown): number | null {
  if (typeof v === "number" && Number.isFinite(v)) return v;
  if (typeof v === "string" && v.trim() !== "") {
    const n = Number(v.replaceAll(",", ""));
    if (Number.isFinite(n)) return n;
  }
  return null;
}

export function formatAppValue(value: number, format: AppValueFormat): string {
  if (!Number.isFinite(value)) return "—";
  if (format === "currency") {
    return "¥" + value.toLocaleString("zh-CN", { maximumFractionDigits: value % 1 === 0 ? 0 : 2 });
  }
  if (format === "percent") {
    return (value <= 1 && value >= -1 ? value * 100 : value).toFixed(1) + "%";
  }
  if (format === "number") {
    return value.toLocaleString("zh-CN", { maximumFractionDigits: value % 1 === 0 ? 0 : 2 });
  }
  return String(Math.round(value * 100) / 100);
}

function formatAxisTick(value: number, format: AppValueFormat): string {
  if (format === "percent") return formatAppValue(value, "percent");
  const abs = Math.abs(value);
  const prefix = format === "currency" ? "¥" : "";
  if (abs >= 1000000) return `${prefix}${(value / 1000000).toFixed(1).replace(/\.0$/, "")}M`;
  if (abs >= 10000) return `${prefix}${(value / 1000).toFixed(0)}k`;
  if (abs >= 1000) return `${prefix}${(value / 1000).toFixed(1).replace(/\.0$/, "")}k`;
  return `${prefix}${Math.round(value)}`;
}

interface AggRow {
  label: string;
  value: number;
}

function aggregateRows(
  rows: DataAsset["sampleRows"],
  xField: string,
  yField: string,
  agg: AppAggKind,
  sort: McpAppVisualConfig["sort"],
  limit: number,
): AggRow[] {
  if (!rows.length) return [];
  let result: AggRow[];
  if (agg === "raw") {
    result = rows.map((r) => ({
      label: String(r[xField] ?? "—"),
      value: toNum(r[yField]) ?? 0,
    }));
  } else {
    const buckets = new Map<string, number[]>();
    for (const r of rows) {
      const key = String(r[xField] ?? "—");
      const list = buckets.get(key) ?? [];
      const n = toNum(r[yField]);
      if (agg === "count") list.push(1);
      else if (n !== null) list.push(n);
      buckets.set(key, list);
    }
    result = [...buckets.entries()].map(([label, vals]) => {
      if (agg === "count") return { label, value: vals.length };
      if (!vals.length) return { label, value: 0 };
      const sum = vals.reduce((a, b) => a + b, 0);
      return { label, value: agg === "avg" ? sum / vals.length : sum };
    });
  }

  if (sort === "desc") result.sort((a, b) => b.value - a.value);
  if (sort === "asc") result.sort((a, b) => a.value - b.value);
  return limit > 0 ? result.slice(0, limit) : result;
}

function smoothPath(pts: { x: number; y: number }[]): string {
  if (!pts.length) return "";
  if (pts.length === 1) return `M${pts[0].x},${pts[0].y}`;
  if (pts.length === 2) return `M${pts[0].x},${pts[0].y} L${pts[1].x},${pts[1].y}`;
  let d = `M${pts[0].x.toFixed(1)},${pts[0].y.toFixed(1)}`;
  for (let i = 0; i < pts.length - 1; i++) {
    const p0 = pts[i];
    const p1 = pts[i + 1];
    const cx = (p0.x + p1.x) / 2;
    d += ` C${cx.toFixed(1)},${p0.y.toFixed(1)} ${cx.toFixed(1)},${p1.y.toFixed(1)} ${p1.x.toFixed(1)},${p1.y.toFixed(1)}`;
  }
  return d;
}

export function inferDefaultVisualConfig(asset?: DataAsset): McpAppVisualConfig {
  const cols = asset?.columns ?? [];
  const rows = asset?.sampleRows ?? [];
  const distinctCount = (name: string) =>
    new Set(rows.map((r) => String(r[name] ?? ""))).size;

  const numericCols = cols.filter(
    (c) => /int|double|float|decimal|num/i.test(c.type) && !/id$/i.test(c.name),
  );
  const numericCol =
    numericCols.find((c) => /gmv|amount|price|revenue|yuan|total|sales/i.test(c.name)) ??
    numericCols[0];

  const nonMetaCols = cols.filter((c) => !c.name.startsWith("_"));
  const textCols = nonMetaCols.filter((c) => /char|text|str/i.test(c.type));
  const dimCol =
    textCols.find((c) => /name|store|region|city|category|label/i.test(c.name) && distinctCount(c.name) > 1) ??
    textCols.find((c) => distinctCount(c.name) > 1) ??
    nonMetaCols.find((c) => distinctCount(c.name) > 1 && c.name !== numericCol?.name) ??
    textCols[0] ??
    nonMetaCols[0] ??
    cols[0];

  return {
    chartType: "row",
    sourceAssetId: asset?.id,
    xField: dimCol?.name ?? "label",
    yField: numericCol?.name ?? cols[1]?.name ?? cols[0]?.name ?? "value",
    agg: numericCol ? "sum" : "count",
    sort: "desc",
    limit: 8,
    format:
      numericCol && /gmv|amount|price|revenue|yuan/i.test(numericCol.name) ? "currency" : "number",
    palette: "teal",
    title: asset?.description || asset?.name || "数据视图",
    showTitle: true,
    showValues: true,
    subLabel: asset ? `基于 ${asset.name} 实时聚合` : undefined,
  };
}

export function compileAppHtml(
  cfg: McpAppVisualConfig,
  columns: ColumnSchema[],
  rows: DataAsset["sampleRows"],
): string {
  const p = APP_PALETTES[cfg.palette] ?? APP_PALETTES.teal;
  const aggRows = aggregateRows(rows, cfg.xField, cfg.yField, cfg.agg, cfg.sort, cfg.limit);
  const maxVal = Math.max(1, ...aggRows.map((r) => Math.abs(r.value)));
  const totalSum = aggRows.reduce((a, b) => a + Math.max(0, b.value), 0) || 1;
  const aggLabel =
    cfg.agg === "sum" ? "汇总" : cfg.agg === "avg" ? "均值" : cfg.agg === "count" ? "计数" : "原值";

  const titleHtml = cfg.showTitle
    ? `<div class="hd">
        <div class="hd-left">
          <div class="title">${esc(cfg.title || "交互视图")}</div>
          ${cfg.subLabel ? `<div class="sub">${esc(cfg.subLabel)}</div>` : ""}
        </div>
        <div class="pill">${esc(aggLabel)} · ${aggRows.length} 项</div>
      </div>`
    : "";

  let body = "";

  if (!rows.length) {
    body = `<div class="empty">暂无预览数据，请运行调试或切换示例数据</div>`;
  } else if (cfg.chartType === "row") {
    body = `<div class="rank-list">${aggRows
      .map((r, i) => {
        const pct = Math.max(3, Math.round((Math.abs(r.value) / maxVal) * 100));
        const share = ((Math.max(0, r.value) / totalSum) * 100).toFixed(1);
        return `<div class="rank-row" title="${esc(r.label)} · ${esc(formatAppValue(r.value, cfg.format))} (${share}%)">
          <div class="rank-num ${i < 3 ? "top" : ""}">${String(i + 1).padStart(2, "0")}</div>
          <div class="rank-label">${esc(r.label)}</div>
          <div class="track"><div class="fill" style="width:${pct}%"></div></div>
          ${
            cfg.showValues
              ? `<div class="rank-val"><strong>${esc(formatAppValue(r.value, cfg.format))}</strong><span>${share}%</span></div>`
              : ""
          }
        </div>`;
      })
      .join("")}</div>`;
  } else if (cfg.chartType === "bar") {
    const W = 580;
    const H = 224;
    const padL = 52;
    const padR = 16;
    const padT = 26;
    const padB = 34;
    const innerW = W - padL - padR;
    const innerH = H - padT - padB;
    const niceMax = maxVal * 1.12;
    const step = innerW / Math.max(1, aggRows.length);
    const barW = Math.min(48, Math.max(16, step * 0.56));
    const grid = [0, 0.5, 1]
      .map((t) => {
        const y = padT + innerH * (1 - t);
        const tick = formatAxisTick(niceMax * t, cfg.format);
        return `<g>
          <line x1="${padL}" y1="${y}" x2="${W - padR}" y2="${y}" stroke="${t === 0 ? "#cbd5e1" : "#e2e8f0"}" stroke-dasharray="${t === 0 ? "" : "3 3"}"/>
          <text x="${padL - 8}" y="${y + 3.5}" text-anchor="end" font-size="10.5" fill="#64748b" class="mono">${esc(tick)}</text>
        </g>`;
      })
      .join("");
    const bars = aggRows
      .map((r, i) => {
        const h = Math.max(3, (Math.abs(r.value) / niceMax) * innerH);
        const x = padL + i * step + (step - barW) / 2;
        const y = padT + innerH - h;
        const shortLabel = r.label.length > 9 ? r.label.slice(0, 8) + "…" : r.label;
        return `<g class="bar-grp">
          <title>${esc(r.label)}: ${esc(formatAppValue(r.value, cfg.format))}</title>
          <rect x="${x}" y="${padT}" width="${barW}" height="${innerH}" rx="5" fill="#f8fafc" class="bar-bg"/>
          <rect x="${x}" y="${y}" width="${barW}" height="${h}" rx="5" fill="url(#adsBarGrad)"/>
          ${
            cfg.showValues
              ? `<text x="${x + barW / 2}" y="${y - 6}" text-anchor="middle" font-size="10.5" font-weight="600" fill="#1e293b" class="mono">${esc(formatAppValue(r.value, cfg.format))}</text>`
              : ""
          }
          <text x="${x + barW / 2}" y="${H - 12}" text-anchor="middle" font-size="11" fill="#475569">${esc(shortLabel)}</text>
        </g>`;
      })
      .join("");
    body = `<svg viewBox="0 0 ${W} ${H}" class="svg">
      <defs>
        <linearGradient id="adsBarGrad" x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stop-color="${p.end}"/>
          <stop offset="100%" stop-color="${p.main}"/>
        </linearGradient>
      </defs>
      ${grid}${bars}
    </svg>`;
  } else if (cfg.chartType === "line") {
    const W = 580;
    const H = 224;
    const padL = 52;
    const padR = 20;
    const padT = 26;
    const padB = 34;
    const innerW = W - padL - padR;
    const innerH = H - padT - padB;
    const niceMax = maxVal * 1.15;
    const pts = aggRows.map((r, i) => {
      const x =
        aggRows.length === 1 ? padL + innerW / 2 : padL + (i / (aggRows.length - 1)) * innerW;
      const y = padT + innerH - (Math.abs(r.value) / niceMax) * innerH;
      return { ...r, x, y };
    });
    const curve = smoothPath(pts);
    const areaPath =
      pts.length > 1
        ? `${curve} L${pts[pts.length - 1].x.toFixed(1)},${padT + innerH} L${pts[0].x.toFixed(1)},${padT + innerH} Z`
        : "";
    const grid = [0, 0.5, 1]
      .map((t) => {
        const y = padT + innerH * (1 - t);
        const tick = formatAxisTick(niceMax * t, cfg.format);
        return `<g>
          <line x1="${padL}" y1="${y}" x2="${W - padR}" y2="${y}" stroke="${t === 0 ? "#cbd5e1" : "#e2e8f0"}" stroke-dasharray="${t === 0 ? "" : "3 3"}"/>
          <text x="${padL - 8}" y="${y + 3.5}" text-anchor="end" font-size="10.5" fill="#64748b" class="mono">${esc(tick)}</text>
        </g>`;
      })
      .join("");
    const markers = pts
      .map((pt) => {
        const shortLabel = pt.label.length > 10 ? pt.label.slice(0, 9) + "…" : pt.label;
        return `<g>
          <title>${esc(pt.label)}: ${esc(formatAppValue(pt.value, cfg.format))}</title>
          <circle cx="${pt.x}" cy="${pt.y}" r="8" fill="${p.soft}"/>
          <circle cx="${pt.x}" cy="${pt.y}" r="4.2" fill="#fff" stroke="${p.stroke}" stroke-width="2.2"/>
          ${
            cfg.showValues
              ? `<text x="${pt.x}" y="${pt.y - 12}" text-anchor="middle" font-size="10.5" font-weight="600" fill="#1e293b" class="mono">${esc(formatAppValue(pt.value, cfg.format))}</text>`
              : ""
          }
          <text x="${pt.x}" y="${H - 12}" text-anchor="middle" font-size="11" fill="#475569">${esc(shortLabel)}</text>
        </g>`;
      })
      .join("");
    body = `<svg viewBox="0 0 ${W} ${H}" class="svg">
      <defs>
        <linearGradient id="adsAreaGrad" x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stop-color="${p.main}" stop-opacity="0.24"/>
          <stop offset="100%" stop-color="${p.main}" stop-opacity="0.01"/>
        </linearGradient>
      </defs>
      ${grid}
      ${areaPath ? `<path d="${areaPath}" fill="url(#adsAreaGrad)"/>` : ""}
      ${pts.length > 1 ? `<path d="${curve}" fill="none" stroke="${p.main}" stroke-width="2.5" stroke-linecap="round"/>` : ""}
      ${markers}
    </svg>`;
  } else if (cfg.chartType === "pie") {
    const R = 64;
    const strokeW = 24;
    const C = 2 * Math.PI * R;
    let offset = 0;
    const slices = aggRows.map((r, i) => {
      const val = Math.max(0, r.value);
      const frac = val / totalSum;
      const len = Math.max(0, frac * C - (aggRows.length > 1 ? 2 : 0));
      const color = p.series[i % p.series.length];
      const seg = `<circle cx="90" cy="90" r="${R}" fill="none" stroke="${color}" stroke-width="${strokeW}" stroke-dasharray="${len.toFixed(2)} ${C.toFixed(2)}" stroke-dashoffset="${(-offset).toFixed(2)}" transform="rotate(-90 90 90)"><title>${esc(r.label)}: ${esc(formatAppValue(val, cfg.format))} (${(frac * 100).toFixed(1)}%)</title></circle>`;
      offset += frac * C;
      return { seg, color, label: r.label, val, pct: (frac * 100).toFixed(1) };
    });
    body = `<div class="donut-wrap">
      <div class="donut-box">
        <svg viewBox="0 0 180 180" width="176" height="176">
          <circle cx="90" cy="90" r="${R}" fill="none" stroke="#f1f5f9" stroke-width="${strokeW}"/>
          ${slices.map((s) => s.seg).join("")}
        </svg>
        <div class="donut-center">
          <span>${esc(aggLabel)}</span>
          <strong>${esc(formatAxisTick(totalSum, cfg.format))}</strong>
        </div>
      </div>
      <div class="legend">
        ${slices
          .map(
            (s) => `<div class="leg-row">
              <span class="dot" style="background:${s.color}"></span>
              <span class="leg-name" title="${esc(s.label)}">${esc(s.label)}</span>
              ${
                cfg.showValues
                  ? `<span class="leg-val">${esc(formatAppValue(s.val, cfg.format))}</span>`
                  : ""
              }
              <span class="leg-pct">${s.pct}%</span>
            </div>`,
          )
          .join("")}
      </div>
    </div>`;
  } else if (cfg.chartType === "funnel") {
    const firstVal = Math.max(1, aggRows[0]?.value ?? 1);
    body = `<div class="funnel">${aggRows
      .map((r, i) => {
        const wPct = Math.max(24, Math.round((Math.abs(r.value) / firstVal) * 100));
        const conv = ((Math.abs(r.value) / firstVal) * 100).toFixed(1);
        const alpha = Math.max(0.45, 1 - i * 0.14).toFixed(2);
        return `<div class="fn-row">
          <div class="fn-label" title="${esc(r.label)}">${esc(r.label)}</div>
          <div class="fn-stage">
            <div class="fn-bar" style="width:${wPct}%;background:${p.main};opacity:${alpha}">
              ${cfg.showValues ? `<span>${esc(formatAppValue(r.value, cfg.format))}</span>` : ""}
            </div>
          </div>
          <div class="fn-rate">${conv}%</div>
        </div>`;
      })
      .join("")}</div>`;
  } else if (cfg.chartType === "progress") {
    body = `<div class="prog-list">${aggRows
      .map((r) => {
        const pct = Math.max(2, Math.min(100, Math.round((Math.abs(r.value) / maxVal) * 100)));
        const share = ((Math.max(0, r.value) / totalSum) * 100).toFixed(1);
        return `<div class="prog-card">
          <div class="prog-top">
            <span class="prog-name">${esc(r.label)}</span>
            <span class="prog-num">${cfg.showValues ? esc(formatAppValue(r.value, cfg.format)) : ""} <em class="prog-pct">${share}%</em></span>
          </div>
          <div class="prog-track"><div class="prog-fill" style="width:${pct}%"></div></div>
        </div>`;
      })
      .join("")}</div>`;
  } else if (cfg.chartType === "kpi") {
    const nums = rows
      .map((r) => (cfg.agg === "count" ? 1 : toNum(r[cfg.yField])))
      .filter((n): n is number => n !== null);
    const total =
      cfg.agg === "count"
        ? rows.length
        : !nums.length
          ? 0
          : cfg.agg === "avg"
            ? nums.reduce((a, b) => a + b, 0) / nums.length
            : cfg.agg === "raw"
              ? nums[0]
              : nums.reduce((a, b) => a + b, 0);
    const avg = nums.length ? nums.reduce((a, b) => a + b, 0) / nums.length : 0;
    const peak = nums.length ? Math.max(...nums) : 0;
    const sparkRows = aggRows.slice(0, 12);
    const spark =
      sparkRows.length > 1
        ? `<div class="spark">${sparkRows
            .map((r) => {
              const isMax = Math.abs(r.value - maxVal) < 0.001;
              return `<span class="${isMax ? "peak" : ""}" title="${esc(r.label)}: ${esc(formatAppValue(r.value, cfg.format))}" style="height:${Math.max(
                16,
                Math.round((Math.abs(r.value) / maxVal) * 100),
              )}%"></span>`;
            })
            .join("")}</div>`
        : "";
    body = `<div class="kpi">
      <div class="kpi-main">
        <div class="kpi-meta">${esc(cfg.yField)} · ${esc(aggLabel)}（基于 ${rows.length} 条记录）</div>
        <div class="kpi-num">${esc(formatAppValue(total, cfg.format))}</div>
        <div class="kpi-stats">
          <span>均值 <strong>${esc(formatAppValue(avg, cfg.format))}</strong></span>
          <span>峰值 <strong>${esc(formatAppValue(peak, cfg.format))}</strong></span>
          <span>样本 <strong>${rows.length}</strong></span>
        </div>
      </div>
      ${spark}
    </div>`;
  } else {
    const cols = columns.length ? columns.map((c) => c.name) : Object.keys(rows[0] ?? {});
    const shown = rows.slice(0, cfg.limit > 0 ? cfg.limit : 20);
    const yMax = Math.max(
      1,
      ...shown.map((r) => Math.abs(toNum(r[cfg.yField]) ?? 0)),
    );
    body = `<div class="tbl-wrap"><table>
      <thead><tr><th class="idx">#</th>${cols.map((c) => `<th>${esc(c)}</th>`).join("")}</tr></thead>
      <tbody>${shown
        .map(
          (r, ri) =>
            `<tr><td class="idx">${ri + 1}</td>${cols
              .map((c) => {
                const raw = r[c];
                if (raw === null || raw === undefined) return `<td class="null">NULL</td>`;
                const n = toNum(raw);
                const isY = c === cfg.yField && n !== null;
                if (isY) {
                  const pct = Math.max(4, Math.round((Math.abs(n) / yMax) * 100));
                  return `<td class="num bar-cell"><span class="cell-bg" style="width:${pct}%"></span><span class="cell-txt">${esc(formatAppValue(n, cfg.format))}</span></td>`;
                }
                return `<td class="${n !== null ? "num" : ""}">${esc(String(raw))}</td>`;
              })
              .join("")}</tr>`,
        )
        .join("")}</tbody>
    </table></div>`;
  }

  return `<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8" />
<style>
  * { box-sizing: border-box; }
  body { margin: 0; padding: 18px 20px; background: #ffffff; color: #0f172a; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif; font-variant-numeric: tabular-nums; -webkit-font-smoothing: antialiased; }
  .mono { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; }
  .hd { display: flex; align-items: flex-start; justify-content: space-between; gap: 12px; margin-bottom: 16px; }
  .title { font-size: 14.5px; font-weight: 600; color: #0f172a; letter-spacing: -0.01em; line-height: 1.35; }
  .sub { margin-top: 2px; font-size: 12px; color: #64748b; }
  .pill { flex-shrink: 0; font-size: 11px; font-weight: 500; color: #475569; background: #f1f5f9; border: 1px solid #e2e8f0; border-radius: 999px; padding: 2px 8px; }
  .empty { padding: 56px 16px; text-align: center; font-size: 12.5px; color: #64748b; }
  .svg { width: 100%; height: auto; max-height: 250px; display: block; }
  .bar-bg { opacity: 0; transition: opacity 0.12s; }
  .bar-grp:hover .bar-bg { opacity: 1; }

  /* Row ranking */
  .rank-list { display: flex; flex-direction: column; gap: 9px; }
  .rank-row { display: flex; align-items: center; gap: 10px; font-size: 12.5px; padding: 2px 4px; border-radius: 6px; transition: background 0.12s; }
  .rank-row:hover { background: #f8fafc; }
  .rank-num { width: 22px; flex-shrink: 0; font-family: ui-monospace, monospace; font-size: 11px; font-weight: 600; color: #94a3b8; }
  .rank-num.top { color: ${p.stroke}; }
  .rank-label { width: 92px; flex-shrink: 0; color: #1e293b; font-weight: 500; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .track { flex: 1; height: 10px; border-radius: 999px; background: #f1f5f9; overflow: hidden; }
  .fill { height: 100%; border-radius: 999px; background: linear-gradient(90deg, ${p.main}, ${p.end}); }
  .rank-val { width: 120px; flex-shrink: 0; display: flex; align-items: baseline; justify-content: flex-end; gap: 6px; font-family: ui-monospace, monospace; font-size: 12px; }
  .rank-val strong { color: #0f172a; font-weight: 600; }
  .rank-val span { color: #64748b; font-size: 11px; min-width: 38px; text-align: right; }

  /* Donut */
  .donut-wrap { display: flex; flex-wrap: wrap; align-items: center; justify-content: center; gap: 28px; padding: 8px 0; }
  .donut-box { position: relative; width: 176px; height: 176px; flex-shrink: 0; }
  .donut-center { position: absolute; inset: 0; display: flex; flex-direction: column; align-items: center; justify-content: center; pointer-events: none; text-align: center; }
  .donut-center span { font-size: 11px; color: #64748b; }
  .donut-center strong { margin-top: 2px; font-size: 18px; font-weight: 700; color: #0f172a; letter-spacing: -0.02em; }
  .legend { flex: 1; min-width: 190px; max-width: 280px; display: flex; flex-direction: column; gap: 8px; }
  .leg-row { display: flex; align-items: center; gap: 8px; font-size: 12.5px; }
  .dot { width: 8px; height: 8px; border-radius: 999px; flex-shrink: 0; }
  .leg-name { flex: 1; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; color: #334155; }
  .leg-val { font-family: ui-monospace, monospace; font-size: 12px; font-weight: 600; color: #0f172a; }
  .leg-pct { font-family: ui-monospace, monospace; font-size: 11px; color: #64748b; width: 42px; text-align: right; }

  /* Funnel */
  .funnel { display: flex; flex-direction: column; gap: 8px; padding: 4px 0; }
  .fn-row { display: grid; grid-template-columns: 92px 1fr 48px; align-items: center; gap: 10px; }
  .fn-label { font-size: 12.5px; font-weight: 500; color: #334155; text-align: right; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .fn-stage { display: flex; justify-content: center; }
  .fn-bar { height: 28px; border-radius: 6px; display: flex; align-items: center; justify-content: center; color: #fff; font-family: ui-monospace, monospace; font-size: 11.5px; font-weight: 600; padding: 0 8px; }
  .fn-rate { font-family: ui-monospace, monospace; font-size: 11.5px; font-weight: 600; color: #475569; text-align: right; }

  /* Progress cards */
  .prog-list { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 10px; }
  .prog-card { border: 1px solid #e2e8f0; border-radius: 10px; padding: 11px 13px; background: #f8fafc; }
  .prog-top { display: flex; align-items: baseline; justify-content: space-between; gap: 8px; margin-bottom: 8px; }
  .prog-name { font-size: 12.5px; font-weight: 600; color: #1e293b; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .prog-num { flex-shrink: 0; font-family: ui-monospace, monospace; font-size: 12px; font-weight: 600; color: #0f172a; }
  .prog-pct { font-style: normal; color: ${p.stroke}; font-size: 11px; margin-left: 3px; }
  .prog-track { height: 7px; border-radius: 999px; background: #e2e8f0; overflow: hidden; }
  .prog-fill { height: 100%; border-radius: 999px; background: linear-gradient(90deg, ${p.main}, ${p.end}); }

  /* KPI card */
  .kpi { display: flex; align-items: flex-end; justify-content: space-between; gap: 20px; padding: 18px 20px; border-radius: 12px; background: linear-gradient(135deg, #f8fafc 0%, ${p.soft} 100%); border: 1px solid #e2e8f0; }
  .kpi-meta { font-size: 12px; color: #64748b; }
  .kpi-num { margin-top: 8px; font-size: 36px; font-weight: 700; letter-spacing: -0.03em; color: ${p.stroke}; line-height: 1.05; }
  .kpi-stats { display: flex; flex-wrap: wrap; gap: 14px; margin-top: 12px; font-size: 12px; color: #64748b; }
  .kpi-stats strong { color: #0f172a; font-family: ui-monospace, monospace; margin-left: 3px; }
  .spark { display: flex; align-items: flex-end; gap: 5px; height: 64px; flex-shrink: 0; }
  .spark span { width: 12px; border-radius: 4px 4px 2px 2px; background: ${p.main}; opacity: 0.45; }
  .spark span.peak { opacity: 1; background: ${p.stroke}; }

  /* Executive table */
  .tbl-wrap { overflow-x: auto; border: 1px solid #e2e8f0; border-radius: 10px; }
  table { width: 100%; border-collapse: collapse; font-size: 12px; }
  th { background: #f8fafc; color: #475569; font-weight: 600; font-size: 11.5px; letter-spacing: 0.02em; text-align: left; padding: 9px 11px; border-bottom: 1px solid #e2e8f0; white-space: nowrap; }
  td { padding: 8px 11px; border-bottom: 1px solid #f1f5f9; color: #0f172a; white-space: nowrap; }
  tr:nth-child(even) td { background: #fcfdff; }
  tr:last-child td { border-bottom: none; }
  tr:hover td { background: #f8fafc; }
  .idx { width: 32px; color: #94a3b8; font-family: ui-monospace, monospace; font-size: 11px; }
  td.num { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-weight: 500; }
  td.null { font-style: italic; color: #94a3b8; }
  td.bar-cell { position: relative; min-width: 110px; }
  .cell-bg { position: absolute; left: 0; top: 3px; bottom: 3px; background: ${p.soft}; border-radius: 0 4px 4px 0; pointer-events: none; }
  .cell-txt { position: relative; font-weight: 600; color: ${p.stroke}; }
</style>
</head>
<body>
  ${titleHtml}
  ${body}
</body>
</html>`;
}
