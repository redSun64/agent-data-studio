import { useEffect, useRef, useState } from "react";
import { Check, Copy, RotateCcw, SlidersHorizontal, X } from "lucide-react";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import { useTheme } from "@/lib/theme";
import { cn } from "@/lib/utils";

type SansPreset = "geist_misans" | "misans_only" | "system";
type MonoPreset = "jetbrains" | "system";
type DensityLine = "compact" | "normal" | "relaxed";

interface AppearancePrefs {
  sans: SansPreset;
  mono: MonoPreset;
  sizeOffset: number; // -1..3 px
  weightBump: boolean;
  lineHeight: DensityLine;
  smoothing: "auto" | "antialiased";
}

const STORAGE_KEY = "agent-data-studio:appearance:v2";
const STYLE_ID = "ads-appearance-runtime";

const DEFAULTS: AppearancePrefs = {
  sans: "geist_misans",
  mono: "jetbrains",
  sizeOffset: 0,
  weightBump: false,
  lineHeight: "normal",
  smoothing: "antialiased",
};

const SANS_STACK: Record<SansPreset, { label: string; value: string }> = {
  geist_misans: {
    label: "Geist + MiSans",
    value:
      '"Geist Variable", "MiSans VF", "MiSans", "PingFang SC", "HarmonyOS Sans SC", "Microsoft YaHei", -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif',
  },
  misans_only: {
    label: "MiSans VF",
    value:
      '"MiSans VF", "MiSans", "PingFang SC", "HarmonyOS Sans SC", "Microsoft YaHei", -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif',
  },
  system: {
    label: "系统默认",
    value:
      '"PingFang SC", "Microsoft YaHei UI", "Microsoft YaHei", -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif',
  },
};

const MONO_STACK: Record<MonoPreset, { label: string; value: string }> = {
  jetbrains: {
    label: "JetBrains Mono",
    value:
      '"JetBrains Mono Variable", "JetBrains Mono", ui-monospace, SFMono-Regular, Menlo, Consolas, monospace',
  },
  system: {
    label: "系统等宽",
    value: 'ui-monospace, SFMono-Regular, "Cascadia Code", Consolas, Menlo, monospace',
  },
};

const LINE_HEIGHT_MAP: Record<DensityLine, { label: string; body: string; loose: string }> = {
  compact: { label: "紧凑", body: "1.35", loose: "1.4" },
  normal: { label: "标准", body: "1.5", loose: "1.55" },
  relaxed: { label: "宽松", body: "1.65", loose: "1.7" },
};

const OFFSETS = [-1, 0, 1, 2, 3];

function applyAppearance(prefs: AppearancePrefs) {
  const root = document.documentElement;
  root.style.setProperty("--font-sans", SANS_STACK[prefs.sans].value);
  root.style.setProperty("--font-mono", MONO_STACK[prefs.mono].value);
  root.style.setProperty("--type-body-size", `${14 + prefs.sizeOffset}px`);
  root.style.setProperty("--type-body-leading", LINE_HEIGHT_MAP[prefs.lineHeight].body);
  root.style.setProperty("-webkit-font-smoothing", prefs.smoothing);

  let styleEl = document.getElementById(STYLE_ID) as HTMLStyleElement | null;
  if (!styleEl) {
    styleEl = document.createElement("style");
    styleEl.id = STYLE_ID;
    document.head.appendChild(styleEl);
  }

  const d = prefs.sizeOffset;
  const lh = LINE_HEIGHT_MAP[prefs.lineHeight].body;
  const sizeRules =
    d !== 0
      ? [11, 12, 13, 14, 15, 16, 18, 20]
          .map((px) => `.text-\\[${px}px\\] { font-size: ${px + d}px !important; }`)
          .join("\n") +
        `\n:root { --text-3xs: ${12 + d}px; --text-2xs: ${13 + d}px; --text-xs: ${14 + d}px; --text-sm: ${15 + d}px; }`
      : "";

  const weightRule = prefs.weightBump
    ? `body { font-weight: 450; } button, label, th, [role="tab"] { font-weight: 500; }`
    : "";

  const lineRule = `body, p, td, button, input, select { line-height: ${lh}; }`;

  const mozSmoothing = prefs.smoothing === "antialiased" ? "grayscale" : "auto";
  styleEl.textContent = `${sizeRules}\n${weightRule}\n${lineRule}\nbody { font-family: ${SANS_STACK[prefs.sans].value}; -webkit-font-smoothing: ${prefs.smoothing}; -moz-osx-font-smoothing: ${mozSmoothing}; }`;
}

function loadPrefs(): AppearancePrefs {
  try {
    const raw = localStorage.getItem(STORAGE_KEY);
    if (raw) return { ...DEFAULTS, ...(JSON.parse(raw) as Partial<AppearancePrefs>) };
  } catch {
    // ignore storage errors
  }
  return DEFAULTS;
}

export function AppearanceMenu() {
  const { theme, setTheme } = useTheme();
  const [open, setOpen] = useState(false);
  const [copied, setCopied] = useState(false);
  const [prefs, setPrefs] = useState<AppearancePrefs>(loadPrefs);
  const panelRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    applyAppearance(prefs);
    try {
      localStorage.setItem(STORAGE_KEY, JSON.stringify(prefs));
    } catch {
      // ignore storage errors
    }
  }, [prefs]);

  useEffect(() => {
    if (!open) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") setOpen(false);
    };
    const onClickOutside = (e: MouseEvent) => {
      if (panelRef.current && !panelRef.current.contains(e.target as Node)) {
        setOpen(false);
      }
    };
    document.addEventListener("keydown", onKey);
    document.addEventListener("mousedown", onClickOutside);
    return () => {
      document.removeEventListener("keydown", onKey);
      document.removeEventListener("mousedown", onClickOutside);
    };
  }, [open]);

  const update = (patch: Partial<AppearancePrefs>) => setPrefs((prev) => ({ ...prev, ...patch }));

  const copySummary = async () => {
    const summary = JSON.stringify({ theme, ...prefs }, null, 2);
    try {
      await navigator.clipboard.writeText(summary);
    } catch {
      // ignore clipboard restriction
    }
    setCopied(true);
    toast.success("已复制当前排版配置，发给我即可设为默认");
    setTimeout(() => setCopied(false), 1600);
  };

  return (
    <div className="relative" ref={panelRef}>
      <Button
        variant={open ? "secondary" : "ghost"}
        size="icon"
        className="h-7 w-7"
        title="外观与字体配置"
        onClick={() => setOpen((v) => !v)}
      >
        <SlidersHorizontal className="h-3.5 w-3.5" />
      </Button>

      {open && (
        <div
          className="fixed top-13 right-4 z-50 w-80 space-y-4 rounded-xl border bg-popover p-4 text-popover-foreground shadow-lg"
          role="dialog"
          aria-label="外观与字体配置"
        >
          <div className="flex items-center justify-between border-b pb-2.5">
            <div>
              <div className="text-[14px] font-semibold">外观与字体配置</div>
              <div className="text-[12px] text-muted-foreground">实时生效，自动保存在本机</div>
            </div>
            <button
              onClick={() => setOpen(false)}
              className="rounded p-1 text-muted-foreground hover:bg-muted hover:text-foreground"
              aria-label="关闭"
            >
              <X className="h-4 w-4" />
            </button>
          </div>

          {/* Theme */}
          <div className="space-y-1.5">
            <div className="text-[12px] font-medium text-muted-foreground">主题</div>
            <div className="grid grid-cols-2 gap-1.5">
              {(["light", "dark"] as const).map((t) => (
                <button
                  key={t}
                  onClick={() => setTheme(t)}
                  className={cn(
                    "h-8 rounded-lg border text-[13px] font-medium transition-colors",
                    theme === t
                      ? "border-teal-600 bg-teal-600/10 text-teal-800 dark:text-teal-300"
                      : "hover:bg-muted",
                  )}
                >
                  {t === "light" ? "浅色" : "深色"}
                </button>
              ))}
            </div>
          </div>

          {/* Sans Font */}
          <div className="space-y-1.5">
            <div className="text-[12px] font-medium text-muted-foreground">界面字体</div>
            <div className="grid grid-cols-3 gap-1.5">
              {(Object.keys(SANS_STACK) as SansPreset[]).map((key) => (
                <button
                  key={key}
                  onClick={() => update({ sans: key })}
                  className={cn(
                    "h-8 rounded-lg border px-1.5 text-[12px] font-medium transition-colors truncate",
                    prefs.sans === key
                      ? "border-teal-600 bg-teal-600/10 text-teal-800 dark:text-teal-300"
                      : "hover:bg-muted",
                  )}
                >
                  {SANS_STACK[key].label}
                </button>
              ))}
            </div>
          </div>

          {/* Mono Font */}
          <div className="space-y-1.5">
            <div className="text-[12px] font-medium text-muted-foreground">代码字体</div>
            <div className="grid grid-cols-2 gap-1.5">
              {(Object.keys(MONO_STACK) as MonoPreset[]).map((key) => (
                <button
                  key={key}
                  onClick={() => update({ mono: key })}
                  className={cn(
                    "h-8 rounded-lg border text-[12px] font-medium transition-colors",
                    prefs.mono === key
                      ? "border-teal-600 bg-teal-600/10 text-teal-800 dark:text-teal-300"
                      : "hover:bg-muted",
                  )}
                >
                  {MONO_STACK[key].label}
                </button>
              ))}
            </div>
          </div>

          {/* Font Size Offset */}
          <div className="space-y-1.5">
            <div className="flex items-center justify-between text-[12px]">
              <span className="font-medium text-muted-foreground">全局字号微调</span>
              <span className="tabular-nums text-foreground font-medium">
                {prefs.sizeOffset > 0 ? `+${prefs.sizeOffset}` : prefs.sizeOffset}px（基准{" "}
                {14 + prefs.sizeOffset}px）
              </span>
            </div>
            <div className="grid grid-cols-5 gap-1.5">
              {OFFSETS.map((val) => (
                <button
                  key={val}
                  onClick={() => update({ sizeOffset: val })}
                  className={cn(
                    "h-8 rounded-lg border text-[12px] font-medium tabular-nums transition-colors",
                    prefs.sizeOffset === val
                      ? "border-teal-600 bg-teal-600/10 text-teal-800 dark:text-teal-300"
                      : "hover:bg-muted",
                  )}
                >
                  {val > 0 ? `+${val}` : val}
                </button>
              ))}
            </div>
          </div>

          {/* Line height & Weight & Smoothing */}
          <div className="grid grid-cols-2 gap-3">
            <div className="space-y-1.5">
              <div className="text-[12px] font-medium text-muted-foreground">行距</div>
              <div className="grid grid-cols-3 gap-1">
                {(Object.keys(LINE_HEIGHT_MAP) as DensityLine[]).map((key) => (
                  <button
                    key={key}
                    onClick={() => update({ lineHeight: key })}
                    className={cn(
                      "h-7 rounded-md border text-[12px] transition-colors",
                      prefs.lineHeight === key
                        ? "border-teal-600 bg-teal-600/10 text-teal-800 dark:text-teal-300 font-medium"
                        : "hover:bg-muted",
                    )}
                  >
                    {LINE_HEIGHT_MAP[key].label}
                  </button>
                ))}
              </div>
            </div>

            <div className="space-y-1.5">
              <div className="text-[12px] font-medium text-muted-foreground">字重</div>
              <div className="grid grid-cols-2 gap-1">
                {[false, true].map((bump) => (
                  <button
                    key={String(bump)}
                    onClick={() => update({ weightBump: bump })}
                    className={cn(
                      "h-7 rounded-md border text-[12px] transition-colors",
                      prefs.weightBump === bump
                        ? "border-teal-600 bg-teal-600/10 text-teal-800 dark:text-teal-300 font-medium"
                        : "hover:bg-muted",
                    )}
                  >
                    {bump ? "稍重" : "常规"}
                  </button>
                ))}
              </div>
            </div>
          </div>

          <div className="space-y-1.5">
            <div className="text-[12px] font-medium text-muted-foreground">字体抗锯齿</div>
            <div className="grid grid-cols-2 gap-1.5">
              {(["auto", "antialiased"] as const).map((mode) => (
                <button
                  key={mode}
                  onClick={() => update({ smoothing: mode })}
                  className={cn(
                    "h-7 rounded-md border text-[12px] transition-colors",
                    prefs.smoothing === mode
                      ? "border-teal-600 bg-teal-600/10 text-teal-800 dark:text-teal-300 font-medium"
                      : "hover:bg-muted",
                  )}
                >
                  {mode === "auto" ? "系统默认 (auto)" : "平滑渲染 (antialiased)"}
                </button>
              ))}
            </div>
          </div>

          {/* Actions */}
          <div className="flex items-center gap-2 border-t pt-3">
            <Button variant="outline" size="sm" className="flex-1" onClick={copySummary}>
              {copied ? <Check className="text-emerald-600" /> : <Copy />}
              复制当前配置
            </Button>
            <Button
              variant="ghost"
              size="sm"
              onClick={() => {
                setPrefs(DEFAULTS);
                toast.info("已恢复默认排版");
              }}
            >
              <RotateCcw />
              重置
            </Button>
          </div>
        </div>
      )}
    </div>
  );
}
