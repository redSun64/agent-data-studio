import { useEffect, useMemo, useRef, useState } from "react";
import { Clock } from "lucide-react";
import { cn } from "@/lib/utils";
import { Popover, PopoverContent, PopoverTrigger } from "@/components/ui/popover";

const HOURS = Array.from({ length: 24 }, (_, i) => String(i).padStart(2, "0"));
const MINUTES = Array.from({ length: 60 }, (_, i) => String(i).padStart(2, "0"));

function parseTime(value?: string): [string, string] {
  const m = /^(\d{1,2}):(\d{2})/.exec((value || "").trim());
  if (!m) return ["03", "00"];
  const hh = Math.max(0, Math.min(23, Number(m[1])));
  const mm = Math.max(0, Math.min(59, Number(m[2])));
  return [String(hh).padStart(2, "0"), String(mm).padStart(2, "0")];
}

interface TimePickerProps {
  value?: string;
  onChange: (value: string) => void;
  disabled?: boolean;
  className?: string;
  placeholder?: string;
  id?: string;
  "aria-label"?: string;
}

export function TimePicker({
  value,
  onChange,
  disabled = false,
  className,
  placeholder = "选择时间",
  id,
  "aria-label": ariaLabel,
}: TimePickerProps) {
  const [open, setOpen] = useState(false);
  const [hour, minute] = parseTime(value);
  const [draftHour, setDraftHour] = useState(hour);
  const hourColRef = useRef<HTMLDivElement>(null);
  const minuteColRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!open) return;
    setDraftHour(hour);
    const timer = window.setTimeout(() => {
      hourColRef.current
        ?.querySelector<HTMLElement>('[data-selected="true"]')
        ?.scrollIntoView({ block: "nearest" });
      minuteColRef.current
        ?.querySelector<HTMLElement>('[data-selected="true"]')
        ?.scrollIntoView({ block: "nearest" });
    }, 0);
    return () => window.clearTimeout(timer);
  }, [open, hour, minute]);

  const display = useMemo(() => {
    if (!value) return placeholder;
    const [h, m] = parseTime(value);
    return `${h}:${m}`;
  }, [value, placeholder]);

  const handleOpenChange = (next: boolean) => {
    if (next && !disabled) setDraftHour(hour);
    setOpen(next);
  };

  const pickHour = (nextHour: string) => {
    setDraftHour(nextHour);
    onChange(`${nextHour}:${minute}`);
  };

  const pickMinute = (nextMinute: string) => {
    onChange(`${draftHour}:${nextMinute}`);
    setOpen(false);
  };

  const optionClass = (selected: boolean) =>
    cn(
      "flex h-7 w-full items-center rounded-md px-2 text-left font-mono text-[12px] tabular-nums transition-colors",
      selected
        ? "bg-teal-600/12 font-medium text-teal-800 dark:text-teal-300"
        : "text-foreground hover:bg-muted",
    );

  return (
    <Popover open={open} onOpenChange={handleOpenChange}>
      <PopoverTrigger asChild>
        <button
          type="button"
          id={id}
          disabled={disabled}
          aria-label={ariaLabel}
          className={cn(
            "flex h-8 w-full items-center justify-between gap-2 rounded-md border border-input bg-background px-3 text-left font-mono text-[12px] tabular-nums shadow-xs transition-colors hover:bg-muted/30 focus-visible:border-ring focus-visible:ring-[3px] focus-visible:ring-ring/50 focus-visible:outline-none disabled:cursor-not-allowed disabled:opacity-50",
            className,
          )}
        >
          <span className={cn(!value && "font-sans text-muted-foreground")}>{display}</span>
          <Clock className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
        </button>
      </PopoverTrigger>
      <PopoverContent className="w-44 p-0">
        <div className="flex items-center justify-between border-b px-3 py-2">
          <span className="text-[11.5px] text-muted-foreground">每日调度时间</span>
          <span className="font-mono text-[12px] font-medium tabular-nums">
            {draftHour}:{minute}
          </span>
        </div>
        <div className="grid grid-cols-2 divide-x">
          <div className="min-w-0 p-1">
            <div className="px-2 pb-1 pt-1 text-[11px] text-muted-foreground">时</div>
            <div ref={hourColRef} className="ads-grid-scroll max-h-52 space-y-0.5 overflow-y-auto">
              {HOURS.map((h) => (
                <button
                  key={h}
                  type="button"
                  data-selected={h === draftHour}
                  onClick={() => pickHour(h)}
                  className={optionClass(h === draftHour)}
                >
                  {h}
                </button>
              ))}
            </div>
          </div>
          <div className="min-w-0 p-1">
            <div className="px-2 pb-1 pt-1 text-[11px] text-muted-foreground">分</div>
            <div ref={minuteColRef} className="ads-grid-scroll max-h-52 space-y-0.5 overflow-y-auto">
              {MINUTES.map((m) => (
                <button
                  key={m}
                  type="button"
                  data-selected={m === minute}
                  onClick={() => pickMinute(m)}
                  className={optionClass(m === minute)}
                >
                  {m}
                </button>
              ))}
            </div>
          </div>
        </div>
      </PopoverContent>
    </Popover>
  );
}
