import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Badge } from "@/components/ui/badge";

export type PeriodFrequency = "hourly" | "daily" | "manual";

export function inferPeriodFrequency(scheduleMode?: string, cron?: string): PeriodFrequency {
  if ((scheduleMode || "").toLowerCase() === "manual") return "manual";
  const parts = (cron || "").trim().split(/\s+/);
  if (parts.length === 5) {
    if (parts[1] === "*" && parts[2] === "*" && parts[3] === "*" && parts[4] === "*") {
      return "hourly";
    }
    if (parts[2] === "*" && parts[3] === "*" && parts[4] === "*") {
      return "daily";
    }
  }
  return "daily";
}

function partsInTimezone(date: Date, timeZone: string): { year: number; month: number; day: number; hour: number; minute: number } {
  let tz = timeZone || "Asia/Shanghai";
  let fmt: Intl.DateTimeFormat;
  try {
    fmt = new Intl.DateTimeFormat("en-CA", {
      timeZone: tz,
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      hourCycle: "h23",
    });
  } catch {
    tz = "UTC";
    fmt = new Intl.DateTimeFormat("en-CA", {
      timeZone: tz,
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      hourCycle: "h23",
    });
  }
  const map: Record<string, number> = {};
  for (const p of fmt.formatToParts(date)) {
    if (p.type !== "literal") map[p.type] = Number(p.value);
  }
  return {
    year: map.year || date.getUTCFullYear(),
    month: map.month || date.getUTCMonth() + 1,
    day: map.day || date.getUTCDate(),
    hour: map.hour ?? date.getUTCHours(),
    minute: map.minute ?? date.getUTCMinutes(),
  };
}

function pad2(n: number): string {
  return String(n).padStart(2, "0");
}

function addDaysYMD(year: number, month: number, day: number, deltaDays: number): string {
  const d = new Date(Date.UTC(year, month - 1, day + deltaDays));
  return `${d.getUTCFullYear()}-${pad2(d.getUTCMonth() + 1)}-${pad2(d.getUTCDate())}`;
}

/**
 * Compute default (bizDate, logicalPeriod) matching backend ResolveLogicalPeriod (R05):
 * - Hourly: most recent due firing window <= now in task timezone.
 *   Example (cron `15 * * * *`, Asia/Shanghai): 08:10 -> 07:00, 08:16 -> 08:00, 00:10 -> prev day 23:00.
 * - Daily: T + bizDateOffsetDays (no double T-1 subtraction).
 */
export function defaultPeriodForTask(opts: {
  scheduleMode?: string;
  cron?: string;
  timezone?: string;
  bizDateOffsetDays?: number;
  now?: Date;
}): { frequency: PeriodFrequency; timezone: string; bizDate: string; hour: string; logicalPeriod: string } {
  const frequency = inferPeriodFrequency(opts.scheduleMode, opts.cron);
  const timezone = opts.timezone || "Asia/Shanghai";
  const now = opts.now || new Date();
  const p = partsInTimezone(now, timezone);

  if (frequency === "hourly") {
    const cronParts = (opts.cron || "").trim().split(/\s+/);
    const minVal = cronParts.length === 5 && /^\d+$/.test(cronParts[0]) ? Number(cronParts[0]) : 0;
    let d = new Date(Date.UTC(p.year, p.month - 1, p.day, p.hour, 0));
    if (p.minute < minVal) {
      d = new Date(d.getTime() - 3600 * 1000);
    }
    const bizDate = `${d.getUTCFullYear()}-${pad2(d.getUTCMonth() + 1)}-${pad2(d.getUTCDate())}`;
    const hour = pad2(d.getUTCHours());
    return {
      frequency,
      timezone,
      bizDate,
      hour,
      logicalPeriod: `${bizDate}-${hour}:00`,
    };
  }

  const offset = opts.bizDateOffsetDays ?? 0;
  const bizDate = frequency === "daily" ? addDaysYMD(p.year, p.month, p.day, offset) : addDaysYMD(p.year, p.month, p.day, 0);
  return {
    frequency,
    timezone,
    bizDate,
    hour: "00",
    logicalPeriod: bizDate,
  };
}

export function buildLogicalPeriod(frequency: PeriodFrequency, bizDate: string, hour: string): string {
  const d = bizDate.trim();
  if (!d) return "";
  if (frequency === "hourly") {
    const h = pad2(Math.min(23, Math.max(0, Number(hour) || 0)));
    return `${d}-${h}:00`;
  }
  return d;
}

const HOURS = Array.from({ length: 24 }, (_, i) => pad2(i));

export function PeriodPicker({
  frequency,
  timezone,
  bizDate,
  hour,
  onChange,
  compact = false,
}: {
  frequency: PeriodFrequency;
  timezone: string;
  bizDate: string;
  hour: string;
  onChange: (next: { bizDate: string; hour: string; logicalPeriod: string }) => void;
  compact?: boolean;
}) {
  const logicalPeriod = buildLogicalPeriod(frequency, bizDate, hour);
  return (
    <div className={compact ? "space-y-1.5" : "space-y-1.5"}>
      <div className="flex flex-wrap items-center gap-1.5">
        <Label className="text-[12px]">{frequency === "hourly" ? "数据分区（日期 + 小时）" : "业务日"}</Label>
        <Badge variant="outline" className="px-1.5 py-0 font-mono text-[10px] text-muted-foreground">
          {timezone || "Asia/Shanghai"}
        </Badge>
      </div>
      <div className={frequency === "hourly" ? "grid grid-cols-[1fr_104px] gap-2" : ""}>
        <Input
          type="date"
          className="h-8 font-mono text-[12px]"
          value={bizDate}
          onChange={(e) => {
            const nextDate = e.target.value;
            onChange({
              bizDate: nextDate,
              hour,
              logicalPeriod: buildLogicalPeriod(frequency, nextDate, hour),
            });
          }}
        />
        {frequency === "hourly" && (
          <Select
            value={pad2(Math.min(23, Math.max(0, Number(hour) || 0)))}
            onValueChange={(nextHour) => {
              onChange({
                bizDate,
                hour: nextHour,
                logicalPeriod: buildLogicalPeriod(frequency, bizDate, nextHour),
              });
            }}
          >
            <SelectTrigger className="h-8 font-mono text-[12px]">
              <SelectValue />
            </SelectTrigger>
            <SelectContent className="max-h-60">
              {HOURS.map((h) => (
                <SelectItem key={h} value={h} className="font-mono text-[12px]">
                  {h}:00
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        )}
      </div>
      <div className="font-mono text-[10.5px] text-muted-foreground">
        逻辑周期：<span className="text-foreground">{logicalPeriod || "—"}</span>
        {frequency === "hourly" ? "（默认最近应跑窗口，不折叠到 00:00）" : ""}
      </div>
    </div>
  );
}
