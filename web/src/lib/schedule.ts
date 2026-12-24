const DAILY_CRON_RE = /^(\d{1,2})\s+(\d{1,2})\s+\*\s+\*\s+\*$/;
const TIME_RE = /^([01]\d|2[0-3]):([0-5]\d)$/;

/** Derive standard 5-field daily cron expression from HH:MM. */
export function cronFromTime(time: string): string {
  const m = TIME_RE.exec((time || "").trim());
  if (!m) return "0 3 * * *";
  return `${Number(m[2])} ${Number(m[1])} * * *`;
}

/** Parse HH:MM from a simple daily cron expression; returns null for complex schedules. */
export function dailyTimeFromCron(expr?: string): string | null {
  const m = DAILY_CRON_RE.exec((expr || "").trim());
  if (!m) return null;
  const min = Number(m[1]);
  const hour = Number(m[2]);
  if (min < 0 || min > 59 || hour < 0 || hour > 23) return null;
  return `${String(hour).padStart(2, "0")}:${String(min).padStart(2, "0")}`;
}

export function isDailyCron(expr?: string): boolean {
  if (!expr || !expr.trim()) return true;
  return dailyTimeFromCron(expr) !== null;
}

/** Canonical display text for a workflow schedule without hiding complex cron expressions. */
export function formatScheduleSummary(cron?: string, time?: string, timezone?: string): string {
  const tz = timezone || "Asia/Shanghai";
  const expr = (cron || "").trim() || cronFromTime(time || "03:00");
  const daily = dailyTimeFromCron(expr);
  if (daily) return `每日 ${daily} · ${tz}`;
  return `${expr} · ${tz}`;
}

/** Compute today's YYYY-MM-DD in the specified IANA timezone. */
export function todayInTimezone(timezone = "Asia/Shanghai", now = new Date()): string {
  try {
    return new Intl.DateTimeFormat("en-CA", {
      timeZone: timezone,
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
    }).format(now);
  } catch {
    return now.toLocaleDateString("sv-SE");
  }
}

/** Format an ISO timestamp into readable local time with timezone while preserving raw ISO. */
export function formatTimestamp(raw?: string): string {
  if (!raw) return "—";
  const d = new Date(raw);
  if (Number.isNaN(d.getTime())) return raw;
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}
