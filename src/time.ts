import { UsageError } from "./errors";

/** Parse ISO timestamps, SQL-style datetimes and relative offsets (-15m). */
export function parseTime(input: string, now = Date.now()): number {
  const value = input.trim();
  if (!value) throw new UsageError("Time value must not be empty");

  const relative = /^-(\d+)(s|m|h|d)$/i.exec(value);
  if (relative) {
    const amount = Number(relative[1]);
    const unit = relative[2].toLowerCase();
    const multipliers: Record<string, number> = { s: 1000, m: 60000, h: 3600000, d: 86400000 };
    return now - amount * multipliers[unit];
  }

  if (/^\d+$/.test(value)) {
    const ms = Number(value);
    if (!Number.isFinite(ms)) throw new UsageError(`Invalid timestamp: ${input}`);
    return ms;
  }

  const sqlStyle = /^(\d{4})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2})(?::(\d{2}))?)?$/.exec(value);
  if (sqlStyle) {
    const [, year, month, day, hour = "00", minute = "00", second = "00"] = sqlStyle;
    const timestamp = Date.UTC(
      Number(year),
      Number(month) - 1,
      Number(day),
      Number(hour),
      Number(minute),
      Number(second)
    );
    if (!Number.isFinite(timestamp)) throw new UsageError(`Invalid timestamp: ${input}`);
    return timestamp;
  }

  const parsed = Date.parse(value);
  if (!Number.isFinite(parsed)) throw new UsageError(`Invalid timestamp: ${input}`);
  return parsed;
}
