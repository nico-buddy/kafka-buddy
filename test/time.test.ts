import { parseTime } from "../src/time";
import { UsageError } from "../src/errors";

describe("parseTime", () => {
  it("parses relative offsets", () => {
    expect(parseTime("-15m", 1_000_000)).toBe(1_000_000 - 15 * 60_000);
    expect(parseTime("-2h", 1_000_000)).toBe(1_000_000 - 2 * 3_600_000);
  });

  it("parses SQL-style and ISO timestamps", () => {
    expect(parseTime("2026-11-29 10:00:00")).toBe(Date.UTC(2026, 10, 29, 10, 0, 0));
    expect(parseTime("2026-11-29T10:00:00Z")).toBe(Date.UTC(2026, 10, 29, 10, 0, 0));
  });

  it("rejects garbage", () => {
    expect(() => parseTime("not-a-time")).toThrow(UsageError);
    expect(() => parseTime("")).toThrow(UsageError);
  });
});
