import { capPayload, decodeBinary, sanitize, syncCountFields, truncateString } from "../src/output/bounded";

describe("bounded output", () => {
  it("truncates long strings with a marker", () => {
    const result = truncateString("abcdef", 3);
    expect(result).toContain("abc");
    expect(result).toContain("(truncated, 6 chars)");
  });

  it("decodes UTF-8 and base64-encodes binary payloads", () => {
    expect(decodeBinary(Buffer.from("hello")).text).toBe("hello");
    const binary = decodeBinary(Buffer.from([0xff, 0xfe, 0x00]));
    expect(binary.binary).toBe(true);
    expect(binary.text.startsWith("base64:")).toBe(true);
  });

  it("sanitizes nested values and depth", () => {
    const deep = { a: { b: { c: { d: { e: { f: { g: "too deep" } } } } } } };
    const result = sanitize(deep) as Record<string, unknown>;
    expect(JSON.stringify(result)).toContain("[object]");
  });

  it("reports sanitizer truncation and keeps count fields in sync", () => {
    const notes: string[] = [];
    const envelope = {
      count: 3,
      messages: [{ value: "x".repeat(5000) }, { value: "b" }, { value: "c" }],
    };
    const sanitized = sanitize(envelope, 0, notes) as Record<string, unknown>;
    expect(notes.some((note) => note.includes("truncated"))).toBe(true);
    syncCountFields(sanitized);
    expect(sanitized.count).toBe(3);

    const reduced: Record<string, unknown> = { count: 3, messages: [{ value: "x" }] };
    syncCountFields(reduced);
    expect(reduced.count).toBe(1);
  });

  it("drops trailing rows when a payload is too large", () => {
    const envelope = {
      messages: Array.from({ length: 100 }, (_, i) => ({ value: `row-${i}-${"x".repeat(100)}` })),
    };
    const result = capPayload(envelope, 1000);
    expect(result.truncated).toBe(true);
    expect(result.value.messages.length).toBeLessThan(100);
    expect(Buffer.byteLength(JSON.stringify(result.value))).toBeLessThanOrEqual(1000);
  });
});
