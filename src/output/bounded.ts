export const MAX_STRING_CHARS = 4000;
export const MAX_PAYLOAD_BYTES = 512 * 1024;
export const MAX_DEPTH = 6;

/** Never let a single Kafka field blow up an agent's context window. */
export function truncateString(value: string, maxChars = MAX_STRING_CHARS): string {
  const chars = Array.from(value);
  if (chars.length <= maxChars) return value;
  return `${chars.slice(0, maxChars).join("")}…(truncated, ${chars.length} chars)`;
}

/** Convert arbitrary values into JSON-safe, size-bounded output. */
export function sanitize(value: unknown, depth = 0, notes: string[] = []): unknown {
  if (value === null || value === undefined) return null;
  if (typeof value === "string") {
    const truncated = truncateString(value);
    if (truncated !== value) notes.push("string field truncated");
    return truncated;
  }
  if (typeof value === "number" || typeof value === "boolean") return value;
  if (value instanceof Buffer) {
    const decoded = decodeBinary(value).text;
    const text = truncateString(decoded);
    if (text !== decoded) notes.push("binary field truncated");
    return text;
  }

  if (depth >= MAX_DEPTH) {
    if (Array.isArray(value)) return `[array:${value.length}]`;
    if (typeof value === "object") return "[object]";
  }

  if (Array.isArray(value)) {
    if (value.length > 200) notes.push(`array truncated from ${value.length} to 200 rows`);
    return value.slice(0, 200).map((item) => sanitize(item, depth + 1, notes));
  }
  if (typeof value === "object") {
    const entries = Object.entries(value as Record<string, unknown>);
    if (entries.length > 100) notes.push(`object truncated from ${entries.length} to 100 keys`);
    const result: Record<string, unknown> = {};
    for (const [key, item] of entries.slice(0, 100)) {
      result[key] = sanitize(item, depth + 1, notes);
    }
    return result;
  }
  return truncateString(String(value));
}

/** Keep count fields honest after any truncation. */
export function syncCountFields(envelope: Record<string, unknown>): void {
  const pairs: Array<[string, string]> = [
    ["messages", "count"],
    ["topics", "topicCount"],
    ["groups", "groupCount"],
  ];
  for (const [arrayKey, countKey] of pairs) {
    const rows = envelope[arrayKey];
    if (Array.isArray(rows)) envelope[countKey] = rows.length;
  }
  const group = envelope.group;
  if (group && typeof group === "object") {
    const offsets = (group as Record<string, unknown>).offsets;
    if (Array.isArray(offsets)) envelope.offsetCount = offsets.length;
  }
  const produced = envelope.produced;
  if (Array.isArray(produced)) envelope.count = produced.length;
}

export interface DecodeResult {
  text: string;
  binary: boolean;
}

/** UTF-8 when round-trip safe, base64 otherwise. */
export function decodeBinary(buffer: Buffer | null | undefined): DecodeResult {
  if (!buffer) return { text: "", binary: false };
  const utf8 = buffer.toString("utf8");
  const roundTrip = Buffer.from(utf8, "utf8");
  if (roundTrip.equals(buffer)) return { text: utf8, binary: false };
  return { text: `base64:${buffer.toString("base64")}`, binary: true };
}

const ARRAY_FIELDS = ["messages", "topics", "groups", "offsets", "partitions", "checks", "logs"];

/**
 * Last-resort payload cap. Drops rows from the end of large arrays rather than
 * emitting a multi-megabyte JSON blob.
 */
export function capPayload<T extends Record<string, unknown>>(
  envelope: T,
  maxBytes = MAX_PAYLOAD_BYTES
): { value: T; truncated: boolean } {
  if (Buffer.byteLength(JSON.stringify(envelope) ?? "", "utf8") <= maxBytes) {
    return { value: envelope, truncated: false };
  }

  const value = { ...envelope } as Record<string, unknown>;
  for (const field of ARRAY_FIELDS) {
    const rows = value[field];
    if (!Array.isArray(rows) || rows.length === 0) continue;
    while (rows.length > 0) {
      rows.pop();
      if (Buffer.byteLength(JSON.stringify(value) ?? "", "utf8") <= maxBytes) {
        return { value: value as T, truncated: true };
      }
    }
  }

  return { value: value as T, truncated: true };
}
