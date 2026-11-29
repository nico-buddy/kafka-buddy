import { appendFile, mkdir } from "node:fs/promises";
import path from "node:path";

export interface AuditEntry {
  ts: string;
  profile: string;
  command: string;
  operation?: string;
  topic?: string | null;
  group?: string | null;
  ok: boolean;
  code?: string;
  rowCount?: number;
  durationMs: number;
}

/** Auditing must never break an otherwise completed command. */
export async function writeAuditLog(logPath: string, entry: AuditEntry): Promise<string | null> {
  try {
    await mkdir(path.dirname(logPath), { recursive: true });
    await appendFile(logPath, `${JSON.stringify(entry)}\n`, "utf8");
    return null;
  } catch (err) {
    return `Failed to write audit log ${logPath}: ${err instanceof Error ? err.message : String(err)}`;
  }
}
