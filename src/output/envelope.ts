import type { OutputFormat } from "../config/config";

export interface CheckRow {
  check: string;
  status: "ok" | "warn" | "fail";
  detail: string;
}

export interface SuccessEnvelope {
  ok: boolean;
  command: string;
  profile: string;
  [key: string]: unknown;
}

export interface ErrorEnvelope {
  ok: false;
  command: string;
  code: string;
  reason: string;
  durationMs: number;
}

export type ResolvedFormat = Exclude<OutputFormat, "auto">;

export function resolveFormat(requested: OutputFormat, stdoutIsTTY: boolean): ResolvedFormat {
  return requested === "auto" ? (stdoutIsTTY ? "table" : "json") : requested;
}
