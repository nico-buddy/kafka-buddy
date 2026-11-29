export type ErrorCode =
  | "USAGE"
  | "CONFIG"
  | "PERMISSION"
  | "AUTH"
  | "KAFKA"
  | "TIMEOUT"
  | "CONNECTION"
  | "UNKNOWN";

export const EXIT_CODES: Record<ErrorCode, number> = {
  USAGE: 2,
  CONFIG: 2,
  PERMISSION: 3,
  AUTH: 1,
  KAFKA: 1,
  TIMEOUT: 4,
  CONNECTION: 4,
  UNKNOWN: 1,
};

export class KafkaBuddyError extends Error {
  constructor(
    public readonly code: ErrorCode,
    message: string,
    public readonly detail?: Record<string, unknown>
  ) {
    super(message);
    this.name = "KafkaBuddyError";
  }
}

export class UsageError extends KafkaBuddyError {
  constructor(message: string) {
    super("USAGE", message);
    this.name = "UsageError";
  }
}

export class ConfigError extends KafkaBuddyError {
  constructor(message: string, detail?: Record<string, unknown>) {
    super("CONFIG", message, detail);
    this.name = "ConfigError";
  }
}

export class PermissionError extends KafkaBuddyError {
  constructor(message: string, detail?: Record<string, unknown>) {
    super("PERMISSION", message, detail);
    this.name = "PermissionError";
  }
}

export class AuthError extends KafkaBuddyError {
  constructor(message: string) {
    super("AUTH", message);
    this.name = "AuthError";
  }
}

/** Error returned by the broker / KafkaJS that is neither auth nor transport. */
export class KafkaError extends KafkaBuddyError {
  constructor(message: string) {
    super("KAFKA", message);
    this.name = "KafkaError";
  }
}

export function describeError(err: unknown): string {
  if (err instanceof Error && err.message) return err.message;
  if (err && typeof err === "object") {
    const value = err as { message?: unknown; code?: unknown };
    if (typeof value.message === "string" && value.message) return value.message;
    if (typeof value.code === "string" && value.code) return value.code;
  }
  return String(err);
}

/** Translate an arbitrary thrown value into a stable envelope code. */
export function errorCodeFor(err: unknown): ErrorCode {
  if (err instanceof KafkaBuddyError) return err.code;

  if (err && typeof err === "object") {
    const value = err as { name?: unknown; code?: unknown; message?: unknown };
    const name = typeof value.name === "string" ? value.name : "";
    const code = typeof value.code === "string" ? value.code : "";
    const message = typeof value.message === "string" ? value.message : "";

    if (/KafkaJSSASLAuthenticationError|KafkaJSAclError/.test(name)) return "AUTH";
    // KafkaJS wraps transport failures in KafkaJSNumberOfRetriesExceeded, so
    // inspect the message before falling back to the error name.
    if (
      /KafkaJSConnection|KafkaJSBrokerNotFound/.test(name) ||
      /ECONN|ENOTFOUND|EHOSTUNREACH|EAI_AGAIN|Connection error|connect E/i.test(message) ||
      /^(ECONN|ENOTFOUND|EHOSTUNREACH|ETIMEDOUT|EAI_AGAIN)/.test(code)
    ) {
      return "CONNECTION";
    }
    if (/KafkaJSTimeout|Timeout/.test(name) || /timed?\s*out/i.test(message)) return "TIMEOUT";
    if (name.startsWith("KafkaJS") || code.startsWith("KafkaJS")) return "KAFKA";
  }

  return "UNKNOWN";
}

export function exitCodeFor(err: unknown): number {
  return EXIT_CODES[errorCodeFor(err)];
}
