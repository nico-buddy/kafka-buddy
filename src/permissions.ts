import { ConfigError, PermissionError } from "./errors";

export type Access = "read" | "write";
export type AccessMode = "readonly" | "readwrite";

export interface OperationRef {
  id: string;
  access: Access;
}

export interface ResolvedPermissions {
  mode: AccessMode;
  allow: string[];
  deny: string[];
  configured: boolean;
}

export const DEFAULT_PERMISSIONS: ResolvedPermissions = {
  mode: "readonly",
  allow: [],
  deny: [],
  configured: false,
};

/** All operations the CLI can perform. Keep ids stable for profile allow/deny lists. */
export const OPERATIONS: Record<string, OperationRef> = {
  cluster: { id: "cluster.describe", access: "read" },
  topics: { id: "topics.list", access: "read" },
  topic: { id: "topic.describe", access: "read" },
  groups: { id: "groups.list", access: "read" },
  group: { id: "group.describe", access: "read" },
  messages: { id: "messages.read", access: "read" },
  doctor: { id: "doctor.run", access: "read" },
  produce: { id: "produce.send", access: "write" },
};

const ACCESS_MODES: readonly AccessMode[] = ["readonly", "readwrite"];
const PATTERN_RE = /^[A-Za-z0-9_*.:-]+$/;

function parsePatternList(value: unknown, field: string): string[] {
  if (value === undefined) return [];
  if (!Array.isArray(value)) {
    throw new ConfigError(`${field} must be an array of strings`);
  }
  return value.map((item, index) => {
    if (typeof item !== "string" || item.trim() === "") {
      throw new ConfigError(`${field}[${index}] must be a non-empty string`);
    }
    const pattern = item.trim().toLowerCase();
    if (!PATTERN_RE.test(pattern)) {
      throw new ConfigError(`${field}[${index}] is not a valid pattern: ${pattern}`);
    }
    return pattern;
  });
}

export function parsePermissions(value: unknown, field = "permissions"): ResolvedPermissions {
  if (value === undefined) return { ...DEFAULT_PERMISSIONS, allow: [], deny: [] };
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new ConfigError(`${field} must be an object`);
  }

  const raw = value as { mode?: unknown; allow?: unknown; deny?: unknown };
  let mode: AccessMode = "readonly";
  if (raw.mode !== undefined) {
    if (typeof raw.mode !== "string" || !ACCESS_MODES.includes(raw.mode as AccessMode)) {
      throw new ConfigError(`${field}.mode must be readonly or readwrite`);
    }
    mode = raw.mode as AccessMode;
  }

  return {
    mode,
    allow: parsePatternList(raw.allow, `${field}.allow`),
    deny: parsePatternList(raw.deny, `${field}.deny`),
    configured: true,
  };
}

export function matchesPermissionPattern(pattern: string, operation: OperationRef): boolean {
  const normalized = pattern.trim().toLowerCase();
  if (normalized === "*") return true;
  if (normalized === "read" || normalized === "read:*") return operation.access === "read";
  if (normalized === "write" || normalized === "write:*") return operation.access === "write";
  if (normalized === `${operation.access}.*` || normalized === `${operation.access}:*`) {
    return true;
  }
  if (normalized.endsWith(".*") || normalized.endsWith(":*")) {
    const prefix = normalized.slice(0, -2);
    return operation.id.startsWith(`${prefix}.`);
  }
  return normalized === operation.id;
}

/** Checked before any connection or request is made. */
export function assertPermission(
  permissions: ResolvedPermissions,
  operation: OperationRef,
  profileName: string
): void {
  if (permissions.deny.some((pattern) => matchesPermissionPattern(pattern, operation))) {
    throw new PermissionError(`profile "${profileName}" denies operation ${operation.id} (permissions.deny)`, {
      operation: operation.id,
      access: operation.access,
      policy: "deny",
    });
  }

  if (permissions.mode === "readonly" && operation.access === "write") {
    throw new PermissionError(
      `profile "${profileName}" is readonly; write operation ${operation.id} is blocked. ` +
        `Set profiles.${profileName}.permissions.mode = "readwrite" to allow writes.`,
      { operation: operation.id, access: operation.access, policy: "readonly" }
    );
  }

  if (
    permissions.allow.length > 0 &&
    !permissions.allow.some((pattern) => matchesPermissionPattern(pattern, operation))
  ) {
    throw new PermissionError(
      `profile "${profileName}" permissions.allow does not include ${operation.id}`,
      { operation: operation.id, access: operation.access, policy: "allow" }
    );
  }
}

export function describePermissions(permissions: ResolvedPermissions): string {
  const parts: string[] = [permissions.mode];
  if (permissions.allow.length > 0) parts.push(`allow=${permissions.allow.join(",")}`);
  if (permissions.deny.length > 0) parts.push(`deny=${permissions.deny.join(",")}`);
  return parts.join(" ");
}
