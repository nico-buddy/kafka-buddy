import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { ConfigError } from "../errors";
import { parsePermissions, type ResolvedPermissions } from "../permissions";

export type OutputFormat = "auto" | "table" | "json";
export const OUTPUT_FORMATS: readonly OutputFormat[] = ["auto", "table", "json"];

export interface OutputSettings {
  format: OutputFormat;
  maxColWidth: number;
}

export interface AuditSettings {
  enabled: boolean;
  path: string | null;
}

export interface ResolvedSasl {
  mechanism: "plain" | "scram-sha-256" | "scram-sha-512";
  username: string;
  password: string;
}

export interface ResolvedProfile {
  name: string;
  brokers: string[];
  clientId: string;
  ssl: boolean;
  sslCa: string | null;
  sasl: ResolvedSasl | null;
  timeout: number;
  defaultLimit: number;
  permissions: ResolvedPermissions;
}

export interface ResolvedConfig {
  profile: ResolvedProfile;
  output: OutputSettings;
  audit: AuditSettings;
  configPath: string | null;
}

export interface ConfigOverrides {
  configPath?: string;
  profile?: string;
  format?: OutputFormat;
  auditLog?: string;
}

export interface LoadConfigOptions {
  env?: NodeJS.ProcessEnv;
  cwd?: string;
  homeDir?: string;
  platform?: NodeJS.Platform;
  /** Most commands require --profile; config/profile helpers do not. */
  requireExplicitProfile?: boolean;
}

interface SaslFile {
  mechanism?: unknown;
  username?: unknown;
  password?: unknown;
  usernameEnv?: unknown;
  passwordEnv?: unknown;
}

interface ProfileFile {
  brokers?: unknown;
  clientId?: unknown;
  ssl?: unknown;
  sslCaFile?: unknown;
  sasl?: unknown;
  timeout?: unknown;
  defaultLimit?: unknown;
  permissions?: unknown;
}

interface ConfigFile {
  defaultProfile?: unknown;
  profiles?: unknown;
  output?: unknown;
  audit?: unknown;
}

export interface ProfileSummary {
  name: string;
  brokers: string[];
  clientId: string;
  ssl: boolean;
  saslMechanism: string | null;
  defaultLimit: number | null;
  permissions: string;
}

const DEFAULT_CLIENT_ID = "kafkab";
const DEFAULT_TIMEOUT = 10000;
const DEFAULT_LIMIT = 20;
const MECHANISMS = ["plain", "scram-sha-256", "scram-sha-512"];

export function loadConfig(
  overrides: ConfigOverrides = {},
  options: LoadConfigOptions = {}
): ResolvedConfig {
  const env = options.env ?? process.env;
  const cwd = options.cwd ?? process.cwd();
  const homeDir = options.homeDir ?? os.homedir();
  const platform = options.platform ?? process.platform;

  const configPath = resolveConfigPath({ configPath: overrides.configPath, env, cwd, homeDir, platform });
  const file = configPath ? readConfigFile(configPath) : {};
  const output = resolveOutputSettings(file, env, overrides);
  const configDir = configPath ? path.dirname(configPath) : cwd;
  const audit = resolveAuditSettings(file, env, overrides, configDir, cwd);
  const profile = resolveProfile(file, overrides, env, options.requireExplicitProfile ?? false, configDir);

  return { profile, output, audit, configPath };
}

export function resolveConfigPath(options: Omit<LoadConfigOptions, "requireExplicitProfile"> & {
  configPath?: string;
} = {}): string | null {
  const env = options.env ?? process.env;
  const cwd = options.cwd ?? process.cwd();
  const homeDir = options.homeDir ?? os.homedir();
  const platform = options.platform ?? process.platform;
  // 打包后 __dirname = <pkg>/dist，tsc 下 = <repo>/dist；上一级才是包/仓库根。
  const toolDir = path.resolve(__dirname, "..");

  if (options.configPath) {
    const resolved = path.resolve(cwd, options.configPath);
    if (!fs.existsSync(resolved)) throw new ConfigError(`Config file not found: ${resolved}`);
    return resolved;
  }

  if (env.KAFKAB_CONFIG) {
    const resolved = path.resolve(cwd, env.KAFKAB_CONFIG);
    if (!fs.existsSync(resolved)) {
      throw new ConfigError(`Config file from KAFKAB_CONFIG not found: ${resolved}`);
    }
    return resolved;
  }

  const local = path.join(cwd, "kafkab.config.json");
  if (fs.existsSync(local)) return local;

  const toolConfig = path.join(toolDir, "kafkab.config.json");
  if (fs.existsSync(toolConfig)) return toolConfig;

  const userConfig =
    platform === "win32"
      ? path.join(env.APPDATA ?? path.join(homeDir, "AppData", "Roaming"), "kafkab", "config.json")
      : path.join(env.XDG_CONFIG_HOME ?? path.join(homeDir, ".config"), "kafkab", "config.json");

  return fs.existsSync(userConfig) ? userConfig : null;
}

function readConfigFile(filePath: string): ConfigFile {
  let parsed: unknown;
  try {
    parsed = JSON.parse(fs.readFileSync(filePath, "utf8"));
  } catch (err) {
    throw new ConfigError(
      `Failed to parse config file ${filePath}: ${err instanceof Error ? err.message : String(err)}`
    );
  }
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new ConfigError(`Config file ${filePath} must contain a single JSON object`);
  }
  return parsed as ConfigFile;
}

function resolveProfile(
  file: ConfigFile,
  overrides: ConfigOverrides,
  env: NodeJS.ProcessEnv,
  requireExplicitProfile: boolean,
  configDir: string
): ResolvedProfile {
  const profiles = asObject(file.profiles, "profiles") ?? {};
  const hasProfiles = Object.keys(profiles).length > 0;
  const explicit = overrides.profile ?? envString(env, "KAFKAB_PROFILE");

  if (hasProfiles && requireExplicitProfile && !explicit) {
    throw new ConfigError(
      `No profile specified. Use --profile <name> or KAFKAB_PROFILE. ` +
        `Available: ${Object.keys(profiles).join(", ")}. Run "kafkab profile list" for details.`
    );
  }
  if (hasProfiles && explicit !== undefined && profiles[explicit] === undefined) {
    throw new ConfigError(
      `Unknown profile "${explicit}". Available: ${Object.keys(profiles).join(", ")}. ` +
        `Run "kafkab profile list" for details.`
    );
  }

  const requested =
    explicit ?? (typeof file.defaultProfile === "string" ? file.defaultProfile : undefined);
  const name = requested ?? (hasProfiles ? Object.keys(profiles)[0] : "default");

  const entry = hasProfiles ? profiles[name] : undefined;
  if (entry !== undefined && (entry === null || typeof entry !== "object" || Array.isArray(entry))) {
    throw new ConfigError(`Profile "${name}" must be an object`);
  }
  const raw = (entry ?? {}) as ProfileFile;

  const brokerEnv = envString(env, "KAFKAB_BROKERS");
  const brokers =
    brokerEnv !== undefined
      ? brokerEnv.split(",").map((b) => b.trim()).filter(Boolean)
      : asStringArray(raw.brokers, `profiles.${name}.brokers`);
  if (brokers.length === 0) {
    throw new ConfigError(
      `Missing brokers. Set profiles.${name}.brokers or KAFKAB_BROKERS (comma-separated).`
    );
  }

  const clientId =
    envString(env, "KAFKAB_CLIENT_ID") ??
    asString(raw.clientId, `profiles.${name}.clientId`) ??
    DEFAULT_CLIENT_ID;

  const sslRaw = raw.ssl ?? false;
  if (typeof sslRaw !== "boolean") throw new ConfigError(`profiles.${name}.ssl must be a boolean`);
  const sslCaFile = asString(raw.sslCaFile, `profiles.${name}.sslCaFile`);
  let sslCa: string | null = null;
  if (sslCaFile) {
    const caPath = path.isAbsolute(sslCaFile) ? sslCaFile : path.resolve(configDir, sslCaFile);
    try {
      sslCa = fs.readFileSync(caPath, "utf8");
    } catch (err) {
      throw new ConfigError(`Failed to read profiles.${name}.sslCaFile: ${err instanceof Error ? err.message : String(err)}`);
    }
  }

  const timeout = toInteger(
    env.KAFKAB_TIMEOUT ?? raw.timeout ?? DEFAULT_TIMEOUT,
    `profiles.${name}.timeout`
  );
  if (timeout < 100 || timeout > 300000) {
    throw new ConfigError(`profiles.${name}.timeout must be between 100 and 300000 ms`);
  }

  const defaultLimit = toInteger(
    raw.defaultLimit ?? DEFAULT_LIMIT,
    `profiles.${name}.defaultLimit`
  );
  if (defaultLimit < 1 || defaultLimit > 1000) {
    throw new ConfigError(`profiles.${name}.defaultLimit must be between 1 and 1000`);
  }

  return {
    name,
    brokers,
    clientId,
    ssl: sslRaw,
    sslCa,
    sasl: resolveSasl(raw.sasl, env, name),
    timeout,
    defaultLimit,
    permissions: parsePermissions(raw.permissions, `profiles.${name}.permissions`),
  };
}

function resolveSasl(
  value: unknown,
  env: NodeJS.ProcessEnv,
  profileName: string
): ResolvedSasl | null {
  if (value === undefined || value === null) {
    const globalUser = envString(env, "KAFKAB_SASL_USERNAME");
    const globalPassword = envString(env, "KAFKAB_SASL_PASSWORD");
    if (!globalUser && !globalPassword) return null;
    if (!globalUser || !globalPassword) {
      throw new ConfigError(
        "KAFKAB_SASL_USERNAME and KAFKAB_SASL_PASSWORD must be set together"
      );
    }
    return {
      mechanism: "plain",
      username: globalUser,
      password: globalPassword,
    };
  }
  if (typeof value !== "object" || Array.isArray(value)) {
    throw new ConfigError(`profiles.${profileName}.sasl must be an object`);
  }
  const raw = value as SaslFile;
  const mechanism = asString(raw.mechanism, `profiles.${profileName}.sasl.mechanism`) ?? "plain";
  if (!MECHANISMS.includes(mechanism)) {
    throw new ConfigError(
      `profiles.${profileName}.sasl.mechanism must be one of: ${MECHANISMS.join(", ")}`
    );
  }

  const usernameEnv = asString(raw.usernameEnv, `profiles.${profileName}.sasl.usernameEnv`);
  const passwordEnv = asString(raw.passwordEnv, `profiles.${profileName}.sasl.passwordEnv`);
  if (usernameEnv && !env[usernameEnv]) {
    throw new ConfigError(`Environment variable ${usernameEnv} referenced by profile "${profileName}" is not set`);
  }
  if (passwordEnv && !env[passwordEnv]) {
    throw new ConfigError(`Environment variable ${passwordEnv} referenced by profile "${profileName}" is not set`);
  }

  const username =
    (usernameEnv ? env[usernameEnv] : undefined) ??
    envString(env, "KAFKAB_SASL_USERNAME") ??
    asString(raw.username, `profiles.${profileName}.sasl.username`) ??
    "";
  const password =
    (passwordEnv ? env[passwordEnv] : undefined) ??
    envString(env, "KAFKAB_SASL_PASSWORD") ??
    asString(raw.password, `profiles.${profileName}.sasl.password`) ??
    "";

  if (!username || !password) {
    throw new ConfigError(
      `Profile "${profileName}" has SASL configured but username or password is missing`
    );
  }

  return {
    mechanism: mechanism as ResolvedSasl["mechanism"],
    username,
    password,
  };
}

function resolveOutputSettings(
  file: ConfigFile,
  env: NodeJS.ProcessEnv,
  overrides: ConfigOverrides
): OutputSettings {
  const output = asObject(file.output, "output") ?? {};
  const rawFormat = overrides.format ?? envString(env, "KAFKAB_FORMAT") ?? output.format ?? "auto";
  if (typeof rawFormat !== "string" || !OUTPUT_FORMATS.includes(rawFormat as OutputFormat)) {
    throw new ConfigError(`output.format must be one of: ${OUTPUT_FORMATS.join(", ")}`);
  }
  const maxColWidth = toInteger(
    env.KAFKAB_MAX_COL_WIDTH ?? output.maxColWidth ?? 60,
    "output.maxColWidth"
  );
  if (maxColWidth < 4) throw new ConfigError("output.maxColWidth must be >= 4");
  return { format: rawFormat as OutputFormat, maxColWidth };
}

function resolveAuditSettings(
  file: ConfigFile,
  env: NodeJS.ProcessEnv,
  overrides: ConfigOverrides,
  configDir: string,
  cwd: string
): AuditSettings {
  const audit = asObject(file.audit, "audit") ?? {};
  const overridePath = overrides.auditLog ?? envString(env, "KAFKAB_AUDIT_LOG");
  const configuredPath = asString(audit.path, "audit.path") ?? null;

  let logPath: string | null = null;
  if (overridePath) {
    logPath = path.resolve(cwd, overridePath);
  } else if (configuredPath) {
    logPath = path.isAbsolute(configuredPath) ? configuredPath : path.resolve(configDir, configuredPath);
  }

  if (audit.enabled !== undefined && typeof audit.enabled !== "boolean") {
    throw new ConfigError("audit.enabled must be a boolean");
  }
  if (audit.enabled === true && !logPath) {
    throw new ConfigError("audit.enabled is true but audit.path is not set");
  }

  const enabled = overridePath
    ? true
    : audit.enabled === false
      ? false
      : Boolean(logPath);

  return { enabled: enabled && Boolean(logPath), path: logPath };
}

/** Summaries never include credentials or env values. */
export function listProfileSummaries(configPath: string | null): ProfileSummary[] {
  if (!configPath) return [];
  const file = readConfigFile(configPath);
  const profiles = asObject(file.profiles, "profiles") ?? {};
  return Object.entries(profiles).map(([name, value]) => {
    const raw = (value ?? {}) as ProfileFile;
    const sasl = raw.sasl as SaslFile | undefined;
    const permissions = parsePermissions(raw.permissions, `profiles.${name}.permissions`);
    return {
      name,
      brokers: Array.isArray(raw.brokers) ? raw.brokers.filter((b): b is string => typeof b === "string") : [],
      clientId: typeof raw.clientId === "string" ? raw.clientId : DEFAULT_CLIENT_ID,
      ssl: raw.ssl === true,
      saslMechanism: sasl && typeof sasl.mechanism === "string" ? sasl.mechanism : sasl ? "plain" : null,
      defaultLimit: typeof raw.defaultLimit === "number" ? raw.defaultLimit : null,
      permissions: describeShortPermissions(permissions),
    };
  });
}

function describeShortPermissions(permissions: ResolvedPermissions): string {
  const parts: string[] = [permissions.mode];
  if (permissions.allow.length > 0) parts.push(`allow=${permissions.allow.join(",")}`);
  if (permissions.deny.length > 0) parts.push(`deny=${permissions.deny.join(",")}`);
  return parts.join(" ");
}

function envString(env: NodeJS.ProcessEnv, key: string): string | undefined {
  const value = env[key];
  return value === undefined || value === "" ? undefined : value;
}

function asObject(value: unknown, field: string): Record<string, unknown> | undefined {
  if (value === undefined) return undefined;
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new ConfigError(`${field} must be an object`);
  }
  return value as Record<string, unknown>;
}

function asString(value: unknown, field: string): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "string") throw new ConfigError(`${field} must be a string`);
  return value;
}

function asStringArray(value: unknown, field: string): string[] {
  if (value === undefined) return [];
  if (!Array.isArray(value) || value.some((v) => typeof v !== "string" || v.trim() === "")) {
    throw new ConfigError(`${field} must be an array of non-empty strings`);
  }
  return value as string[];
}

function toInteger(value: unknown, field: string): number {
  const parsed =
    typeof value === "number" ? value : typeof value === "string" ? Number(value) : NaN;
  if (!Number.isInteger(parsed)) {
    throw new ConfigError(`${field} must be an integer (got ${JSON.stringify(value)})`);
  }
  return parsed;
}
