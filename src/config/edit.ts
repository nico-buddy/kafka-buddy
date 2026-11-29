import fs from "node:fs";
import path from "node:path";
import { ConfigError } from "../errors";
import { listProfileSummaries, resolveConfigPath, type ProfileSummary } from "./config";

export interface ConfigPathResult {
  path: string | null;
  exists: boolean;
}

export function getConfigPath(options: Parameters<typeof resolveConfigPath>[0] = {}): ConfigPathResult {
  const configPath = resolveConfigPath(options);
  return { path: configPath, exists: configPath !== null && fs.existsSync(configPath) };
}

export interface RemoveProfileResult {
  path: string;
  profile: string;
  removed: boolean;
  profiles: string[];
}

export function removeProfile(configPath: string, profile: string): RemoveProfileResult {
  let parsed: Record<string, unknown>;
  try {
    parsed = JSON.parse(fs.readFileSync(configPath, "utf8")) as Record<string, unknown>;
  } catch (err) {
    throw new ConfigError(
      `Failed to parse ${configPath}: ${err instanceof Error ? err.message : String(err)}`
    );
  }

  const profiles = parsed.profiles;
  if (profiles === undefined || profiles === null || typeof profiles !== "object" || Array.isArray(profiles)) {
    throw new ConfigError(`Config file ${configPath} has no profiles object`);
  }

  const entries = profiles as Record<string, unknown>;
  const removed = Object.prototype.hasOwnProperty.call(entries, profile);
  if (removed) delete entries[profile];
  if (parsed.defaultProfile === profile) delete parsed.defaultProfile;

  const tmp = `${configPath}.tmp-${process.pid}-${Date.now()}`;
  fs.writeFileSync(tmp, `${JSON.stringify(parsed, null, 2)}\n`, "utf8");
  fs.renameSync(tmp, configPath);

  return {
    path: configPath,
    profile,
    removed,
    profiles: Object.keys(entries),
  };
}

export function readProfilesForList(configPath: string | null): ProfileSummary[] {
  return listProfileSummaries(configPath);
}
