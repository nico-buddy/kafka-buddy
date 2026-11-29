import { getConfigPath, removeProfile } from "../config/edit";
import type { LoadConfigOptions } from "../config/config";
import { UsageError } from "../errors";

export interface ConfigCommandOptions extends LoadConfigOptions {
  configPath?: string;
  args: string[];
}

export function runConfigCommand(options: ConfigCommandOptions): { data: Record<string, unknown>; message: string } {
  const action = options.args[0];
  if (!action) throw new UsageError("Usage: kafkab config <path|remove-profile> ...");

  if (action === "path") {
    const result = getConfigPath({ configPath: options.configPath, env: options.env, cwd: options.cwd, homeDir: options.homeDir, platform: options.platform });
    return {
      data: { ...result },
      message: result.path ? `${result.path}${result.exists ? "" : " (not found)"}` : "(no config file found)",
    };
  }

  if (action === "remove-profile") {
    const name = options.args[1];
    if (!name) throw new UsageError("Usage: kafkab config remove-profile <name>");
    const found = getConfigPath({ configPath: options.configPath, env: options.env, cwd: options.cwd, homeDir: options.homeDir, platform: options.platform });
    if (!found.path || !found.exists) throw new UsageError(`Config file not found: ${found.path ?? "(none)"}`);
    const result = removeProfile(found.path, name);
    return {
      data: { ...result },
      message: result.removed
        ? `Removed profile "${name}". Remaining: ${result.profiles.join(", ") || "(none)"}`
        : `Profile "${name}" was not present. Remaining: ${result.profiles.join(", ") || "(none)"}`,
    };
  }

  throw new UsageError(`Unknown config action "${action}"`);
}
