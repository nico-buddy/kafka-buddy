import { listProfileSummaries, resolveConfigPath, type LoadConfigOptions } from "../config/config";
import { UsageError } from "../errors";

export interface ProfileCommandOptions extends LoadConfigOptions {
  configPath?: string;
  args: string[];
}

export function runProfileCommand(options: ProfileCommandOptions): { data: Record<string, unknown>; message: string } {
  if (options.args.length === 0 || options.args[0] !== "list") {
    throw new UsageError("Usage: kafkab profile list");
  }
  const configPath = resolveConfigPath({
    configPath: options.configPath,
    env: options.env,
    cwd: options.cwd,
    homeDir: options.homeDir,
    platform: options.platform,
  });
  const profiles = listProfileSummaries(configPath);
  return {
    data: { profiles, configPath },
    message:
      profiles.length === 0
        ? "(no profiles configured)"
        : profiles
            .map((p) => `${p.name}\t${p.brokers.join(",")}\t${p.permissions}`)
            .join("\n"),
  };
}
