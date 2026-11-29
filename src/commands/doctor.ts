import { describePermissions } from "../permissions";
import { describeError, errorCodeFor, EXIT_CODES, type ErrorCode } from "../errors";
import type { CheckRow, CommandContext, CommandResult } from "./types";

export async function runDoctorCommand(
  ctx: CommandContext,
  options: { topic?: string }
): Promise<CommandResult> {
  const checks: CheckRow[] = [];
  let exitCode = 0;
  let failureCode: ErrorCode | undefined;
  const recordFailure = (err: unknown): void => {
    const code = errorCodeFor(err);
    failureCode ??= code;
    exitCode = EXIT_CODES[code] || 1;
  };
  const profile = ctx.config.profile;

  checks.push({ check: "config", status: "ok", detail: ctx.config.configPath ?? "environment only" });
  checks.push({
    check: "brokers",
    status: "ok",
    detail: profile.brokers.join(", "),
  });
  checks.push({
    check: "security",
    status: profile.sasl ? "ok" : "warn",
    detail: profile.sasl
      ? `sasl=${profile.sasl.mechanism}, ssl=${profile.ssl}`
      : `no SASL configured, ssl=${profile.ssl}`,
  });
  checks.push({
    check: "permissions",
    status: profile.permissions.mode === "readonly" ? "ok" : "warn",
    detail: describePermissions(profile.permissions),
  });
  checks.push({
    check: "output",
    status: "ok",
    detail: `format=${ctx.config.output.format}, maxColWidth=${ctx.config.output.maxColWidth}`,
  });

  try {
    const cluster = await ctx.kafka.describeCluster();
    checks.push({
      check: "connection",
      status: "ok",
      detail: `connected to ${cluster.brokers.length} broker(s), clusterId=${cluster.clusterId}`,
    });
  } catch (err) {
    checks.push({ check: "connection", status: "fail", detail: describeError(err) });
    recordFailure(err);
  }

  if (options.topic) {
    try {
      const topic = await ctx.kafka.describeTopic(options.topic, false);
      checks.push({
        check: "topic",
        status: "ok",
        detail: `${topic.name}: ${topic.partitions} partition(s)`,
      });
    } catch (err) {
      checks.push({ check: "topic", status: "fail", detail: describeError(err) });
      recordFailure(err);
    }
  }

  return {
    data: {
      healthy: exitCode === 0,
      checks,
      ...(failureCode ? { code: failureCode } : {}),
    },
    warnings: checks.filter((check) => check.status !== "ok").map((check) => `${check.check}: ${check.detail}`),
    exitCode,
  };
}
