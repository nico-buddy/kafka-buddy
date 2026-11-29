import { UsageError } from "../errors";
import type { CommandContext, CommandResult } from "./types";

export function compilePattern(value: string | undefined, flag: string): RegExp | undefined {
  if (value === undefined) return undefined;
  try {
    return new RegExp(value);
  } catch (err) {
    throw new UsageError(`${flag} is not a valid regular expression: ${err instanceof Error ? err.message : String(err)}`);
  }
}

export async function runTopicsCommand(
  ctx: CommandContext,
  options: { grep?: RegExp; limit?: number }
): Promise<CommandResult> {
  const topics = await ctx.kafka.listTopics({ grep: options.grep, limit: options.limit });
  return {
    data: { topics, topicCount: topics.length },
    rowCount: topics.length,
  };
}
