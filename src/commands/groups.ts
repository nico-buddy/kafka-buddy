import type { CommandContext, CommandResult } from "./types";

export async function runGroupsCommand(
  ctx: CommandContext,
  options: { grep?: RegExp; limit?: number }
): Promise<CommandResult> {
  const groups = await ctx.kafka.listGroups({ grep: options.grep, limit: options.limit });
  return {
    data: { groups, groupCount: groups.length },
    rowCount: groups.length,
  };
}
