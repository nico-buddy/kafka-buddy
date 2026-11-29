import type { CommandContext, CommandResult } from "./types";

export async function runGroupCommand(
  ctx: CommandContext,
  options: { groupId: string; topic?: string }
): Promise<CommandResult> {
  const group = await ctx.kafka.describeGroup(options.groupId, options.topic);
  return {
    data: { group, offsetCount: group.offsets.length },
    warnings: group.warnings,
    rowCount: group.offsets.length,
    audit: { group: options.groupId, topic: options.topic ?? null },
  };
}
