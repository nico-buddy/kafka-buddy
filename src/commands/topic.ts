import type { CommandContext, CommandResult } from "./types";

export async function runTopicCommand(
  ctx: CommandContext,
  options: { name: string }
): Promise<CommandResult> {
  const warnings: string[] = [];
  let topic;
  try {
    topic = await ctx.kafka.describeTopic(options.name, true);
  } catch (err) {
    // Config describe is often ACL-restricted; metadata is still useful.
    topic = await ctx.kafka.describeTopic(options.name, false);
    warnings.push("Topic configs could not be read (check DescribeConfigs permission).");
  }

  return {
    data: { topic },
    warnings,
    audit: { topic: options.name },
  };
}
