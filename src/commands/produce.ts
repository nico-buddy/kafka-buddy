import type { CommandContext, CommandResult } from "./types";

export interface ProduceOptions {
  topic: string;
  key: string | null;
  value: string | null;
  partition?: number;
  headers: Record<string, string>;
}

export async function runProduceCommand(
  ctx: CommandContext,
  options: ProduceOptions
): Promise<CommandResult> {
  const produced = await ctx.kafka.sendMessage(options);
  return {
    data: { topicName: options.topic, produced, count: produced.length },
    rowCount: produced.length,
    audit: { topic: options.topic },
  };
}
