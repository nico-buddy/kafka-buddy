import type { CommandContext, CommandResult } from "./types";
import type { FetchMessagesRequest } from "../kafka-client";

export interface MessagesOptions extends FetchMessagesRequest {
  readFrom: string;
}

export async function runMessagesCommand(
  ctx: CommandContext,
  options: MessagesOptions
): Promise<CommandResult> {
  const result = await ctx.kafka.fetchMessages({
    topic: options.topic,
    partition: options.partition,
    limit: options.limit,
    timeoutMs: options.timeoutMs,
    fromBeginning: options.fromBeginning,
    offset: options.offset,
    since: options.since,
    grep: options.grep,
  });

  return {
    data: {
      topicName: options.topic,
      readFrom: options.readFrom,
      timeoutMs: options.timeoutMs,
      count: result.rows.length,
      timedOut: result.timedOut,
      messages: result.rows,
    },
    rowCount: result.rows.length,
    warnings: result.timedOut
      ? [`Timed out after ${options.timeoutMs}ms with ${result.rows.length} message(s); no offsets were committed.`]
      : undefined,
    audit: { topic: options.topic },
  };
}
