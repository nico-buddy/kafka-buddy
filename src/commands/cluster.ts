import type { CommandContext, CommandResult } from "./types";

export async function runClusterCommand(ctx: CommandContext): Promise<CommandResult> {
  const cluster = await ctx.kafka.describeCluster();
  return {
    data: { cluster, brokerCount: cluster.brokers.length },
    rowCount: cluster.brokers.length,
  };
}
