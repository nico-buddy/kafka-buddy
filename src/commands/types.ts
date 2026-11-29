import type { ResolvedConfig } from "../config/config";
import type { KafkaGateway } from "../kafka-client";
import type { CheckRow } from "../output/envelope";

export type { CheckRow };

export interface CommandContext {
  config: ResolvedConfig;
  kafka: KafkaGateway;
}

export interface CommandResult {
  data: Record<string, unknown>;
  warnings?: string[];
  exitCode?: number;
  rowCount?: number;
  audit?: {
    topic?: string | null;
    group?: string | null;
  };
}
