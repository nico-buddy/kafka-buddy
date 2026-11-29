import { randomUUID } from "node:crypto";
import {
  ConfigResourceTypes,
  Kafka,
  logLevel,
  type Admin,
  type Consumer,
  type KafkaMessage,
  type Producer,
} from "kafkajs";
import type { ResolvedProfile } from "./config/config";
import { decodeBinary } from "./output/bounded";
import { KafkaError, UsageError } from "./errors";

export interface TopicInfo {
  name: string;
  partitions: number;
  replicationFactor: number;
  underReplicatedPartitions: number;
}

export interface PartitionInfo {
  partition: number;
  leader: number;
  replicas: number[];
  isr: number[];
  offlineReplicas: number[];
}

export interface TopicDetail extends TopicInfo {
  partitionDetails: PartitionInfo[];
  configs: Record<string, string>;
}

export interface GroupInfo {
  groupId: string;
  state: string;
  protocolType: string;
  members: number;
}

export interface GroupMemberInfo {
  memberId: string;
  clientId: string;
  clientHost: string;
  assignment: string[];
}

export interface GroupOffsetRow {
  topic: string;
  partition: number;
  currentOffset: string | null;
  logEndOffset: string;
  lag: number | null;
}

export interface GroupDetail {
  groupId: string;
  state: string;
  protocol: string;
  protocolType: string;
  members: GroupMemberInfo[];
  offsets: GroupOffsetRow[];
  warnings: string[];
}

export interface ClusterInfo {
  clusterId: string;
  controller: number | null;
  brokers: Array<{ nodeId: number; host: string; port: number }>;
}

export interface MessageRow {
  partition: number;
  offset: string;
  timestamp: string | null;
  key: string | null;
  value: string | null;
  binaryKey: boolean;
  binaryValue: boolean;
  headers: Record<string, string>;
  size: number;
}

export interface MessageFetchResult {
  rows: MessageRow[];
  startOffsets: Record<string, string>;
  timedOut: boolean;
}

export interface FetchMessagesRequest {
  topic: string;
  partition?: number;
  limit: number;
  timeoutMs: number;
  fromBeginning?: boolean;
  offset?: string;
  since?: number;
  grep?: RegExp;
}

export interface SendMessageRequest {
  topic: string;
  key?: string | null;
  value: string | null;
  partition?: number;
  headers: Record<string, string>;
}

export interface KafkaGateway {
  describeCluster(): Promise<ClusterInfo>;
  listTopics(options: { grep?: RegExp; limit?: number }): Promise<TopicInfo[]>;
  describeTopic(topic: string, includeConfig: boolean): Promise<TopicDetail>;
  listGroups(options: { grep?: RegExp; limit?: number }): Promise<GroupInfo[]>;
  describeGroup(groupId: string, topic?: string): Promise<GroupDetail>;
  fetchMessages(request: FetchMessagesRequest): Promise<MessageFetchResult>;
  sendMessage(request: SendMessageRequest): Promise<Array<{ partition: number; offset: string }>>;
  close(): Promise<void>;
}

/** Decode the standard consumer-group assignment payload into "topic:partition" strings. */
export function decodeMemberAssignment(buffer: Buffer | null | undefined): string[] {
  if (!buffer) return [];
  try {
    let offset = 0;
    const version = buffer.readInt16BE(offset);
    offset += 2;
    if (version > 2) return [];
    const topicCount = buffer.readInt32BE(offset);
    offset += 4;
    const assignments: string[] = [];
    for (let i = 0; i < topicCount; i += 1) {
      const nameLength = buffer.readInt16BE(offset);
      offset += 2;
      const topic = buffer.toString("utf8", offset, offset + nameLength);
      offset += nameLength;
      const partitionCount = buffer.readInt32BE(offset);
      offset += 4;
      for (let j = 0; j < partitionCount; j += 1) {
        const partition = buffer.readInt32BE(offset);
        offset += 4;
        assignments.push(`${topic}:${partition}`);
      }
    }
    return assignments;
  } catch {
    return [];
  }
}

export class KafkaClient implements KafkaGateway {
  private readonly kafka: Kafka;
  private admin: Admin | null = null;
  private consumer: Consumer | null = null;
  private producer: Producer | null = null;

  constructor(private readonly profile: ResolvedProfile) {
    this.kafka = new Kafka({
      brokers: profile.brokers,
      clientId: profile.clientId,
      ssl: profile.ssl ? { ca: profile.sslCa ?? undefined } : false,
      sasl: buildSaslOptions(profile.sasl),
      connectionTimeout: profile.timeout,
      authenticationTimeout: profile.timeout,
      requestTimeout: profile.timeout,
      retry: { retries: 2, initialRetryTime: 100, maxRetryTime: Math.min(profile.timeout, 3000) },
      logLevel: logLevel.NOTHING,
      enforceRequestTimeout: true,
    });
  }

  private async withAdmin<T>(fn: (admin: Admin) => Promise<T>): Promise<T> {
    if (!this.admin) {
      this.admin = this.kafka.admin();
      await this.admin.connect();
    }
    return fn(this.admin);
  }

  async describeCluster(): Promise<ClusterInfo> {
    return this.withAdmin((admin) => admin.describeCluster());
  }

  async listTopics(options: { grep?: RegExp; limit?: number }): Promise<TopicInfo[]> {
    const names = (await this.withAdmin((admin) => admin.listTopics()))
      .filter((name) => !options.grep || safeTest(options.grep, name))
      .sort();
    const selected = options.limit === undefined ? names : names.slice(0, options.limit);
    if (selected.length === 0) return [];

    const topics: TopicInfo[] = [];
    for (let i = 0; i < selected.length; i += 100) {
      const batch = selected.slice(i, i + 100);
      const metadata = await this.withAdmin((admin) => admin.fetchTopicMetadata({ topics: batch }));
      for (const topic of metadata.topics) topics.push(summarizeTopic(topic));
    }
    return topics;
  }

  async describeTopic(topic: string, includeConfig: boolean): Promise<TopicDetail> {
    const metadata = await this.withAdmin((admin) => admin.fetchTopicMetadata({ topics: [topic] }));
    const found = metadata.topics.find((item) => item.name === topic);
    if (!found) throw new KafkaError(`Topic "${topic}" does not exist or is not visible`);

    const configs: Record<string, string> = {};
    if (includeConfig) {
      const response = await this.withAdmin((admin) =>
        admin.describeConfigs({
          resources: [{ type: ConfigResourceTypes.TOPIC, name: topic }],
          includeSynonyms: false,
        })
      );
      const resource = response.resources.find((item) => item.resourceName === topic);
      for (const entry of resource?.configEntries ?? []) {
        configs[entry.configName] = entry.isSensitive ? "[redacted]" : entry.configValue;
      }
    }

    return { ...summarizeTopic(found), partitionDetails: summarizePartitions(found.partitions), configs };
  }

  async listGroups(options: { grep?: RegExp; limit?: number }): Promise<GroupInfo[]> {
    const { groups } = await this.withAdmin((admin) => admin.listGroups());
    const overviews = groups
      .filter((group) => !options.grep || safeTest(options.grep, group.groupId))
      .slice(0, options.limit)
      .sort((a, b) => a.groupId.localeCompare(b.groupId));

    const details = new Map<string, { state: string; members: number }>();
    for (let i = 0; i < overviews.length; i += 100) {
      const ids = overviews.slice(i, i + 100).map((group) => group.groupId);
      try {
        const response = await this.withAdmin((admin) => admin.describeGroups(ids));
        for (const group of response.groups) {
          details.set(group.groupId, { state: group.state, members: group.members.length });
        }
      } catch {
        // Some clusters deny DescribeGroups; fall back to the overview data.
      }
    }

    return overviews.map((group) => ({
      groupId: group.groupId,
      state: details.get(group.groupId)?.state ?? "unknown",
      protocolType: group.protocolType,
      members: details.get(group.groupId)?.members ?? 0,
    }));
  }

  async describeGroup(groupId: string, topic?: string): Promise<GroupDetail> {
    const response = await this.withAdmin((admin) => admin.describeGroups([groupId]));
    const group = response.groups.find((item) => item.groupId === groupId);
    if (!group) throw new KafkaError(`Consumer group "${groupId}" does not exist`);

    const warnings: string[] = [];
    const members = group.members.map((member) => ({
      memberId: member.memberId,
      clientId: member.clientId,
      clientHost: member.clientHost,
      assignment: decodeMemberAssignment(member.memberAssignment),
    }));

    let topics = topic ? [topic] : [];
    if (topics.length === 0) {
      topics = [...new Set(members.flatMap((member) => member.assignment.map((item) => item.split(":")[0])))];
    }
    if (topics.length === 0) {
      const all = await this.withAdmin((admin) => admin.listTopics());
      topics = all.slice(0, 200);
      if (all.length > 200) {
        warnings.push(`Group has no active assignment; checked first 200 of ${all.length} topics. Pass --topic to narrow.`);
      }
    }

    const committed = await this.withAdmin((admin) => admin.fetchOffsets({ groupId, topics }));
    const offsets: GroupOffsetRow[] = [];
    for (const entry of committed) {
      let watermarks: Array<{ partition: number; high: string }> = [];
      try {
        watermarks = await this.withAdmin((admin) => admin.fetchTopicOffsets(entry.topic));
      } catch (err) {
        warnings.push(`Cannot read log-end offsets for ${entry.topic}: ${err instanceof Error ? err.message : String(err)}`);
        continue;
      }
      const byPartition = new Map(watermarks.map((item) => [item.partition, item.high]));
      for (const partition of entry.partitions) {
        const high = byPartition.get(partition.partition) ?? "-1";
        const hasCommitted = partition.offset !== undefined && partition.offset !== null && BigInt(partition.offset) >= 0n;
        offsets.push({
          topic: entry.topic,
          partition: partition.partition,
          currentOffset: hasCommitted ? partition.offset : null,
          logEndOffset: high,
          lag: hasCommitted ? safeLag(high, partition.offset as string) : null,
        });
      }
    }

    return {
      groupId,
      state: group.state,
      protocol: group.protocol,
      protocolType: group.protocolType,
      members,
      offsets,
      warnings,
    };
  }

  async fetchMessages(request: FetchMessagesRequest): Promise<MessageFetchResult> {
    const partitions = await this.partitionIds(request.topic);
    const selected =
      request.partition === undefined
        ? partitions
        : partitions.includes(request.partition)
          ? [request.partition]
          : (() => {
              throw new UsageError(
                `Partition ${request.partition} does not exist on topic "${request.topic}" (available: ${
                  partitions.join(",") || "none"
                })`
              );
            })();

    const startOffsets = await this.resolveStartOffsets(request, selected);
    const consumer = this.kafka.consumer({
      groupId: `kafkab-read-${randomUUID()}`,
      sessionTimeout: Math.max(10000, this.profile.timeout),
      minBytes: 1,
      maxBytes: 4 * 1024 * 1024,
      maxBytesPerPartition: 1024 * 1024,
      maxWaitTimeInMs: 250,
      retry: { retries: 1, initialRetryTime: 100, maxRetryTime: 1000 },
    });
    this.consumer = consumer;
    await consumer.connect();
    await consumer.subscribe({ topic: request.topic, fromBeginning: false });

    const rows: MessageRow[] = [];
    const selectedSet = new Set(selected);
    const grep = request.grep ? new RegExp(request.grep.source, request.grep.flags.replace(/[gy]/g, "")) : undefined;
    let done = false;
    let finish!: () => void;
    const donePromise = new Promise<void>((resolve) => {
      finish = resolve;
    });

    await consumer.run({
      autoCommit: false,
      eachMessage: async ({ partition, message }) => {
        if (done || !selectedSet.has(partition)) return;
        const start = startOffsets.get(partition);
        if (start !== undefined && !offsetAtLeast(message.offset, start)) return;

        const key = decodeBinary(message.key ?? null);
        const value = decodeBinary(message.value ?? null);
        if (grep && !safeTest(grep, key.text) && !safeTest(grep, value.text)) return;

        // Concurrent partition handlers can all pass the earlier check before
        // any of them pushes; re-check so the limit is never exceeded.
        if (done || rows.length >= request.limit) {
          done = true;
          finish();
          return;
        }

        rows.push({
          partition,
          offset: message.offset,
          timestamp: message.timestamp ?? null,
          key: message.key ? key.text : null,
          value: message.value ? value.text : null,
          binaryKey: key.binary,
          binaryValue: value.binary,
          headers: decodeHeaders(message),
          size: payloadSize(message),
        });
        if (rows.length >= request.limit) {
          done = true;
          finish();
        }
      },
    });

    for (const partition of selected) {
      consumer.seek({ topic: request.topic, partition, offset: startOffsets.get(partition) ?? "0" });
    }

    let timedOut = false;
    const timer = setTimeout(() => {
      timedOut = true;
      done = true;
      finish();
    }, request.timeoutMs);

    try {
      await donePromise;
    } finally {
      clearTimeout(timer);
      await consumer.disconnect();
      this.consumer = null;
    }

    return {
      rows,
      startOffsets: Object.fromEntries(startOffsets),
      timedOut,
    };
  }

  async sendMessage(request: SendMessageRequest): Promise<Array<{ partition: number; offset: string }>> {
    const producer = this.kafka.producer({ retry: { retries: 2 } });
    this.producer = producer;
    await producer.connect();
    try {
      const metadata = await producer.send({
        topic: request.topic,
        messages: [
          {
            key: request.key ?? null,
            value: request.value,
            partition: request.partition,
            headers: request.headers,
          },
        ],
      });
      return metadata.map((item) => ({ partition: item.partition, offset: item.offset ?? "" }));
    } finally {
      await producer.disconnect();
      this.producer = null;
    }
  }

  async close(): Promise<void> {
    for (const resource of [this.consumer, this.producer, this.admin]) {
      if (!resource) continue;
      try {
        await resource.disconnect();
      } catch {
        // A partially connected client is not worth failing a completed command.
      }
    }
    this.consumer = null;
    this.producer = null;
    this.admin = null;
  }

  private async partitionIds(topic: string): Promise<number[]> {
    const metadata = await this.withAdmin((admin) => admin.fetchTopicMetadata({ topics: [topic] }));
    const found = metadata.topics.find((item) => item.name === topic);
    if (!found) throw new KafkaError(`Topic "${topic}" does not exist or is not visible`);
    return found.partitions.map((partition) => partition.partitionId).sort((a, b) => a - b);
  }

  private async resolveStartOffsets(
    request: FetchMessagesRequest,
    partitions: number[]
  ): Promise<Map<number, string>> {
    const result = new Map<number, string>();
    if (request.offset !== undefined) {
      try {
        const watermarks = await this.withAdmin((admin) => admin.fetchTopicOffsets(request.topic));
        const byPartition = new Map(watermarks.map((item) => [item.partition, item]));
        for (const partition of partitions) {
          const watermark = byPartition.get(partition);
          if (watermark) {
            assertOffsetInRange(request.offset, partition, watermark.low, watermark.high);
          }
          result.set(partition, request.offset);
        }
      } catch (err) {
        if (err instanceof UsageError) throw err;
        // Without DescribeOffsets permission, fall back to the broker's own
        // OffsetOutOfRange recovery instead of blocking an otherwise valid read.
        for (const partition of partitions) result.set(partition, request.offset);
      }
      return result;
    }
    if (request.since !== undefined) {
      const offsets = await this.withAdmin((admin) =>
        admin.fetchTopicOffsetsByTimestamp(request.topic, request.since)
      );
      for (const entry of offsets) result.set(entry.partition, entry.offset);
      return result;
    }
    if (request.fromBeginning) {
      for (const partition of partitions) result.set(partition, "0");
      return result;
    }

    const offsets = await this.withAdmin((admin) => admin.fetchTopicOffsets(request.topic));
    for (const entry of offsets) result.set(entry.partition, entry.high);
    return result;
  }
}

function buildSaslOptions(sasl: ResolvedProfile["sasl"]):
  | { mechanism: "plain"; username: string; password: string }
  | { mechanism: "scram-sha-256"; username: string; password: string }
  | { mechanism: "scram-sha-512"; username: string; password: string }
  | undefined {
  if (!sasl) return undefined;
  const { username, password, mechanism } = sasl;
  if (mechanism === "plain") return { mechanism: "plain", username, password };
  if (mechanism === "scram-sha-256") return { mechanism: "scram-sha-256", username, password };
  return { mechanism: "scram-sha-512", username, password };
}

function summarizeTopic(topic: { name: string; partitions: Array<{ replicas: number[]; isr: number[] }> }): TopicInfo {
  const replicationFactor = Math.max(0, ...topic.partitions.map((p) => p.replicas.length));
  const underReplicatedPartitions = topic.partitions.filter((p) => p.isr.length < replicationFactor).length;
  return {
    name: topic.name,
    partitions: topic.partitions.length,
    replicationFactor,
    underReplicatedPartitions,
  };
}

function summarizePartitions(
  partitions: Array<{
    partitionId: number;
    leader: number;
    replicas: number[];
    isr: number[];
    offlineReplicas?: number[];
  }>
): PartitionInfo[] {
  return partitions.map((p) => ({
    partition: p.partitionId,
    leader: p.leader,
    replicas: p.replicas,
    isr: p.isr,
    offlineReplicas: p.offlineReplicas ?? [],
  }));
}

function decodeHeaders(message: KafkaMessage): Record<string, string> {
  const headers: Record<string, string> = {};
  const rawHeaders = message.headers ?? {};
  for (const [name, raw] of Object.entries(rawHeaders)) {
    if (raw === undefined) continue;
    const item = Array.isArray(raw) ? raw[0] : raw;
    if (item === undefined) continue;
    const buffer = Buffer.isBuffer(item) ? item : Buffer.from(String(item));
    headers[name] = decodeBinary(buffer).text;
  }
  return headers;
}

function payloadSize(message: KafkaMessage): number {
  const size = "size" in message && typeof message.size === "number" ? message.size : 0;
  return (message.key?.length ?? 0) + (message.value?.length ?? 0) + size;
}

function offsetAtLeast(actual: string, expected: string): boolean {
  try {
    return BigInt(actual) >= BigInt(expected);
  } catch {
    return true;
  }
}

/** Guard against an offset that retention has already removed: KafkaJS would silently reset it to latest. */
export function assertOffsetInRange(
  offset: string,
  partition: number,
  low: string,
  high: string
): void {
  try {
    const requested = BigInt(offset);
    const start = BigInt(low);
    const end = BigInt(high);
    if (requested < start) {
      throw new UsageError(
        `Offset ${offset} for partition ${partition} is before the log start offset ${low}; ` +
          `the broker would reset it to latest. Use --from-beginning or a newer --offset.`
      );
    }
    if (requested > end) {
      throw new UsageError(
        `Offset ${offset} for partition ${partition} is beyond the log end offset ${high}.`
      );
    }
  } catch (err) {
    if (err instanceof UsageError) throw err;
    // Non-numeric watermarks are a broker anomaly, not a CLI usage error.
  }
}

export function safeLag(high: string, current: string): number | null {
  try {
    if (high === "-1" || current === "-1") return null;
    const lag = BigInt(high) - BigInt(current);
    if (lag < 0n) return 0;
    return lag > BigInt(Number.MAX_SAFE_INTEGER) ? Number.MAX_SAFE_INTEGER : Number(lag);
  } catch {
    return null;
  }
}

function safeTest(regex: RegExp, value: string): boolean {
  const clone = new RegExp(regex.source, regex.flags.replace(/[gy]/g, ""));
  return clone.test(value);
}

export function createKafkaGateway(profile: ResolvedProfile): KafkaGateway {
  return new KafkaClient(profile);
}
