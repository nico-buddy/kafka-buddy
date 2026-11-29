import fs from "node:fs";
import path from "node:path";
import { parseArgs } from "node:util";
import { writeAuditLog, type AuditEntry } from "./audit";
import { runClusterCommand } from "./commands/cluster";
import { runConfigCommand } from "./commands/config";
import { runDoctorCommand } from "./commands/doctor";
import { runGroupCommand } from "./commands/group";
import { runGroupsCommand } from "./commands/groups";
import { runMessagesCommand } from "./commands/messages";
import { runProfileCommand } from "./commands/profile";
import { runProduceCommand } from "./commands/produce";
import { runTopicCommand } from "./commands/topic";
import { runTopicsCommand, compilePattern } from "./commands/topics";
import type { CommandResult } from "./commands/types";
import {
  loadConfig,
  OUTPUT_FORMATS,
  resolveConfigPath,
  type ConfigOverrides,
  type OutputFormat,
  type ResolvedConfig,
} from "./config/config";
import {
  ConfigError,
  UsageError,
  describeError,
  errorCodeFor,
  exitCodeFor,
} from "./errors";
import { createKafkaGateway, type KafkaGateway } from "./kafka-client";
import { capPayload, sanitize, syncCountFields } from "./output/bounded";
import { resolveFormat, type ResolvedFormat, type SuccessEnvelope } from "./output/envelope";
import { renderSuccess } from "./output/format";
import { assertPermission, OPERATIONS } from "./permissions";
import { parseTime } from "./time";
import { VERSION } from "./version";

const COMMANDS = new Set([
  "cluster",
  "topics",
  "topic",
  "groups",
  "group",
  "messages",
  "produce",
  "doctor",
  "config",
  "profile",
]);
const ONE_ARG_COMMANDS = new Set(["topic", "group", "messages", "produce"]);

interface CliValues {
  profile?: string;
  config?: string;
  format?: string;
  topic?: string;
  partition?: string;
  offset?: string;
  since?: string;
  limit?: string;
  grep?: string;
  key?: string;
  value?: string;
  file?: string;
  header?: string[];
  timeout?: string;
  "from-beginning"?: boolean;
  "no-truncate"?: boolean;
  "audit-log"?: string;
  verbose?: boolean;
  help?: boolean;
  version?: boolean;
}

export interface CliDeps {
  stdout?: NodeJS.WritableStream;
  stderr?: NodeJS.WritableStream;
  stdin?: NodeJS.ReadableStream;
  stdoutIsTTY?: boolean;
  stdinIsTTY?: boolean;
  env?: NodeJS.ProcessEnv;
  cwd?: string;
  homeDir?: string;
  platform?: NodeJS.Platform;
  now?: number;
  kafkaFactory?: (config: ResolvedConfig) => KafkaGateway;
}

export async function runCli(argv: string[], deps: CliDeps = {}): Promise<number> {
  const started = Date.now();
  const stdout = deps.stdout ?? process.stdout;
  const stderr = deps.stderr ?? process.stderr;
  const stdin = deps.stdin ?? process.stdin;
  const cwd = deps.cwd ?? process.cwd();
  const env = deps.env ?? process.env;
  const stdoutIsTTY = deps.stdoutIsTTY ?? Boolean(process.stdout.isTTY);
  const stdinIsTTY = deps.stdinIsTTY ?? Boolean(process.stdin.isTTY);

  let values: CliValues = {};
  let command = "kafkab";
  let config: ResolvedConfig | undefined;
  let format: ResolvedFormat = stdoutIsTTY ? "table" : "json";
  let result: CommandResult | undefined;

  try {
    const parsed = parseCliArgs(argv);
    values = parsed.values;
    const positionals = parsed.positionals;

    if (values.version) {
      stdout.write(`kafkab ${VERSION}\n`);
      return 0;
    }
    if (!positionals.length || values.help || positionals[0] === "help") {
      stdout.write(`${HELP}\n`);
      return 0;
    }

    command = positionals[0];
    if (!COMMANDS.has(command)) throw new UsageError(`Unknown command "${command}"`);
    const args = positionals.slice(1);
    validateCommandOptions(command, args, values);

    if (!deps.env) loadDotEnv(cwd);
    format = resolveFormat(
      (values.format as OutputFormat | undefined) ?? envFormat(env) ?? "auto",
      stdoutIsTTY
    );

    if (command === "config" || command === "profile") {
      const options = {
        args,
        configPath: values.config,
        env,
        cwd,
        homeDir: deps.homeDir,
        platform: deps.platform,
      };
      const output = command === "config" ? runConfigCommand(options) : runProfileCommand(options);
      if (format === "json") {
        const envelope = {
          ok: true,
          command,
          profile: "",
          ...output.data,
          durationMs: Date.now() - started,
        };
        stdout.write(`${JSON.stringify(envelope, null, 2)}\n`);
      } else {
        stdout.write(`${output.message}\n`);
      }
      return 0;
    }

    const overrides: ConfigOverrides = {
      configPath: values.config,
      profile: values.profile,
      format: values.format as OutputFormat | undefined,
      auditLog: values["audit-log"],
    };
    config = loadConfig(overrides, {
      env,
      cwd,
      homeDir: deps.homeDir,
      platform: deps.platform,
      requireExplicitProfile: true,
    });
    format = resolveFormat(config.output.format, stdoutIsTTY);

    const operation = OPERATIONS[command];
    assertPermission(config.profile.permissions, operation, config.profile.name);

    const kafka = deps.kafkaFactory ? deps.kafkaFactory(config) : createKafkaGateway(config.profile);
    try {
      result = await executeCommand(command, args, values, config, kafka, deps.now ?? Date.now(), stdin, stdinIsTTY, cwd);
    } finally {
      await kafka.close();
    }

    for (const warning of result.warnings ?? []) stderr.write(`warning: ${warning}\n`);

    const durationMs = Date.now() - started;
    let envelope: SuccessEnvelope = {
      ok: !result.exitCode,
      command,
      profile: config.profile.name,
      ...result.data,
      durationMs,
    };
    const warnings = [...(result.warnings ?? [])];
    const truncationNotes: string[] = [];
    if (!values["no-truncate"]) {
      envelope = sanitize(envelope, 0, truncationNotes) as SuccessEnvelope;
      const capped = capPayload(envelope);
      envelope = capped.value;
      if (capped.truncated) truncationNotes.push("payload exceeded 512 KB, trailing rows dropped");
      syncCountFields(envelope);
    }
    warnings.push(...[...new Set(truncationNotes)].slice(0, 5));
    if (warnings.length > 0) envelope.warnings = warnings;

    const text = renderSuccess(envelope, format, { maxColWidth: config.output.maxColWidth });
    if (text.length > 0) stdout.write(`${text}\n`);

    await maybeAudit(
      config,
      {
        ts: new Date().toISOString(),
        profile: config.profile.name,
        command,
        operation: operation.id,
        topic: result.audit?.topic ?? values.topic ?? null,
        group: result.audit?.group ?? null,
        ok: !result.exitCode,
        rowCount: result.rowCount,
        durationMs,
      },
      stderr
    );

    return result.exitCode ?? 0;
  } catch (err) {
    const durationMs = Date.now() - started;
    const code = errorCodeFor(err);
    const reason = describeError(err);

    if (config) {
      await maybeAudit(
        config,
        {
          ts: new Date().toISOString(),
          profile: config.profile.name,
          command,
          topic: values.topic ?? null,
          ok: false,
          code,
          durationMs,
        },
        stderr
      );
    }

    if (format === "json") {
      stdout.write(`${JSON.stringify({ ok: false, command, code, reason, durationMs }, null, 2)}\n`);
    } else {
      stderr.write(`kafkab: ${reason}\n`);
      if (err instanceof UsageError) stderr.write("Run 'kafkab --help' for usage.\n");
    }
    if (values.verbose && err instanceof Error && err.stack) stderr.write(`${err.stack}\n`);
    return exitCodeFor(err);
  }
}

function parseCliArgs(argv: string[]): { values: CliValues; positionals: string[] } {
  try {
    const parsed = parseArgs({
      args: argv,
      allowPositionals: true,
      strict: true,
      options: {
        profile: { type: "string", short: "p" },
        config: { type: "string", short: "c" },
        format: { type: "string" },
        topic: { type: "string", short: "t" },
        partition: { type: "string" },
        offset: { type: "string" },
        since: { type: "string" },
        limit: { type: "string" },
        grep: { type: "string" },
        key: { type: "string" },
        value: { type: "string" },
        file: { type: "string", short: "f" },
        header: { type: "string", multiple: true },
        timeout: { type: "string" },
        "from-beginning": { type: "boolean" },
        "no-truncate": { type: "boolean" },
        "audit-log": { type: "string" },
        verbose: { type: "boolean", short: "v" },
        help: { type: "boolean", short: "h" },
        version: { type: "boolean", short: "V" },
      },
    });
    return { values: parsed.values as CliValues, positionals: parsed.positionals };
  } catch (err) {
    throw new UsageError(err instanceof Error ? err.message : String(err));
  }
}

const GLOBAL_OPTIONS = new Set([
  "profile",
  "config",
  "format",
  "audit-log",
  "verbose",
  "help",
  "version",
  "no-truncate",
]);

const ALLOWED_OPTIONS: Record<string, string[]> = {
  cluster: [],
  topics: ["grep", "limit"],
  topic: [],
  groups: ["grep", "limit"],
  group: ["topic"],
  messages: ["partition", "offset", "since", "limit", "grep", "timeout", "from-beginning"],
  produce: ["key", "value", "file", "header", "partition"],
  doctor: ["topic"],
  config: [],
  profile: [],
};

function validateCommandOptions(command: string, args: string[], values: CliValues): void {
  const allowed = new Set([...GLOBAL_OPTIONS, ...(ALLOWED_OPTIONS[command] ?? [])]);
  for (const [name, value] of Object.entries(values)) {
    if (value === undefined || value === false) continue;
    if (!allowed.has(name)) throw new UsageError(`--${name} is not valid for ${command}`);
  }

  if (ONE_ARG_COMMANDS.has(command) && args.length !== 1) {
    throw new UsageError(`Usage: kafkab ${command} <name> [options]`);
  }
  if (!ONE_ARG_COMMANDS.has(command) && args.length > 0 && command !== "config" && command !== "profile") {
    throw new UsageError(`Unexpected arguments: ${args.join(" ")}`);
  }
  if (values.format !== undefined && !isOutputFormat(values.format)) {
    throw new UsageError(`--format must be one of: ${OUTPUT_FORMATS.join(", ")}`);
  }
}

async function executeCommand(
  command: string,
  args: string[],
  values: CliValues,
  config: ResolvedConfig,
  kafka: KafkaGateway,
  now: number,
  stdin: NodeJS.ReadableStream,
  stdinIsTTY: boolean,
  cwd: string
): Promise<CommandResult> {
  const ctx = { config, kafka };

  switch (command) {
    case "cluster":
      return runClusterCommand(ctx);
    case "topics":
      return runTopicsCommand(ctx, {
        grep: compilePattern(values.grep, "--grep"),
        limit: optionalInteger(values.limit, "--limit", 1, 1000),
      });
    case "topic":
      return runTopicCommand(ctx, { name: args[0] });
    case "groups":
      return runGroupsCommand(ctx, {
        grep: compilePattern(values.grep, "--grep"),
        limit: optionalInteger(values.limit, "--limit", 1, 1000),
      });
    case "group":
      return runGroupCommand(ctx, { groupId: args[0], topic: values.topic });
    case "doctor":
      return runDoctorCommand(ctx, { topic: values.topic });
    case "messages": {
      if (values["from-beginning"] && (values.offset !== undefined || values.since !== undefined)) {
        throw new UsageError("Use only one of --from-beginning, --offset or --since");
      }
      if (values.offset !== undefined && values.since !== undefined) {
        throw new UsageError("Use only one of --offset and --since");
      }
      if (values.offset !== undefined && values.partition === undefined) {
        throw new UsageError("--offset requires --partition");
      }
      const offset = values.offset !== undefined ? nonNegativeInteger(values.offset, "--offset") : undefined;
      const since = values.since !== undefined ? parseTime(values.since, now) : undefined;
      const readFrom = offset !== undefined
        ? `offset ${offset}`
        : since !== undefined
          ? `since ${values.since}`
          : values["from-beginning"]
            ? "beginning"
            : "latest";
      return runMessagesCommand(ctx, {
        topic: args[0],
        partition: optionalInteger(values.partition, "--partition", 0, 100000),
        limit: optionalInteger(values.limit, "--limit", 1, 1000) ?? config.profile.defaultLimit,
        timeoutMs: optionalInteger(values.timeout, "--timeout", 1, 600000) ?? 5000,
        fromBeginning: Boolean(values["from-beginning"]),
        offset: offset !== undefined ? String(offset) : undefined,
        since,
        grep: compilePattern(values.grep, "--grep"),
        readFrom,
      });
    }
    case "produce": {
      if (values.value !== undefined && values.file !== undefined) {
        throw new UsageError("Use either --value or --file, not both");
      }
      let value: string | null = null;
      if (values.file !== undefined) {
        const filePath = path.resolve(cwd, values.file);
        try {
          value = fs.readFileSync(filePath, "utf8");
        } catch (err) {
          throw new UsageError(`Failed to read ${filePath}: ${err instanceof Error ? err.message : String(err)}`);
        }
      } else if (values.value !== undefined) {
        value = values.value;
      } else if (!stdinIsTTY) {
        value = await readStream(stdin);
      } else {
        throw new UsageError("produce needs a value: use --value, --file or pipe stdin");
      }

      return runProduceCommand(ctx, {
        topic: args[0],
        key: values.key ?? null,
        value,
        partition: optionalInteger(values.partition, "--partition", 0, 100000),
        headers: parseHeaders(values.header),
      });
    }
    default:
      throw new UsageError(`Unknown command "${command}"`);
  }
}

function parseHeaders(headers: string[] | undefined): Record<string, string> {
  const result: Record<string, string> = {};
  for (const header of headers ?? []) {
    const index = header.indexOf("=");
    if (index <= 0) throw new UsageError(`--header must be key=value (got "${header}")`);
    result[header.slice(0, index).trim()] = header.slice(index + 1);
  }
  return result;
}

function optionalInteger(value: string | undefined, flag: string, min: number, max: number): number | undefined {
  if (value === undefined) return undefined;
  const parsed = nonNegativeInteger(value, flag);
  if (parsed < min || parsed > max) throw new UsageError(`${flag} must be between ${min} and ${max}`);
  return parsed;
}

function nonNegativeInteger(value: string, flag: string): number {
  if (!/^\d+$/.test(value)) throw new UsageError(`${flag} must be a non-negative integer`);
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed)) throw new UsageError(`${flag} is too large`);
  return parsed;
}

async function readStream(stream: NodeJS.ReadableStream): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of stream as AsyncIterable<Buffer | string>) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  return Buffer.concat(chunks).toString("utf8");
}

function envFormat(env: NodeJS.ProcessEnv): OutputFormat | undefined {
  const value = env.KAFKAB_FORMAT;
  return value && isOutputFormat(value) ? value : undefined;
}

function isOutputFormat(value: string): value is OutputFormat {
  return (OUTPUT_FORMATS as readonly string[]).includes(value);
}

function loadDotEnv(cwd: string): void {
  const envPath = path.join(cwd, ".env");
  if (!fs.existsSync(envPath)) return;
  try {
    process.loadEnvFile(envPath);
  } catch (err) {
    throw new ConfigError(`Failed to load ${envPath}: ${err instanceof Error ? err.message : String(err)}`);
  }
}

async function maybeAudit(config: ResolvedConfig, entry: AuditEntry, stderr: NodeJS.WritableStream): Promise<void> {
  if (!config.audit.enabled || !config.audit.path) return;
  const warning = await writeAuditLog(config.audit.path, entry);
  if (warning) stderr.write(`warning: ${warning}\n`);
}

const HELP = `kafkab — Kafka inspection CLI for humans and AI agents

Usage:
  kafkab <command> [arguments] [options]

Commands:
  cluster                    Describe brokers, controller and cluster id
  topics                     List topics with partition/replica summary
  topic <name>               Describe one topic, its partitions and configs
  groups                     List consumer groups and their states
  group <groupId>            Describe members and per-partition offsets/lag
  messages <topic>           Read messages without committing offsets
  produce <topic>            Send one message (requires permissions.mode=readwrite)
  doctor                     Check config, security policy and connectivity
  config <action>            path | remove-profile <name>
  profile list               List configured profiles without secrets

Options:
  -p, --profile <name>       Profile to use (required for data commands)
  -c, --config <path>        Config file
      --format <fmt>         auto|table|json (default auto: table on TTY, JSON when piped)
  -t, --topic <name>         Topic filter for "group" / "doctor"
      --grep <regex>         Filter topics, groups or message payloads
      --limit <n>            Max rows (1-1000)
      --partition <n>        Partition for messages / produce
      --offset <n>           Start offset (messages, requires --partition)
      --since <time>         Start time: ISO, yyyy-MM-dd HH:mm:ss or -15m
      --from-beginning       Read from earliest offset (default: latest)
      --timeout <ms>         Message read timeout (default 5000)
      --key <text>           Message key (produce)
      --value <text>         Message value (produce)
  -f, --file <path>          Read message value from file (produce)
      --header k=v           Repeatable message header (produce)
      --audit-log <path>     Append a JSONL audit record
      --no-truncate          Disable output size caps
  -v, --verbose              Print stack traces
  -h, --help                 Show this help
  -V, --version              Show version

Exit codes:
  0 ok | 1 Kafka/upstream failure | 2 usage/config | 3 permission denied | 4 connection/timeout | 130 interrupted

Config discovery:
  --config > KAFKAB_CONFIG > ./kafkab.config.json > tool directory > user config

Environment:
  KAFKAB_PROFILE, KAFKAB_CONFIG, KAFKAB_BROKERS, KAFKAB_CLIENT_ID,
  KAFKAB_TIMEOUT, KAFKAB_FORMAT, KAFKAB_MAX_COL_WIDTH, KAFKAB_AUDIT_LOG,
  KAFKAB_SASL_USERNAME, KAFKAB_SASL_PASSWORD
  .env in the current directory is loaded automatically

Examples:
  kafkab profile list
  kafkab topics --profile dev --grep '^order'
  kafkab topic orders --profile dev
  kafkab group order-consumer --profile dev --topic orders
  kafkab messages orders --profile dev --from-beginning --limit 5
  kafkab messages orders --profile dev --since -15m --grep ERROR
  kafkab doctor --profile dev --topic orders
  kafkab config path`;
