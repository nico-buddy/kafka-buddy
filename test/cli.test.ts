import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { Writable } from "node:stream";
import { runCli } from "../src/main";
import type { KafkaGateway } from "../src/kafka-client";

interface FakeGateway extends KafkaGateway {
  describeCluster: jest.Mock;
  listTopics: jest.Mock;
  describeTopic: jest.Mock;
  listGroups: jest.Mock;
  describeGroup: jest.Mock;
  fetchMessages: jest.Mock;
  sendMessage: jest.Mock;
  close: jest.Mock;
}

function createFakeGateway(): FakeGateway {
  return {
    describeCluster: jest.fn(async () => ({
      clusterId: "cluster-1",
      controller: 1,
      brokers: [{ nodeId: 1, host: "localhost", port: 9092 }],
    })),
    listTopics: jest.fn(async () => [
      { name: "orders", partitions: 3, replicationFactor: 1, underReplicatedPartitions: 0 },
    ]),
    describeTopic: jest.fn(async (name: string) => ({
      name,
      partitions: 3,
      replicationFactor: 1,
      underReplicatedPartitions: 0,
      partitionDetails: [],
      configs: {},
    })),
    listGroups: jest.fn(async () => [
      { groupId: "order-consumer", state: "Stable", protocolType: "consumer", members: 1 },
    ]),
    describeGroup: jest.fn(async () => ({
      groupId: "order-consumer",
      state: "Stable",
      protocol: "range",
      protocolType: "consumer",
      members: [],
      offsets: [],
      warnings: [],
    })),
    fetchMessages: jest.fn(async () => ({
      rows: [
        {
          partition: 0,
          offset: "10",
          timestamp: "2026-11-29T10:00:00.000Z",
          key: "k1",
          value: '{"id":1}',
          binaryKey: false,
          binaryValue: false,
          headers: {},
          size: 9,
        },
      ],
      startOffsets: { "0": "10" },
      timedOut: false,
    })),
    sendMessage: jest.fn(async () => [{ partition: 0, offset: "12" }]),
    close: jest.fn(async () => undefined),
  } as unknown as FakeGateway;
}

function capture() {
  let stdoutText = "";
  let stderrText = "";
  const stdout = new Writable({
    write(chunk, _encoding, callback) {
      stdoutText += chunk.toString();
      callback();
    },
  });
  const stderr = new Writable({
    write(chunk, _encoding, callback) {
      stderrText += chunk.toString();
      callback();
    },
  });
  return {
    stdout,
    stderr,
    get stdoutText() {
      return stdoutText;
    },
    get stderrText() {
      return stderrText;
    },
  };
}

function setup(permissions: Record<string, unknown> = { mode: "readonly" }) {
  const cwd = fs.mkdtempSync(path.join(os.tmpdir(), "kafkab-cli-"));
  const configPath = path.join(cwd, "kafkab.config.json");
  fs.writeFileSync(
    configPath,
    JSON.stringify({
      profiles: {
        dev: {
          brokers: ["localhost:9092"],
          permissions,
        },
      },
      audit: { enabled: true, path: "logs/calls.jsonl" },
    })
  );
  return { cwd, configPath };
}

async function run(args: string[], cwd: string, configPath: string, gateway: FakeGateway, stdinIsTTY = true) {
  const out = capture();
  const code = await runCli([...args, "--format", "json"], {
    stdout: out.stdout,
    stderr: out.stderr,
    env: { KAFKAB_CONFIG: configPath },
    cwd,
    stdinIsTTY,
    kafkaFactory: () => gateway,
  });
  return { code, out, json: JSON.parse(out.stdoutText) };
}

describe("kafkab CLI", () => {
  it("returns a stable success envelope for topics", async () => {
    const { cwd, configPath } = setup();
    const gateway = createFakeGateway();
    const { code, json } = await run(["topics", "--profile", "dev"], cwd, configPath, gateway);

    expect(code).toBe(0);
    expect(json).toMatchObject({ ok: true, command: "topics", profile: "dev", topicCount: 1 });
    expect(json.topics[0].name).toBe("orders");
    expect(gateway.listTopics).toHaveBeenCalledTimes(1);
    expect(gateway.close).toHaveBeenCalledTimes(1);
  });

  it("writes an audit record for successful commands", async () => {
    const { cwd, configPath } = setup();
    const gateway = createFakeGateway();
    await run(["topics", "--profile", "dev"], cwd, configPath, gateway);
    const lines = fs.readFileSync(path.join(cwd, "logs", "calls.jsonl"), "utf8").trim().split("\n");
    expect(JSON.parse(lines[0])).toMatchObject({ command: "topics", ok: true, operation: "topics.list" });
  });

  it("blocks produce in readonly mode before connecting", async () => {
    const { cwd, configPath } = setup();
    const gateway = createFakeGateway();
    const { code, json } = await run(
      ["produce", "orders", "--profile", "dev", "--value", "hello"],
      cwd,
      configPath,
      gateway
    );

    expect(code).toBe(3);
    expect(json).toMatchObject({ ok: false, code: "PERMISSION" });
    expect(gateway.sendMessage).not.toHaveBeenCalled();
    expect(gateway.close).not.toHaveBeenCalled();
  });

  it("allows produce in readwrite mode", async () => {
    const { cwd, configPath } = setup({ mode: "readwrite" });
    const gateway = createFakeGateway();
    const { code, json } = await run(
      ["produce", "orders", "--profile", "dev", "--value", "hello", "--header", "trace=1"],
      cwd,
      configPath,
      gateway
    );

    expect(code).toBe(0);
    expect(json.produced[0].offset).toBe("12");
    expect(gateway.sendMessage).toHaveBeenCalledWith(
      expect.objectContaining({ topic: "orders", value: "hello", headers: { trace: "1" } })
    );
  });

  it("requires an explicit profile for data commands", async () => {
    const { cwd, configPath } = setup();
    const gateway = createFakeGateway();
    const { code, json } = await run(["topics"], cwd, configPath, gateway);
    expect(code).toBe(2);
    expect(json).toMatchObject({ ok: false, code: "CONFIG" });
    expect(gateway.listTopics).not.toHaveBeenCalled();
  });

  it("runs doctor and reports healthy", async () => {
    const { cwd, configPath } = setup();
    const gateway = createFakeGateway();
    const { code, json } = await run(["doctor", "--profile", "dev"], cwd, configPath, gateway);
    expect(code).toBe(0);
    expect(json).toMatchObject({ ok: true, healthy: true });
    expect(json.checks.some((check: { check: string }) => check.check === "connection")).toBe(true);
  });

  it("maps doctor connection failures to exit code 4 with a code in the envelope", async () => {
    const { cwd, configPath } = setup();
    const gateway = createFakeGateway();
    gateway.describeCluster.mockRejectedValueOnce(
      Object.assign(new Error("Connection error: connect ECONNREFUSED 127.0.0.1:9092"), {
        name: "KafkaJSNumberOfRetriesExceeded",
      })
    );
    const { code, json } = await run(["doctor", "--profile", "dev"], cwd, configPath, gateway);
    expect(code).toBe(4);
    expect(json).toMatchObject({ ok: false, healthy: false, code: "CONNECTION" });
  });

  it("lists profiles without requiring a profile flag", async () => {
    const { cwd, configPath } = setup();
    const out = capture();
    const code = await runCli(["profile", "list", "--format", "json"], {
      stdout: out.stdout,
      stderr: out.stderr,
      env: { KAFKAB_CONFIG: configPath },
      cwd,
    });
    const json = JSON.parse(out.stdoutText);
    expect(code).toBe(0);
    expect(json).toMatchObject({ ok: true, command: "profile" });
    expect(json.profiles[0].name).toBe("dev");
    expect(json.profiles[0].permissions).toBe("readonly");
  });

  it("rejects invalid option combinations", async () => {
    const { cwd, configPath } = setup();
    const gateway = createFakeGateway();
    const { code, json } = await run(
      ["messages", "orders", "--profile", "dev", "--from-beginning", "--offset", "3"],
      cwd,
      configPath,
      gateway
    );
    expect(code).toBe(2);
    expect(json).toMatchObject({ ok: false, code: "USAGE" });
    expect(gateway.fetchMessages).not.toHaveBeenCalled();
  });
});
