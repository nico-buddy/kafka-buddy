import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { listProfileSummaries, loadConfig, resolveConfigPath } from "../src/config/config";
import { ConfigError } from "../src/errors";

function tempDir(): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), "kafkab-config-"));
}

describe("loadConfig", () => {
  it("resolves profiles, permissions, output and audit settings", () => {
    const dir = tempDir();
    const configPath = path.join(dir, "kafkab.config.json");
    fs.writeFileSync(
      configPath,
      JSON.stringify({
        profiles: {
          dev: {
            brokers: ["localhost:9092"],
            permissions: { mode: "readonly" },
            defaultLimit: 7,
          },
        },
        output: { format: "json", maxColWidth: 80 },
        audit: { enabled: true, path: "logs/calls.jsonl" },
      })
    );

    const config = loadConfig(
      { profile: "dev" },
      { env: {}, cwd: dir }
    );

    expect(config.profile.name).toBe("dev");
    expect(config.profile.brokers).toEqual(["localhost:9092"]);
    expect(config.profile.defaultLimit).toBe(7);
    expect(config.profile.permissions.mode).toBe("readonly");
    expect(config.output).toEqual({ format: "json", maxColWidth: 80 });
    expect(config.audit.enabled).toBe(true);
    expect(config.audit.path).toBe(path.join(dir, "logs", "calls.jsonl"));
  });

  it("requires an explicit profile for data commands", () => {
    const dir = tempDir();
    const configPath = path.join(dir, "kafkab.config.json");
    fs.writeFileSync(
      configPath,
      JSON.stringify({ profiles: { dev: { brokers: ["localhost:9092"] } } })
    );
    expect(() => loadConfig({}, { env: {}, cwd: dir, requireExplicitProfile: true })).toThrow(ConfigError);
  });

  it("supports broker and SASL env overrides without leaking secrets in summaries", () => {
    const dir = tempDir();
    const configPath = path.join(dir, "kafkab.config.json");
    fs.writeFileSync(
      configPath,
      JSON.stringify({
        profiles: {
          prod: {
            brokers: ["ignored:9092"],
            sasl: {
              mechanism: "scram-sha-512",
              usernameEnv: "KAFKAB_TEST_USER",
              passwordEnv: "KAFKAB_TEST_PASS",
            },
          },
        },
      })
    );

    const config = loadConfig(
      { profile: "prod" },
      {
        env: {
          KAFKAB_BROKERS: "broker-a:9092, broker-b:9092",
          KAFKAB_TEST_USER: "user",
          KAFKAB_TEST_PASS: "secret",
        },
        cwd: dir,
      }
    );

    expect(config.profile.brokers).toEqual(["broker-a:9092", "broker-b:9092"]);
    expect(config.profile.sasl).toEqual({
      mechanism: "scram-sha-512",
      username: "user",
      password: "secret",
    });

    const summaries = listProfileSummaries(configPath);
    expect(summaries[0].saslMechanism).toBe("scram-sha-512");
    expect(JSON.stringify(summaries)).not.toContain("secret");
    expect(JSON.stringify(summaries)).not.toContain("user");
  });

  it("rejects invalid timeout and SASL mechanism", () => {
    const dir = tempDir();
    const configPath = path.join(dir, "kafkab.config.json");
    fs.writeFileSync(
      configPath,
      JSON.stringify({ profiles: { bad: { brokers: ["localhost:9092"], timeout: 1 } } })
    );
    expect(() => loadConfig({ profile: "bad" }, { env: {}, cwd: dir })).toThrow(/timeout/);

    fs.writeFileSync(
      configPath,
      JSON.stringify({
        profiles: {
          bad: {
            brokers: ["localhost:9092"],
            sasl: { mechanism: "md5", username: "u", password: "p" },
          },
        },
      })
    );
    expect(() => loadConfig({ profile: "bad" }, { env: {}, cwd: dir })).toThrow(/mechanism/);
  });

  it("rejects a misspelled explicit profile instead of silently using env brokers", () => {
    const dir = tempDir();
    const configPath = path.join(dir, "kafkab.config.json");
    fs.writeFileSync(
      configPath,
      JSON.stringify({ profiles: { dev: { brokers: ["localhost:9092"] } } })
    );
    expect(() =>
      loadConfig(
        { profile: "devv" },
        { env: { KAFKAB_BROKERS: "prod-broker:9092" }, cwd: dir, requireExplicitProfile: true }
      )
    ).toThrow(/Unknown profile "devv"/);
  });

  it("requires both global SASL env vars", () => {
    const dir = tempDir();
    const configPath = path.join(dir, "kafkab.config.json");
    fs.writeFileSync(configPath, JSON.stringify({ profiles: { dev: { brokers: ["localhost:9092"] } } }));
    expect(() =>
      loadConfig(
        { profile: "dev" },
        { env: { KAFKAB_SASL_USERNAME: "user" }, cwd: dir }
      )
    ).toThrow(/must be set together/);
  });

  it("resolves sslCaFile relative to the config file", () => {
    const dir = tempDir();
    fs.writeFileSync(path.join(dir, "ca.pem"), "CA-CONTENT");
    const configPath = path.join(dir, "kafkab.config.json");
    fs.writeFileSync(
      configPath,
      JSON.stringify({
        profiles: { dev: { brokers: ["localhost:9092"], ssl: true, sslCaFile: "ca.pem" } },
      })
    );
    const config = loadConfig(
      { profile: "dev", configPath },
      { env: {}, cwd: path.join(dir, "elsewhere") }
    );
    expect(config.profile.sslCa).toBe("CA-CONTENT");
  });

  it("honours KAFKAB_CONFIG over the local file", () => {
    const dir = tempDir();
    const other = path.join(dir, "other.json");
    fs.writeFileSync(path.join(dir, "kafkab.config.json"), "{}");
    fs.writeFileSync(other, JSON.stringify({ profiles: { a: { brokers: ["x:9092"] } } }));
    expect(resolveConfigPath({ env: { KAFKAB_CONFIG: other }, cwd: dir })).toBe(other);
  });
});
