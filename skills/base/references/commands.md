# kafkab Command Reference

## 配置与凭据

- 配置文件查找顺序：`--config` > `KAFKAB_CONFIG` > `./kafkab.config.json` > 工具目录的 `kafkab.config.json` > 用户配置（Windows `%APPDATA%\kafkab\config.json`，其他 `~/.config/kafkab/config.json`）。
- `--config`/`KAFKAB_CONFIG` 指向不存在的文件直接报 `CONFIG`（exit 2）。
- 当前工作目录下的 `.env` 会自动加载（不覆盖已有环境变量）；加载失败报 `CONFIG`。
- **数据命令必须显式 profile**：`--profile <name>` 或 `KAFKAB_PROFILE=<name>`。没有 profile 且存在 `profiles` 配置时报 `CONFIG` 并列出可用 profile。`defaultProfile` 仅用于 `config`/`profile` 辅助命令展示，数据命令忽略。
- `brokers` 可用 `KAFKAB_BROKERS`（逗号分隔）覆盖；未配置 brokers 报 `CONFIG`。
- SASL 凭据顺序：`usernameEnv`/`passwordEnv` 指定的环境变量 > 全局 `KAFKAB_SASL_USERNAME`/`KAFKAB_SASL_PASSWORD` > 内联 `username`/`password`。无 `sasl` 配置时，全局 `KAFKAB_SASL_*` 若只设其中一个会报 `CONFIG`（必须成对，默认 mechanism 为 `plain`）。
- `sasl.mechanism` 支持 `plain`、`scram-sha-256`、`scram-sha-512`。
- `sslCaFile` 可选，内容为 CA 证书文本文件路径，相对路径按配置文件目录解析。
- `timeout` 同时用于连接/认证/请求，范围 100–300000ms，默认 10000；`defaultLimit` 范围 1–1000，默认 20。
- 输出：`output.format` = `auto|table|json`（默认 auto），`output.maxColWidth` 默认 60（>=4）。
- 审计：`audit.enabled` + `audit.path`；开启后每次调用追加一行 JSONL，`--audit-log <path>` 可覆盖。审计失败只报 warning，不影响结果。
- `profile list` 只显示 profile 名、broker、clientId、ssl、SASL mechanism、defaultLimit 与权限策略摘要，**不显示任何凭据值**。

配置样例（脱敏）：

```json
{
  "defaultProfile": "dev",
  "profiles": {
    "dev": {
      "brokers": ["<broker-host>:9092"],
      "clientId": "kafkab",
      "ssl": false,
      "timeout": 10000,
      "defaultLimit": 20,
      "permissions": { "mode": "readonly" }
    },
    "prod": {
      "brokers": ["<broker-host>:9092"],
      "ssl": true,
      "sasl": {
        "mechanism": "scram-sha-512",
        "usernameEnv": "<USERNAME_ENV>",
        "passwordEnv": "<PASSWORD_ENV>"
      },
      "permissions": {
        "mode": "readwrite",
        "allow": ["read", "produce.send"],
        "deny": ["messages.read"]
      }
    }
  },
  "output": { "format": "auto", "maxColWidth": 60 },
  "audit": { "enabled": true, "path": "./logs/calls.jsonl" }
}
```

## 权限模型

| 字段 | 说明 |
|---|---|
| `mode` | `readonly`（默认）禁止所有写；`readwrite` 默认放行 |
| `allow` | 非空时只放行匹配的操作，其余拦截 |
| `deny` | 优先级最高，命中即拦截 |

操作 id：`cluster.describe`、`topics.list`、`topic.describe`、`groups.list`、`group.describe`、`messages.read`、`doctor.run`（均为 read），`produce.send`（write，唯一写操作）。

通配语法：`*`、`read`/`write`、`read:*`/`write:*`、`read.*`/`write.*`、`topic.*` 这类前缀、`topics.list`、`produce.send`。

优先级：`deny` > `readonly` 对写的硬阻断 > `allow` 白名单 > 放行。`readonly` 下即使 `allow: ["*"]` 也无法 `produce`。校验在连接 broker 前完成，被拦截时 exit 3。

## 命令

所有数据命令都需 `--profile`。除 `config`/`profile` 外均为只读，唯 `produce` 为写。

### `kafkab cluster --profile <name>`

- 权限 `cluster.describe`。
- `data`：`{ cluster, brokerCount }`；`cluster` 含 brokers、controller、clusterId。
- `brokerCount = cluster.brokers.length`。

### `kafkab topics --profile <name> [--grep regex] [--limit n]`

- 权限 `topics.list`。`--grep` 正则过滤 topic 名；`--limit` 范围 1–1000。
- `data`：`{ topics, topicCount }`；`topicCount = topics.length`。每个 topic 带分区/副本摘要。

### `kafkab topic <name> --profile <name>`

- 权限 `topic.describe`；`<name>` 为唯一位置参数。
- `data`：`{ topic }`（分区、ISR、configs）。
- 先尝试读 configs；若因 ACL 失败则退回只读元数据并给 warning：`Topic configs could not be read (check DescribeConfigs permission).` 不算失败。

### `kafkab groups --profile <name> [--grep regex] [--limit n]`

- 权限 `groups.list`。`--grep` 正则过滤 group id；`--limit` 范围 1–1000。
- `data`：`{ groups, groupCount }`。

### `kafkab group <groupId> --profile <name> [--topic <topic>]`

- 权限 `group.describe`；`<groupId>` 为唯一位置参数。
- `data`：`{ group, offsetCount }`；`group` 含成员、assignment（按 `topic:partition` 解码）、`offsets[]`，`offsetCount = group.offsets.length`。
- `offsets[].currentOffset` 为 `null` 表示该分区无已提交位点，对应 `lag` 也为 `null`。
- 无活跃成员时会扫描前 200 个 topic 找位点并给 warning；`--topic` 可收窄范围。

### `kafkab messages <topic> --profile <name> [options]`

- 权限 `messages.read`（只读，**不提交任何 offset**）；`<topic>` 为唯一位置参数。
- 选项：
  - `--partition n`（0–100000）
  - `--limit n`（1–1000，默认 profile 的 `defaultLimit`）
  - `--grep regex`（正则匹配 key 或 value 文本）
  - `--timeout ms`（1–600000，默认 5000）
  - `--from-beginning` / `--offset n` / `--since <time>`（三者互斥）
- `--offset` 必须同时给 `--partition`；offset 越界报 `USAGE`。
- `--since` 接受 ISO 时间、`yyyy-MM-dd HH:mm:ss`、`yyyy-MM-dd`，或相对时间 `-15m`/`-2h`/`-1d`/`-30s`（相对当前时间），底层用 Kafka `fetchTopicOffsetsByTimestamp` 定位。
- 读起点默认 `latest`（每个分区最新 offset）；5 秒无数据即返回。
- `data`：`{ topicName, readFrom, timeoutMs, count, timedOut, messages }`。`readFrom` 为 `beginning`/`latest`/`offset n`/`since <time>`；`count = messages.length`。
- 每条消息：`{ partition, offset, timestamp, key, value, binaryKey, binaryValue, headers, size }`。二进制 value 显示为 `base64:...` 并标记 `binaryValue:true`。
- 超时返回 `ok:true` + `timedOut:true` + warning，不是错误。

### `kafkab produce <topic> --profile <name>`（写操作）

- 权限 `produce.send`；`<topic>` 为唯一位置参数。profile 必须为 `readwrite` 且 allow/deny 放行，否则 exit 3。
- value 来源三选一：`--value <text>`、`-f/--file <path>`（相对 cwd 解析）、管道 stdin（非 TTY 时自动读取）；都没给报 `USAGE`。`--value` 与 `--file` 互斥。
- 其他选项：`--key <text>`、`--partition n`（0–100000）、`--header k=v`（可重复，`k=v` 格式，key 非空）。
- 默认不自动创建 topic；topic 不存在直接报错。
- `data`：`{ topicName, produced, count }`，`count = produced.length`。

### `kafkab doctor --profile <name> [--topic <topic>]`

- 权限 `doctor.run`。
- `data`：`{ healthy, checks, code? }`。`checks[]` 含 `{ check, status, detail }`，检查项：`config`、`brokers`、`security`、`permissions`、`output`、`connection`、可选 `topic`。
- `security` 无 SASL 时为 `warn`；`permissions` 为 `readwrite` 时为 `warn`（均非错误）。
- `connection` 失败时 `healthy=false`，按错误码映射退出码并带 `code`。`--topic` 会额外检查该 topic 可描述性。

### `kafkab config <action>`

- 无需 profile。`action`：`path` 打印实际生效配置文件路径与是否存在；`remove-profile <name>` 从配置文件删除某个 profile。
- JSON 信封含 `ok`/`command`/`profile`（辅助命令 `profile` 为空串）。

### `kafkab profile list`

- 无需 profile。列出所有 profile 的摘要与 `configPath`，不含凭据。

## 输出与退出码

成功：

```json
{
  "ok": true,
  "command": "messages",
  "profile": "<name>",
  "topicName": "<topic>",
  "readFrom": "latest",
  "count": 2,
  "timedOut": false,
  "messages": [ { "partition": 0, "offset": "10", "timestamp": "...", "key": "k1", "value": "...", "binaryKey": false, "binaryValue": false, "headers": {}, "size": 9 } ],
  "durationMs": 42
}
```

失败：

```json
{ "ok": false, "command": "produce", "code": "PERMISSION", "reason": "profile \"dev\" is readonly; write operation produce.send is blocked. ...", "durationMs": 0 }
```

| 退出码 | 含义 |
|---|---|
| 0 | 成功 |
| 1 | Kafka/上游错误、`AUTH`、`KAFKA`、`UNKNOWN`；doctor 的非连接类问题 |
| 2 | 用法/配置错误（`USAGE`/`CONFIG`） |
| 3 | 权限拦截（`PERMISSION`，连接 broker 前） |
| 4 | 连接失败或超时（`CONNECTION`/`TIMEOUT`） |
| 130 | 中断 |

`--format`：`auto|table|json`；`auto` 在 TTY 下为 table，管道为 json。`--format json` 时错误信封走 stdout，table 时走 stderr。

## 常用组合

```bash
# 连通性与权限确认
kafkab doctor --profile <name> --topic <topic> --format json

# 找 topic 再读消息
kafkab topics --profile <name> --grep '^order' --format json
kafkab messages <topic> --profile <name> --since -15m --grep ERROR --format json

# group 的 lag（无活跃成员时收窄 topic）
kafkab group <groupId> --profile <name> --topic <topic> --format json

# 发消息（仅 readwrite profile）
kafkab produce <topic> --profile <readwrite-profile> --key k1 --value '{"id":1}' --header trace=abc
```
