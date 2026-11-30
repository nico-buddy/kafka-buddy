---
name: kafka-query-playbook
description: "通过 kafkab CLI 只读巡检 Kafka 集群：列 topic / consumer group、看分区 ISR 与 configs、读消息（不提交 offset）、查 broker/controller/lag；受控写操作 produce 仅用于显式发送单条消息。Use this skill when the user asks to inspect a Kafka cluster, 查 topic/分区/副本/ISR, 看 consumer group 的 member/offset/lag, 读/搜消息内容, grep 消息, check broker/controller/clusterId, doctor 连通性, or explicitly wants to send/produce a message. 数据命令必须显式 --profile。Do NOT trigger for admin 类写操作（创建/删除 topic、重置位点、删记录）或通用消息队列。"
agent_created: true
---

# Kafka Inspect Playbook（通用基线）

`kafkab` CLI 的**路由层**：决定用哪个命令、怎么定位 offset/时间、消息如何交给上层。本 skill 不实现 Kafka 客户端；所有集群访问统一走 `kafkab`。

> 这是随工具分发的通用说明书，不要在里面写自己的场景。各团队的 broker 地址、profile、SASL 配置、ACL 不同，写在同目录的 `scenarios/` 里（见文末「本地场景」）。

## ⚠️ 强制前置（gate）

**任何 Kafka 任务，先加载本 skill，再走决策树；不要绕过 CLI 直接连 broker。**

- 先确认 CLI 可用：`kafkab --version`。插件方式安装时 `kafkab` 随包分发在插件的 `bin/`，插件启用后自动进 PATH，无需 npm link。若命令丢失，说明插件未启用或 PATH 未刷新；从源码安装时才需要 `npm run build && npm link`。
- 首次使用或环境可疑：`kafkab doctor --profile <name> [--topic <topic>] --format json`，确认 `data.healthy=true`，并看 `data.checks[]`（config/brokers/security/permissions/output/connection/可选 topic）。
- **数据命令必须显式指定 profile**：`--profile <name>` 或 `KAFKAB_PROFILE=<name>`。没有隐式默认，防止误查错环境；配置里的 `defaultProfile` 只用于 `config`/`profile` 辅助命令展示，数据命令会忽略。
- 凭据发现顺序：SASL 的 `usernameEnv`/`passwordEnv` 指定环境变量 > 全局 `KAFKAB_SASL_*` > 内联值。**不要读取或回显任何密码/token**；排查只跑 `doctor`。
- **读写边界**：默认**只读**。唯一写命令是 `produce`，且必须把该 profile 的 `permissions.mode` 改成 `readwrite`（并满足 allow/deny）才会执行；拦截发生在连接 broker 之前（exit 3）。不支持 admin 类写操作（创建/删除 topic、重置位点、删记录）。

## kafkab 调用约定

| 用途 | 命令 |
|---|---|
| 集群概览 | `kafkab cluster --profile <name> --format json` |
| 列 topic | `kafkab topics --profile <name> [--grep regex] [--limit n]` |
| 单 topic 详情 | `kafkab topic <name> --profile <name>` |
| 列 consumer group | `kafkab groups --profile <name> [--grep regex] [--limit n]` |
| group 详情/lag | `kafkab group <groupId> --profile <name> [--topic <topic>]` |
| 读消息 | `kafkab messages <topic> --profile <name> [--partition n] [--limit n] [--grep regex]` |
| 发消息（写） | `kafkab produce <topic> --profile <name> --value '<json>' [--key k] [--header k=v]` |
| 环境检查 | `kafkab doctor --profile <name> --format json` |
| 列 profile | `kafkab profile list` |
| 配置文件位置 | `kafkab config path` |

通用 flag：`--format auto|table|json`（管道默认 JSON，TTY 默认 table）、`-p/--profile <name>`、`-c/--config <path>`、`--audit-log <path>`、`--no-truncate`、`-v/--verbose`、`-h/--help`、`-V/--version`。

Topic/group 列表 `--limit` 范围 1–1000；`messages --limit` 默认取 profile 的 `defaultLimit`（默认 20），范围 1–1000。`--grep` 是正则。

## 决策树

```
用户给的是什么?
├── 集群是否健康 / broker、controller、clusterId → cluster；排查走 doctor
├── topic 相关
│   ├── 列所有/按前缀筛         → topics --grep '^order'
│   ├── 单个 topic 分区/ISR/configs → topic <name>
│   └── topic 不存在但给了关键词 → topics --grep <keyword> → 取 data.topics[].name → topic
├── consumer group 相关
│   ├── 列 group                 → groups --grep <keyword>
│   ├── 某 group 的成员/offset/lag → group <groupId>
│   └── group 无活跃成员         → group 会扫描前 200 个 topic；用 --topic 收窄
├── 消息内容
│   ├── 最近消息                 → messages <topic>（默认 latest，5s 无数据即返回）
│   ├── 从最早读                 → messages <topic> --from-beginning
│   ├── 按时间起点               → messages <topic> --since -15m（或 ISO / yyyy-MM-dd HH:mm:ss）
│   ├── 某分区绝对 offset        → messages <topic> --offset n --partition n（必须成对）
│   └── 关键字过滤               → messages <topic> --grep ERROR（正则匹配 key/value 文本）
└── 明确要发送一条消息（写）     → produce <topic> --profile <readwrite-profile> --value/--file/管道；先确认 profile 可写
```

## 输出约定

- 成功 JSON 信封：`{ ok:true, command, profile, ...data, durationMs, warnings? }`；数据在展开的 `data` 字段里（如 `data.topics`、`data.messages`、`data.group`）。
- 失败 JSON：`{ ok:false, command, code, reason, durationMs }`。
- 错误码：`USAGE`/`CONFIG`（exit 2）、`PERMISSION`（3）、`AUTH`/`KAFKA`/`UNKNOWN`（1）、`TIMEOUT`/`CONNECTION`（4）。
- 退出码：`0` 成功、`1` Kafka/上游错误、`2` 用法/配置、`3` 权限拦截、`4` 连接失败或超时、`130` 中断。
- 截断在 stderr 报 warning，并同步改写 `count`/`topicCount`/`groupCount`/`offsetCount`，不会出现计数与数组长度不一致。单字段最多 4000 字符、数组最多 200 行、对象最多 100 键、整体 payload 最多 512 KB；`--no-truncate` 可关闭。
- 错误输出位置：`--format json` 时错误信封走 **stdout**；table 时走 **stderr**。以退出码为准。
- `warnings` 同时写 stderr 并出现在 JSON 中，属正常；超时读消息时 `ok:true` + `timedOut:true` 是正常返回，不是错误。

## Common Pitfalls

1. **必须显式 `--profile`** — 数据命令没有隐式默认；`defaultProfile` 不作用于数据命令。用 `KAFKAB_PROFILE` 或 `--profile`。
2. **默认只读，produce 是写操作** — 用户要发消息时，先确认目标 profile 的 `permissions.mode=readwrite` 且 allow/deny 放行；被拦截时 exit 3，不会连接 broker。不要把 produce 当只读命令。
3. **不支持 admin 写操作** — 建/删 topic、重置位点、删记录都不支持，用户要这些操作时明确说明，不要用其他方式绕。
4. **`messages` 不提交 offset** — 用随机临时 group `kafkab-read-*`，`autoCommit:false`，读完即断；极严格环境需给该前缀授权。broker 上会短暂出现空 group。
5. **`--offset` 必须配 `--partition`** — 否则 exit 2；且 offset 越界会报 `USAGE`，不会静默重置成 latest。`--from-beginning` / `--offset` / `--since` 三者互斥。
6. **读起点默认值** — 默认 latest（最新 offset），最多 `defaultLimit` 条，5 秒无数据即返回。想读历史必须显式 `--from-beginning` 或 `--since`/`--offset`。
7. **`--timeout` 针对 messages** — 范围 1–600000ms，默认 5000；超时返回 `ok:true`+`timedOut:true`，不是错误。profile 里的 `timeout`（100–300000ms）另用于连接/认证/请求。
8. **`topic` 的 configs 可能受 ACL 限制** — 读不到 configs 时 CLI 仍返回元数据并给 warning，不是失败。
9. **无活跃成员的 group** — `group` 会扫描前 200 个 topic 找位点并给 warning；用 `--topic` 收窄。
10. **`currentOffset: null`** — 表示该分区没有已提交位点，对应 `lag` 也为 null，不是 bug。
11. **二进制 value** — 显示为 `base64:...` 并标记 `binaryValue: true`，JSON 不直接给原文。
12. **不要读配置里的密钥** — SASL 来源看 `doctor` 的 `data.checks`；不要打印密码或 `usernameEnv`/`passwordEnv` 指向的值。
13. **`--grep` 是正则** — 非法正则报 `USAGE`；特殊字符需转义。

## Examples

```bash
kafkab --version
kafkab profile list
kafkab doctor --profile <name> --format json
kafkab cluster --profile <name> --format json
kafkab topics --profile <name> --grep '^order' --limit 20 --format json
kafkab topic <topic> --profile <name> --format json
kafkab groups --profile <name> --grep 'order' --format json
kafkab group <groupId> --profile <name> --topic <topic> --format json
kafkab messages <topic> --profile <name> --from-beginning --limit 5 --format json
kafkab messages <topic> --profile <name> --since -15m --grep ERROR --format json
kafkab messages <topic> --profile <name> --partition 0 --offset 100 --format json
kafkab produce <topic> --profile <readwrite-profile> --key k1 --value '{"id":1}' --header trace=abc
kafkab config path
```

## Related

- 完整命令参数、默认值与数据结构见同目录 `references/commands.md`。
- 连通性/权限/读不到数据的排查见 `references/troubleshooting.md`。
- 其他数据源（日志、DB、Jira）走各自对应的 playbook。

## 本地场景（可选）

本 skill 的 `scenarios/` 目录用于存放使用者自己的场景，安装和更新都不会覆盖它。

处理请求前：

1. 若 `scenarios/INDEX.md` 存在，读取它并按「触发条件」匹配当前问题；
2. 读取匹配到的场景文件，按其中的约定执行；
3. 目录不存在、索引为空或无匹配时，忽略本节，按上面的通用流程处理。

场景文件与通用说明不一致时，以场景文件为准——它更贴近使用者的实际环境。

维护场景目录（不需要任何额外工具）：

在本 skill 所在目录新建 `scenarios/`，写 `INDEX.md` 登记触发条件与场景文件，再写对应场景文件即可。目录不存在时忽略本节。

注意：从官方 marketplace 安装的插件，其目录由工具托管，插件更新会整体替换。若需要定制内容跨更新保留，请将整个 skill 目录复制到你自己的位置，用 buddy-kit 管理（场景目录在 build/update 时原样保留）。
