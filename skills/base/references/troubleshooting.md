# kafkab Troubleshooting

## 先跑 doctor

```bash
kafkab doctor --profile <name> --topic <topic> --format json
```

按 `data.checks[].check/status/detail` 定位：

| check | fail/warn 时的常见原因 |
|---|---|
| config | 没有配置文件、JSON 解析失败、或缺 `profiles`。`kafkab config path` 确认；纯环境变量是正常值（`environment only`） |
| brokers | 未配置 brokers 且未设 `KAFKAB_BROKERS` |
| security | `warn` = 没配 SASL（非错误）；`fail` 需看具体认证错误 |
| permissions | `warn` = profile 为 `readwrite`（非错误）；摘要显示 allow/deny 策略 |
| output | format/maxColWidth 配置异常（如 maxColWidth < 4） |
| connection | broker 不可达、ACL/凭据错误；`detail` 是原始错误，`healthy=false` 时按错误码映射退出码 |
| topic | 指定了 `--topic` 但该 topic 不可 describe（不存在或无权限） |

`healthy=false` 时信封带 `code`，退出码按错误码映射（见下）。

## 按错误码/退出码

### `USAGE` / `CONFIG` / exit 2

- **缺 profile**：数据命令必须 `--profile <name>` 或 `KAFKAB_PROFILE=<name>`；`defaultProfile` 不作用于数据命令。用 `kafkab profile list` 看可用 profile。
- **未知 profile**：`--profile` 名不在配置里；核对 `profile list` 输出。
- **缺 brokers**：配置 `profiles.<name>.brokers` 或设 `KAFKAB_BROKERS`（逗号分隔）。
- **SASL 配置问题**：`mechanism` 必须是 `plain`/`scram-sha-256`/`scram-sha-512`；`usernameEnv`/`passwordEnv` 指向的环境变量必须已设置；全局 `KAFKAB_SASL_USERNAME`/`KAFKAB_SASL_PASSWORD` 必须成对；配置 SASL 但用户名或密码为空。
- **timeout 越界**：profile `timeout` 必须 100–300000ms；`defaultLimit` 必须 1–1000。
- **flag 用错命令**：`--topic` 只对 `group`/`doctor` 有效；`--partition/--offset/--since/--limit/--grep/--timeout/--from-beginning` 只对 `messages` 有效（`--grep/--limit` 也用于 `topics`/`groups`）；`--key/--value/--file/--header` 只对 `produce` 有效。用错报 `--<flag> is not valid for <command>`。
- **messages 用法**：`--offset` 必须配 `--partition`；`--from-beginning`/`--offset`/`--since` 三者互斥；`--offset` 越界；`--limit` 非 1–1000；`--partition` 非 0–100000；`--timeout` 非 1–600000；`--grep` 非法正则。
- **produce 用法**：`--value` 与 `--file` 同时给；都没给且 stdin 是 TTY；`--header` 不是 `k=v`（key 为空）；`--file` 读不到。
- **位置参数数量**：`topic`/`group`/`messages`/`produce` 必须恰好 1 个位置参数；其他数据命令不接受位置参数。
- `--format` 必须是 `auto|table|json`。
- 注意：exit 2 且 `--format json` 时错误信封在 **stdout**；table 时在 **stderr**。

### `PERMISSION` / exit 3

- **readonly 写拦截**：`profile "<name>" is readonly; write operation produce.send is blocked`。把该 profile 的 `permissions.mode` 改为 `readwrite` 才会执行；`readonly` 下即使 `allow:["*"]` 也无法 produce。
- **deny 命中**：`permissions.deny` 优先级最高，命中即拦截；检查是否把 `messages.read` 或 `produce.send` 写进了 deny。
- **allow 未包含**：`permissions.allow` 非空时，未匹配的操作被拦截；确认白名单包含目标操作 id 或 `read`/`produce.send` 等。
- 拦截发生在连接 broker 之前，`durationMs` 常为 0。这是安全设计，不是 bug。

### `AUTH` / exit 1

- SASL 认证失败（`KafkaJSSASLAuthenticationError`）或 ACL 错误（`KafkaJSAclError`）。
- 更新凭据来源（`usernameEnv`/`passwordEnv` 指向的环境变量、全局 `KAFKAB_SASL_*`），**不要回显密码**；改完再 `doctor`。
- 若 `topic` 的 configs 读不到，CLI 会退回元数据 + warning，不算 AUTH 失败。

### `KAFKA` / exit 1

- 其他 KafkaJS 业务错误（非认证、非连接、非超时）。报告信封里的原始 `reason`。

### `CONNECTION` / exit 4

- `ECONNREFUSED`、`ENOTFOUND`、`EHOSTUNREACH`、`EAI_AGAIN`、`KafkaJSConnection`、`KafkaJSBrokerNotFound`：broker 不可达。先确认网络/VPN 与 broker 地址正确，再 `doctor`。
- CLI 不读取系统代理；需要代理时应同网段/VPN 直连。
- 同时用于连接/认证/请求的 `timeout` 默认 10000ms，范围 100–300000；可用 profile 的 `timeout` 或 `KAFKAB_TIMEOUT` 调整。

### `TIMEOUT` / exit 4

- 请求超时（`KafkaJSTimeout` / `Timeout`）。调大 profile `timeout`（最大 300000ms）或 `KAFKAB_TIMEOUT`。
- `messages --timeout` 是**消息读取空闲超时**（默认 5000ms），超时返回 `ok:true`+`timedOut:true` + warning，不是 `TIMEOUT` 错误；想多等就调大 `--timeout`。

## 结果不符合预期

- **`messages count:0` 但预期有数据**：默认从 latest 开始读且 5s 无数据即返回；用 `--from-beginning` 或 `--since -15m` 指定起点。
- **`timedOut:true`**：读够时限内没拿到更多消息，属正常返回；已读到的消息在 `messages[]`，`count` 与数组长度一致。
- **想按绝对 offset 读却读到别的**：`--offset` 必须配 `--partition`，否则 exit 2；越界 offset 也会报 `USAGE`，不会静默重置成 latest。
- **`grep` 没命中**：`--grep` 是正则，匹配 key/value 文本；二进制 value 是 `base64:...`，按原文 grep 不会命中。非法正则报 `USAGE`。
- **`currentOffset` / `lag` 为 `null`**：该分区没有已提交位点，正常现象。
- **`group` 扫描前 200 个 topic 的 warning**：group 没有活跃成员；用 `--topic` 收窄，或确认 group id 正确。
- **`topic` 没有 configs 且有 warning**：`DescribeConfigs` 权限受限，CLI 已退回元数据；需要 configs 要补 ACL。
- **计数与数组长度不一致**：不应出现；若设了 `--no-truncate` 关闭截断也会保持同步。默认截断会同步改写 `count`/`topicCount`/`groupCount`/`offsetCount`。
- **输出被截断**：stderr 有 warning（单字段>4000 字符、数组>200 行、对象>100 键、整体>512KB）；需要全量用 `--no-truncate`。

## 凭据与配置

- 配置发现顺序：`--config` > `KAFKAB_CONFIG` > `./kafkab.config.json` > 工具目录 > 用户配置（Windows `%APPDATA%\kafkab\config.json`，其他 `~/.config/kafkab/config.json`）。
- SASL 凭据顺序：`usernameEnv`/`passwordEnv` 指定环境变量 > 全局 `KAFKAB_SASL_USERNAME`/`KAFKAB_SASL_PASSWORD` > 内联值。
- `.env` 在当前目录自动加载，不覆盖已有环境变量；优先用环境变量而非配置文件里的明文密码。
- **不要读取/打印** 配置文件或 `.env` 里的密码/token；排查认证只看 `doctor` 与 `profile list` 的摘要。
- `KAFKAB_BROKERS` 会覆盖配置里的 brokers；`KAFKAB_TIMEOUT` 覆盖 profile 的 timeout。

## CLI 不可用

```bash
kafkab --version
# command not found:
cd /d D:/workspace/tools/kafkaBuddy && npm link
# 或直接用绝对路径:
node D:/workspace/tools/kafkaBuddy/dist/cli.js --version
```

源码改动后重新构建：`cd /d D:/workspace/tools/kafkaBuddy && npm run build`。

上线前用 `kafkab doctor --profile <name> --topic <topic>` 验证真实 broker、ACL 与凭据；测试用假 gateway，不连真实 Kafka。
