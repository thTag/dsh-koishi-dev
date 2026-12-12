# dsh-koishi-dev

DSH 侧的 Koishi 联调桥（Host-only bundle，零构建、零第三方依赖）。

Koishi 常驻监听，DSH 主动连出；本包只维护一条客户端 WebSocket 和一小撮工具，
**不启动、不重启 Koishi 进程，也不安装 Koishi 本体**；`install` 只是让对面在自己的应用根里补装缺失插件。
Bot 的生死与 Socket 无关：Socket 生灭只改桥的状态。

> 给其他 agent 的上手清单（现场、工具参数、标准五步、失败与坑）：[SKILL.md](./SKILL.md)。

线路协议是 [`koishi-plugin-adapter-dsh`](https://github.com/thTag/koishi-plugin-adapter-dsh) 的 `PROTOCOL.md`（v1），本包是它的客户端实现。

## 当前范围（T3 / T4）

- 握手：`hello { token, client }` → `ready { protocol, server, platform, selfId, channelId, features, heartbeat }`
- 心跳：客户端按 `ready.heartbeat.intervalMs` 发 `ping`，收 `pong` 算 RTT；心跳失败收掉 socket、状态回 `idle`
- 日志：服务端 `log` 帧进有界环形缓冲（默认 200 条，单条最多 8000 字符）
- 消息：`message` 帧收发 —— `koishi_send` 发纯文本并触发服务端 dispatch，Bot 回复进**独立**的回复环形缓冲（100 条，`koishi_read` 读取；无未读时最多等 `waitMs`）
- 命令：`command` → `result` 帧对 —— `koishi_reload` 让 Koishi 的 loader **热重载**插件；按 `data.replyTo` 配对回执，默认 10 秒超时，断线/超时都回合成的 `ok:false`，不重启进程、不要求 DSH 重连
- 安装：同一对 `command` / `result` 帧 —— `koishi_install` 让 Koishi 在自己的应用根（含 `package.json`）里执行包管理器安装，装完可按需热重载；180s 超时，回显 `installed` 与输出尾部（4000 字符）
- 联调：`koishi_dev` 对本地插件目录起 `tsc -w`，0 错误编译后自动发 reload 帧（`args.path` 带目录或产物）；`koishi_expect` 发一条消息并等回包，用正则或子串匹配，失败/超时带回该窗口的 adapter warn/error 日志
- 13 个工具：`koishi_connect` / `koishi_ping` / `koishi_status` / `koishi_send` / `koishi_expect` / `koishi_logs` / `koishi_read` / `koishi_reload` / `koishi_install` / `koishi_enable` / `koishi_disable` / `koishi_dev` / `koishi_disconnect`
- 富文本不做：`content` 只保证 `text`，`quote` / `at` 由服务端拍平成文本，`image` 忽略并记一条 `warn`

## 安装（由宿主 profile 负责，本包不自装）

本包是 **Host-only bundle**：`package.json` 的 `type: module` + `exports` 指向 `./index.js`，
`dsh.bundle.patch` 指向 `./cordis.patch.yml`。DSH 侧需要：

1. 在 profile 的 `package.json` 里加依赖（本地开发用 `file:` 链接）：
   ```json
   "dependencies": { "dsh-koishi-dev": "file:D:/GitHub/dsh-koishi-dev" }
   ```
2. 把它加进 `dsh.profile.bundles`；
3. 在 profile 目录执行包管理器安装，然后重启 DSH（宿主插件变更需要重启一次；桥本身之后可随时断开重连）。

> 本包不 import 任何 `@deepseek-ai/*` 包：以 `file:` 链接进 profile 后，import 解析从真实路径开始，
> 引 DSH 包会失败。所有工具定义都按 `ctx.tools.register` 的契约直接传普通对象。

## 配置

| 键 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `url` | string | `ws://127.0.0.1:5140/dsh` | Koishi 侧 `path` 对应的地址 |
| `token` | string | `''` | 与 Koishi 插件共享的密钥；留空会被服务端以 `bad_token` 拒绝（4001） |
| `timeoutMs` | number | `5000` | 握手 / pong 超时 |
| `maxLogs` | number | `200` | 日志环形缓冲条数（上限 1000） |

`token` 也可以用环境变量 `DSH_KOISHI_TOKEN` 提供（配置里的非空值优先），`url` 可用 `DSH_KOISHI_URL`。
**不要把 token 写进提交的文件**；在 profile 的 `cordis.patch.yml` 里按 id 覆盖即可：

```yaml
- id: dsh-koishi-dev-host
  config:
    token: !!js process.env.DSH_KOISHI_TOKEN
```

## 工具

| 工具 | 作用 |
|---|---|
| `koishi_connect` | 连上 Koishi 并完成 hello/ready；同地址已连接则复用。可选 `url` 覆盖 |
| `koishi_ping` | ping/pong 往返，返回 RTT 与服务端时钟；未连接时按需连接 |
| `koishi_status` | 只读状态：state/url/platform/features/日志与回复缓冲条数/最近错误，**不触网** |
| `koishi_send` | 发一条纯文本测试消息（`message` 帧，c→s）；`channelId` 默认取 `ready.channelId`，返回发出的帧 id |
| `koishi_reload` | 热重载 Koishi 插件（`command` 帧 `cmd: reload`，c→s）：`target` 可选（插件 id 或包名），缺省重载全部可重载条目；返回 `ok` / `detail` / `entries` / 耗时 |
| `koishi_install` | 在 Koishi 应用根里补装缺失插件（`command` 帧 `cmd: install`，c→s）：`packages` 必填（包名数组，至少 1 个），`reload` 默认 true；返回 `ok` / `detail` / `installed` / 包管理器输出尾部（4000 字符）。`allowInstall` 与包名前缀白名单由服务端强制 |
| `koishi_enable` | 运行期挂载本地插件目录（独立 `enable` 帧，c→s，§14）：`path` 必填，必须是含 `package.json` 的本地目录（绝对路径或应用根相对）；`config` 是该条目的**整份配置**（替换、非深合并，默认 `{}`）；返回 `ok` / `detail` / `entries` / `key` / `file`，新条目挂到现场 `dsh-dev` group 下、没有该 group 才挂根 |
| `koishi_disable` | 运行期卸载条目（独立 `disable` 帧，c→s，§14）：`name` 按 loader id / fork key / 配置短名 / 包名 / 目录绝对路径精确匹配；拒绝 group 条目、适配器自身与 `@koishijs/*` 核心插件 |
| `koishi_expect` | 发一条文本并等 Bot 回包（`message` 帧）：`expect` 是正则（非法则按子串），超时默认 3000ms；返回 `pass` / `reply` / `elapsedMs` / `logs` / `timeout`，失败不抛错并回传该窗口的 adapter warn/error 日志 |
| `koishi_dev` | 对本地插件目录起 `tsc -w`（`node` + 就近 node_modules 里的 typescript，绕开 Windows 的 `.cmd` 与 `.bin` shim）：编译 0 错误后自动发 reload（`args.path` 带目录或 `target`）。支持 hoist（向上查找 tsc）；同目录幂等，再调一次即 stop，插件卸载时全部 kill；返回 `dir` / `status` / `pid` / `errors` / `lastReload` / `output` 尾部 |
| `koishi_logs` | 读缓冲日志，可按 `level` 过滤、`limit` 截尾 |
| `koishi_read` | 读 Bot 回复（未读、按到达顺序，逐行 `HH:MM:SS [channel] text`）；无未读时最多等 `waitMs`，超时返回 `(no reply within Nms)` 且 `ok: true` |
| `koishi_disconnect` | 关 socket，状态回 idle；不影响 Koishi 进程与 Bot |

工具返回统一是 `{ ok, text }`，失败时 `ok: false` 且 `text` 带错误原因（不抛到模型层）。

## 热重载（T2）

`koishi_reload` 只走 `command` / `result` 帧对，不碰 Koishi 进程：

```json
{ "type": "command", "data": { "cmd": "reload", "args": { "target": "tnd" } } }
{ "type": "result",  "data": { "replyTo": "<command 帧 id>", "ok": true, "detail": "reloaded 2 entries in 412ms", "entries": ["id1", "id2"] } }
```

- 发帧前先看 `ready.features` 有没有 `reload`；没有就不发帧，直接 `ok:false`（对面是旧版 adapter）。
- `replyTo` 对不上任何在途请求的 `result` 帧只记一条 `debug` 日志并丢弃，不影响别的请求。
- 默认 10 秒没等到 `result` 就回合成的 `ok:false`（`code=timeout`）；断线同样回 `connection_closed`，并把在途 command 从表里清掉。
- 服务端负责拒绝重载适配器自己那条 entry（否则会自断连接），除非命令里显式带 `force: true`；客户端工具目前不暴露 `force`。

## 安装插件（T3）

`koishi_install` 同样只走 `command` / `result` 帧对，由服务端在 **Koishi 应用根**（含 `package.json` 的目录）里执行安装，禁止重启进程：

```json
{ "type": "command", "data": { "cmd": "install", "args": { "packages": ["koishi-plugin-xxx@1.2.3"], "reload": true } } }
{ "type": "result",  "data": { "replyTo": "<command 帧 id>", "ok": true, "detail": "installed 1 package in 8123ms", "installed": ["koishi-plugin-xxx@1.2.3"], "output": "yarn 输出尾部" } }
```

- `ready.features` 没有 `install` 就不发帧，直接 `ok:false`（`code=feature_not_supported`），对面是旧版 adapter。
- 失败也是 `result`：`ok:false` + `code`（`install_disabled` / `install_not_allowed` / `install_failed` / `install_timeout`）+ `detail` + `output`。
  - `allowInstall=false` → `install_disabled`；包名不在白名单（默认 `koishi-plugin-` 与 `@koishijs/plugin-` 前缀）→ `install_not_allowed`。
  - 同一时间只允许一个命令：忙时回 `install_failed`（`detail` 里说明 busy）。
- 客户端最多等 180s；没等到 `result` 就回合成的 `ok:false`（`code=timeout`）。此时服务端可能仍在安装，**不要立刻重试**，先看 `koishi_logs` / `koishi_status`。
- 输出只回传尾部（工具截断到 4000 字符）；完整日志在 Koishi 侧。

## 状态机

```
idle ──connect()──> connecting ──ready──> ready
  ^                     │                  │
  └──── close()/close ──┴──────────────────┘   （失败也回 idle）
```

`koishi_status` 里的 `state` 是桥状态，不是 Koishi 进程状态。断开后下一次 `koishi_ping` /
`koishi_connect` 会按需重连。

## 关闭码

| code | 含义 |
|---|---|
| `1000` | 正常关闭（客户端 `koishi_disconnect` 或插件卸载） |
| `4001` | token 不匹配 |
| `4002` | 非回环地址或未授权 |
| `4003` | 信封/版本错误 |
| `4004` | 服务端心跳超时 |
| `4005` | 被新连接顶掉 |
| `4008` | 握手超时（客户端自己也会在 `timeoutMs` 后关） |

## 自测

```bash
node --check index.js
```

端到端需要一台运行中的 Koishi 和 `koishi-plugin-adapter-dsh`（T3 起 `ready.features` 应含 `reload` 与 `install`，T4 起再加 `enable` 与 `disable`）。
临时 stub WebSocket 测试不随包发布（`.tmp-dsh-*`，`.gitignore` 已排除）。

## License

MIT
