# dsh-koishi-dev 上手指南

面向其他 agent 的一页速查：怎么把本地 Koishi 插件挂进**正在运行**的 Koishi、改一行看一行，
失败时先看哪里。全部动作走 DSH 的 `koishi_*` 工具，不重启 Koishi、不重启 DSH。

## 这是什么

DSH 侧的桥接插件：一条客户端 WebSocket 主动连向常驻 Koishi，把「连接 / 探活 / 日志 / 消息 /
回包断言 / 热重载 / 插件安装 / 运行期挂载与卸载 / 目录 watch 编译热载」暴露成 13 个工具。
线路协议是 `koishi-plugin-adapter-dsh` 的 `PROTOCOL.md` v1，本包是客户端实现。

## 现场与前置

- Koishi 常驻 `D:\GitHub\koishi-dev`，`127.0.0.1:5140`，反向 WS 路径 `/dsh`，`allowInstall: true`；
  由 WMI 拉起，重启 DSH 不掉。**别用工具启停 Koishi 进程**。
- 适配器 `koishi-plugin-adapter-dsh` 已挂在 `group:dsh-dev`；`ready.features` 必须含
  `reload`、`install`、`enable`、`disable`（对应 T2/T3/T4），缺了回 `feature_not_supported`。
- token 由环境变量 `DSH_KOISHI_TOKEN` 给出；空 token 会被 `4001 bad_token` 拒。
- 插件源码放 `D:\GitHub\koishi-plugin-<name>`（**不要**放进 koishi-dev 里面），挂载给绝对路径。
- 临时目录、抓包、产物一律 `.tmp-dsh-*`，用完删。

## 工具与参数

统一返回 `{ ok, text }`；失败 `ok:false`，`text` 带 `code=` 与 `hint=`，不抛异常。

| 工具 | 参数 | 用途 |
| --- | --- | --- |
| `koishi_connect` | `url?` | 连接并握手；同地址已连则复用 |
| `koishi_ping` | - | RTT 与对端时钟，未连时按需连接 |
| `koishi_status` | - | 只读状态，不触网 |
| `koishi_send` | `text`、`channelId?` | 发一条纯文本 |
| `koishi_expect` | `input`、`expect`、`timeoutMs?`、`channelId?` | 发消息等回包并匹配；失败回 `logs` |
| `koishi_logs` | `limit?`、`level?` | 读日志环形缓冲 |
| `koishi_read` | `limit?`、`waitMs?` | 读 Bot 回复缓冲 |
| `koishi_reload` | `target?` | 按 key / 包名热重载，缺省全部 |
| `koishi_install` | `packages[]`、`reload?` | 在 Koishi 应用根补装插件 |
| `koishi_enable` | `path`、`config?` | 运行期挂载本地目录，`config` 是整份配置 |
| `koishi_disable` | `name` | 运行期卸载，按 key / 包名 / 目录精确匹配 |
| `koishi_dev` | `dir`、`target?`、`stop?` | `tsc -w`，0 错误后自动 reload |
| `koishi_disconnect` | - | 关 socket，状态回 idle |

## 标准五步

1. **建**：`package.json`（`main: lib/index.js`、`devDependencies.typescript`、`files` 白名单）、
   `tsconfig.json`（照抄 `D:\GitHub\koishi-plugin-nezha\tsconfig.json`）、`src/index.ts`。
2. **编**：`koishi_dev({ dir })`。看 `status` / `errors` / `lastReload`；它会向上找 tsc，目录不必自带依赖。
3. **挂**：`koishi_enable({ path: 绝对路径, config })`。apply 失败服务端自动回滚并清 key。
4. **测**：`koishi_expect({ input, expect })`。`pass:true` 才继续；`pass:false` 时读 `logs`。
5. **改**：改 `src` 存盘 → 编译 0 错误自动 reload；编译报错不重载，旧版本继续跑。
   手动重载用 `koishi_reload({ target: '<key>' })`，不要重挂。

## 失败怎么看

先 `koishi_status` 看 `state` / `lastError`，再 `koishi_logs({ level: 'error' })`；`text` 里的 `hint=` 已写下一步。

| code | 含义 |
| --- | --- |
| `4001` / `4002` / `4008` | token 不符 / 非回环或未授权 / 握手超时 |
| `feature_not_supported` | 对面适配器太旧，缺对应帧 |
| `timeout` | 没等到 `result`，命令可能仍在执行，**别立刻重试** |
| `busy` / `install_failed` | 上一条命令没完，稍后再试 |
| `enable_path_invalid` / `enable_exists` | 路径无效或入口解析不到 / 已挂过，改用 reload |
| `disable_*_refused` / `disable_target_*` | 命中 group、适配器自身、`@koishijs/*`，或没命中/命中多个 |
| `typescript_missing` | 目录及上级都没有本地 typescript，先 `npm i -D typescript` |
| `connection_closed` | 链路断了，先看日志再决定重试 |

## 坑

- **配置里的 entry key 不能写绝对路径**：冒号会被当分隔符，报 `cannot resolve plugin "D"`；
  写带引号的相对路径，或直接用 `koishi_enable`。
- `plugins/.tmp-*` 这类点开头目录不是 yarn workspace，别在里面装本地依赖。
- 运行中手改 `koishi.yml` 再 reload 不生效（loader 用内存旧配置覆盖文件）；改配置要在 Koishi 侧
  `reload({ path, config })`，本包 `koishi_reload` 只负责按 key 触发，或冷启动。
- `@koishijs/*` 核心永不被 reload；适配器自身 reload 会断线重连，强制重载在 Koishi 侧做。
- 只支持 `@koishijs/loader`，没有它时 enable / disable 回 `loader_unavailable`。
- 同名目录或同名包会 `*_ambiguous`，用完整 key。
- token 不进提交文件。

## 收尾

`koishi_dev({ dir, stop: true })` → `koishi_disable({ name })` → 删临时目录 → 可选 `koishi_disconnect`。
确认 `koishi_status` 回 `state=idle`，`git status` 干净。

## 参考

- 本包 README：帧格式、错误码、状态机
- `koishi-plugin-adapter-dsh` 的 `PROTOCOL.md`：服务端契约
