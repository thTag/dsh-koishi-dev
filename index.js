/**
 * dsh-koishi-dev —— DSH 侧的 Koishi 联调桥。
 *
 * 职责很窄：反向往上连运行中的 Koishi（Koishi 监听、DSH 连出），把 agent 需要的
 * 动作暴露成 13 个工具。不负责启动/重启 Koishi —— 它是常驻服务；reload 只让
 * Koishi 的 loader 热重载插件，install 只让对面在自己的应用根里补装缺失插件；
 * 两者都禁止重建进程，也不要求 DSH 重连才生效。
 *
 * 零依赖：客户端 WebSocket 用运行时内置的 globalThis.WebSocket（DSH 主进程 Node 24 已有），
 * 不 import 任何 @deepseek-ai/* 包（本包以 file: 链接进 profile，从真实路径解析会失败）。
 * 线路协议见 koishi-plugin-adapter-dsh 的 PROTOCOL.md（v1）。
 */

import { spawn } from 'node:child_process'
import { existsSync, statSync } from 'node:fs'
import path from 'node:path'

export const name = 'dsh-koishi-dev'
export const inject = ['tools']

/** 协议版本；与 PROTOCOL.md 的封装字段 `v` 对齐。 */
const PROTOCOL_VERSION = 1
const CLIENT_NAME = 'dsh-koishi-dev'
/** 与 package.json 的 version 保持一致。 */
const CLIENT_VERSION = '0.1.0'

const DEFAULT_URL = 'ws://127.0.0.1:5140/dsh'
const DEFAULT_TIMEOUT_MS = 5000
/** command 帧等 result 的默认上限。 */
const DEFAULT_COMMAND_TIMEOUT_MS = 10000
/** install 等 result 的上限：服务端默认 170s 只包 yarn add，reload 还要时间，客户端 200s 收尾。 */
const DEFAULT_INSTALL_TIMEOUT_MS = 200000
/** install 回显给模型的包管理器输出尾部字符上限。 */
const MAX_INSTALL_OUTPUT_CHARS = 4000
const DEFAULT_MAX_LOGS = 200
const MAX_MAX_LOGS = 1000
/** 单条日志的最大字符数，防止异常大帧撑爆有界缓冲。 */
const MAX_LOG_CHARS = 8000
/** Bot 回复的环形缓冲上限与单条字符上限。 */
const MAX_REPLIES = 100
const MAX_REPLY_CHARS = 4000
/** message 帧里客户端使用的默认身份（服务端 ready 只给 channelId）。 */
const DEFAULT_CHANNEL_ID = 'dsh:dev'
const DEFAULT_USER_ID = 'dsh:dev-user'
const DEFAULT_NICKNAME = 'DSH'
const DEFAULT_REPLY_LIMIT = 20
const MAX_REPLY_LIMIT = 50
const DEFAULT_READ_WAIT_MS = 3000
const MAX_READ_WAIT_MS = 15000
const DEFAULT_HEARTBEAT_MS = 15000
const MIN_HEARTBEAT_MS = 1000
const MAX_HEARTBEAT_MS = 120000
const NORMAL_CLOSE_CODE = 1000
const HANDSHAKE_TIMEOUT_CLOSE_CODE = 4008
const LOG_LEVELS = ['debug', 'info', 'success', 'warn', 'error']
/** koishi_expect 的默认/上限等待。 */
const DEFAULT_EXPECT_TIMEOUT_MS = 3000
const MAX_EXPECT_TIMEOUT_MS = 30000
/** 失败回传的 adapter error 日志条数与单条上限。 */
const MAX_EXPECT_LOGS = 50
/** tsc watch 输出尾部、错误条目与 stop 宽限期。 */
const MAX_WATCH_OUTPUT_CHARS = 8000
const MAX_WATCH_ERRORS = 20
const WATCH_STOP_GRACE_MS = 3000
/** 编译成功后自动 reload 的等待上限：loader 重载可能比普通命令慢。 */
const DEV_RELOAD_TIMEOUT_MS = 30000

/**
 * 宿主入口：注册 13 个工具，并在插件作用域销毁时收掉全部 tsc watch、断开桥（同时收掉在途 command）。
 * @param {import('@deepseek-ai/cordis').Context} ctx - 注入了 tools 的宿主上下文。
 * @param {object} [config] - url / token / timeoutMs / maxLogs。
 */
export function apply(ctx, config) {
  if (!ctx || !ctx.tools || typeof ctx.tools.register !== 'function') {
    throw new Error(`${name} 需要 tools 服务；请确认 dsh-base 已加载且 inject 生效`)
  }
  const options = normalizeConfig(config)
  const logger = safeLogger(ctx)
  const bridge = new Bridge(options, logger)
  const watches = new DevWatches(bridge, logger)

  for (const definition of defineTools(bridge, options, watches)) {
    ctx.tools.register(definition)
  }
  ctx.on('dispose', () => {
    // 先收 watch（含 tsc 子进程），再断桥：顺序反过来会让最后一次 reload 落在已关的 socket 上。
    void watches.closeAll()
    bridge.close()
  })

  if (typeof globalThis.WebSocket !== 'function') {
    logger.warn?.('no globalThis.WebSocket in this runtime; koishi_* tools will fail until Node >= 22')
  }
  if (!options.token) {
    logger.warn?.('config.token is empty; Koishi will reject the handshake with bad_token (4001)')
  }
  logger.info?.('armed (url=%s, token=%s)', options.url, options.token ? 'set' : 'MISSING')
}

/**
 * 一条桥连接的状态机：idle → connecting → ready → idle。
 * Bot/插件常驻，Socket 生灭只改这里的状态，不触发任何重启。
 */
export class Bridge {
  /**
   * @param {object} options - 已归一化的配置。
   * @param {object} [logger] - debug/info/warn/error 四方法，缺省静默。
   */
  constructor(options, logger) {
    this.options = options
    this.logger = logger ?? noopLogger()
    this.state = 'idle'
    this.socket = null
    this.url = options.url
    /** 最近一次 ready 帧的 data。 */
    this.server = null
    this.connectedAt = null
    this.lastError = null
    /** 日志环形缓冲，最多 options.maxLogs 条。 */
    this.logs = []
    /** Bot 回复环形缓冲，最多 MAX_REPLIES 条；与 logs 完全分开。 */
    this.replies = []
    /** 回复自增 seq；readSeq 记录已读到的 seq，两者之差即未读。 */
    this.replySeq = 0
    this.readSeq = 0
    /** 等待“来一条回复”的唤醒函数集合（koishi_read 用）。 */
    this.replyWaiters = new Set()
    this.seq = 0
    this.idSeq = 0
    /** seq → { sentAt, resolve, reject, timer } */
    this.pending = new Map()
    /** command 帧 id → { cmd, sentAt, resolve, timer }，等 s→c 的 result 帧。 */
    this.commands = new Map()
    /** 串行化连接，避免并发 connect 打开多条 socket。 */
    this.connecting = null
    this.heartbeat = null
    /** 每次 open/close 递增；旧 socket 的回调据此丢弃，避免状态被写回。 */
    this.generation = 0
    /** 连接中途被 close() 时用来立即结束 connect() 的 promise。 */
    this.cancelOpen = null
  }

  /** socket 真的可写才算 ready（state 单独看可能已过期）。 */
  get ready() {
    return this.state === 'ready' && this.socket?.readyState === 1
  }

  /** 不触网的状态快照，供 koishi_status 使用。 */
  describe() {
    const server = this.server ?? {}
    return {
      state: this.state,
      ready: this.ready,
      url: this.url,
      connectedAt: this.connectedAt,
      protocol: server.protocol ?? null,
      platform: server.platform ?? null,
      selfId: server.selfId ?? null,
      channelId: server.channelId ?? null,
      features: Array.isArray(server.features) ? server.features.slice() : [],
      adapterVersion: server.server?.adapterVersion ?? null,
      node: server.server?.node ?? null,
      heartbeat: server.heartbeat ?? null,
      bufferedLogs: this.logs.length,
      maxLogs: this.options.maxLogs,
      bufferedReplies: this.replies.length,
      maxReplies: MAX_REPLIES,
      pendingCommands: this.commands.size,
      lastError: this.lastError,
    }
  }

  /**
   * 确保连上目标地址。同一个地址已是 ready 时直接复用；并发调用串行执行。
   * @param {string} [overrideUrl] - 本次连接覆盖 config.url。
   * @returns {Promise<object>} describe() 快照。
   */
  connect(overrideUrl) {
    const url = this.resolveUrl(overrideUrl)
    if (this.connecting) {
      // 前一次连接（无论成败）结束后再按本次目标重试，避免两条 socket 打架。
      return this.connecting.catch(() => {}).then(() => this.connect(url))
    }
    if (this.ready && this.url === url) return Promise.resolve(this.describe())
    if (this.state !== 'idle') this.close()
    this.url = url
    const task = this.openSocket(url)
    this.connecting = task.finally(() => {
      this.connecting = null
    })
    return this.connecting
  }

  /**
   * 打开一条新 socket 并完成 hello → ready 握手。
   * @param {string} url - 已校验的 ws/wss 地址。
   * @returns {Promise<object>} describe() 快照。
   */
  openSocket(url) {
    const WebSocketImpl = globalThis.WebSocket
    if (typeof WebSocketImpl !== 'function') {
      return Promise.reject(new Error('当前运行时没有 globalThis.WebSocket；DSH 主进程需要 Node >= 22'))
    }
    const generation = ++this.generation
    return new Promise((resolve, reject) => {
      let settled = false
      let socket

      const finish = (error) => {
        if (settled) return
        settled = true
        clearTimeout(timer)
        if (this.cancelOpen) this.cancelOpen = null
        // 已被更新的连接取代：只结算 promise，不动新连接的状态。
        if (generation !== this.generation) {
          if (error) reject(error)
          else resolve(this.describe())
          return
        }
        this.clearHeartbeat()
        if (error) {
          this.state = 'idle'
          this.socket = null
          this.lastError = messageOf(error)
          reject(error)
          return
        }
        this.state = 'ready'
        this.connectedAt = Date.now()
        this.lastError = null
        resolve(this.describe())
      }
      this.cancelOpen = () => finish(new Error('连接已手动关闭'))

      const timer = setTimeout(() => {
        if (settled) return
        try {
          socket?.close(HANDSHAKE_TIMEOUT_CLOSE_CODE, 'hello timeout')
        } catch {}
        finish(new Error(`连接 ${url} 超时（${this.options.timeoutMs}ms 内未完成握手）`))
      }, this.options.timeoutMs)

      try {
        socket = new WebSocketImpl(url)
      } catch (error) {
        finish(error)
        return
      }
      this.socket = socket
      this.state = 'connecting'

      socket.addEventListener('open', () => {
        if (generation !== this.generation) return
        this.send('hello', {
          token: this.options.token,
          client: { name: CLIENT_NAME, version: CLIENT_VERSION },
        })
      })

      socket.addEventListener('message', (event) => {
        if (generation !== this.generation) return
        const frame = this.parseFrame(event.data)
        if (!frame) return
        if (frame.type === 'ready') {
          const payload = frame.data && typeof frame.data === 'object' ? frame.data : {}
          this.server = payload
          if (payload.protocol !== undefined && payload.protocol !== PROTOCOL_VERSION) {
            this.logger.warn?.('server protocol %s differs from client %s', payload.protocol, PROTOCOL_VERSION)
          }
          if (!Array.isArray(payload.features)) this.logger.warn?.('ready frame has no features list')
          this.startHeartbeat()
          finish(null)
          return
        }
        if (frame.type === 'error') {
          this.handleErrorFrame(frame.data, finish)
          return
        }
        this.dispatch(frame)
      })

      socket.addEventListener('close', (event) => {
        if (generation !== this.generation) return
        const wasReady = this.state === 'ready'
        this.state = 'idle'
        this.socket = null
        this.server = null
        this.connectedAt = null
        this.clearHeartbeat()
        this.rejectPending(new Error(`连接已关闭（code ${event.code}）`))
        this.settleCommands('connection_closed', `连接已关闭（code ${event.code}）`)
        if (!settled) {
          finish(new Error(this.lastError ?? `连接被关闭（code ${event.code}）`))
        } else if (wasReady) {
          this.logger.info?.('koishi bridge closed (code %s)', event.code)
        }
      })

      socket.addEventListener('error', () => {
        if (generation !== this.generation) return
        if (!settled) finish(new Error(`无法连接 ${url}`))
      })
    })
  }

  /**
   * 服务端 error 帧：fatal 直接让本次 connect 失败，非 fatal 只记日志。
   * @param {unknown} data - error 帧 data。
   * @param {(error?: Error, value?: object) => void} finish - 握手结算函数。
   */
  handleErrorFrame(data, finish) {
    const payload = data && typeof data === 'object' ? data : {}
    const message = `服务端错误：${payload.code ?? 'unknown'}${payload.message ? ` ${payload.message}` : ''}`
    if (payload.fatal) {
      this.lastError = message
      finish(new Error(message))
    } else {
      this.logger.warn?.('%s', message)
    }
  }

  /**
   * 解析一帧 JSON；坏帧只丢弃并告警（协议要求能定位 malformed，但不是客户端职责）。
   * @param {unknown} raw - WebSocket message 的 data。
   * @returns {object|null} 帧对象。
   */
  parseFrame(raw) {
    let text
    try {
      text = typeof raw === 'string' ? raw : String(raw)
      const frame = JSON.parse(text)
      if (!frame || typeof frame !== 'object' || Array.isArray(frame)) {
        this.logger.warn?.('dropped a non-object frame')
        return null
      }
      return frame
    } catch {
      this.logger.warn?.('dropped a non-JSON frame')
      return null
    }
  }

  /**
   * 处理 ready 之后的业务帧。
   * @param {object} frame - 已解析的信封。
   */
  dispatch(frame) {
    const data = frame.data && typeof frame.data === 'object' ? frame.data : {}
    switch (frame.type) {
      case 'pong': {
        const waiter = this.pending.get(data.seq)
        if (!waiter) return
        this.pending.delete(data.seq)
        clearTimeout(waiter.timer)
        const serverTs = Number(data.serverTs ?? data.ts)
        waiter.resolve({
          rttMs: Math.max(0, Date.now() - waiter.sentAt),
          serverTs: Number.isFinite(serverTs) ? serverTs : null,
        })
        return
      }
      case 'log': {
        this.pushLog({
          level: typeof data.level === 'string' ? data.level : 'info',
          name: typeof data.name === 'string' ? data.name : 'koishi',
          content: truncate(typeof data.content === 'string' ? data.content : safeStringify(data.content), MAX_LOG_CHARS),
          ts: Number.isFinite(data.ts) ? data.ts : Date.now(),
        })
        return
      }
      case 'message': {
        // Bot 的回复：只负责缓冲与唤醒 reader，不自动回帧（协议里没有 ack）。
        this.pushReply(data)
        return
      }
      case 'result': {
        // command 的回执：按 data.replyTo 交给在等的请求，找不到就只留痕。
        this.resolveCommand(data)
        return
      }
      case 'error': {
        const message = `服务端错误：${data.code ?? 'unknown'}${data.message ? ` ${data.message}` : ''}`
        if (data.fatal) {
          // 协议里 fatal 之后服务端会关连接；这里主动收掉，别留半开状态。
          this.lastError = message
          this.logger.error?.('%s', message)
          this.close()
        } else {
          this.logger.warn?.('%s', message)
        }
        return
      }
      default:
        // 未知 type 由服务端负责回 error；客户端忽略即可（前向兼容）。
        return
    }
  }

  /**
   * 有界日志缓冲。
   * @param {{level:string,name:string,content:string,ts:number}} entry - 一条日志。
   */
  pushLog(entry) {
    this.logs.push(entry)
    const overflow = this.logs.length - this.options.maxLogs
    if (overflow > 0) this.logs.splice(0, overflow)
  }

  /**
   * 把一条 message 帧压进回复环形缓冲，并唤醒在等的 reader。
   * @param {object} data - message 帧的 data（channelId/messageId/plain/content/timestamp）。
   */
  pushReply(data) {
    const channelId = typeof data.channelId === 'string' && data.channelId
      ? data.channelId
      : (this.server?.channelId ?? DEFAULT_CHANNEL_ID)
    const messageId = typeof data.messageId === 'string' && data.messageId
      ? data.messageId
      : String(this.replySeq + 1)
    const plain = typeof data.plain === 'string' ? data.plain : extractText(data.content)
    const ts = Number.isFinite(data.timestamp)
      ? data.timestamp
      : (Number.isFinite(data.ts) ? data.ts : Date.now())
    this.replies.push({
      seq: ++this.replySeq,
      channelId,
      messageId,
      plain: truncate(plain, MAX_REPLY_CHARS),
      ts,
    })
    const overflow = this.replies.length - MAX_REPLIES
    if (overflow > 0) this.replies.splice(0, overflow)
    this.wakeReplyWaiters()
  }

  /**
   * 取最多 limit 条未读回复（按到达顺序，先到先读），并推进已读游标。
   * @param {number} limit - 上限，调用方已夹紧。
   * @returns {object[]} 未读回复；没有则返回空数组。
   */
  takeReplies(limit) {
    const unread = this.replies.filter((row) => row.seq > this.readSeq)
    if (!unread.length) return []
    const rows = unread.slice(0, limit)
    this.readSeq = rows[rows.length - 1].seq
    return rows
  }

  /**
   * 等一条回复到达，最多 ms 毫秒。
   * @param {number} ms - 等待上限。
   * @returns {Promise<boolean>} true = 被回复唤醒，false = 超时。
   */
  waitForReply(ms) {
    if (!(ms > 0)) return Promise.resolve(false)
    return new Promise((resolve) => {
      const done = (arrived) => {
        clearTimeout(timer)
        this.replyWaiters.delete(done)
        resolve(arrived)
      }
      const timer = setTimeout(() => done(false), ms)
      timer.unref?.()
      this.replyWaiters.add(done)
    })
  }

  /** 唤醒所有在等回复的 reader（新回复到达时调用）。 */
  wakeReplyWaiters() {
    if (!this.replyWaiters.size) return
    const waiters = [...this.replyWaiters]
    this.replyWaiters.clear()
    for (const wake of waiters) wake(true)
  }

  /**
   * 发一条测试消息（message 帧，c→s）。未连接时按需连接，断线也能自动重连。
   * @param {string} text - 纯文本。
   * @param {string} [channelId] - 覆盖 ready.channelId。
   * @returns {Promise<{id:string, channelId:string, text:string}>} 发出的帧 id 与目标频道。
   */
  async sendMessage(text, channelId) {
    if (!this.ready) await this.connect()
    if (!this.ready) throw new Error('未连接到 Koishi，message 未发送')
    const features = Array.isArray(this.server?.features) ? this.server.features : []
    if (!features.includes('message')) {
      throw new Error(`服务端未声明 message 能力（features=${features.length ? features.join(',') : 'none'}）；需要 koishi-plugin-adapter-dsh 的 T1`)
    }
    const channel = typeof channelId === 'string' && channelId.trim()
      ? channelId.trim()
      : (this.server?.channelId ?? DEFAULT_CHANNEL_ID)
    const id = this.send('message', {
      channelId: channel,
      userId: DEFAULT_USER_ID,
      nickname: DEFAULT_NICKNAME,
      plain: text,
      content: [{ type: 'text', attrs: { content: text }, children: [] }],
    })
    if (!id) throw new Error('socket 未打开，message 未发送')
    return { id, channelId: channel, text }
  }

  /**
   * 读未读回复；没有未读时最多等 waitMs，等到了再取一次。
   * @param {number} limit - 本次最多返回条数。
   * @param {number} waitMs - 无未读时的等待上限（0 = 不等待）。
   * @returns {Promise<object[]>} 回复行；超时且仍无回复时返回空数组。
   */
  async readReplies(limit, waitMs) {
    const immediate = this.takeReplies(limit)
    if (immediate.length || !(waitMs > 0)) return immediate
    await this.waitForReply(waitMs)
    return this.takeReplies(limit)
  }

  /** 生成一个帧 id（发送方自增，8-36 字符）。 */
  nextFrameId() {
    return `${Date.now().toString(36)}-${(++this.idSeq).toString(36)}`
  }

  /**
   * 发一个 envelope 帧。
   * @param {string} type - hello/ping/message/command 等。
   * @param {object} data - 载荷。
   * @param {string} [id] - 指定帧 id（command 需要先拿 id 再登记等待者）。
   * @returns {string|null} 写出成功时返回帧 id，socket 不可写或写失败返回 null。
   */
  send(type, data, id) {
    const socket = this.socket
    if (!socket || socket.readyState !== 1) return null
    const frameId = id ?? this.nextFrameId()
    try {
      socket.send(JSON.stringify({
        v: PROTOCOL_VERSION,
        id: frameId,
        type,
        ts: Date.now(),
        data,
      }))
      return frameId
    } catch (error) {
      this.logger.warn?.('send %s failed: %s', type, messageOf(error))
      return null
    }
  }

  /**
   * 把一条 result 帧按 data.replyTo 交给等待中的 command 请求；没有对应请求就忽略。
   * @param {object} data - result 帧的 data（replyTo/ok/detail/code/entries）。
   */
  resolveCommand(data) {
    const replyTo = typeof data.replyTo === 'string' ? data.replyTo : ''
    const waiter = replyTo ? this.commands.get(replyTo) : null
    if (!waiter) {
      // 过期、重复或对面乱填 replyTo：不能影响任何在途请求，只留一条 debug 痕迹。
      this.logger.debug?.('ignored result frame (replyTo=%s, cmd=%s)', replyTo || '(missing)', data.cmd ?? '-')
      return
    }
    this.commands.delete(replyTo)
    clearTimeout(waiter.timer)
    waiter.resolve(normalizeCommandResult(data))
  }

  /**
   * 发一条命令帧并等配对的 result 帧（s→c）。未连接时按需连接（连不上会抛错）。
   * 默认发 `command` 帧（data.cmd + data.args）；§14 的 enable / disable 是独立帧类型，
   * 这时只带 data.args，帧 type 由 frameType 指定。
   * 超时/断线/能力缺失返回合成的 ok:false 结果，不 reject。
   * @param {string} cmd - 命令名，如 reload / install / enable / disable。
   * @param {object} [args] - 命令参数。
   * @param {number} [timeoutMs] - 等待上限，默认 DEFAULT_COMMAND_TIMEOUT_MS。
   * @param {string} [frameType] - 帧 type，默认 command；§14 的 enable / disable 传自身。
   * @returns {Promise<{ok:boolean, detail:string, code:string|null, entries:string[], installed:string[], output:string}>} 结果。
   */
  async sendCommand(cmd, args, timeoutMs, frameType) {
    const name = typeof cmd === 'string' ? cmd.trim() : ''
    if (!name) throw new TypeError('command 名不能为空')
    const type = typeof frameType === 'string' && frameType.trim() ? frameType.trim() : 'command'
    const ms = positiveInt(timeoutMs, DEFAULT_COMMAND_TIMEOUT_MS)
    if (!this.ready) await this.connect()
    if (!this.ready) throw new Error(`未连接到 Koishi，${name} 命令未发送`)
    const features = Array.isArray(this.server?.features) ? this.server.features : []
    if (!features.includes(name)) {
      return {
        ok: false,
        code: 'feature_not_supported',
        detail: `服务端未声明 ${name} 能力（features=${features.length ? features.join(',') : 'none'}）；对面可能是旧版 koishi-plugin-adapter-dsh`,
        entries: [],
        installed: [],
        output: '',
      }
    }
    const id = this.nextFrameId()
    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        this.commands.delete(id)
        resolve({ ok: false, code: 'timeout', detail: `等待 ${name} 结果超时（${ms}ms）`, entries: [], installed: [], output: '' })
      }, ms)
      timer.unref?.()
      this.commands.set(id, { cmd: name, sentAt: Date.now(), resolve, timer })
      const safeArgs = args && typeof args === 'object' ? args : {}
      const payload = type === 'command' ? { cmd: name, args: safeArgs } : { args: safeArgs }
      if (!this.send(type, payload, id)) {
        clearTimeout(timer)
        this.commands.delete(id)
        resolve({ ok: false, code: 'send_failed', detail: 'socket 未打开，command 未发送', entries: [], installed: [], output: '' })
      }
    })
  }

  /**
   * 结束所有在途 command：合成 ok:false 结果，避免调用方永远挂着。
   * @param {string} code - connection_closed 等。
   * @param {string} detail - 人话原因。
   */
  settleCommands(code, detail) {
    if (!this.commands.size) return
    const waiters = [...this.commands.values()]
    this.commands.clear()
    for (const waiter of waiters) {
      clearTimeout(waiter.timer)
      waiter.resolve({ ok: false, code, detail, entries: [], installed: [], output: '' })
    }
  }

  /**
   * 让 Koishi 用 loader 热重载插件（command: reload）。不重启进程、不要求重连。
   * @param {string} [target] - 插件 id 或包名；缺省让服务端重载全部可重载条目。
   * @param {number} [timeoutMs] - 等 result 的上限。
   * @returns {Promise<{ok:boolean, detail:string, code:string|null, entries:string[]}>} 结果。
   */
  reload(target, timeoutMs) {
    const args = {}
    if (typeof target === 'string' && target.trim()) args.target = target.trim()
    return this.sendCommand('reload', args, timeoutMs)
  }

  /**
   * 让 Koishi 在自己的应用根里补装缺失插件，装完可选热重载（command: install）。
   * 禁止重启进程；白名单、串行与服务端 170s（默认）超时由对面强制，这里只负责发帧与回显。
   * @param {string[]} packages - 包名列表（可带 @version / 版本范围），至少一个。
   * @param {boolean} [reload] - 装成功后是否让服务端热重载；默认 true。
   * @param {number} [timeoutMs] - 等 result 的上限，默认 DEFAULT_INSTALL_TIMEOUT_MS（200s）。
   * @returns {Promise<{ok:boolean, detail:string, code:string|null, entries:string[], installed:string[], output:string}>} 结果。
   */
  install(packages, reload, timeoutMs) {
    const list = Array.isArray(packages)
      ? packages.map((name) => String(name).trim()).filter(Boolean)
      : []
    if (!list.length) throw new TypeError('install 需要至少一个包名')
    return this.sendCommand(
      'install',
      { packages: list, reload: reload !== false },
      positiveInt(timeoutMs, DEFAULT_INSTALL_TIMEOUT_MS),
    )
  }

  /**
   * 让 Koishi 的 loader 从磁盘挂载一个本地插件目录（独立 enable 帧，PROTOCOL.md §14）。
   * 只 apply 磁盘上已有的代码：不联网、不装包、不重启进程。挂载位置由服务端按现场配置决定。
   * @param {string} dirPath - 含 package.json 的目录（绝对路径或应用根相对路径）。
   * @param {object} [config] - 该条目的整份配置（替换，不是深合并）；缺省服务端用 {}。
   * @param {number} [timeoutMs] - 等 result 的上限。
   * @returns {Promise<{ok:boolean, detail:string, code:string|null, entries:string[], key:string|null, file:string|null}>} 结果。
   */
  enable(dirPath, config, timeoutMs) {
    const target = typeof dirPath === 'string' ? dirPath.trim() : ''
    if (!target) throw new TypeError('enable 需要含 package.json 的插件目录')
    const args = { path: target }
    if (config && typeof config === 'object' && !Array.isArray(config)) args.config = config
    return this.sendCommand('enable', args, timeoutMs, 'enable')
  }

  /**
   * 让 Koishi 的 loader 卸载一个已挂载条目（独立 disable 帧，PROTOCOL.md §14）。
   * 服务端按 loader id / key / 配置短名 / 包名 / 目录绝对路径精确匹配，并拒绝 group、自身与核心插件。
   * @param {string} entryName - 匹配值，非空字符串。
   * @param {number} [timeoutMs] - 等 result 的上限。
   * @returns {Promise<{ok:boolean, detail:string, code:string|null, entries:string[], key:string|null, file:string|null}>} 结果。
   */
  disable(entryName, timeoutMs) {
    const name = typeof entryName === 'string' ? entryName.trim() : ''
    if (!name) throw new TypeError('disable 需要条目名')
    return this.sendCommand('disable', { name }, timeoutMs, 'disable')
  }

  /**
   * ping → pong 往返；未连接时按需连接。
   * @returns {Promise<{rttMs:number, serverTs:number|null}>} 延迟与服务端时钟。
   */
  async ping() {
    if (!this.ready) await this.connect()
    const seq = ++this.seq
    const sentAt = Date.now()
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(seq)
        reject(new Error(`等待 pong 超时（${this.options.timeoutMs}ms）`))
      }, this.options.timeoutMs)
      this.pending.set(seq, { sentAt, resolve, reject, timer })
      if (!this.send('ping', { seq, ts: sentAt })) {
        clearTimeout(timer)
        this.pending.delete(seq)
        reject(new Error('socket 未打开，ping 未发送'))
      }
    })
  }

  /** 按 ready.heartbeat.intervalMs 起心跳；失败即认为链路已死并收掉 socket。 */
  startHeartbeat() {
    this.clearHeartbeat()
    const configured = Number(this.server?.heartbeat?.intervalMs)
    const intervalMs = Number.isFinite(configured)
      ? Math.min(MAX_HEARTBEAT_MS, Math.max(MIN_HEARTBEAT_MS, configured))
      : DEFAULT_HEARTBEAT_MS
    this.heartbeat = setInterval(() => {
      if (!this.ready) return
      this.ping().catch((error) => {
        this.logger.warn?.('heartbeat failed: %s', messageOf(error))
        this.close()
      })
    }, intervalMs)
    this.heartbeat.unref?.()
  }

  /** 停掉心跳计时器。 */
  clearHeartbeat() {
    if (this.heartbeat) clearInterval(this.heartbeat)
    this.heartbeat = null
  }

  /**
   * 结束当前连接：状态回 idle，socket 用 1000 正常关闭。
   * Koishi 进程不受影响；下次 koishi_* 调用按需重连。
   */
  close() {
    this.generation += 1
    this.clearHeartbeat()
    this.rejectPending(new Error('连接已手动关闭'))
    this.settleCommands('connection_closed', '连接已手动关闭')
    if (this.cancelOpen) {
      const cancel = this.cancelOpen
      this.cancelOpen = null
      cancel()
    }
    const socket = this.socket
    this.socket = null
    this.state = 'idle'
    this.server = null
    this.connectedAt = null
    if (socket) {
      try {
        socket.close(NORMAL_CLOSE_CODE, 'client closing')
      } catch {}
    }
  }

  /**
   * 拒绝所有在途 ping。
   * @param {Error} error - 拒绝原因。
   */
  rejectPending(error) {
    for (const waiter of this.pending.values()) {
      clearTimeout(waiter.timer)
      waiter.reject(error)
    }
    this.pending.clear()
  }

  /**
   * 校验目标地址（ws/wss）。
   * @param {string} [value] - 本次覆盖值。
   * @returns {string} 可用地址。
   */
  resolveUrl(value) {
    const raw = typeof value === 'string' && value.trim() ? value.trim() : this.options.url
    let parsed
    try {
      parsed = new URL(raw)
    } catch {
      throw new TypeError(`无效的 WebSocket 地址：${raw}`)
    }
    if (parsed.protocol !== 'ws:' && parsed.protocol !== 'wss:') {
      throw new TypeError(`WebSocket 地址必须以 ws:// 或 wss:// 开头：${raw}`)
    }
    return raw
  }
}

/**
 * 一个被 watch 的目录：tsc -w 子进程加编译状态。
 * 状态机：starting → compiling → ok | error；stop 走 stopping → stopped；异常退出是 failed。
 * 不是每次状态变化都回给模型，工具调用时取 snapshot 即可。
 */
class DevWatchEntry {
  /**
   * @param {string} dir - 已解析的绝对目录。
   * @param {string} target - 编译成功后 reload 帧里 args.path 的值（目录或产物文件）。
   * @param {string} tscPath - 实际执行的编译器文件。
   */
  constructor(dir, target, tscPath) {
    this.dir = dir
    this.target = target
    this.tscPath = tscPath
    this.status = 'starting'
    this.child = null
    this.startedAt = Date.now()
    this.compiles = 0
    /** 最近一次编译的 error 行（最多 MAX_WATCH_ERRORS 条）。 */
    this.errors = []
    /** 子进程输出尾部，只用于排障。 */
    this.output = ''
    this.lastExit = null
    this.lastReload = null
    this.reloading = false
    this.reloadPending = false
    this.stopping = false
  }

  /** @returns {object} 可 JSON 化的状态快照。 */
  snapshot() {
    return {
      dir: this.dir,
      target: this.target,
      status: this.status,
      pid: this.child?.pid ?? null,
      tsc: this.tscPath,
      startedAt: this.startedAt,
      compiles: this.compiles,
      errors: this.errors.slice(),
      lastExit: this.lastExit,
      lastReload: this.lastReload,
      output: tail(this.output, MAX_WATCH_OUTPUT_CHARS),
    }
  }
}

/**
 * 所有 watch 的登记簿。同一目录只允许一个 tsc -w；插件销毁时全部收掉。
 * 编译成功后自动发 reload（args 带 path），失败不杀 watch，留下来等下一次改动。
 */
class DevWatches {
  /**
   * @param {Bridge} bridge - 发 reload 帧用的桥（未连接时会按需连接）。
   * @param {object} logger - 宿主 logger。
   */
  constructor(bridge, logger) {
    this.bridge = bridge
    this.logger = logger
    this.entries = new Map()
  }

  /** @param {string} dir - 目录。 @returns {string} Windows 下大小写不敏感的键。 */
  key(dir) {
    return path.resolve(dir).toLowerCase()
  }

  /** @param {string} dir - 目录。 @returns {DevWatchEntry|null} 已登记的条目。 */
  get(dir) {
    return this.entries.get(this.key(dir)) ?? null
  }

  /** @param {DevWatchEntry|null} entry - 条目。 @returns {boolean} 进程是否还活着。 */
  isRunning(entry) {
    return Boolean(entry?.child) && entry.status !== 'stopped' && entry.status !== 'failed'
  }

  /**
   * 找编译器：从目录逐级往上找 node_modules/typescript（yarn workspace 常把依赖 hoist 到应用根，
   * 点开头的临时插件目录没有自己的 node_modules；命中去重），整条链都没有再退化到 npx-cli.js。
   * Windows 上 node_modules/.bin/tsc 是 sh 脚本，node 直接跑会报语法错，所以一律用 node + tsc.js 路径。
   * @param {string} dir - 插件目录。
   * @returns {{bin:string, kind:string, args:string[]}|null} spawn 参数；找不到返回 null。
   */
  resolveCompiler(dir) {
    const candidatesOf = (base) => [
      path.join(base, 'node_modules', 'typescript', 'bin', 'tsc'),
      path.join(base, 'node_modules', 'typescript', 'lib', 'tsc.js'),
    ]
    const seen = new Set()
    let current = dir
    for (;;) {
      const key = current.toLowerCase()
      if (!seen.has(key)) {
        seen.add(key)
        const hit = candidatesOf(current).find((candidate) => existsSync(candidate))
        if (hit) {
          return { bin: hit, kind: current === dir ? 'local' : 'hoisted', args: [hit, '-w', '--pretty', 'false'] }
        }
      }
      const parent = path.dirname(current)
      if (parent === current) break
      current = parent
    }
    // 不再退化 npx：本机实测 npx-cli.js 会秒退且不编译，找不到就叫调用方装。
    return null
  }

  /**
   * 起一个 tsc -w。同目录已有活着的 watch 时直接复用（不重复起）。
   * @param {string} rawDir - 插件目录。
   * @param {string} [target] - reload args.path 的覆盖值；相对路径按目录解析，缺省用目录本身。
   * @param {AbortSignal} [signal] - 宿主工具调用的取消信号；取消只收掉本次起的那个进程。
   * @returns {Promise<{entry:DevWatchEntry, reused:boolean}>} 条目与是否复用。
   */
  async start(rawDir, target, signal) {
    const dir = path.resolve(rawDir)
    let stat
    try {
      stat = statSync(dir)
    } catch {
      throw new Error(`目录不存在：${dir}`)
    }
    if (!stat.isDirectory()) throw new Error(`不是目录：${dir}`)
    const existing = this.get(dir)
    if (existing && this.isRunning(existing)) return { entry: existing, reused: true }

    const compiler = this.resolveCompiler(dir)
    if (!compiler) {
      const error = new Error(`在 ${dir} 及其所有上级都找不到 TypeScript：在该目录或应用根装 typescript（npm i -D typescript）`)
      error.code = 'typescript_missing'
      throw error
    }
    const entry = new DevWatchEntry(dir, target ? path.resolve(dir, target) : dir, compiler.bin)
    this.entries.set(this.key(dir), entry)

    const child = spawn(process.execPath, compiler.args, {
      cwd: dir,
      // 显式 env：DSH 主进程的环境不带给 tsc 之外的变量也够用，NO_COLOR 保证输出可解析。
      env: { ...process.env, FORCE_COLOR: '0', NO_COLOR: '1' },
      windowsHide: true,
      stdio: ['ignore', 'pipe', 'pipe'],
    })
    entry.child = child

    let partial = ''
    const onData = (chunk) => {
      partial += chunk.toString('utf8')
      let index
      while ((index = partial.indexOf('\n')) >= 0) {
        const line = partial.slice(0, index).replace(/\r$/, '')
        partial = partial.slice(index + 1)
        this.consume(entry, line)
      }
      // 没有换行也不能无限攒：超长半行先当一整行处理。
      if (partial.length > 4000) {
        this.consume(entry, partial)
        partial = ''
      }
    }
    child.stdout.on('data', onData)
    child.stderr.on('data', onData)

    child.on('error', (error) => {
      if (entry.child === child) entry.child = null
      entry.lastExit = { code: null, signal: null, at: Date.now(), error: messageOf(error) }
      entry.status = 'failed'
      this.logger.warn?.('tsc watch for %s failed to start: %s', dir, messageOf(error))
    })

    child.on('exit', (code, sig) => {
      const expected = entry.stopping || entry.status === 'stopping'
      const wasRunning = entry.child === child
      if (wasRunning) entry.child = null
      entry.stopping = false
      entry.lastExit = { code: Number.isInteger(code) ? code : null, signal: sig ?? null, at: Date.now() }
      entry.status = expected ? 'stopped' : 'failed'
      if (!expected) this.logger.warn?.('tsc watch for %s exited (code=%s, signal=%s)', dir, code, sig)
    })

    if (signal && typeof signal.addEventListener === 'function') {
      if (signal.aborted) void this.stop(dir)
      else {
        const onAbort = () => {
          if (entry.child === child) void this.stop(dir).catch(() => {})
        }
        signal.addEventListener('abort', onAbort, { once: true })
        child.once('exit', () => signal.removeEventListener?.('abort', onAbort))
      }
    }

    this.logger.info?.('tsc watch started for %s (pid=%s)', dir, child.pid ?? '?')
    return { entry, reused: false }
  }

  /**
   * 解析一行 tsc watch 输出：编译开始/error 行/编译结束。
   * 只有 "Found 0 errors" 才算成功并触发 reload；有错误时保留错误、绝不 reload。
   * @param {DevWatchEntry} entry - 目标条目。
   * @param {string} line - 一行原始输出。
   */
  consume(entry, line) {
    // 去掉颜色与清屏序列（tsc -w 在 Windows 控制台会先发 ESC[2J ESC[3J ESC[H）。
    const text = line.replace(/\u001b\[[0-9;?]*[A-Za-z]/g, '')
    if (!text.trim()) return
    entry.output = tail(`${entry.output}${text}\n`, MAX_WATCH_OUTPUT_CHARS)
    if (/Starting (incremental )?compilation/.test(text)) {
      entry.status = 'compiling'
      entry.errors = []
      return
    }
    const error = /^\s*(\S.*?)\((\d+),(\d+)\): (error|warning) (TS\d+): (.*)$/.exec(text)
    if (error) {
      entry.errors.push({
        file: error[1],
        line: Number(error[2]),
        column: Number(error[3]),
        code: error[5],
        message: error[6],
      })
      if (entry.errors.length > MAX_WATCH_ERRORS) entry.errors.shift()
      entry.status = 'error'
      return
    }
    const done = /Found (\d+) errors?\./.exec(text)
    if (done) {
      const count = Number(done[1])
      entry.compiles += 1
      if (entry.stopping) return
      if (count === 0) {
        entry.status = 'ok'
        this.reload(entry)
      } else {
        entry.status = 'error'
      }
    }
  }

  /**
   * 编译成功后给 Koishi 发 reload 帧：command/reload，args.path 指向目录或产物。
   * 不覆盖在途 reload；新编译成功会排队，等前一次落定再发。
   * @param {DevWatchEntry} entry - 目标条目。
   */
  reload(entry) {
    if (entry.reloading) {
      entry.reloadPending = true
      return
    }
    entry.reloading = true
    Promise.resolve()
      .then(() => this.bridge.sendCommand('reload', { path: entry.target }, DEV_RELOAD_TIMEOUT_MS))
      .catch((error) => ({
        ok: false,
        code: 'send_failed',
        detail: messageOf(error),
      }))
      .then((result) => {
        entry.lastReload = {
          ok: result.ok === true,
          code: result.code ?? null,
          detail: truncate(result.detail || '', 500),
          path: entry.target,
          at: Date.now(),
        }
        if (result.ok !== true) {
          this.logger.warn?.('dev reload for %s failed: %s', entry.dir, result.detail || result.code)
        } else {
          this.logger.info?.('dev reloaded %s after successful compile', entry.dir)
        }
      })
      .finally(() => {
        entry.reloading = false
        if (entry.reloadPending && !entry.stopping) {
          entry.reloadPending = false
          this.reload(entry)
        }
      })
  }

  /**
   * 停掉一个目录的 watch：先 SIGTERM，WATCH_STOP_GRACE_MS 内不退再 SIGKILL。
   * @param {string} dir - 目录。
   * @returns {Promise<DevWatchEntry|null>} 停后的条目；没登记过返回 null。
   */
  async stop(dir) {
    const entry = this.get(dir)
    if (!entry) return null
    const child = entry.child
    if (!child) {
      if (entry.status !== 'failed') entry.status = 'stopped'
      return entry
    }
    if (!entry.stopping) {
      entry.stopping = true
      entry.status = 'stopping'
      try {
        child.kill()
      } catch {}
    }
    await new Promise((resolve) => {
      const timer = setTimeout(() => {
        try {
          child.kill('SIGKILL')
        } catch {}
        resolve()
      }, WATCH_STOP_GRACE_MS)
      timer.unref?.()
      if (child.exitCode !== null || child.signalCode !== null) {
        clearTimeout(timer)
        resolve()
        return
      }
      child.once('exit', () => {
        clearTimeout(timer)
        resolve()
      })
    })
    if (entry.child === child) entry.child = null
    entry.stopping = false
    entry.status = 'stopped'
    return entry
  }

  /** 收掉所有 watch（插件 dispose 时调用）。 */
  async closeAll() {
    await Promise.all([...this.entries.keys()].map((key) => this.stop(key).catch(() => {})))
  }
}

/**
 * 13 个工具的完整定义。
 * @param {Bridge} bridge - 共享桥。
 * @param {object} options - 归一化配置（用于提示缺 token）。
 * @param {DevWatches} watches - 目录 watch 登记簿。
 * @returns {object[]} ctx.tools.register 可接受的定义。
 */
function defineTools(bridge, options, watches) {
  return [
    tool({
      name: 'koishi_connect',
      description: 'Connect this DSH session to a running Koishi over the reverse WebSocket bridge. '
        + 'Koishi keeps running; this only opens the client socket and completes the hello/ready handshake. '
        + 'An already-live connection to the same URL is reused.',
      parameters: {
        type: 'object',
        additionalProperties: false,
        properties: {
          url: {
            type: 'string',
            description: 'Override the configured endpoint for this connection, e.g. ws://127.0.0.1:5140/dsh.',
          },
        },
      },
      async execute(args) {
        const info = await bridge.connect(args?.url)
        const lines = [
          `state=${info.state} url=${info.url}`,
          `platform=${info.platform ?? '-'} selfId=${info.selfId ?? '-'} channel=${info.channelId ?? '-'}`,
          `adapter=${info.adapterVersion ?? '-'} node=${info.node ?? '-'} protocol=${info.protocol ?? '-'}`,
          `features=${info.features.length ? info.features.join(',') : '(none)'}`,
        ]
        if (!options.token) lines.push('warning=config.token 为空，服务端可能回 bad_token')
        return { ok: true, text: lines.join('\n') }
      },
    }),

    tool({
      name: 'koishi_ping',
      description: 'Round-trip ping to Koishi through the bridge. Proves the live link and returns RTT plus the '
        + 'server clock. Connects on demand when the socket is idle.',
      parameters: emptyParameters(),
      async execute() {
        const result = await bridge.ping()
        const serverTs = result.serverTs === null ? '-' : new Date(result.serverTs).toISOString()
        return { ok: true, text: `pong rtt=${result.rttMs}ms serverTs=${serverTs}` }
      },
    }),

    tool({
      name: 'koishi_reload',
      description: 'Hot-reload plugins inside the running Koishi via its loader (command frame, c→s). '
        + 'No process restart and no DSH reconnect: the server calls loader hot-reload only. '
        + 'Omit target to reload every reloadable entry; the server refuses its own adapter entry unless '
        + 'forced (there is no force argument here). Waits for the matching result frame and returns '
        + 'ok, detail, reloaded entries and elapsed time.',
      parameters: {
        type: 'object',
        additionalProperties: false,
        properties: {
          target: {
            type: 'string',
            description: 'Plugin id or package name to reload; omit (or empty) to reload all reloadable entries.',
          },
        },
      },
      async execute(args) {
        const raw = args?.target
        if (raw !== undefined && typeof raw !== 'string') throw new TypeError('target 必须是字符串')
        const target = typeof raw === 'string' ? raw.trim() : ''
        const started = Date.now()
        const result = await bridge.reload(target || undefined)
        const elapsed = Date.now() - started
        const lines = [
          `${result.ok ? 'ok' : 'failed'} elapsed=${elapsed}ms`,
          `detail=${result.detail || '-'}`,
        ]
        if (result.code) lines.push(`code=${result.code}`)
        lines.push(`entries=${result.entries.length ? result.entries.join(',') : '(none)'}`)
        if (result.code === 'timeout') {
          lines.push('hint=服务端没有回 result 帧；确认对面已升级到 T2（features 含 reload）')
        }
        return { ok: result.ok !== false, text: lines.join('\n') }
      },
    }),

    tool({
      name: 'koishi_install',
      description: 'Install missing Koishi plugins into the running Koishi app root via its loader (command frame, '
        + 'c→s). The server runs the package manager itself (no process restart), then optionally hot-reloads the new '
        + 'plugins. It enforces allowInstall, a package-name allowlist (koishi-plugin- / @koishijs/plugin-), one '
        + 'command at a time, and a 170s package-manager timeout (this client waits up to 200s). Waits for the matching '
        + 'result frame and returns ok, detail, installed packages, the reload outcome, and the tail of the '
        + 'package-manager output (truncated to 4000 chars).',
      parameters: {
        type: 'object',
        additionalProperties: false,
        required: ['packages'],
        properties: {
          packages: {
            type: 'array',
            items: { type: 'string' },
            description: 'Package specs to install, e.g. ["koishi-plugin-foo@1.2.3"]; at least one. '
              + 'npm name plus optional @version/range; the server rejects names outside its allowlist.',
          },
          reload: {
            type: 'boolean',
            description: 'Hot-reload affected plugins after a successful install. Defaults to true.',
          },
        },
      },
      async execute(args) {
        const raw = args?.packages
        if (!Array.isArray(raw) || !raw.length) throw new TypeError('packages 必须是非空字符串数组（至少 1 个包）')
        const packages = []
        for (const item of raw) {
          if (typeof item !== 'string' || !item.trim()) throw new TypeError('packages 里的每一项都必须是非空字符串')
          const name = item.trim()
          if (!packages.includes(name)) packages.push(name)
        }
        if (args?.reload !== undefined && typeof args.reload !== 'boolean') throw new TypeError('reload 必须是布尔值')
        const reload = args?.reload !== false
        const started = Date.now()
        const result = await bridge.install(packages, reload)
        const elapsed = Date.now() - started
        const lines = [
          `${result.ok ? 'ok' : 'failed'} elapsed=${elapsed}ms`,
          `detail=${result.detail || '-'}`,
        ]
        if (result.code) lines.push(`code=${result.code}`)
        lines.push(`installed=${result.installed.length ? result.installed.join(', ') : '(none)'}`)
        if (result.output) lines.push(`output:\n${tail(result.output, MAX_INSTALL_OUTPUT_CHARS)}`)
        if (result.reload && result.reload.ok === false) {
          lines.push(`已装好但热重载失败：${result.reload.detail || result.reload.code || '-'}`)
        }
        if (result.code === 'timeout') {
          lines.push('hint=200s 内没有回 result；服务端可能仍在安装（它默认 170s 只包 yarn add），先看 koishi_logs，不要直接重试')
        } else if (result.code === 'connection_closed') {
          lines.push('hint=链路断了，安装可能仍在服务端继续；先看 koishi_logs，不要直接重试')
        } else if (result.code === 'feature_not_supported') {
          lines.push('hint=未发送 command 帧：对面没声明 install 能力，需要 koishi-plugin-adapter-dsh 的 T3')
        } else if (result.code === 'install_disabled') {
          lines.push('hint=对面 allowInstall=false，需要在 Koishi 配置里显式开启安装')
        } else if (result.code === 'install_not_allowed') {
          lines.push('hint=包名不在白名单（默认 koishi-plugin- 与 @koishijs/plugin- 前缀）')
        } else if (result.code === 'install_failed') {
          if (/busy/i.test(result.detail || '')) {
            // 服务端忙时复用 install_failed + detail "busy: ..."，这里换成可读提示。
            lines.push('hint=上一条命令还在跑，稍后再试（服务端同一时间只允许一个命令）')
          } else {
            lines.push('hint=安装失败；看 output 里的包管理器报错')
          }
        } else if (result.code === 'install_timeout') {
          lines.push('hint=服务端 170s 内没装完；先看 koishi_logs，不要直接重试')
        } else if (result.code === 'busy') {
          lines.push('hint=上一条命令还在跑，稍后再试（服务端同一时间只允许一个命令）')
        }
        return { ok: result.ok !== false, text: lines.join('\n') }
      },
    }),

    tool({
      name: 'koishi_enable',
      description: 'Mount a local plugin directory into the running Koishi through its loader (independent enable frame, '
        + 'c→s, PROTOCOL.md §14). No process restart and no DSH reconnect: only code already on disk is applied, so no '
        + 'install and no network. \`path\` must be a local directory that contains a package.json (absolute, or relative '
        + 'to the Koishi app root) and whose entry resolves from that root; the new entry is placed under the live '
        + 'dsh-dev group when one exists, otherwise at the root. \`config\` is the whole config of that entry (it replaces '
        + 'the entry config, it is not a deep merge) and defaults to {}. Waits for the matching result frame and returns '
        + 'ok, detail, entries, the new key and the resolved entry file; error codes are passed through untranslated.',
      parameters: {
        type: 'object',
        additionalProperties: false,
        required: ['path'],
        properties: {
          path: {
            type: 'string',
            description: 'Local plugin directory containing package.json; absolute, or relative to the Koishi app root.',
          },
          config: {
            type: 'object',
            description: 'The whole config object for the new entry (replaces it, not a deep merge). Defaults to {}.',
          },
        },
      },
      async execute(args) {
        const raw = args?.path
        if (typeof raw !== 'string' || !raw.trim()) {
          throw new TypeError('path 必须是含 package.json 的本地目录（绝对路径或应用根相对路径）')
        }
        const config = args?.config
        if (config !== undefined && (config === null || typeof config !== 'object' || Array.isArray(config))) {
          throw new TypeError('config 必须是对象（该条目的整份配置）')
        }
        const started = Date.now()
        const result = await bridge.enable(raw, config)
        const elapsed = Date.now() - started
        const lines = [
          `${result.ok ? 'ok' : 'failed'} elapsed=${elapsed}ms`,
          `detail=${result.detail || '-'}`,
        ]
        if (result.code) lines.push(`code=${result.code}`)
        lines.push(`entries=${result.entries.length ? result.entries.join(',') : '(none)'}`)
        if (result.key) lines.push(`key=${result.key}`)
        if (result.file) lines.push(`file=${result.file}`)
        if (result.code === 'timeout') {
          lines.push('hint=服务端没有回 result 帧；确认对面已升级到 T4（features 含 enable）')
        } else if (result.code === 'feature_not_supported') {
          lines.push('hint=未发送 enable 帧：对面没声明 enable 能力，需要 koishi-plugin-adapter-dsh 的 T4')
        } else if (result.code === 'enable_exists') {
          lines.push('hint=该目录/包名已在配置里；改配置请用 koishi_reload（path + config）')
        } else if (result.code === 'enable_path_invalid') {
          lines.push('hint=path 为空、不存在、目录里没有 package.json，或入口解析不到')
        } else if (result.code === 'enable_config_invalid') {
          lines.push('hint=config 不是对象')
        } else if (result.code === 'enable_group_unavailable') {
          lines.push('hint=dsh-dev group 在配置里但当前没有活动 fork')
        } else if (result.code === 'enable_failed') {
          if (/busy/i.test(result.detail || '')) {
            lines.push('hint=上一条命令还在跑，稍后再试（服务端同一时间只允许一个命令）')
          } else {
            lines.push('hint=apply 抛错，服务端已回滚（dispose 新条目并从配置删掉 key）')
          }
        } else if (result.code === 'loader_unavailable') {
          lines.push('hint=对面没有 @koishijs/loader；enable / disable 只支持它')
        } else if (result.code === 'connection_closed') {
          lines.push('hint=链路断了，命令可能仍在服务端继续；先看 koishi_logs，不要直接重试')
        }
        return { ok: result.ok !== false, text: lines.join('\n') }
      },
    }),

    tool({
      name: 'koishi_disable',
      description: 'Unload one mounted entry from the running Koishi through its loader (independent disable frame, '
        + 'c→s, PROTOCOL.md §14). No process restart and no DSH reconnect; the entry is removed from the live config '
        + '(and its ~key backup) and disposed. \`name\` is matched exactly, in this order of meaning: loader id, fork '
        + 'key, config short name, package name, absolute file or directory path. Group entries, the adapter itself '
        + 'and @koishijs/* core plugins are refused by the server (disposing them would tear down running services). '
        + 'Waits for the matching result frame and returns ok, detail, entries and the matched key; error codes are '
        + 'passed through untranslated.',
      parameters: {
        type: 'object',
        additionalProperties: false,
        required: ['name'],
        properties: {
          name: {
            type: 'string',
            description: 'Exact match value: loader id, fork key, config short name, package name, or absolute '
              + 'file/directory path.',
          },
        },
      },
      async execute(args) {
        const raw = args?.name
        if (typeof raw !== 'string' || !raw.trim()) {
          throw new TypeError('name 必须是 loader id / key / 包名 / 目录绝对路径之一')
        }
        const started = Date.now()
        const result = await bridge.disable(raw)
        const elapsed = Date.now() - started
        const lines = [
          `${result.ok ? 'ok' : 'failed'} elapsed=${elapsed}ms`,
          `detail=${result.detail || '-'}`,
        ]
        if (result.code) lines.push(`code=${result.code}`)
        lines.push(`entries=${result.entries.length ? result.entries.join(',') : '(none)'}`)
        if (result.key) lines.push(`key=${result.key}`)
        if (result.code === 'timeout') {
          lines.push('hint=服务端没有回 result 帧；确认对面已升级到 T4（features 含 disable）')
        } else if (result.code === 'feature_not_supported') {
          lines.push('hint=未发送 disable 帧：对面没声明 disable 能力，需要 koishi-plugin-adapter-dsh 的 T4')
        } else if (result.code === 'disable_target_not_found') {
          lines.push('hint=没有匹配条目；name 按 loader id / key / 配置短名 / 包名 / 目录绝对路径精确匹配')
        } else if (result.code === 'disable_target_ambiguous') {
          lines.push('hint=命中多个条目，给更精确的值')
        } else if (result.code === 'disable_group_refused') {
          lines.push('hint=命中的是 group 条目；先 disable 它下面的子条目')
        } else if (result.code === 'disable_self_refused') {
          lines.push('hint=命中的是适配器自身，disable 会拆掉这条 WS')
        } else if (result.code === 'disable_core_refused') {
          lines.push('hint=命中的是 @koishijs/* 核心插件，dispose 会拆掉正在用的服务')
        } else if (result.code === 'disable_failed') {
          if (/busy/i.test(result.detail || '')) {
            lines.push('hint=上一条命令还在跑，稍后再试（服务端同一时间只允许一个命令）')
          } else {
            lines.push('hint=unload 抛错或条目没从 record 移除；连接保持，看 koishi_logs')
          }
        } else if (result.code === 'loader_unavailable') {
          lines.push('hint=对面没有 @koishijs/loader；enable / disable 只支持它')
        } else if (result.code === 'connection_closed') {
          lines.push('hint=链路断了，命令可能仍在服务端继续；先看 koishi_logs，不要直接重试')
        }
        return { ok: result.ok !== false, text: lines.join('\n') }
      },
    }),

    tool({
      name: 'koishi_dev',
      description: 'Watch a local Koishi plugin source directory and hot-reload it into the running Koishi when it compiles. '
        + 'Starts `node <dir>/node_modules/typescript/bin/tsc -w --pretty false` (never the Windows .cmd/.ps1 shim and never '
        + 'node_modules/.bin/tsc, which is a shell script node cannot parse), parses the build output, and on every '
        + 'compilation that ends with "Found 0 errors" sends a reload command frame whose args.path is the directory '
        + '(or `target`, e.g. lib/index.js). Compile errors keep the watcher alive and send no reload. '
        + 'Requires a local typescript install in that directory (npm i -D typescript); npx-cli.js is only a fallback '
        + 'and may hit the network. '
        + 'Idempotent per directory: a live watcher for the same dir is never started twice. Calling again with the '
        + 'same dir toggles stop; pass stop:true to always stop, stop:false to start-or-report without stopping. '
        + 'Stopped with SIGTERM then SIGKILL after 3s, and all watchers are killed on plugin dispose.',
      parameters: {
        type: 'object',
        additionalProperties: false,
        required: ['dir'],
        properties: {
          dir: {
            type: 'string',
            description: 'Plugin source directory (contains tsconfig.json and node_modules/typescript).',
          },
          target: {
            type: 'string',
            description: 'Value sent as the reload frame args.path: a directory or a build artifact such as '
              + 'lib/index.js. Relative paths resolve against dir. Defaults to dir itself.',
          },
          stop: {
            type: 'boolean',
            description: 'true = stop the watcher for dir; false = start it, or report the running one without '
              + 'stopping; omitted = toggle (stop when already watching).',
          },
        },
      },
      outputSchema: {
        required: ['dir', 'status', 'pid'],
        properties: {
          dir: { type: 'string', description: 'Absolute watched directory.' },
          status: { type: 'string', description: 'starting / compiling / ok / error / stopping / stopped / failed.' },
          code: { type: 'string', description: 'Failure code, e.g. typescript_missing; empty on success.' },
          startedAt: { type: 'integer', description: 'When the watcher was started (epoch ms).' },
          pid: { oneOf: [{ type: 'integer' }, { type: 'null' }], description: 'tsc process id, null when not running.' },
          target: { type: 'string', description: 'args.path value used for reloads.' },
          tsc: { type: 'string', description: 'Compiler file that was spawned.' },
          compiles: { type: 'integer', description: 'Completed compilations so far.' },
          errors: {
            type: 'array',
            description: 'Compiler errors from the latest compilation (at most 20).',
            items: {
              type: 'object',
              additionalProperties: false,
              properties: {
                file: { type: 'string' },
                line: { type: 'integer' },
                column: { type: 'integer' },
                code: { type: 'string' },
                message: { type: 'string' },
              },
            },
          },
          lastReload: {
            oneOf: [
              {
                type: 'object',
                additionalProperties: false,
                properties: {
                  ok: { type: 'boolean' },
                  code: { oneOf: [{ type: 'string' }, { type: 'null' }] },
                  detail: { type: 'string' },
                  path: { type: 'string' },
                  at: { type: 'integer' },
                },
              },
              { type: 'null' },
            ],
            description: 'Most recent automatic reload result.',
          },
          lastExit: {
            oneOf: [
              {
                type: 'object',
                additionalProperties: false,
                properties: {
                  code: { oneOf: [{ type: 'integer' }, { type: 'null' }] },
                  signal: { oneOf: [{ type: 'string' }, { type: 'null' }] },
                  at: { type: 'integer' },
                  error: { type: 'string' },
                },
              },
              { type: 'null' },
            ],
            description: 'Last process exit (null while it has never exited).',
          },
          output: { type: 'string', description: 'Tail of the tsc output (bounded to 8000 chars).' },
          reused: { type: 'boolean', description: 'true when an existing watcher was reused instead of spawned.' },
          stopped: { type: 'boolean', description: 'true when this call stopped a watcher.' },
        },
      },
      fallback: (error) => ({ dir: '', status: 'error', code: String(error?.code ?? ''), pid: null, compiles: 0, errors: [], lastReload: null, output: '', reused: false, stopped: false }),
      async execute(args, exec) {
        const rawDir = args?.dir
        if (typeof rawDir !== 'string' || !rawDir.trim()) throw new TypeError('dir 必须是插件源码目录路径')
        if (args?.target !== undefined && typeof args.target !== 'string') throw new TypeError('target 必须是字符串')
        if (args?.stop !== undefined && typeof args.stop !== 'boolean') throw new TypeError('stop 必须是布尔值')
        const dir = rawDir.trim()
        const target = typeof args?.target === 'string' && args.target.trim() ? args.target.trim() : undefined

        const mode = args?.stop === true ? 'stop' : (args?.stop === false ? 'ensure' : 'toggle')
        const existing = watches.get(dir)
        if (mode === 'stop' || (mode === 'toggle' && existing && watches.isRunning(existing))) {
          const entry = await watches.stop(dir)
          if (!entry) {
            const absolute = path.resolve(dir)
            return { ok: true, stopped: true, dir: absolute, status: 'stopped', pid: null, text: `no watcher for ${absolute}` }
          }
          return shapeEntry(entry, { stopped: true, note: 'stopped' })
        }

        let started
        try {
          started = await watches.start(dir, target, exec?.signal)
        } catch (error) {
          if (error?.code !== 'typescript_missing') throw error
          const absolute = path.resolve(dir)
          return {
            ok: false,
            code: 'typescript_missing',
            dir: absolute,
            status: 'failed',
            pid: null,
            compiles: 0,
            errors: [],
            lastReload: null,
            output: '',
            reused: false,
            stopped: false,
            text: `typescript_missing dir=${absolute}\n${error.message}`,
          }
        }
        const { entry, reused } = started
        // 给 tsc 一点时间吐出 "Starting compilation" 或 spawn 错误，别把 starting 当最终态回给模型。
        if (!reused) await new Promise((resolve) => {
          const timer = setTimeout(resolve, 300)
          timer.unref?.()
        })
        return shapeEntry(entry, { reused })
      },
    }),

    tool({
      name: 'koishi_status',
      description: 'Report bridge state without touching the connection: readiness, endpoint, negotiated server '
        + 'info, buffered log count, and the last error (if any).',
      parameters: emptyParameters(),
      async execute() {
        const info = bridge.describe()
        const last = bridge.logs[bridge.logs.length - 1]
        const lines = [
          `state=${info.state} ready=${info.ready} url=${info.url}`,
          `server=${info.platform ?? '-'} selfId=${info.selfId ?? '-'} channel=${info.channelId ?? '-'}`,
          `adapter=${info.adapterVersion ?? '-'} node=${info.node ?? '-'} protocol=${info.protocol ?? '-'}`,
          `features=${info.features.length ? info.features.join(',') : '(none)'}`,
          `connectedAt=${info.connectedAt ? new Date(info.connectedAt).toISOString() : '-'}`,
          `logs=${info.bufferedLogs}/${info.maxLogs} replies=${info.bufferedReplies}/${info.maxReplies} commands=${info.pendingCommands}`,
          `last=${last ? `${new Date(last.ts).toISOString()} ${last.level} [${last.name}] ${last.content}` : '-'}`,
        ]
        if (info.lastError) lines.push(`lastError=${info.lastError}`)
        return { ok: true, text: lines.join('\n') }
      },
    }),

    tool({
      name: 'koishi_send',
      description: 'Send a plain-text test message from DSH to Koishi over the bridge (message frame, c→s). '
        + 'Connects on demand, so a dropped link reconnects automatically. The server builds a session from the '
        + 'frame and dispatches it; a synchronous failure comes back as a non-fatal error frame. Returns the sent frame id.',
      parameters: {
        type: 'object',
        additionalProperties: false,
        required: ['text'],
        properties: {
          text: {
            type: 'string',
            description: 'Plain text to send (quote/at are flattened to text by the server; images are ignored).',
          },
          channelId: {
            type: 'string',
            description: 'Target channel id; defaults to ready.channelId (dsh:dev).',
          },
        },
      },
      async execute(args) {
        const text = args?.text
        if (typeof text !== 'string' || !text.length) throw new TypeError('text 必须是非空字符串')
        const result = await bridge.sendMessage(text, args?.channelId)
        return { ok: true, text: `sent id=${result.id} channel=${result.channelId} bytes=${Buffer.byteLength(text, 'utf8')}` }
      },
    }),

    tool({
      name: 'koishi_expect',
      description: 'Send a plain-text message and wait for the bot reply that follows it, then match that reply. '
        + '`expect` is used as a JavaScript regular expression; if it is not a valid regex it is matched as a '
        + 'literal substring instead. Resolves as soon as a matching reply arrives, otherwise when timeoutMs expires. '
        + 'Returns { pass, reply, elapsedMs, logs, timeout }: pass=false on mismatch or timeout (never throws), and '
        + 'when it fails, logs carries the adapter-side warn/error log lines buffered during that window '
        + '(falling back to every warn/error line if the adapter logged none). '
        + 'Replies are matched only from the moment of sending, in the sent channel; they are not consumed from koishi_read.',
      parameters: {
        type: 'object',
        additionalProperties: false,
        required: ['input', 'expect'],
        properties: {
          input: {
            type: 'string',
            description: 'Plain text to send to Koishi, e.g. "ping".',
          },
          expect: {
            type: 'string',
            description: 'JavaScript regular expression (e.g. v3\\+ping for the literal "v3+ping") or, if it does not compile, a literal substring.',
          },
          timeoutMs: {
            type: 'integer',
            description: 'How long to wait for a matching reply, 100-30000. Defaults to 3000.',
          },
          channelId: {
            type: 'string',
            description: 'Target channel id; defaults to ready.channelId (dsh:dev).',
          },
        },
      },
      outputSchema: {
        required: ['pass', 'reply', 'elapsedMs', 'logs'],
        properties: {
          pass: { type: 'boolean', description: 'true only when a reply arrived within timeoutMs and matched.' },
          reply: { type: 'string', description: 'Last reply text seen (empty when nothing arrived).' },
          elapsedMs: { type: 'integer', description: 'Wall time from send to settle.' },
          logs: {
            type: 'array',
            items: { type: 'string' },
            description: 'Adapter-side warn/error log lines from the wait window; populated only on failure.',
          },
          timeout: { type: 'boolean', description: 'true when the wait expired instead of matching.' },
        },
      },
      fallback: () => ({ pass: false, reply: '', elapsedMs: 0, logs: [], timeout: false }),
      async execute(args) {
        const input = args?.input
        if (typeof input !== 'string' || !input.length) throw new TypeError('input 必须是非空字符串')
        const expected = args?.expect
        if (typeof expected !== 'string' || !expected.length) throw new TypeError('expect 必须是非空字符串')
        const timeoutMs = clampInt(args?.timeoutMs, DEFAULT_EXPECT_TIMEOUT_MS, 100, MAX_EXPECT_TIMEOUT_MS)
        const channelId = typeof args?.channelId === 'string' && args.channelId.trim()
          ? args.channelId.trim()
          : undefined
        let pattern = null
        try {
          pattern = new RegExp(expected)
        } catch {
          pattern = null // 非法正则退化成子串匹配，不把 expect 的笔误算成链路错误。
        }

        const started = Date.now()
        const deadline = started + timeoutMs
        const logMark = bridge.logs.length
        let cursor = bridge.replySeq
        let reply = ''
        let matched = false
        let timedOut = false

        try {
          const sent = await bridge.sendMessage(input, channelId)
          while (!matched) {
            // 逐条测试 mark 之后到达的回复；不匹配就继续等，reply 保留最后一条便于回显。
            for (;;) {
              const row = bridge.replies.find((item) => item.seq > cursor && item.channelId === sent.channelId)
              if (!row) break
              cursor = row.seq
              reply = row.plain
              matched = pattern ? pattern.test(row.plain) : row.plain.includes(expected)
              if (matched) break
            }
            if (matched) break
            const remaining = deadline - Date.now()
            if (remaining <= 0) {
              timedOut = true
              break
            }
            await bridge.waitForReply(Math.min(remaining, 250))
          }
        } catch (error) {
          const elapsedMs = Date.now() - started
          return {
            ok: false,
            pass: false,
            reply,
            elapsedMs,
            logs: [`bridge: ${messageOf(error)}`],
            timeout: false,
            text: `pass=false elapsed=${elapsedMs}ms bridge error=${messageOf(error)}`,
          }
        }

        const elapsedMs = Date.now() - started
        const logs = []
        if (!matched) {
          const window = bridge.logs.slice(logMark)
          // adapter 的失败几乎都走 warn（error 留给崩溃），所以两个级别都算线索。
          const errors = window.filter((row) => row.level === 'error' || row.level === 'warn')
          const adapterErrors = errors.filter((row) => /adapter/i.test(row.name))
          // 优先 adapter 自己的 warn/error；它一条都没记时退回窗口内全部，别把线索藏掉。
          for (const row of (adapterErrors.length ? adapterErrors : errors).slice(-MAX_EXPECT_LOGS)) {
            logs.push(`${formatClock(row.ts)} ${row.level} [${row.name}] ${row.content}`)
          }
        }

        const lines = [
          `pass=${matched} elapsed=${elapsedMs}ms${timedOut ? ' timeout=true' : ''}`,
          `expect=${expected}`,
          `reply=${reply ? truncate(reply, 2000) : '(none)'}`,
        ]
        if (logs.length) lines.push(`logs:
${logs.join('\n')}`)
        else if (!matched) lines.push('logs: (no warn/error logs in this window)')
        return {
          ok: matched,
          pass: matched,
          reply,
          elapsedMs,
          logs,
          timeout: timedOut,
          text: lines.join('\n'),
        }
      },
    }),

    tool({
      name: 'koishi_logs',
      description: 'Read Koishi logs forwarded over the bridge (newest last). Use it after an action to see what '
        + 'Koishi actually did. The client keeps a bounded ring buffer (maxLogs).',
      parameters: {
        type: 'object',
        additionalProperties: false,
        properties: {
          limit: {
            type: 'integer',
            description: 'How many trailing lines to return, 1-200. Defaults to 50.',
          },
          level: {
            type: 'string',
            enum: LOG_LEVELS,
            description: 'Only return lines at this level.',
          },
        },
      },
      async execute(args) {
        const limit = Math.max(1, Math.min(200, Number(args?.limit) || 50))
        const level = args?.level
        if (level !== undefined && !LOG_LEVELS.includes(level)) {
          throw new TypeError(`未知日志级别：${level}（可选 ${LOG_LEVELS.join('/')}）`)
        }
        const rows = bridge.logs.filter((row) => !level || row.level === level).slice(-limit)
        if (!rows.length) {
          return { ok: true, text: level ? `no ${level} logs buffered` : 'no logs buffered' }
        }
        return {
          ok: true,
          text: rows
            .map((row) => `${new Date(row.ts).toISOString()} ${row.level} [${row.name}] ${row.content}`)
            .join('\n'),
        }
      },
    }),

    tool({
      name: 'koishi_read',
      description: 'Read bot replies buffered from message frames (s→c) over the bridge, oldest unread first. '
        + 'Returns one line per reply as "HH:MM:SS [channel] text". If nothing is unread it waits up to waitMs '
        + 'for one reply; on timeout it returns "(no reply within Nms)" and still succeeds. Reads a bounded ring '
        + 'buffer (100 replies) that is separate from the log buffer.',
      parameters: {
        type: 'object',
        additionalProperties: false,
        properties: {
          limit: {
            type: 'integer',
            description: 'How many unread replies to return, 1-50. Defaults to 20.',
          },
          waitMs: {
            type: 'integer',
            description: 'How long to wait for a reply when none is unread, 0-15000. Defaults to 3000.',
          },
        },
      },
      async execute(args) {
        const limit = clampInt(args?.limit, DEFAULT_REPLY_LIMIT, 1, MAX_REPLY_LIMIT)
        const waitMs = clampInt(args?.waitMs, DEFAULT_READ_WAIT_MS, 0, MAX_READ_WAIT_MS)
        const rows = await bridge.readReplies(limit, waitMs)
        if (!rows.length) return { ok: true, text: `(no reply within ${waitMs}ms)` }
        return {
          ok: true,
          text: rows
            .map((row) => `${formatClock(row.ts)} [${row.channelId}] ${row.plain}`)
            .join('\n'),
        }
      },
    }),

    tool({
      name: 'koishi_disconnect',
      description: 'Close the bridge socket without touching the Koishi process or its bot. State returns to idle; '
        + 'the next koishi_* call reconnects on demand.',
      parameters: emptyParameters(),
      async execute() {
        bridge.close()
        return { ok: true, text: 'disconnected (state=idle)' }
      },
    }),
  ]
}

/**
 * 把一个 watch 条目拼成 koishi_dev 的返回：文本给模型看，结构化字段给程序用。
 * @param {DevWatchEntry} entry - 目标条目。
 * @param {{reused?:boolean, stopped?:boolean, note?:string}} extra - 本次调用的动作标记。
 * @returns {object} 工具结果。
 */
function shapeEntry(entry, extra) {
  const snapshot = entry.snapshot()
  const lines = [
    `${extra.stopped ? 'stopped' : (extra.reused ? 'already watching' : 'watching')} dir=${snapshot.dir}`,
    `status=${snapshot.status} pid=${snapshot.pid ?? '-'} compiles=${snapshot.compiles}`,
    `target=${snapshot.target}`,
    `tsc=${snapshot.tsc}`,
  ]
  if (snapshot.errors.length) {
    lines.push('errors:')
    for (const row of snapshot.errors) {
      lines.push(`  ${row.file}(${row.line},${row.column}) ${row.code}: ${row.message}`)
    }
  }
  if (snapshot.lastReload) {
    const reload = snapshot.lastReload
    lines.push(['lastReload=' + (reload.ok ? 'ok' : 'failed'), reload.code, reload.detail].filter(Boolean).join(' '))
  }
  if (snapshot.lastExit?.error) lines.push(`startError=${snapshot.lastExit.error}`)
  const output = snapshot.output.trimEnd().split('\n').slice(-6)
  if (output.length && output[0]) lines.push(`output(tail):\n${output.join('\n')}`)
  if (extra.note) lines.push(extra.note)
  return {
    ok: snapshot.status !== 'failed',
    code: '',
    text: lines.join('\n'),
    ...snapshot,
    reused: extra.reused === true,
    stopped: extra.stopped === true,
  }
}

/**
 * 把 result 帧的 data 归一化成 sendCommand 的返回形状；缺字段一律降级，不抛错。
 * @param {object} data - result 帧的 data。
 * @returns {{ok:boolean, detail:string, code:string|null, entries:string[], key:string|null, file:string|null, installed:string[], output:string, reload:{ok:boolean, detail:string, code:string|null}|null}} 归一化结果。
 */
function normalizeCommandResult(data) {
  const payload = data && typeof data === 'object' ? data : {}
  return {
    ok: payload.ok === true,
    detail: typeof payload.detail === 'string' ? payload.detail : '',
    code: typeof payload.code === 'string' && payload.code ? payload.code : null,
    entries: Array.isArray(payload.entries) ? payload.entries.map((entry) => String(entry)) : [],
    key: typeof payload.key === 'string' && payload.key ? payload.key : null,
    file: typeof payload.file === 'string' && payload.file ? payload.file : null,
    installed: Array.isArray(payload.installed) ? payload.installed.map((name) => String(name)) : [],
    output: typeof payload.output === 'string' ? payload.output : '',
    reload: normalizeReload(payload.reload),
  }
}

/**
 * 归一化 result 里的 reload 子结果：安装成功但热重载失败时不能当成全成功。
 * @param {unknown} value - payload.reload。
 * @returns {{ok:boolean, detail:string, code:string|null}|null} 归一化结果；没有该字段返回 null。
 */
function normalizeReload(value) {
  if (!value || typeof value !== 'object') return null
  return {
    ok: value.ok === true,
    detail: typeof value.detail === 'string' ? value.detail : '',
    code: typeof value.code === 'string' && value.code ? value.code : null,
  }
}

/** 无参数工具的空对象 schema。 */
function emptyParameters() {
  return { type: 'object', additionalProperties: false, properties: {} }
}

/**
 * 给一个工具补上 DSH 要求的 output 契约与错误兜底。
 * @param {object} spec - { name, description, parameters, execute }。
 * @returns {object} 完整 ToolDefinition。
 */
function tool(spec) {
  const extra = spec.outputSchema && typeof spec.outputSchema === 'object' ? spec.outputSchema : {}
  const extraProperties = extra.properties && typeof extra.properties === 'object' ? extra.properties : {}
  return {
    name: spec.name,
    description: spec.description,
    parameters: spec.parameters,
    output: {
      // 注意：output.schema 走的是 DSH 的受支持 JSON Schema 子集（register 会断言），
      // 所以 required 必须在对象层写成数组，不能挂在属性上。
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: {
          ok: { type: 'boolean', description: 'Whether the call succeeded.' },
          text: { type: 'string', description: 'Human/model-readable result, always present.' },
          ...extraProperties,
        },
        required: ['ok', 'text', ...(Array.isArray(extra.required) ? extra.required : [])],
      },
      render: (args, value) => {
        if (typeof spec.render === 'function') {
          const rendered = spec.render(args, value)
          if (typeof rendered === 'string') return [{ type: 'text', text: rendered }]
          if (Array.isArray(rendered)) return rendered
        }
        return [{ type: 'text', text: typeof value?.text === 'string' ? value.text : '' }]
      },
    },
    async execute(args, exec) {
      try {
        const result = await spec.execute(args ?? {}, exec)
        return { ...result, ok: result?.ok !== false, text: String(result?.text ?? '') }
      } catch (error) {
        // 失败也要满足各自 output.schema 的必填字段，否则会被判成 invalid output。
        const fallback = typeof spec.fallback === 'function' ? spec.fallback(error) : {}
        return { ...fallback, ok: false, text: `${error?.name ?? 'Error'}: ${messageOf(error)}` }
      }
    },
  }
}

/**
 * 归一化配置；url 的合法性留到 connect 时校验（避免插件加载即抛错）。
 * @param {unknown} config - loader 传来的配置。
 * @returns {{url:string, token:string, timeoutMs:number, maxLogs:number}} 归一化配置。
 */
function normalizeConfig(config) {
  const raw = config && typeof config === 'object' ? config : {}
  const env = typeof process === 'object' && process && process.env ? process.env : {}
  const url = typeof raw.url === 'string' && raw.url.trim()
    ? raw.url.trim()
    : (typeof env.DSH_KOISHI_URL === 'string' && env.DSH_KOISHI_URL
        ? env.DSH_KOISHI_URL
        : DEFAULT_URL)
  const token = typeof raw.token === 'string' && raw.token
    ? raw.token
    : (typeof env.DSH_KOISHI_TOKEN === 'string' ? env.DSH_KOISHI_TOKEN : '')
  return {
    url,
    token,
    timeoutMs: positiveInt(raw.timeoutMs, DEFAULT_TIMEOUT_MS),
    maxLogs: Math.min(MAX_MAX_LOGS, positiveInt(raw.maxLogs, DEFAULT_MAX_LOGS)),
  }
}

/** @returns {number} 正整数，否则回退。 */
function positiveInt(value, fallback) {
  const number = Number(value)
  return Number.isFinite(number) && number > 0 ? Math.floor(number) : fallback
}

/**
 * 优先用 ctx.logger(name)；没有就静默，绝不因为日志把插件搞挂。
 * @param {object} ctx - 宿主上下文。
 * @returns {object} 日志 facade。
 */
function safeLogger(ctx) {
  try {
    if (typeof ctx?.logger === 'function') return ctx.logger(name)
    if (ctx?.logger && typeof ctx.logger.info === 'function') return ctx.logger
  } catch {}
  return noopLogger()
}

/** @returns {object} 全静默 logger。 */
function noopLogger() {
  return { debug() {}, info() {}, warn() {}, error() {} }
}

/** @returns {string} 错误信息。 */
function messageOf(error) {
  if (error instanceof Error) return error.message
  if (error && typeof error === 'object' && 'message' in error) return String(error.message)
  return String(error)
}

/** @returns {string} 安全序列化任意值。 */
function safeStringify(value) {
  try {
    if (typeof value === 'string') return value
    return JSON.stringify(value)
  } catch {
    return String(value)
  }
}

/** @returns {string} 截断到上限。 */
function truncate(value, max) {
  return value.length > max ? `${value.slice(0, max)}…` : value
}

/**
 * 取字符串尾部并截断：包管理器输出看尾部比看开头有用。
 * @param {string} value - 原始输出。
 * @param {number} max - 字符上限。
 * @returns {string} 尾部（超长时前面加省略号）。
 */
function tail(value, max) {
  const text = typeof value === 'string' ? value : String(value ?? '')
  return text.length > max ? `…${text.slice(-(max - 1))}` : text
}

/**
 * 取整并夹紧到 [min, max]；undefined/NaN 回退默认值。
 * @param {unknown} value - 入参。
 * @param {number} fallback - 默认值。
 * @param {number} min - 下限。
 * @param {number} max - 上限。
 * @returns {number} 夹紧后的整数。
 */
function clampInt(value, fallback, min, max) {
  const number = Number(value)
  if (!Number.isFinite(number)) return fallback
  return Math.max(min, Math.min(max, Math.floor(number)))
}

/**
 * 回复行的本地时间 "HH:MM:SS"。
 * @param {number} ts - 毫秒时间戳。
 * @returns {string} 时钟字符串。
 */
function formatClock(ts) {
  const date = new Date(Number.isFinite(ts) ? ts : Date.now())
  return [date.getHours(), date.getMinutes(), date.getSeconds()]
    .map((part) => String(part).padStart(2, '0'))
    .join(':')
}

/**
 * 从 content 数组里兜底提取 text（服务端已保证 text，这里只防御缺字段）。
 * @param {unknown} content - 元素数组。
 * @returns {string} 拼出的纯文本。
 */
function extractText(content) {
  if (!Array.isArray(content)) return ''
  const parts = []
  const walk = (nodes) => {
    for (const node of nodes) {
      if (!node || typeof node !== 'object') continue
      if (node.type === 'text' && typeof node.attrs?.content === 'string') {
        parts.push(node.attrs.content)
      }
      if (Array.isArray(node.children)) walk(node.children)
    }
  }
  walk(content)
  return parts.join('')
}

