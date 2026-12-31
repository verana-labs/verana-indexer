// Subscribe Changes: the change envelopes of every processed block over a WebSocket. Delivery reads what the recorder
// stored (the code path of List Changes), one block after the other.
import { Buffer } from 'node:buffer'
import { type IncomingMessage, type Server, STATUS_CODES } from 'node:http'
import type { Duplex } from 'node:stream'
import { type RawData, WebSocketServer } from 'ws'
import { cleanText } from '../../core/encode/sanitize'
import { vtSchemas } from '../../resolver/schemas'
import { type Subscribed, stable } from '../../resolver/stream'
import type { ApiConfig } from '../config'
import { ApiError, isStorageError, problemOf, shortText, toApiError } from '../framework/errors'
import type { PeerSocket } from '../indexer/subscribe'
import { BlockData, timeText } from './changes'
import { storedId, textDigest } from './params'
import type { Selector, VtPorts } from './types'

export const VT_SUBSCRIBE_PATH = '/v5/verifiable-trust/subscribe'

export interface VtSubscribeOptions {
  server: Server
  ports: VtPorts
  config: ApiConfig
  // a block was processed
  onProcessed: (listener: (height: number | null) => void) => () => void
  // throws an ApiError while the indexer cannot serve (not running)
  admit?: () => Promise<void>
  log?: { warn(message: string, data?: Record<string, unknown>): void }
}

export interface VtSubscribeHub {
  connections(): number
  accept(ws: PeerSocket): void
  close(): Promise<void>
}

interface Subscription {
  selector: Selector
  channels: Subscribed
  key: string
  // first block this subscription delivers
  block: number
}

interface Client {
  ws: PeerSocket
  sub: Subscription | null
  alive: boolean
  overSince: number | null
  closing: boolean
  queue: Promise<void>
  subscribeTimer: ReturnType<typeof setTimeout> | null
}

const OPEN = 1
// Shares of one block read at the same time
const READ_CONCURRENCY = 4
const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms).unref())

const refuse = (socket: Duplex, status: number, detail: string, headers: Record<string, string> = {}): void => {
  const body = JSON.stringify(problemOf(status, detail))
  const lines = [
    `HTTP/1.1 ${status} ${STATUS_CODES[status] ?? 'Error'}`,
    'Content-Type: application/problem+json',
    `Content-Length: ${Buffer.byteLength(body)}`,
    'Connection: close',
    ...Object.entries(headers).map(([name, value]) => `${name}: ${value}`),
  ]
  socket.end(`${lines.join('\r\n')}\r\n\r\n${body}`)
}

// The subscribe message as the schema allows it
export function parseSubscribe(
  message: unknown
): { action: 'subscribe'; sub: Omit<Subscription, 'block'> } | { action: 'unsubscribe' } {
  const check = vtSchemas().validator('subscribe.schema.json')
  let valid = false
  try {
    valid = check(message)
  } catch (error) {
    // a value nested beyond what the validator can compare does not conform
    if (!(error instanceof RangeError)) throw error
    check.errors = null
  }
  if (!valid) {
    const first = check.errors?.[0]
    throw new ApiError(400, first ? `${first.instancePath || 'message'} ${first.message}` : 'invalid message')
  }
  const m = message as Record<string, unknown>
  if (m.action === 'unsubscribe') return { action: 'unsubscribe' }
  const channels: Subscribed = {}
  for (const [name, value] of Object.entries(m.channels as Record<string, unknown>)) {
    channels[name as keyof Subscribed] =
      typeof value === 'object' &&
      value !== null &&
      (value as { includeDepositChanges?: boolean }).includeDepositChanges
        ? { includeDepositChanges: true }
        : true
  }
  const selector: Selector = {}
  for (const k of ['dids', 'corporationId', 'vsAccounts', 'schemaIds', 'includeIssuers'] as const) {
    if (m[k] !== undefined) (selector as Record<string, unknown>)[k] = m[k]
  }
  // text the database cannot hold and ids beyond its range name nothing
  if (selector.dids) selector.dids = selector.dids.map(cleanText)
  if (selector.corporationId !== undefined) selector.corporationId = storedId(selector.corporationId)
  if (selector.schemaIds) selector.schemaIds = selector.schemaIds.map(storedId)
  return { action: 'subscribe', sub: { selector, channels, key: textDigest(stable({ selector, channels })) } }
}

export const attachVtSubscribe = (opts: VtSubscribeOptions): VtSubscribeHub => new Hub(opts)

class Hub implements VtSubscribeHub {
  private readonly wss: WebSocketServer
  private readonly clients = new Set<Client>()
  // the last block delivered
  private cursor: number | null = null
  // who has been sent the block being delivered, kept for a retry of it
  private served: { height: number; subs: Map<Client, Subscription> } | null = null
  private running: Promise<void> | null = null
  private again = false
  private retry: ReturnType<typeof setTimeout> | null = null
  private readonly timers: ReturnType<typeof setInterval>[] = []
  private readonly stopListening: () => void
  private readonly onUpgrade: (req: IncomingMessage, socket: Duplex, head: Buffer) => void
  private closed = false

  constructor(private readonly opts: VtSubscribeOptions) {
    const { ws } = opts.config
    this.wss = new WebSocketServer({ noServer: true, perMessageDeflate: false, maxPayload: ws.maxMessageBytes })
    this.onUpgrade = (req, socket, head) => {
      let pathname = ''
      try {
        pathname = new URL(req.url ?? '', 'http://localhost').pathname
      } catch {
        // not a path
      }
      if (pathname !== VT_SUBSCRIBE_PATH) return
      void this.upgrade(req, socket, head).catch(() => socket.destroy())
    }
    opts.server.on('upgrade', this.onUpgrade)
    this.stopListening = opts.onProcessed(() => void this.kick())
    const sweep = setInterval(() => this.sweep(), Math.min(1000, Math.max(5, Math.floor(ws.backpressureWindowMs / 4))))
    const ping = setInterval(() => this.pingAll(), ws.pingIntervalMs)
    sweep.unref()
    ping.unref()
    this.timers.push(sweep, ping)
  }

  connections(): number {
    return this.clients.size
  }

  private async upgrade(req: IncomingMessage, socket: Duplex, head: Buffer): Promise<void> {
    socket.on('error', () => undefined)
    try {
      await this.opts.admit?.()
    } catch (error) {
      const e = toApiError(error, this.opts.config.retryAfterSeconds)
      if (!socket.destroyed) {
        refuse(
          socket,
          e.status,
          e.detail,
          e.retryAfterSeconds === null ? {} : { 'Retry-After': String(e.retryAfterSeconds) }
        )
      }
      return
    }
    if (socket.destroyed || this.closed) {
      socket.destroy()
      return
    }
    this.wss.handleUpgrade(req, socket, head, (ws) => this.accept(ws))
  }

  accept(ws: PeerSocket): void {
    const { ws: limits } = this.opts.config
    if (this.closed || this.clients.size >= limits.maxConnections) {
      ws.close(1013, 'server overloaded')
      this.terminateLater(ws)
      return
    }
    const client: Client = {
      ws,
      sub: null,
      alive: true,
      overSince: null,
      closing: false,
      queue: Promise.resolve(),
      subscribeTimer: null,
    }
    this.clients.add(client)
    client.subscribeTimer = setTimeout(() => this.drop(client, 1008, 'no subscribe'), limits.subscribeTimeoutMs)
    client.subscribeTimer.unref()
    ws.on('message', (data: RawData) => {
      if (client.closing) return
      client.queue = client.queue
        .then(() => this.control(client, data))
        .catch((error) => {
          this.opts.log?.warn('control message failed', {
            error: error instanceof Error ? error.message : String(error),
          })
          this.drop(client, 1011, 'internal error')
        })
    })
    ws.on('pong', () => {
      client.alive = true
    })
    ws.on('close', () => this.forget(client))
    ws.on('error', () => this.forget(client))
    client.queue = this.sendReady(client)
  }

  private async sendReady(client: Client): Promise<void> {
    try {
      const head = await this.opts.ports.head()
      this.send(
        client,
        JSON.stringify({
          type: 'ready',
          block: String(head.height + 1),
          blockTime: timeText(head.timeNs),
          blockIntervalMs: this.opts.config.blockIntervalMs,
        })
      )
    } catch {
      this.drop(client, 1013, 'try again later')
    }
  }

  private forget(client: Client): void {
    client.closing = true
    client.sub = null
    if (client.subscribeTimer) clearTimeout(client.subscribeTimer)
    client.subscribeTimer = null
    this.clients.delete(client)
  }

  private drop(client: Client, code: number, reason: string): void {
    if (client.closing) return
    client.closing = true
    client.sub = null
    if (client.subscribeTimer) clearTimeout(client.subscribeTimer)
    client.subscribeTimer = null
    try {
      client.ws.close(code, reason)
    } catch {
      // already closed
    }
    this.terminateLater(client.ws)
  }

  private terminateLater(ws: PeerSocket): void {
    const timer = setTimeout(() => {
      try {
        ws.terminate()
      } catch {
        // already gone
      }
    }, this.opts.config.ws.closeGraceMs)
    timer.unref()
  }

  private async control(client: Client, data: RawData): Promise<void> {
    if (client.closing) return
    const text = Array.isArray(data)
      ? Buffer.concat(data).toString('utf8')
      : Buffer.from(data as ArrayBuffer).toString('utf8')
    let parsed: ReturnType<typeof parseSubscribe>
    try {
      let message: unknown
      try {
        message = JSON.parse(text)
      } catch {
        throw new ApiError(400, 'the message is not valid JSON')
      }
      parsed = parseSubscribe(message)
    } catch (error) {
      if (error instanceof ApiError) {
        this.send(client, JSON.stringify({ type: 'error', code: 400, message: shortText(error.detail) }))
        return
      }
      throw error
    }
    if (parsed.action === 'unsubscribe') {
      client.sub = null
      return
    }
    await this.activate(client, parsed.sub)
  }

  // The stream starts at the block after the last one delivered, once the delivery has caught up with what was processed
  private async activate(client: Client, sub: Omit<Subscription, 'block'>): Promise<void> {
    await Promise.race([this.kick(), sleep(this.opts.config.pollIntervalMs)])
    if (client.closing) return
    const cursor = this.cursor
    if (cursor === null) {
      this.drop(client, 1013, 'try again later')
      return
    }
    const timeNs = await this.opts.ports.timeOf(cursor)
    if (client.closing) return
    // a block delivered while the time was read, or already sent to this connection, is not sent again
    const sent = this.served?.subs.has(client) ? this.served.height : 0
    const at = Math.max(cursor, this.cursor ?? cursor, sent)
    client.sub = { ...sub, block: at + 1 }
    if (client.subscribeTimer) clearTimeout(client.subscribeTimer)
    client.subscribeTimer = null
    this.send(
      client,
      JSON.stringify({
        type: 'subscribed',
        block: String(at + 1),
        blockTime: timeText(at === cursor ? timeNs : await this.opts.ports.timeOf(at)),
      })
    )
  }

  private send(client: Client, text: string): boolean {
    const { ws } = client
    if (client.closing || ws.readyState !== OPEN) return false
    if (this.overLimit(client)) {
      this.drop(client, 1011, 'the receive buffer is not drained')
      return false
    }
    try {
      ws.send(text, { compress: false })
    } catch {
      this.forget(client)
      return false
    }
    return true
  }

  private overLimit(client: Client): boolean {
    const { maxBufferedBytes, backpressureWindowMs } = this.opts.config.ws
    if (client.ws.bufferedAmount <= maxBufferedBytes) {
      client.overSince = null
      return false
    }
    const now = Date.now()
    if (client.overSince === null) client.overSince = now
    return now - client.overSince > backpressureWindowMs
  }

  private sweep(): void {
    for (const client of this.clients) {
      if (!client.closing && this.overLimit(client)) this.drop(client, 1011, 'the receive buffer is not drained')
    }
  }

  private pingAll(): void {
    for (const client of this.clients) {
      if (client.closing) continue
      if (!client.alive) {
        try {
          client.ws.terminate()
        } catch {
          // already gone
        }
        this.forget(client)
        continue
      }
      client.alive = false
      try {
        client.ws.ping()
      } catch {
        this.forget(client)
      }
    }
  }

  // Runs the delivery loop; resolves when it has caught up with what was processed when it started
  private kick(): Promise<void> {
    if (this.running) {
      this.again = true
      return this.running
    }
    const run = (async () => {
      do {
        this.again = false
        try {
          await this.step()
        } catch (error) {
          this.opts.log?.warn('block delivery failed', {
            error: error instanceof Error ? error.message : String(error),
          })
          this.later()
        }
      } while (this.again && !this.closed)
    })().finally(() => {
      this.running = null
    })
    this.running = run
    return run
  }

  private later(): void {
    if (this.retry || this.closed) return
    this.retry = setTimeout(() => {
      this.retry = null
      void this.kick()
    }, this.opts.config.pollIntervalMs)
    this.retry.unref()
  }

  private async step(): Promise<void> {
    const { ports } = this.opts
    const head = await ports.head()
    if (head.height <= 0) return
    if (this.cursor === null || head.height < this.cursor) {
      this.cursor = head.height
      this.served = null
      return
    }
    while (this.cursor < head.height && !this.closed) {
      await this.deliver(await this.indexedFrom(this.cursor + 1, head.height))
    }
  }

  // The first indexed block at or after `height`: a restart can leave blocks that were never indexed
  private async indexedFrom(height: number, head: number): Promise<{ height: number; timeNs: bigint }> {
    const { ports } = this.opts
    let at = height
    for (;;) {
      try {
        return { height: at, timeNs: await ports.timeOf(at) }
      } catch (error) {
        if (!(error instanceof RangeError)) throw error
        const next = await ports.nextHeight(at)
        if (next === null || next > head) throw error
        at = next
      }
    }
  }

  // One block: each subscription gets its share as soon as it is read; the cursor moves once all are sent. A share
  // that fails for one subscription closes that connection; a storage error leaves the block for the next try
  private async deliver({ height, timeNs }: { height: number; timeNs: bigint }): Promise<void> {
    const data = new BlockData(this.opts.ports, height)
    const messages = new Map<string, Promise<string>>()
    const [ecsFrom] = await this.opts.ports.ecsFromHeights([height])
    const head = `{"type":"block","block":"${height}","blockTime":${JSON.stringify(timeText(timeNs))},"ecsWhitelistFromHeight":"${ecsFrom}","changes":`
    if (this.served?.height !== height) this.served = { height, subs: new Map() }
    const served = this.served.subs
    const share = (sub: Subscription): Promise<string> => {
      let message = messages.get(sub.key)
      if (!message) {
        message = data.changes(sub.selector, sub.channels).then((changes) => `${head}${JSON.stringify(changes)}}`)
        messages.set(sub.key, message)
      }
      return message
    }
    // a connection that subscribes while the block is read takes the next round
    for (;;) {
      const targets = [...this.clients].flatMap((client) =>
        client.sub && client.sub.block <= height && served.get(client) !== client.sub
          ? [{ client, sub: client.sub }]
          : []
      )
      if (targets.length === 0) break
      // what every subscription needs fails them all: the block is left for the next try
      await data.envelopes()
      let next = 0
      let failed = false
      let failure: unknown
      const worker = async (): Promise<void> => {
        while (!failed) {
          const target = targets[next++]
          if (!target) return
          const { client, sub } = target
          let message: string
          try {
            message = await share(sub)
          } catch (error) {
            if (isStorageError(error)) {
              if (!failed) failure = error
              failed = true
              return
            }
            this.opts.log?.warn('subscription read failed', {
              error: error instanceof Error ? error.message : String(error),
            })
            this.drop(client, 1011, 'internal error')
            continue
          }
          if (failed || client.sub !== sub) continue
          served.set(client, sub)
          this.send(client, message)
        }
      }
      await Promise.all(Array.from({ length: Math.min(READ_CONCURRENCY, targets.length) }, worker))
      if (failed) throw failure
    }
    this.served = null
    this.cursor = height
  }

  async close(): Promise<void> {
    if (this.closed) return
    this.closed = true
    this.opts.server.off('upgrade', this.onUpgrade)
    this.stopListening()
    for (const timer of this.timers) clearInterval(timer)
    if (this.retry) clearTimeout(this.retry)
    const waits: Promise<void>[] = []
    for (const client of [...this.clients]) {
      waits.push(
        new Promise<void>((resolve) => {
          client.ws.on('close', () => resolve())
          this.drop(client, 1001, 'server shutting down')
          setTimeout(() => {
            try {
              client.ws.terminate()
            } catch {
              // already gone
            }
            resolve()
          }, 200).unref()
        })
      )
    }
    await Promise.all(waits)
    await new Promise<void>((resolve) => this.wss.close(() => resolve()))
    this.clients.clear()
    if (this.running) await Promise.race([this.running.catch(() => undefined), sleep(1000)])
  }
}
