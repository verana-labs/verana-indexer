import { Buffer } from 'node:buffer'
import { type IncomingMessage, type Server, STATUS_CODES } from 'node:http'
import type { Duplex } from 'node:stream'
import { type RawData, WebSocketServer } from 'ws'
import { encodeTimeNs } from '../../core/encode'
import { type ActivityItem, type Db, toNs, toRowNumber } from '../../core/types'
import type { ApiConfig } from '../config'
import { problemOf, quote, shortText, toApiError } from '../framework/errors'
import { gate, readApiStateGuarded, type StateCache } from '../framework/state'
import { itemOfRow, renderIndexerEvents } from './indexer_event'
import { listRoutingResolvers, type RoutingResolver } from './routing'
import {
  type Filter,
  FilterError,
  isEmptyFilter,
  matches,
  NO_RESOLUTION,
  parseFilter,
  type Resolution,
  type RoutedItem,
  resolveFilters,
  routedOfItem,
} from './selection'

export const SUBSCRIBE_PATH = '/v5/indexer/subscribe'

// blocks read per query when the stream is behind
const CHUNK = 100

// What the hub needs of a WebSocket; `ws` sockets and test stubs both fit
export interface PeerSocket {
  readonly readyState: number
  readonly bufferedAmount: number
  send(data: string, options?: { compress?: boolean }, callback?: (error?: Error) => void): void
  close(code?: number, reason?: string): void
  terminate(): void
  ping(): void
  pause?(): void
  resume?(): void
  on(event: string, listener: (...args: never[]) => void): unknown
}

export interface SubscribeStats {
  // queries that read the items of a run of blocks
  itemLoads: number
  // blocks whose items were rendered
  renders: number
  // batches of filters whose names were resolved
  resolutions: number
  // blocks passed to the connections
  blocks: number
  // block messages sent
  sent: number
}

export interface SubscribeOptions {
  server: Server
  db: Db
  state: StateCache
  onProcessed: (listener: (height: number | null) => void) => () => void
  config: ApiConfig
  log?: { warn(message: string, data?: Record<string, unknown>): void }
  resolvers?: () => RoutingResolver[]
}

export interface SubscribeHub {
  stats: SubscribeStats
  connections(): number
  // adopts a socket that is already upgraded
  accept(ws: PeerSocket): void
  close(): Promise<void>
}

interface Subscription {
  filter: Filter
  key: string
  // first block this subscription delivers
  block: number
}

// A control message, read and checked when it arrives; `answers` is the number of `subscribe` messages it stands for
type Control =
  | { kind: 'reply'; text: string }
  | { kind: 'unsubscribe' }
  | { kind: 'subscribe'; filter: Filter; answers: number }

interface Client {
  ws: PeerSocket
  sub: Subscription | null
  alive: boolean
  overSince: number | null
  closing: boolean
  // control messages run one after the other, after `ready`; a `subscribe` that waits behind another takes its place
  backlog: Control[]
  busy: boolean
  subscribeTimer: ReturnType<typeof setTimeout> | null
}

interface Cursor {
  height: number
  timeNs: bigint
}

const OPEN = 1
const RUNNING_WAIT_MS = 1000
// messages waiting on one connection before it is no longer read
const BACKLOG_PAUSE = 64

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
  socket.end(`${lines.join('\r\n')}\r\n\r\n${body}`, () => socket.destroy())
}

export const attachSubscribe = (opts: SubscribeOptions): SubscribeHub => new Hub(opts)

class Hub implements SubscribeHub {
  readonly stats: SubscribeStats = { itemLoads: 0, renders: 0, resolutions: 0, blocks: 0, sent: 0 }
  private readonly wss: WebSocketServer
  private readonly clients = new Set<Client>()
  private cursor: Cursor | null = null
  private running: Promise<void> | null = null
  private again = false
  private retry: ReturnType<typeof setTimeout> | null = null
  private readonly timers: ReturnType<typeof setInterval>[] = []
  private readonly stopListening: () => void
  private readonly onUpgrade: (req: IncomingMessage, socket: Duplex, head: Buffer) => void
  private closed = false

  constructor(private readonly opts: SubscribeOptions) {
    const { ws } = opts.config
    this.wss = new WebSocketServer({ noServer: true, perMessageDeflate: false, maxPayload: ws.maxMessageBytes })
    this.onUpgrade = (req, socket, head) =>
      void this.upgrade(req, socket, head).catch(() => {
        socket.destroy()
      })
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

  // Upgrade

  private async upgrade(req: IncomingMessage, socket: Duplex, head: Buffer): Promise<void> {
    const { config, db } = this.opts
    socket.on('error', () => undefined)
    let pathname: string
    try {
      pathname = new URL(req.url ?? '', 'http://localhost').pathname
    } catch {
      pathname = ''
    }
    // the other stream of the API answers its own path
    if (pathname === '/v5/verifiable-trust/subscribe') return
    if (pathname !== SUBSCRIBE_PATH) {
      refuse(socket, 404, 'not found')
      return
    }
    try {
      // a fresh read: the cached state may still say running
      gate(await readApiStateGuarded(db, config.retryAfterSeconds), {
        whenStopped: false,
        retryAfterSeconds: config.retryAfterSeconds,
      })
    } catch (error) {
      const e = toApiError(error, config.retryAfterSeconds)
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

  // Connections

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
      backlog: [],
      busy: true,
      subscribeTimer: null,
    }
    this.clients.add(client)
    client.subscribeTimer = setTimeout(() => this.drop(client, 1008, 'no subscribe'), limits.subscribeTimeoutMs)
    client.subscribeTimer.unref()
    ws.on('message', (data: RawData) => {
      if (client.closing) return
      let control: Control
      try {
        control = this.parseControl(data)
      } catch (error) {
        this.failControl(client, error)
        return
      }
      this.enqueue(client, control)
    })
    ws.on('pong', () => {
      client.alive = true
    })
    ws.on('close', () => this.forget(client))
    ws.on('error', () => this.forget(client))
    void this.sendReady(client).then(() => {
      client.busy = false
      void this.drain(client)
    })
  }

  private async sendReady(client: Client): Promise<void> {
    try {
      const st = await this.opts.state.get()
      const segment = st.segments[st.segments.length - 1]
      if (!segment || st.processedTimeNs === null) throw new Error('no processed block')
      this.send(
        client,
        JSON.stringify({
          type: 'ready',
          chain_id: segment.chainId,
          block: String(st.processedHeight + 1),
          block_time: encodeTimeNs(st.processedTimeNs, 'sub'),
          block_interval_ms: this.opts.config.blockIntervalMs,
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

  // Closes a connection; the peer gets the grace time to answer the close frame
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

  // Control messages

  private parseControl(data: RawData): Control {
    const text = Array.isArray(data)
      ? Buffer.concat(data).toString('utf8')
      : Buffer.from(data as ArrayBuffer).toString('utf8')
    let message: unknown
    try {
      message = JSON.parse(text)
    } catch {
      return this.refusal('the message is not valid JSON')
    }
    if (message === null || typeof message !== 'object' || Array.isArray(message)) {
      return this.refusal('the message must be a JSON object')
    }
    const body = message as Record<string, unknown>
    if (body.action === 'unsubscribe') return { kind: 'unsubscribe' }
    if (body.action !== 'subscribe') {
      return this.refusal(
        typeof body.action === 'string'
          ? `unknown action ${quote(body.action)}`
          : 'action must be "subscribe" or "unsubscribe"'
      )
    }
    try {
      return { kind: 'subscribe', filter: parseFilter(body, 'subscribe'), answers: 1 }
    } catch (error) {
      if (error instanceof FilterError) return this.refusal(error.message)
      throw error
    }
  }

  private refusal(message: string): Control {
    return { kind: 'reply', text: JSON.stringify({ type: 'error', code: 400, message: shortText(message) }) }
  }

  private failControl(client: Client, error: unknown): void {
    this.opts.log?.warn('control message failed', { error: error instanceof Error ? error.message : String(error) })
    this.drop(client, 1011, 'internal error')
  }

  private enqueue(client: Client, control: Control): void {
    const last = client.backlog[client.backlog.length - 1]
    if (control.kind === 'subscribe' && last?.kind === 'subscribe') {
      last.filter = control.filter
      last.answers += control.answers
    } else {
      client.backlog.push(control)
    }
    if (client.backlog.length >= BACKLOG_PAUSE) client.ws.pause?.()
    void this.drain(client)
  }

  private async drain(client: Client): Promise<void> {
    if (client.busy) return
    client.busy = true
    for (let control = client.backlog.shift(); control; control = client.backlog.shift()) {
      try {
        await this.run(client, control)
      } catch (error) {
        this.failControl(client, error)
      }
    }
    client.busy = false
    client.ws.resume?.()
  }

  private async run(client: Client, control: Control): Promise<void> {
    if (client.closing) return
    if (control.kind === 'reply') this.send(client, control.text)
    else if (control.kind === 'unsubscribe') client.sub = null
    else await this.activate(client, control.filter, control.answers)
  }

  // The stream starts at the block after the last one processed, read now; the delivery cursor can lag behind it and
  // its blocks are not sent to a connection that starts later
  private async activate(client: Client, filter: Filter, answers: number): Promise<void> {
    await Promise.race([this.kick(), sleep(this.opts.config.pollIntervalMs)])
    if (client.closing) return
    const row = (await this.opts.db('indexer_state').where('id', 1).first('processed_height', 'processed_time_ns')) as
      | { processed_height: string | number; processed_time_ns: string | number | null }
      | undefined
    if (client.closing) return
    const cursor = this.cursor
    if (cursor === null || !row || row.processed_time_ns === null) {
      this.drop(client, 1013, 'try again later')
      return
    }
    // a block the stream passed while the read was running is never sent to this connection
    const processed: Cursor =
      toRowNumber(row.processed_height) > cursor.height
        ? { height: toRowNumber(row.processed_height), timeNs: toNs(row.processed_time_ns) }
        : cursor
    client.sub = { filter, key: JSON.stringify(filter), block: processed.height + 1 }
    if (client.subscribeTimer) clearTimeout(client.subscribeTimer)
    client.subscribeTimer = null
    const text = JSON.stringify({
      type: 'subscribed',
      block: String(processed.height + 1),
      block_time: encodeTimeNs(processed.timeNs, 'sub'),
    })
    for (let i = 0; i < answers; i++) if (!this.send(client, text)) break
  }

  // Sending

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
    this.stats.sent++
    return true
  }

  // True once the send buffer has stayed over the limit for the whole window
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

  // Delivery

  // Runs the delivery loop; resolves when the stream has caught up with what was processed when it started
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
    const { db } = this.opts
    const row = (await db('indexer_state').where('id', 1).first('processed_height', 'processed_time_ns')) as
      | { processed_height: string | number; processed_time_ns: string | number | null }
      | undefined
    if (!row || row.processed_time_ns === null) return
    const target: Cursor = { height: toRowNumber(row.processed_height), timeNs: toNs(row.processed_time_ns) }
    if (target.height <= 0) return
    if (this.cursor === null || target.height < this.cursor.height) {
      this.cursor = target
      return
    }
    while (this.cursor.height < target.height && !this.closed) {
      const rows = (await db('blocks')
        .where('height', '>', this.cursor.height)
        .andWhere('height', '<=', target.height)
        .orderBy('height')
        .limit(CHUNK)
        .select('height', 'time_ns')) as { height: string | number; time_ns: string | number }[]
      const last = rows[rows.length - 1]
      if (!last) {
        this.cursor = target
        return
      }
      const blocks = rows.map((r) => ({ height: toRowNumber(r.height), timeNs: toNs(r.time_ns) }))
      const top = blocks[blocks.length - 1]
      // nobody to deliver to: pass the run without reading it
      if (![...this.clients].some((c) => c.sub)) {
        this.cursor = top
        continue
      }
      const byHeight = await this.loadItems(blocks[0].height, top.height)
      for (const block of blocks) await this.deliver(block, byHeight.get(block.height) ?? [])
    }
  }

  private async loadItems(from: number, to: number): Promise<Map<number, ActivityItem[]>> {
    this.stats.itemLoads++
    const rows = (await this.opts
      .db('activity_items')
      .whereBetween('height', [from, to])
      .orderBy('id')
      .select('*')) as Record<string, unknown>[]
    const byHeight = new Map<number, ActivityItem[]>()
    for (const item of rows.map(itemOfRow)) {
      const list = byHeight.get(item.height)
      if (list) list.push(item)
      else byHeight.set(item.height, [item])
    }
    return byHeight
  }

  // One block: render once, then each connection takes its share and the cursor moves, in one step
  private async deliver(block: Cursor, items: ActivityItem[]): Promise<void> {
    const resolvers = (this.opts.resolvers ?? listRoutingResolvers)()
    const rendered = items.length === 0 ? [] : await renderIndexerEvents(this.opts.db, items, resolvers)
    if (items.length > 0) this.stats.renders++
    const texts = rendered.map((event) => JSON.stringify(event))
    const routed: RoutedItem[] = items.map(routedOfItem)
    const resolutions = new Map<string, Resolution>()
    // with no item nothing is matched, so no name needs resolving
    if (resolvers.length > 0 && items.length > 0) {
      for (;;) {
        const missing = new Map<string, Filter>()
        for (const c of this.clients) {
          if (c.sub && c.sub.block <= block.height && !resolutions.has(c.sub.key)) missing.set(c.sub.key, c.sub.filter)
        }
        if (missing.size === 0) break
        this.stats.resolutions++
        const keys = [...missing.keys()]
        const resolved = await resolveFilters(this.opts.db, [...missing.values()], resolvers)
        for (const [i, key] of keys.entries()) resolutions.set(key, resolved[i])
      }
    }
    // no await from here to the end: a subscription that starts now is placed after this block
    const head = `{"type":"block","block":"${block.height}","block_time":${JSON.stringify(encodeTimeNs(block.timeNs, 'sub'))},"events":[`
    const messages = new Map<string, string>()
    for (const client of [...this.clients]) {
      const sub = client.sub
      if (!sub || sub.block > block.height) continue
      const picked: number[] = []
      const all = isEmptyFilter(sub.filter)
      const resolution = resolutions.get(sub.key) ?? NO_RESOLUTION
      for (let i = 0; i < routed.length; i++) if (all || matches(routed[i], sub.filter, resolution)) picked.push(i)
      const signature = picked.join(',')
      let message = messages.get(signature)
      if (message === undefined) {
        message = `${head}${picked.map((i) => texts[i]).join(',')}]}`
        messages.set(signature, message)
      }
      this.send(client, message)
    }
    this.stats.blocks++
    this.cursor = block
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
    // a delivery step stuck on an unreachable database must not hold the shutdown
    if (this.running) await Promise.race([this.running.catch(() => undefined), sleep(RUNNING_WAIT_MS)])
  }
}
