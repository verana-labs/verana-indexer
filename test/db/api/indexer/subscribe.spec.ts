import { Buffer } from 'node:buffer'
import { EventEmitter } from 'node:events'
import { toBech32 } from '@cosmjs/encoding'
import { afterAll, afterEach, beforeAll, describe, expect, test } from '@jest/globals'
import WebSocket from 'ws'
import { apiConfig } from '../../../../src/api/config'
import eventsRoute from '../../../../src/api/indexer/events.route'
import type { IndexerEvent } from '../../../../src/api/indexer/indexer_event'
import { registerRoutingResolver, unregisterRoutingResolver } from '../../../../src/api/indexer/routing'
import { type PeerSocket, SUBSCRIBE_PATH } from '../../../../src/api/indexer/subscribe'
import { vsRoutingResolver } from '../../../../src/api/verifiable-service/routing'
import { Applier } from '../../../../src/core/apply/applier'
import { encodeTimeNs } from '../../../../src/core/encode'
import { RecordingSource } from '../../../../src/core/fetch/recording_source'
import type { BlockSource, GenesisDoc, RawBlock } from '../../../../src/core/fetch/source'
import type { Registry } from '../../../../src/core/registry'
import { loadM1Registry } from '../../../helper/m1_registry'
import { recordingFile } from '../../../helper/recordings'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { type ApiFixture, openApiFixture } from '../harness'

const SEG1 = recordingFile('seg1.jsonl.gz')
const SEG2 = recordingFile('seg2.jsonl.gz')
// last block of segment 1 and first block of segment 2
const SEG1_LAST = 918
const SEG2_FIRST = 919
const SEG2_LAST = 961
// the only signer of the recorded proposals
const SIGNER = 'verana1afk9zr2hn2jsac63h4hm60vl9z3e5u69gndzf7c99cqge3vzwjzsh3z8fv'
const OTHER = toBech32('verana', new Uint8Array(20).fill(7))

interface Msg {
  type: string
  block?: string
  block_time?: string
  events?: IndexerEvent[]
  code?: number
  message?: string
  chain_id?: string
  block_interval_ms?: number
}

let registry: Registry
beforeAll(async () => {
  registry = await loadM1Registry()
})

// A source that stops at `cap`, so a recording can be played in steps
class Capped implements BlockSource {
  constructor(
    private readonly inner: RecordingSource,
    private readonly cap: number
  ) {}
  genesis(): Promise<GenesisDoc> {
    return this.inner.genesis()
  }
  async latestHeight(): Promise<number> {
    return Math.min(this.cap, await this.inner.latestHeight())
  }
  blocks(from: number, to: number): AsyncIterable<RawBlock> {
    return this.inner.blocks(from, Math.min(to, this.cap))
  }
}

// Plays a recording up to `to` with the real applier; each commit notifies the API like the service does
async function advance(
  f: ApiFixture,
  file: string,
  to: number,
  options: { commitBlocks?: number; notify?: boolean } = {}
): Promise<void> {
  const applier = new Applier({
    db: f.t.db,
    registry,
    source: new Capped(new RecordingSource(file), to),
    follow: false,
    commitBlocks: options.commitBlocks ?? 1,
    onProcessed: options.notify === false ? undefined : (height) => f.api.notifyProcessed(height),
  })
  const result = await applier.run()
  if (result.status !== 'done') throw new Error(`replay stopped: ${JSON.stringify(result.error)}`)
}

// measurements go to stderr, next to the jest output
const report = (line: string): void => void process.stderr.write(`[subscribe] ${line}\n`)

const wsConfig = (over: Partial<ReturnType<typeof apiConfig>['ws']> = {}) => ({ ...apiConfig({}).ws, ...over })

async function open(
  options: { replayTo?: number; ws?: Partial<ReturnType<typeof apiConfig>['ws']>; blockIntervalMs?: number } = {}
): Promise<ApiFixture> {
  const f = await openApiFixture({
    replay: false,
    routes: [eventsRoute],
    config: {
      blockIntervalMs: options.blockIntervalMs ?? 200,
      pollIntervalMs: options.blockIntervalMs ?? 200,
      ws: wsConfig(options.ws),
    },
  })
  if (options.replayTo !== undefined) await advance(f, SEG1, options.replayTo, { commitBlocks: 100 })
  return f
}

// A test client that keeps every message
class Peer {
  readonly messages: Msg[] = []
  closed: { code: number; reason: string } | null = null
  private read = 0
  readonly ws: WebSocket
  readonly pings: number[] = []

  private constructor(ws: WebSocket) {
    this.ws = ws
    ws.on('message', (data) => this.messages.push(JSON.parse(data.toString())))
    ws.on('close', (code, reason) => {
      this.closed = { code, reason: reason.toString() }
    })
    ws.on('ping', () => this.pings.push(Date.now()))
    ws.on('error', () => undefined)
  }

  static async connect(
    f: ApiFixture,
    options: { headers?: Record<string, string>; path?: string; autoPong?: boolean } = {}
  ): Promise<Peer> {
    const ws = new WebSocket(`ws://127.0.0.1:${f.port}${options.path ?? SUBSCRIBE_PATH}`, {
      headers: options.headers,
      ...(options.autoPong === undefined ? {} : { autoPong: options.autoPong }),
    })
    const peer = new Peer(ws)
    await new Promise<void>((resolve, reject) => {
      ws.once('open', () => resolve())
      ws.once('unexpected-response', (_req, res) => reject(new Error(`status ${res.statusCode}`)))
      ws.once('error', reject)
    })
    return peer
  }

  send(message: unknown): void {
    this.ws.send(typeof message === 'string' ? message : JSON.stringify(message))
  }

  async until<T>(find: () => T | undefined, what: string, ms = 8000): Promise<T> {
    const end = Date.now() + ms
    for (;;) {
      const found = find()
      if (found !== undefined) return found
      if (Date.now() > end)
        throw new Error(`timed out waiting for ${what}; got ${JSON.stringify(this.messages.slice(-5))}`)
      await new Promise((r) => setTimeout(r, 5))
    }
  }

  // the next message that is not a block message and not read yet
  async next(ms = 8000): Promise<Msg> {
    const message = await this.until(
      () => {
        while (this.messages[this.read]?.type === 'block') this.read++
        return this.messages[this.read]
      },
      'a message',
      ms
    )
    this.read++
    return message
  }

  async ready(): Promise<Msg> {
    const m = await this.next()
    expect(m.type).toBe('ready')
    return m
  }

  async subscribe(filter: Record<string, unknown> = {}): Promise<Msg> {
    this.send({ action: 'subscribe', ...filter })
    const m = await this.next()
    expect(m.type).toBe('subscribed')
    return m
  }

  blocksSeen(): Msg[] {
    return this.messages.filter((m) => m.type === 'block')
  }

  async untilBlock(height: number, ms = 8000): Promise<Msg> {
    return this.until(
      () => this.messages.find((m) => m.type === 'block' && m.block === String(height)),
      `block ${height}`,
      ms
    )
  }

  async untilClosed(ms = 8000): Promise<{ code: number; reason: string }> {
    return this.until(() => this.closed ?? undefined, 'the close', ms)
  }

  // nothing new arrives for `ms`
  async quiet(ms = 150): Promise<void> {
    const before = this.messages.length
    await new Promise((r) => setTimeout(r, ms))
    expect(this.messages.slice(before)).toEqual([])
  }

  close(): void {
    this.ws.terminate()
  }
}

const timeOfBlock = async (f: ApiFixture, height: number): Promise<string> => {
  const row = await f.t.db('blocks').where('height', height).first('time_ns')
  return encodeTimeNs(BigInt(row.time_ns), 'sub')
}

// every step is +1, or the first block of a segment
const expectNoGap = (heights: number[], starts: number[]): void => {
  for (let i = 1; i < heights.length; i++) {
    const ok = heights[i] === heights[i - 1] + 1 || starts.includes(heights[i])
    if (!ok) throw new Error(`gap or repeat between ${heights[i - 1]} and ${heights[i]}`)
  }
}

describe('upgrade', () => {
  let f: ApiFixture
  afterEach(async () => f?.close())

  test('L5287 the subscribe path upgrades, At-Block-Height is ignored, other paths are 404', async () => {
    f = await open({ replayTo: 36 })
    const peer = await Peer.connect(f, { headers: { 'At-Block-Height': '5' } })
    expect((await peer.ready()).type).toBe('ready')
    peer.close()
    await expect(Peer.connect(f, { path: '/v5/indexer/subscribe/' })).rejects.toThrow('status 404')
    await expect(Peer.connect(f, { path: '/v5/indexer/other' })).rejects.toThrow('status 404')
    await expect(Peer.connect(f, { path: '/' })).rejects.toThrow('status 404')
  })

  test('A1 A18 503 with Retry-After while the indexer is not running', async () => {
    f = await open({ replayTo: 36 })
    await f.setState({ is_running: false })
    const res = await new Promise<{ status: number; headers: Record<string, unknown>; body: string }>(
      (resolve, reject) => {
        const ws = new WebSocket(`ws://127.0.0.1:${f.port}${SUBSCRIBE_PATH}`)
        ws.on('unexpected-response', (_req, r) => {
          const chunks: Buffer[] = []
          r.on('data', (c: Buffer) => chunks.push(c))
          r.on('end', () =>
            resolve({ status: r.statusCode ?? 0, headers: r.headers, body: Buffer.concat(chunks).toString() })
          )
        })
        ws.on('open', () => reject(new Error('upgraded')))
        ws.on('error', () => undefined)
      }
    )
    expect(res.status).toBe(503)
    expect(res.headers['retry-after']).toBe('5')
    expect(res.headers['content-type']).toBe('application/problem+json')
    expect(JSON.parse(res.body)).toMatchObject({ status: 503, title: 'Service Unavailable' })
    await f.setState({ is_running: true })
    const peer = await Peer.connect(f)
    expect((await peer.ready()).type).toBe('ready')
    peer.close()
  })

  test('A18 503 while the initial height is not processed', async () => {
    f = await open()
    await expect(Peer.connect(f)).rejects.toThrow('status 503')
    await advance(f, SEG1, 3)
    const peer = await Peer.connect(f)
    expect((await peer.ready()).block).toBe('4')
    peer.close()
  })
})

describe('messages', () => {
  let f: ApiFixture
  beforeAll(async () => {
    f = await open({ replayTo: 36 })
  })
  afterAll(async () => f.close())

  test('W2 ready carries chain_id, block, block_time and block_interval_ms before any control message', async () => {
    const peer = await Peer.connect(f)
    // the first control message is sent at once, before ready could be read
    peer.send({ action: 'subscribe' })
    const ready = await peer.next()
    expect(ready.type).toBe('ready')
    expectRegistryShape('IndexerEventsReady', ready, { milestone: 'M1b', closed: true })
    expect(ready).toEqual({
      type: 'ready',
      chain_id: 'vna-idx5-1',
      block: '37',
      block_time: await timeOfBlock(f, 36),
      block_interval_ms: 200,
    })
    const subscribed = await peer.next()
    expect(subscribed.type).toBe('subscribed')
    peer.close()
  })

  test('W7 subscribed carries the next block and the time of the block before it', async () => {
    const peer = await Peer.connect(f)
    await peer.ready()
    const subscribed = await peer.subscribe()
    expectRegistryShape('IndexerEventsSubscribed', subscribed, { milestone: 'M1b', closed: true })
    expect(subscribed).toEqual({ type: 'subscribed', block: '37', block_time: await timeOfBlock(f, 36) })
    peer.close()
  })

  test('A5 W6 W8 every refusal is an error 400, the connection stays open and no subscribed follows', async () => {
    const peer = await Peer.connect(f)
    await peer.ready()
    const refused: unknown[] = [
      'not json',
      '',
      '[]',
      '"subscribe"',
      '7',
      'null',
      {},
      { action: 5 },
      { action: 'listen' },
      { action: 'Subscribe' },
      { action: 'subscribe', color: 'red' },
      { action: 'subscribe', vs_ids: '5' },
      { action: 'subscribe', vs_ids: [5] },
      { action: 'subscribe', vs_ids: ['0'] },
      { action: 'subscribe', vs_ids: ['x'] },
      { action: 'subscribe', corporation_id: 2 },
      { action: 'subscribe', corporation_id: '2', corporation_ids: 'x' },
      { action: 'subscribe', corporation_ids: Array.from({ length: 65 }, (_, i) => String(i + 1)) },
      { action: 'subscribe', accounts: Array.from({ length: 65 }, () => SIGNER) },
      { action: 'subscribe', accounts: ['verana1nothing'] },
      { action: 'subscribe', exchange_ids: [1] },
      { action: 'subscribe', network: 'true' },
      { action: 'subscribe', network: 1 },
      { action: 'subscribe', vids: null },
    ]
    for (const message of refused) {
      peer.send(message)
      const m = await peer.next()
      expectRegistryShape('IndexerEventsError', m, { milestone: 'M1b', closed: true })
      expect(m).toMatchObject({ type: 'error', code: 400 })
      expect(typeof m.message).toBe('string')
      expect((m.message ?? '').length).toBeGreaterThan(0)
    }
    await peer.quiet()
    expect(peer.closed).toBeNull()
    // the connection still works
    expect((await peer.subscribe()).type).toBe('subscribed')
    peer.close()
  })

  test('W4 W6 messages name the refused field, 64 entries are accepted', async () => {
    const peer = await Peer.connect(f)
    await peer.ready()
    peer.send({ action: 'subscribe', color: 'red' })
    expect((await peer.next()).message).toContain('color')
    peer.send({ action: 'subscribe', corporation_ids: Array.from({ length: 65 }, (_, i) => String(i + 1)) })
    expect((await peer.next()).message).toContain('corporation_ids')
    peer.send({ action: 'subscribe', accounts: Array.from({ length: 65 }, () => SIGNER) })
    expect((await peer.next()).message).toContain('accounts')
    peer.send({
      action: 'subscribe',
      corporation_ids: Array.from({ length: 64 }, (_, i) => String(i + 1)),
      exchange_ids: ['5CDF83ED-ffd1-4109-9ee2-b3c87569b1cb'],
      accounts: Array.from({ length: 64 }, () => SIGNER),
    })
    expect((await peer.next()).type).toBe('subscribed')
    peer.close()
  })

  test('W5 unsubscribe is not acknowledged and is ignored with no subscription, also as the first message', async () => {
    const peer = await Peer.connect(f)
    await peer.ready()
    peer.send({ action: 'unsubscribe' })
    peer.send({ action: 'unsubscribe', extra: 1 })
    await peer.quiet()
    expect(peer.closed).toBeNull()
    expect((await peer.subscribe()).type).toBe('subscribed')
    peer.send({ action: 'unsubscribe' })
    await peer.quiet()
    peer.close()
  })

  test('W12 A5 a frame of 8 MiB is read, a larger one closes with 1009', async () => {
    const peer = await Peer.connect(f)
    await peer.ready()
    const body = '{"action":"subscribe"}'
    const limit = 8 * 1024 * 1024
    peer.send(body + ' '.repeat(limit - body.length))
    expect((await peer.next()).type).toBe('subscribed')
    peer.send(body + ' '.repeat(limit - body.length + 1))
    expect((await peer.untilClosed()).code).toBe(1009)
  })
})

describe('delivery', () => {
  let f: ApiFixture
  afterEach(async () => f?.close())

  test('W9 W10 one block message per processed block, empty when nothing matches, block_time of the block', async () => {
    f = await open({ replayTo: 30 })
    const peer = await Peer.connect(f)
    await peer.ready()
    const subscribed = await peer.subscribe({ accounts: [OTHER] })
    expect(subscribed.block).toBe('31')
    await advance(f, SEG1, 40)
    await peer.untilBlock(40)
    const blocks = peer.blocksSeen()
    expect(blocks.map((m) => m.block)).toEqual(Array.from({ length: 10 }, (_, i) => String(31 + i)))
    for (const m of blocks) {
      expectRegistryShape('IndexerEventsBlock', m, { milestone: 'M1b', closed: true })
      expect(m.events).toEqual([])
      expect(m.block_time).toBe(await timeOfBlock(f, Number(m.block)))
    }
    peer.close()
  })

  test('W9 events of the block in id order, block equals each height and block_time each time', async () => {
    f = await open({ replayTo: 36 })
    const all = await Peer.connect(f)
    const mine = await Peer.connect(f)
    await all.ready()
    await mine.ready()
    await all.subscribe()
    await mine.subscribe({ accounts: [SIGNER] })
    await advance(f, SEG1, 38)
    const block = await all.untilBlock(37)
    expect(block.events).toHaveLength(1)
    const [event] = block.events as IndexerEvent[]
    expect(event).toMatchObject({ height: '37', origin: 'PROPOSAL', signer: SIGNER, entity_type: 'MODULE_PARAMS' })
    expect(event.time).toBe(block.block_time)
    expect((await mine.untilBlock(37)).events).toEqual([event])
    // the same rendering as List Indexer Events
    const listed = await f.get('/v5/indexer/events?after_block_height=36')
    expect(listed.json.events).toEqual([event])
    all.close()
    mine.close()
  })

  test('W9 several events of one block arrive in id order (hand-made block)', async () => {
    f = await open({ replayTo: 36 })
    const peer = await Peer.connect(f)
    await peer.ready()
    await peer.subscribe({ network: true })
    await extend(f, [{ height: 37, items: 3 }])
    const block = await peer.untilBlock(37)
    expect(block.events).toHaveLength(3)
    const ids = (block.events as IndexerEvent[]).map((e) => BigInt(e.id))
    expect(ids).toEqual([...ids].sort((a, b) => (a < b ? -1 : 1)))
    peer.close()
  })

  test('W5 a later subscribe replaces the active one, unsubscribe stops delivery', async () => {
    f = await open({ replayTo: 36 })
    const peer = await Peer.connect(f)
    await peer.ready()
    expect((await peer.subscribe({ network: true })).block).toBe('37')
    await advance(f, SEG1, 37)
    expect((await peer.untilBlock(37)).events).toHaveLength(1)
    // replaced by a filter that matches nothing of the next blocks
    expect((await peer.subscribe({ accounts: [OTHER] })).block).toBe('38')
    await advance(f, SEG1, 40)
    await peer.untilBlock(40)
    expect(peer.blocksSeen().map((m) => m.block)).toEqual(['37', '38', '39', '40'])
    expect(
      peer
        .blocksSeen()
        .slice(1)
        .every((m) => m.events?.length === 0)
    ).toBe(true)
    // unsubscribe: no ack, no more blocks
    peer.send({ action: 'unsubscribe' })
    await new Promise((r) => setTimeout(r, 100))
    const before = peer.messages.length
    await advance(f, SEG1, 45)
    await peer.quiet(300)
    expect(peer.messages.length).toBe(before)
    // subscribing again resumes at the next block
    expect((await peer.subscribe()).block).toBe('46')
    await advance(f, SEG1, 47)
    await peer.untilBlock(47)
    expect(peer.blocksSeen().map((m) => m.block)).toEqual(['37', '38', '39', '40', '46', '47'])
    peer.close()
  })

  test('W8 an error leaves the previous subscription in place', async () => {
    f = await open({ replayTo: 36 })
    const peer = await Peer.connect(f)
    await peer.ready()
    await peer.subscribe({ accounts: [OTHER] })
    peer.send({ action: 'subscribe', accounts: ['nope'] })
    expect((await peer.next()).type).toBe('error')
    peer.send({ action: 'subscribe', corporation_ids: Array.from({ length: 65 }, (_, i) => String(i + 1)) })
    expect((await peer.next()).type).toBe('error')
    peer.send('{')
    expect((await peer.next()).type).toBe('error')
    await advance(f, SEG1, 38)
    await peer.untilBlock(38)
    // still the first filter: the proposal of block 37 is not delivered, one message per block
    expect(peer.blocksSeen().map((m) => [m.block, m.events?.length])).toEqual([
      ['37', 0],
      ['38', 0],
    ])
    peer.close()
  })

  test('W7 a subscriber at block B gets every block from B, also when the notification of lower blocks comes late', async () => {
    f = await open({ replayTo: 36, blockIntervalMs: 60_000 })
    // the applier moves on and nobody tells the API
    await advance(f, SEG1, 100, { notify: false })
    const peer = await Peer.connect(f)
    await peer.ready()
    const subscribed = await peer.subscribe({ network: true })
    expect(subscribed).toEqual({ type: 'subscribed', block: '101', block_time: await timeOfBlock(f, 100) })
    // a late notification for a block below B changes nothing
    f.api.notifyProcessed(50)
    await peer.quiet(100)
    await advance(f, SEG1, 105)
    await peer.untilBlock(105)
    expect(peer.blocksSeen().map((m) => m.block)).toEqual(['101', '102', '103', '104', '105'])
    peer.close()
  })

  test('W10 a burst of blocks in one commit is delivered block by block, in order, with no gap', async () => {
    f = await open({ replayTo: 36 })
    const peer = await Peer.connect(f)
    await peer.ready()
    await peer.subscribe()
    await advance(f, SEG1, 340, { commitBlocks: 1000 })
    await peer.untilBlock(340)
    const heights = peer.blocksSeen().map((m) => Number(m.block))
    expect(heights).toEqual(Array.from({ length: 304 }, (_, i) => 37 + i))
    // 304 blocks are read in four runs, not one query each
    expect(f.api.subscriptions.stats.itemLoads).toBeLessThanOrEqual(4)
    expect(f.api.subscriptions.stats.blocks).toBe(304)
    peer.close()
  })

  test('W10 the start of a segment is not a gap', async () => {
    f = await open({ replayTo: SEG1_LAST - 5 })
    const peer = await Peer.connect(f)
    await peer.ready()
    await peer.subscribe()
    await advance(f, SEG1, SEG1_LAST)
    await advance(f, SEG2, SEG2_FIRST + 3)
    await peer.untilBlock(SEG2_FIRST + 3)
    const heights = peer.blocksSeen().map((m) => Number(m.block))
    expect(heights.slice(0, 5)).toEqual(Array.from({ length: 5 }, (_, i) => SEG1_LAST - 4 + i))
    expect(heights.slice(5)).toEqual([SEG2_FIRST, SEG2_FIRST + 1, SEG2_FIRST + 2, SEG2_FIRST + 3])
    expectNoGap(heights, [SEG2_FIRST])
    const ready = await Peer.connect(f)
    expect((await ready.ready()).chain_id).toBe('vna-idx5-2')
    ready.close()
    peer.close()
  })

  test('W9 GENESIS items are delivered with the block of initial_height (hand-made segment)', async () => {
    f = await open({ replayTo: SEG1_LAST })
    await advance(f, SEG2, SEG2_LAST)
    const peer = await Peer.connect(f)
    await peer.ready()
    await peer.subscribe({ network: true })
    const start = 5000
    await extend(f, [
      { height: start, items: 2, origin: 'GENESIS' },
      { height: start + 1, items: 1 },
    ])
    const block = await peer.untilBlock(start)
    expect(block.events).toHaveLength(2)
    for (const e of block.events as IndexerEvent[]) {
      expect(e).toMatchObject({ origin: 'GENESIS', height: String(start) })
      expect(e.time).toBe(block.block_time)
    }
    expect((await peer.untilBlock(start + 1)).events).toHaveLength(1)
    expectNoGap(
      peer.blocksSeen().map((m) => Number(m.block)),
      [start]
    )
    peer.close()
  })

  test('W2 W7 two connections with their own filters get their own events', async () => {
    f = await open({ replayTo: 36 })
    const a = await Peer.connect(f)
    const b = await Peer.connect(f)
    await a.ready()
    await b.ready()
    await a.subscribe({ network: true })
    await b.subscribe({ accounts: [OTHER] })
    await advance(f, SEG1, 40)
    await a.untilBlock(40)
    await b.untilBlock(40)
    expect(a.blocksSeen().flatMap((m) => m.events ?? [])).toHaveLength(1)
    expect(b.blocksSeen().flatMap((m) => m.events ?? [])).toHaveLength(0)
    expect(f.api.subscriptions.stats.itemLoads).toBeLessThanOrEqual(4)
    a.close()
    b.close()
  })
})

describe('limits', () => {
  let f: ApiFixture
  afterEach(async () => f?.close())

  test('A5 no subscribe within the time closes with 1008, an unsubscribe does not count', async () => {
    f = await open({ replayTo: 36, ws: { subscribeTimeoutMs: 300 } })
    const idle = await Peer.connect(f)
    const unsub = await Peer.connect(f)
    const good = await Peer.connect(f)
    await idle.ready()
    await unsub.ready()
    await good.ready()
    unsub.send({ action: 'unsubscribe' })
    await good.subscribe()
    expect((await idle.untilClosed()).code).toBe(1008)
    expect((await unsub.untilClosed()).code).toBe(1008)
    expect(good.closed).toBeNull()
    good.close()
  })

  test('A5 the connection limit closes new peers with 1013, the others stay', async () => {
    f = await open({ replayTo: 36, ws: { maxConnections: 2 } })
    const a = await Peer.connect(f)
    const b = await Peer.connect(f)
    await a.ready()
    await b.ready()
    const c = await Peer.connect(f)
    expect((await c.untilClosed()).code).toBe(1013)
    expect(a.closed).toBeNull()
    expect(b.closed).toBeNull()
    // a freed place is used again
    a.close()
    await b.until(() => (f.api.subscriptions.connections() === 1 ? true : undefined), 'the slot')
    const d = await Peer.connect(f)
    expect((await d.ready()).type).toBe('ready')
    expect(f.api.subscriptions.connections()).toBe(2)
    b.close()
    d.close()
  })

  test('A5 the server pings, answers keep the peer, a peer with no pong is dropped', async () => {
    f = await open({ replayTo: 36, ws: { pingIntervalMs: 100 } })
    const quick = await Peer.connect(f)
    const mute = await Peer.connect(f, { autoPong: false })
    await quick.ready()
    await mute.ready()
    await quick.subscribe()
    await mute.subscribe()
    expect((await mute.untilClosed()).code).toBe(1006)
    await quick.until(() => (quick.pings.length >= 3 ? true : undefined), 'three pings')
    expect(quick.closed).toBeNull()
    quick.close()
  })

  test('W12 a slow reader whose buffer stays over the limit for the window is closed with 1011', async () => {
    f = await open({
      replayTo: 36,
      ws: { maxBufferedBytes: 100, backpressureWindowMs: 120, closeGraceMs: 80 },
    })
    const slow = stubSocket()
    f.api.subscriptions.accept(slow)
    await until(() => slow.sent.length >= 1)
    expect(JSON.parse(slow.sent[0]).type).toBe('ready')
    slow.emit('message', Buffer.from('{"action":"subscribe"}'))
    await until(() => slow.sent.length >= 2)
    expect(JSON.parse(slow.sent[1]).type).toBe('subscribed')
    // the peer reads nothing: the buffer is full
    slow.bufferedAmount = 5000
    await advance(f, SEG1, 40)
    await until(() => slow.closeCalls.length > 0)
    expect(slow.closeCalls[0].code).toBe(1011)
    // a peer that never answers the close is cut after the grace time
    await until(() => slow.terminated)
    // a block that came while it was over the limit did not close it early: the window is measured
    expect(slow.closedAt - slow.overAt).toBeGreaterThanOrEqual(100)
    const after = slow.sent.length
    await advance(f, SEG1, 42)
    await new Promise((r) => setTimeout(r, 100))
    expect(slow.sent.length).toBe(after)
  })

  test('W12 a buffer that drains inside the window is not closed', async () => {
    f = await open({ replayTo: 36, ws: { maxBufferedBytes: 100, backpressureWindowMs: 400 } })
    const peer = stubSocket()
    f.api.subscriptions.accept(peer)
    await until(() => peer.sent.length >= 1)
    peer.emit('message', Buffer.from('{"action":"subscribe"}'))
    await until(() => peer.sent.length >= 2)
    peer.bufferedAmount = 5000
    await advance(f, SEG1, 38)
    await new Promise((r) => setTimeout(r, 150))
    peer.bufferedAmount = 0
    await advance(f, SEG1, 39)
    await new Promise((r) => setTimeout(r, 600))
    expect(peer.closeCalls).toEqual([])
    expect(peer.sent.length).toBeGreaterThanOrEqual(5)
  })

  test('closing the server closes the sockets with 1001', async () => {
    f = await open({ replayTo: 36 })
    const peer = await Peer.connect(f)
    await peer.ready()
    await peer.subscribe()
    await f.api.close()
    expect((await peer.untilClosed()).code).toBe(1001)
    // afterEach closes again: harmless
  })
})

interface Stub extends PeerSocket {
  emit(event: string, ...args: unknown[]): boolean
  sent: string[]
  bufferedAmount: number
  closeCalls: { code?: number; reason?: string }[]
  terminated: boolean
  overAt: number
  closedAt: number
}

function stubSocket(): Stub {
  const emitter = new EventEmitter()
  const stub = {
    readyState: 1,
    bufferedAmount: 0,
    sent: [] as string[],
    closeCalls: [] as { code?: number; reason?: string }[],
    terminated: false,
    overAt: 0,
    closedAt: 0,
    send(data: string) {
      stub.sent.push(data)
    },
    close(code?: number, reason?: string) {
      stub.closedAt = Date.now()
      stub.closeCalls.push({ code, reason })
    },
    terminate() {
      stub.terminated = true
    },
    ping() {},
    on(event: string, listener: (...args: never[]) => void) {
      emitter.on(event, listener as (...args: unknown[]) => void)
      return stub
    },
    emit: (event: string, ...args: unknown[]) => emitter.emit(event, ...args),
  }
  // the moment the buffer first goes over the limit
  let value = 0
  Object.defineProperty(stub, 'bufferedAmount', {
    get: () => value,
    set: (v: number) => {
      if (v > 100 && value <= 100) stub.overAt = Date.now()
      value = v
    },
  })
  return stub as unknown as Stub
}

async function until(check: () => boolean, ms = 5000): Promise<void> {
  const end = Date.now() + ms
  while (!check()) {
    if (Date.now() > end) throw new Error('timed out')
    await new Promise((r) => setTimeout(r, 5))
  }
}

// Hand-made blocks after the last processed one: rows in `blocks` and `activity_items`, then the state moves on and the API is told
interface Made {
  height: number
  items?: number
  origin?: 'GENESIS' | 'TX'
  accounts?: string[]
  network?: boolean
}

async function extend(f: ApiFixture, blocks: Made[], notify = true): Promise<void> {
  const db = f.t.db
  for (const block of blocks) {
    const timeNs = 1_800_000_000_000_000_000n + BigInt(block.height) * 1_000_000_000n + 123_000_000n
    await db.transaction(async (trx) => {
      await trx('blocks').insert({
        height: block.height,
        time_ns: timeNs.toString(),
        hash: 'AA',
        tx_count: 0,
        segment: 1,
      })
      const { rows } = await trx.raw('SELECT COALESCE(max(id), 0) AS m FROM activity_items')
      let id = Number(rows[0].m)
      for (let i = 0; i < (block.items ?? 0); i++) {
        id++
        await trx('activity_items').insert({
          id,
          height: block.height,
          time_ns: timeNs.toString(),
          origin: block.origin ?? 'END_BLOCK',
          entity_type: 'MODULE_PARAMS',
          entity_key: 'made',
          accounts: block.accounts ?? [],
          network: block.network ?? true,
        })
      }
      await trx('indexer_state').where('id', 1).update({
        processed_height: block.height,
        chain_applied_height: block.height,
        processed_time_ns: timeNs.toString(),
      })
    })
    if (notify) f.api.notifyProcessed(block.height)
  }
}

// W11: the catch-up recipe, end to end

interface Recipe {
  name: string
  subscribe: Record<string, unknown>
  query: string
}

const RECIPES: Recipe[] = [
  { name: 'no filter', subscribe: {}, query: '' },
  { name: 'network=true', subscribe: { network: true }, query: 'network=true' },
  { name: 'network=false', subscribe: { network: false }, query: 'network=false' },
  { name: 'accounts of the real signer', subscribe: { accounts: [SIGNER] }, query: `accounts=${SIGNER}` },
  {
    name: 'accounts and network',
    subscribe: { accounts: [SIGNER, OTHER], network: true },
    query: `accounts=${SIGNER},${OTHER}&network=true`,
  },
  { name: 'accounts of someone else', subscribe: { accounts: [OTHER] }, query: `accounts=${OTHER}` },
  { name: 'empty accounts', subscribe: { accounts: [] }, query: 'accounts=' },
  { name: 'a corporation with no events', subscribe: { corporation_ids: ['9'] }, query: 'corporation_ids=9' },
]

describe('W11 catch-up recipe, end to end', () => {
  let f: ApiFixture
  afterEach(async () => f?.close())

  test.each(RECIPES)('$name: the union of the catch-up and the stream is the full QRY-6 result', async (recipe) => {
    f = await open({ replayTo: 30 })
    const peer = await Peer.connect(f)
    await peer.ready()
    const subscribed = await peer.subscribe(recipe.subscribe)
    const startBlock = Number(subscribed.block)
    const limit = 2
    const applied = new Map<string, IndexerEvent>()
    let overlap = 0
    const take = (event: IndexerEvent): void => {
      const seen = applied.get(event.id)
      if (seen) {
        overlap++
        expect(event).toEqual(seen)
        return
      }
      applied.set(event.id, event)
    }
    const target = SEG2_LAST
    // QRY-6 pages with after_id while the applier moves on, between pages
    const steps = [0.9, 0.97, 1].map((share) => Math.floor(SEG1_LAST * share))
    // the stream runs ahead of the first page
    await advance(f, SEG1, Math.floor(SEG1_LAST * 0.76), { commitBlocks: 25 })
    let afterId: string | null = null
    let page = 0
    for (;;) {
      const url = `/v5/indexer/events?limit=${limit}${afterId === null ? '' : `&after_id=${afterId}`}${recipe.query ? `&${recipe.query}` : ''}`
      const reply = await f.get(url)
      expect(reply.status).toBe(200)
      for (const event of reply.json.events as IndexerEvent[]) take(event)
      if (reply.json.events.length < limit) break
      afterId = reply.json.next_after_id
      const step = steps[Math.min(page++, steps.length - 1)]
      await advance(f, SEG1, step, { commitBlocks: 25 })
    }
    await advance(f, SEG1, SEG1_LAST, { commitBlocks: 25 })
    await advance(f, SEG2, target, { commitBlocks: 25 })
    await peer.untilBlock(target)
    // buffered blocks, then live ones, in order
    for (const m of peer.blocksSeen()) for (const event of m.events ?? []) take(event)

    const starts = (await f.t.db('segments').select('initial_height')).map((r: { initial_height: string }) =>
      Number(r.initial_height)
    )
    const heights = peer.blocksSeen().map((m) => Number(m.block))
    expect(heights[0]).toBe(startBlock)
    expectNoGap(heights, starts)
    expect(heights[heights.length - 1]).toBe(target)

    const full = await f.get(`/v5/indexer/events?limit=1024${recipe.query ? `&${recipe.query}` : ''}`)
    const expected = full.json.events as IndexerEvent[]
    expect([...applied.keys()].sort((a, b) => Number(a) - Number(b))).toEqual(
      expected.map((e) => e.id).sort((a, b) => Number(a) - Number(b))
    )
    for (const event of expected) expect(applied.get(event.id)).toEqual(event)
    // every streamed event is in the full result, no event twice in one block message
    for (const m of peer.blocksSeen()) {
      const ids = (m.events ?? []).map((e) => e.id)
      expect(new Set(ids).size).toBe(ids.length)
      for (const id of ids) expect(applied.has(id)).toBe(true)
    }
    report(`recipe "${recipe.name}": ${expected.length} events, overlap ${overlap}, stream from block ${startBlock}`)
    peer.close()
  }, 60_000)
})

describe('W11 subscribing while blocks are being processed', () => {
  let f: ApiFixture
  afterEach(async () => f?.close())

  test('peers that join at different moments lose and repeat nothing after their catch-up', async () => {
    f = await open({ replayTo: 340 })
    const last = 640
    let produced = 340
    const producer = (async () => {
      for (let h = 341; h <= last; h++) {
        await extend(f, [
          { height: h, items: 1 + (h % 3 === 0 ? 1 : 0), network: h % 5 !== 0, accounts: h % 2 ? [SIGNER] : [] },
        ])
        produced = h
        if (h % 4 === 0) await new Promise((r) => setTimeout(r, 1))
      }
    })()
    const consumer = async (join: number, query: string, filter: Record<string, unknown>): Promise<void> => {
      while (produced < join) await new Promise((r) => setTimeout(r, 1))
      const peer = await Peer.connect(f)
      await peer.ready()
      const subscribed = await peer.subscribe(filter)
      const applied = new Map<string, IndexerEvent>()
      let afterId: string | null = null
      for (;;) {
        const reply = await f.get(
          `/v5/indexer/events?limit=7${afterId === null ? '' : `&after_id=${afterId}`}${query ? `&${query}` : ''}`
        )
        for (const e of reply.json.events as IndexerEvent[]) applied.set(e.id, e)
        if (reply.json.events.length < 7) break
        afterId = reply.json.next_after_id
      }
      await producer
      await peer.untilBlock(last)
      for (const m of peer.blocksSeen()) for (const e of m.events ?? []) applied.set(e.id, e)
      const heights = peer.blocksSeen().map((m) => Number(m.block))
      expect(heights[0]).toBe(Number(subscribed.block))
      expectNoGap(heights, [])
      const full = await f.get(`/v5/indexer/events?limit=1024${query ? `&${query}` : ''}`)
      expect([...applied.keys()].sort((a, b) => Number(a) - Number(b))).toEqual(
        (full.json.events as IndexerEvent[]).map((e) => e.id)
      )
      peer.close()
    }
    const joins = Array.from({ length: 12 }, (_, i) => 342 + i * 24)
    await Promise.all(
      joins.map((join, i) =>
        i % 3 === 0
          ? consumer(join, '', {})
          : i % 3 === 1
            ? consumer(join, 'network=true', { network: true })
            : consumer(join, `accounts=${SIGNER}`, { accounts: [SIGNER] })
      )
    )
    await producer
  }, 60_000)
})

// Load: many connections, many blocks

describe('load', () => {
  let f: ApiFixture
  afterEach(async () => f?.close())

  const filters = (n: number): Record<string, unknown> => {
    switch (n % 6) {
      case 0:
        return {}
      case 1:
        return { network: true }
      case 2:
        return { accounts: [SIGNER] }
      case 3:
        return { accounts: [SIGNER, OTHER], network: true }
      case 4:
        return { exchange_ids: ['abc'] }
      default:
        return { corporation_ids: ['3', '4'] }
    }
  }

  // 12% of the blocks carry one to four items, some on accounts of the pool
  const plan = (from: number, count: number): Made[] =>
    Array.from({ length: count }, (_, i) => ({
      height: from + i,
      items: i % 8 === 3 ? 1 + (i % 4) : 0,
      accounts: i % 2 === 0 ? [SIGNER] : [],
      network: i % 3 === 0,
    }))

  test('200 connections with mixed filters over 500 blocks: the load runs once per block', async () => {
    f = await open({ replayTo: 340, blockIntervalMs: 60_000 })
    const peers: Peer[] = []
    for (let i = 0; i < 200; i++) peers.push(await Peer.connect(f))
    await Promise.all(peers.map((p) => p.ready()))
    for (const [i, p] of peers.entries()) await p.subscribe(filters(i))
    const stats = f.api.subscriptions.stats
    const baseline = { ...stats }
    global.gc?.()
    const memoryBefore = process.memoryUsage()

    // one block at a time: time from the notification to the last peer
    const blocks = plan(341, 500)
    const latencies: number[] = []
    for (const block of blocks) {
      const at = process.hrtime.bigint()
      await extend(f, [block])
      await Promise.all(peers.map((p) => p.untilBlock(block.height, 20_000)))
      latencies.push(Number(process.hrtime.bigint() - at) / 1e6)
    }
    const memoryAfter = process.memoryUsage()
    const loads = stats.itemLoads - baseline.itemLoads
    const renders = stats.renders - baseline.renders
    const withItems = blocks.filter((b) => (b.items ?? 0) > 0).length
    const total = latencies.reduce((a, b) => a + b, 0)
    const sorted = [...latencies].sort((a, b) => a - b)

    // every peer saw every block exactly once, in order
    for (const p of peers) {
      expect(p.blocksSeen().map((m) => Number(m.block))).toEqual(blocks.map((b) => b.height))
    }
    expect(loads).toBe(500)
    expect(renders).toBe(withItems)
    expect(stats.blocks - baseline.blocks).toBe(500)
    report(
      `load one by one: 200 connections, 500 blocks, per block mean ${(total / 500).toFixed(2)} ms, p50 ${sorted[250].toFixed(2)} ms, p99 ${sorted[495].toFixed(2)} ms, max ${sorted[499].toFixed(2)} ms; ` +
        `item loads ${loads}, renders ${renders}, messages ${stats.sent - baseline.sent}; ` +
        `heap ${(memoryBefore.heapUsed / 1e6).toFixed(0)} -> ${(memoryAfter.heapUsed / 1e6).toFixed(0)} MB, rss ${(memoryBefore.rss / 1e6).toFixed(0)} -> ${(memoryAfter.rss / 1e6).toFixed(0)} MB (clients included)`
    )

    // a burst: 500 more blocks in one notification
    const burst = plan(841, 500)
    const mid = { ...stats }
    await extend(f, burst, false)
    const start = process.hrtime.bigint()
    f.api.notifyProcessed(1340)
    await Promise.all(peers.map((p) => p.untilBlock(1340, 60_000)))
    const burstMs = Number(process.hrtime.bigint() - start) / 1e6
    for (const p of peers)
      expect(p.blocksSeen().map((m) => Number(m.block))).toEqual(Array.from({ length: 1000 }, (_, i) => 341 + i))
    expect(stats.itemLoads - mid.itemLoads).toBe(5)
    report(
      `load burst: 500 blocks in one notification, ${burstMs.toFixed(0)} ms (${(burstMs / 500).toFixed(2)} ms per block), item loads ${stats.itemLoads - mid.itemLoads}, messages ${stats.sent - mid.sent}`
    )
    for (const p of peers) p.close()
  }, 300_000)

  test('the per-block load does not depend on the number of connections', async () => {
    f = await open({ replayTo: 340, blockIntervalMs: 60_000 })
    const one = await Peer.connect(f)
    await one.ready()
    await one.subscribe({ network: true })
    const stats = f.api.subscriptions.stats
    const run = async (from: number, peers: Peer[]): Promise<{ loads: number; renders: number }> => {
      const before = { ...stats }
      for (const block of plan(from, 20)) {
        await extend(f, [block])
        await Promise.all(peers.map((p) => p.untilBlock(block.height)))
      }
      return { loads: stats.itemLoads - before.itemLoads, renders: stats.renders - before.renders }
    }
    const single = await run(341, [one])
    const others: Peer[] = []
    for (let i = 0; i < 30; i++) {
      const p = await Peer.connect(f)
      await p.ready()
      await p.subscribe(filters(i))
      others.push(p)
    }
    const many = await run(361, [one, ...others])
    expect(single).toEqual({ loads: 20, renders: 3 })
    expect(many).toEqual(single)
    one.close()
    for (const p of others) p.close()
  }, 120_000)

  describe('resolving the names of the filters', () => {
    beforeAll(() => registerRoutingResolver('vs', vsRoutingResolver))
    afterAll(() => unregisterRoutingResolver('vs'))

    // statements that read the tables the names are resolved from
    const countResolution = (f: ApiFixture): { count: () => number; stop: () => void } => {
      let n = 0
      const on = (q: { sql: string }): void => {
        if (/verifiable_service_v|vid_history/.test(q.sql)) n++
      }
      f.t.db.on('query', on)
      return { count: () => n, stop: () => void f.t.db.removeListener('query', on) }
    }

    const named = (n: number): Record<string, unknown> => ({
      vs_ids: [String(1 + n)],
      vids: [`did:web:v${n}`],
      vs_accounts: [toBech32('verana', new Uint8Array(20).fill(1 + (n % 200)))],
      corporation_id: String(1 + (n % 7)),
    })

    const subscribeStub = async (f: ApiFixture, filter: Record<string, unknown>): Promise<Stub> => {
      const stub = stubSocket()
      f.api.subscriptions.accept(stub)
      await until(() => stub.sent.length >= 1)
      stub.emit('message', Buffer.from(JSON.stringify({ action: 'subscribe', ...filter })))
      await until(() => stub.sent.length >= 2)
      return stub
    }

    test('a block with no item resolves no name and every subscriber gets the same heartbeat', async () => {
      f = await open({ replayTo: 340, blockIntervalMs: 60_000 })
      const peers: Peer[] = []
      for (let i = 0; i < 4; i++) {
        const p = await Peer.connect(f)
        await p.ready()
        await p.subscribe(i === 0 ? {} : named(i))
        peers.push(p)
      }
      const stats = f.api.subscriptions.stats
      const before = stats.resolutions
      const seen = countResolution(f)
      try {
        await extend(f, [{ height: 341 }, { height: 342 }])
        await Promise.all(peers.map((p) => p.untilBlock(342)))
      } finally {
        seen.stop()
      }
      expect(seen.count()).toBe(0)
      expect(stats.resolutions - before).toBe(0)
      for (const p of peers) {
        expect(p.blocksSeen().map((m) => m.block)).toEqual(['341', '342'])
        for (const m of p.blocksSeen()) {
          expect(m).toEqual({
            type: 'block',
            block: m.block,
            block_time: await timeOfBlock(f, Number(m.block)),
            events: [],
          })
        }
        p.close()
      }
    }, 60_000)

    test('a block with items costs the same number of statements for one filter and for 1,000 distinct filters', async () => {
      f = await open({ replayTo: 340, blockIntervalMs: 60_000 })
      const stats = f.api.subscriptions.stats
      const first = await subscribeStub(f, named(0))
      const measure = async (height: number, stubs: Stub[]): Promise<{ statements: number; resolutions: number }> => {
        const before = stats.resolutions
        const seen = countResolution(f)
        try {
          await extend(f, [{ height, items: 2 }])
          await until(() => stubs.every((s) => s.sent.length >= 3), 30_000)
        } finally {
          seen.stop()
        }
        return { statements: seen.count(), resolutions: stats.resolutions - before }
      }
      const one = await measure(341, [first])
      const stubs = [first]
      for (let i = 1; i < 1000; i++) stubs.push(await subscribeStub(f, named(i)))
      const many = await measure(342, stubs)
      expect(one.resolutions).toBe(1)
      expect(one.statements).toBeGreaterThan(0)
      expect(many).toEqual(one)
    }, 120_000)
  })
})
