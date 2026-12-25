import { afterEach, beforeAll, describe, expect, test } from '@jest/globals'
import WebSocket from 'ws'
import { apiConfig } from '../../../../src/api/config'
import eventsRoute from '../../../../src/api/indexer/events.route'
import type { IndexerEvent } from '../../../../src/api/indexer/indexer_event'
import { SUBSCRIBE_PATH } from '../../../../src/api/indexer/subscribe'
import { Applier } from '../../../../src/core/apply/applier'
import { RecordingSource } from '../../../../src/core/fetch/recording_source'
import type { BlockSource, GenesisDoc, RawBlock } from '../../../../src/core/fetch/source'
import type { Registry } from '../../../../src/core/registry'
import { loadM1Registry } from '../../../helper/m1_registry'
import { recordingFile } from '../../../helper/recordings'
import { type ApiFixture, openApiFixture } from '../harness'

const SEG1 = recordingFile('seg1.jsonl.gz')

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
const _report = (line: string): void => void process.stderr.write(`[subscribe] ${line}\n`)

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

describe('RV subscribe start', () => {
  let f: ApiFixture
  const peers: Peer[] = []
  afterEach(async () => {
    for (const p of peers.splice(0)) p.close()
    await f?.close()
  })

  // Holds ACCESS EXCLUSIVE on activity_items so the delivery loop stops at the read of the items of a run
  async function lockItems(): Promise<() => Promise<void>> {
    let release: () => void = () => undefined
    const held = new Promise<void>((resolve) => {
      release = resolve
    })
    let locked: () => void = () => undefined
    const ready = new Promise<void>((resolve) => {
      locked = resolve
    })
    const done = f.t.db.transaction(async (trx) => {
      await trx.raw('LOCK TABLE activity_items IN ACCESS EXCLUSIVE MODE')
      locked()
      await held
    })
    await ready
    return async () => {
      release()
      await done
    }
  }

  test('L5392 subscribed.block is the last processed block + 1 when the delivery loop lags: no block processed before the acknowledgement is streamed', async () => {
    f = await open({ replayTo: 36, blockIntervalMs: 50 })
    const a = await Peer.connect(f)
    peers.push(a)
    await a.ready()
    await a.subscribe()
    // three blocks are processed while nothing tells the hub, then the hub is told and stalls on the items of the run
    await advance(f, SEG1, 39, { commitBlocks: 100, notify: false })
    const release = await lockItems()
    f.api.notifyProcessed(39)
    await new Promise((r) => setTimeout(r, 100))

    const b = await Peer.connect(f)
    peers.push(b)
    await b.ready()
    const subscribed = await b.subscribe()
    const processed = Number((await f.t.db('indexer_state').where('id', 1).first('processed_height')).processed_height)
    await release()
    await advance(f, SEG1, 40, { commitBlocks: 100 })
    await b.untilBlock(40, 5000)
    const heights = b.blocksSeen().map((m) => Number(m.block))
    // no block of the acknowledged history is streamed, the first one is the acknowledged block
    expect({ processed, subscribed: subscribed.block, firstBlock: heights[0] }).toEqual({
      processed: 39,
      subscribed: String(processed + 1),
      firstBlock: processed + 1,
    })
    expect(heights.filter((h) => h <= processed)).toEqual([])
  })

  test('L5409 the stream starts at subscribed.block: nothing below it, and it is not skipped', async () => {
    f = await open({ replayTo: 36, blockIntervalMs: 50 })
    const a = await Peer.connect(f)
    peers.push(a)
    await a.ready()
    await a.subscribe()
    await advance(f, SEG1, 37, { commitBlocks: 100, notify: false })
    const release = await lockItems()
    f.api.notifyProcessed(37)
    await new Promise((r) => setTimeout(r, 100))
    const b = await Peer.connect(f)
    peers.push(b)
    await b.ready()
    const subscribed = await b.subscribe()
    await release()
    await advance(f, SEG1, 40, { commitBlocks: 100 })
    await b.untilBlock(40, 5000)
    const heights = b.blocksSeen().map((m) => Number(m.block))
    const from = Number(subscribed.block)
    expect(heights[0]).toBe(from)
    expect(heights.filter((h) => h < from)).toEqual([])
    expect(heights).toEqual(Array.from({ length: heights.length }, (_, i) => from + i))
  })
})
