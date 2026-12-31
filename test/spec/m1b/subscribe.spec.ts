// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Area 10: INDEXER-SUB-1 Subscribe Indexer Events (W1-W14, A5, A18)
import { BLOCK_INTERVAL_MS } from './_env'
import { makeAccount } from './_expect'
import { type Api, dbName, notifyProcessed, startApi, syncRecording } from './_harness'
import { allEvents, at, expectOk, get, sleep } from './_http'
import { loadRecording, SEG1, SEG2 } from './_recording'
import { connect, subscribe, WS_IMPL, WsClient } from './_ws'

jest.setTimeout(120_000)

const rec1 = loadRecording(SEG1)
const rec2 = loadRecording(SEG2)
const timeOf = (h: number) => (h >= rec2.initialHeight ? rec2 : rec1).block(h).time
const advance = async (db: string, to: number) => {
  await syncRecording(db, SEG1, { to })
  await notifyProcessed(db)
}

const nums = (n: number) => Array.from({ length: n }, (_, i) => String(i + 1))
const accts = (n: number) => Array.from({ length: n }, (_, i) => makeAccount(i + 1))

// the events of one block as QRY-6 serves them
const blockEvents = (api: Api, h: number, filter = '') =>
  allEvents(api, [filter, `after_block_height=${h - 1}`].filter(Boolean).join('&'), at(h))

describe(`W1-W8 handshake, subscribe, errors (WebSocket client: ${WS_IMPL})`, () => {
  const DB = dbName('sub_a')
  let api: Api
  const sockets: WsClient[] = []

  beforeAll(async () => {
    await syncRecording(DB, SEG1, { to: 500 })
    api = await startApi(DB)
  }, 600_000)

  afterAll(async () => {
    for (const s of sockets) s.close()
    await api?.close()
  })

  const open = async () => {
    const c = await connect(api)
    sockets.push(c.ws)
    return c
  }

  it('W1 L5289 the endpoint is WS /v5/indexer/subscribe', () => {
    expect(api.wsUrl).toMatch(/^ws:\/\//)
  })

  it('W2 L5303-5319 ready is sent on upgrade before any subscribe is processed, with its five fields', async () => {
    const { ready } = await open()
    expect(Object.keys(ready).sort()).toEqual(['block', 'block_interval_ms', 'block_time', 'chain_id', 'type'])
    expect(ready.type).toBe('ready')
    expect(ready.chain_id).toBe('vna-idx5-1')
    expect(ready.block).toBe('501')
    expect(ready.block_time).toBe(timeOf(500))
    expect(typeof ready.block_interval_ms).toBe('number')
    expect(ready.block_interval_ms).toBe(BLOCK_INTERVAL_MS)
  })

  it('W2 ready equals the status: block is last processed + 1, block_interval_ms is the status one (A9)', async () => {
    const { ready } = await open()
    const st = expectOk(await get(api, '/v5/indexer/status'))
    expect(ready.block).toBe(String(Number(st.last_processed_height) + 1))
    expect(ready.block_time).toBe(st.last_processed_time)
    expect(ready.block_interval_ms).toBe(st.block_interval_ms)
    expect(ready.chain_id).toBe(st.chain_id)
  })

  it('W7 L5346-5361 subscribed { type, block, block_time }: block is last processed + 1, block_time that of block - 1', async () => {
    const { ws } = await open()
    const t0 = Date.now()
    const sub = await subscribe(ws, { network: true })
    expect(Date.now() - t0).toBeLessThan(2 * BLOCK_INTERVAL_MS)
    expect(Object.keys(sub).sort()).toEqual(['block', 'block_time', 'type'])
    expect(sub).toEqual({ type: 'subscribed', block: '501', block_time: timeOf(500) })
  })

  it('W7 every accepted subscribe is acknowledged, a later subscribe replaces the active one (W5)', async () => {
    const { ws } = await open()
    const first = await subscribe(ws, { network: true })
    const second = await subscribe(ws, { accounts: [] })
    const third = await subscribe(ws)
    for (const s of [first, second, third]) expect(s.type).toBe('subscribed')
  })

  it.each([
    ['no filter at all', {}],
    ['network false', { network: false }],
    ['network true', { network: true }],
    ['empty lists', { vs_ids: [], vids: [], corporation_ids: [], exchange_ids: [], accounts: [] }],
    ['vs_ids', { vs_ids: ['5', '6'] }],
    ['vids', { vids: ['did:web:zenith.demos.testnet.verana.network'] }],
    ['corporation_id', { corporation_id: '2' }],
    ['64 corporation_ids', { corporation_ids: nums(64) }],
    ['64 accounts', { accounts: accts(64) }],
    ['upper-case account (compared on decoded bytes)', { accounts: [makeAccount(3).toUpperCase()] }],
    ['exchange_ids', { exchange_ids: ['5cdf83ed-ffd1-4109-9ee2-b3c87569b1cb', 'ABC'] }],
    ['200 vs_ids (no cap, A4)', { vs_ids: nums(200) }],
    [
      'the spec example',
      {
        vs_ids: ['5'],
        vids: ['did:web:zenith.demos.testnet.verana.network'],
        corporation_id: '2',
        exchange_ids: ['5cdf83ed-ffd1-4109-9ee2-b3c87569b1cb'],
        network: false,
      },
    ],
  ] as [string, Record<string, unknown>][])('W4 W6 a subscribe with %s is accepted', async (_name, filter) => {
    const { ws } = await open()
    const reply = await subscribe(ws, filter)
    expect(reply.type).toBe('subscribed')
  })

  const refused: [string, unknown][] = [
    ['an unknown field', { foo: 1 }],
    ['an unknown field with a null value', { extra: null }],
    ['a trust-data style field', { trust_data: 'summary' }],
    ['a field of the HTTP method (limit)', { limit: 10 }],
    ['after_id (not a subscribe field)', { after_id: '1' }],
    ['vs_ids as a string', { vs_ids: '5' }],
    ['vs_ids with a number (A6)', { vs_ids: [5] }],
    ['vs_ids with a non-numeric id', { vs_ids: ['abc'] }],
    ['vids as a string', { vids: 'did:web:x' }],
    ['vids with a number', { vids: [1] }],
    ['corporation_id as a number (A6)', { corporation_id: 2 }],
    ['corporation_id non-numeric', { corporation_id: 'abc' }],
    ['corporation_id as an array', { corporation_id: ['2'] }],
    ['corporation_ids as a string', { corporation_ids: '1,2' }],
    ['corporation_ids with a non-numeric id', { corporation_ids: ['x'] }],
    ['more than 64 corporation_ids', { corporation_ids: nums(65) }],
    ['exchange_ids with a number', { exchange_ids: [1] }],
    ['exchange_ids as an object', { exchange_ids: {} }],
    ['more than 64 accounts', { accounts: accts(65) }],
    ['an account that is not bech32', { accounts: ['nope'] }],
    ['a mixed-case account', { accounts: [makeAccount(3).slice(0, 12) + makeAccount(3).slice(12).toUpperCase()] }],
    ['network as a string (A6)', { network: 'true' }],
    ['network as a number', { network: 1 }],
  ]

  it.each(
    refused
  )('W6 W8 a subscribe with %s is refused with error 400, no subscribed follows, the socket stays open', async (_name, bad) => {
    const { ws } = await open()
    ws.send({ action: 'subscribe', ...(bad as object) })
    const reply = await ws.next()
    expect(reply.type).toBe('error')
    expect(reply.code).toBe(400)
    expect(typeof reply.message).toBe('string')
    expect(reply.message.length).toBeGreaterThan(0)
    expect(Object.keys(reply).sort()).toEqual(['code', 'message', 'type'])
    expect(await ws.quiet(300)).toBe(true)
    expect(ws.closed).toBeNull()
    // the client corrects and resends on the same connection
    expect((await subscribe(ws, {})).type).toBe('subscribed')
  })

  it('A5 the first message is not a subscribe: error 400, the connection stays and a subscribe still works', async () => {
    const { ws } = await open()
    ws.send({ action: 'noop' })
    const e1 = await ws.next()
    expect(e1.type).toBe('error')
    expect(e1.code).toBe(400)
    ws.send({ hello: 'world' })
    expect((await ws.next()).type).toBe('error')
    expect((await subscribe(ws, {})).type).toBe('subscribed')
  })

  it.each([
    ['invalid JSON', 'not json'],
    ['an empty frame', ''],
    ['a JSON array', '[]'],
    ['a JSON string', '"subscribe"'],
    ['null', 'null'],
    ['an object without action', '{}'],
    ['an unknown action', '{"action":"resubscribe"}'],
    ['a non-string action', '{"action":5}'],
  ])('A5 %s: error 400 and the connection stays', async (_name, frame) => {
    const { ws } = await open()
    ws.send(frame)
    const e = await ws.next()
    expect(e.type).toBe('error')
    expect(e.code).toBe(400)
    expect(ws.closed).toBeNull()
    expect((await subscribe(ws, {})).type).toBe('subscribed')
  })

  it('W5 L5359 unsubscribe is not acknowledged, with or without a subscription', async () => {
    const { ws } = await open()
    ws.send({ action: 'unsubscribe' })
    expect(await ws.quiet(400)).toBe(true)
    expect(ws.closed).toBeNull()
    await subscribe(ws, {})
    ws.send({ action: 'unsubscribe' })
    expect(await ws.quiet(400)).toBe(true)
    expect(ws.closed).toBeNull()
    // and the connection can subscribe again
    expect((await subscribe(ws, { network: true })).type).toBe('subscribed')
  })

  it('A5 a frame over 8 MiB closes the connection with 1009', async () => {
    const { ws } = await open()
    ws.send('x'.repeat(8 * 1024 * 1024 + 1024))
    const closed = await ws.waitClosed(10000)
    expect(closed.code).toBe(1009)
  })

  it('A5 a subscribe message larger than 64 KiB is accepted', async () => {
    const { ws } = await open()
    const vsIds = Array.from({ length: 12000 }, (_, i) => String(i + 1))
    expect(JSON.stringify({ action: 'subscribe', vs_ids: vsIds }).length).toBeGreaterThan(64 * 1024)
    expect((await subscribe(ws, { vs_ids: vsIds })).type).toBe('subscribed')
    expect(ws.closed).toBeNull()
  })

  it('A5 no subscribe within 30 s closes with 1008; a subscribed connection is not closed by that rule', async () => {
    const idle = (await open()).ws
    const live = (await open()).ws
    await subscribe(live, {})
    const closed = await idle.waitClosed(40_000)
    expect(closed.code).toBe(1008)
    await sleep(2000)
    expect(live.closed).toBeNull()
  }, 60_000)
})

interface Fixture {
  db: string
  api: Api
  open(): Promise<{ ws: WsClient; ready: any }>
}

// A database synced to `to`, an API over it, and the sockets opened through `open` closed afterwards
function fixture(tag: string, to: number): Fixture {
  const sockets: WsClient[] = []
  const f = {
    db: dbName(tag),
    api: undefined as unknown as Api,
    async open() {
      const c = await connect(f.api)
      sockets.push(c.ws)
      return c
    },
  }
  beforeAll(async () => {
    await syncRecording(f.db, SEG1, { to })
    f.api = await startApi(f.db)
  }, 600_000)
  afterAll(async () => {
    for (const s of sockets) s.close()
    await f.api?.close()
  })
  return f
}

describe('W9-W10 block messages: one per processed block, in order, heartbeats', () => {
  const f = fixture('sub_stream', 869)

  it('W9 W10 A18 one notification for ten blocks gives one block message per block, in strictly increasing order; events are the QRY-6 events of the block, [] is the heartbeat', async () => {
    const quiet = await f.open()
    const full = await f.open()
    expect(quiet.ready.block).toBe('870')
    expect((await subscribe(quiet.ws, { accounts: [] })).block).toBe('870')
    expect((await subscribe(full.ws, {})).block).toBe('870')
    await advance(f.db, 879)
    const heartbeats = await quiet.ws.blocks(10)
    const blocks = await full.ws.blocks(10)
    const expectedBlocks = Array.from({ length: 10 }, (_, i) => String(870 + i))
    expect(heartbeats.map((b) => b.block)).toEqual(expectedBlocks)
    expect(blocks.map((b) => b.block)).toEqual(expectedBlocks)
    for (const b of heartbeats) {
      expect(Object.keys(b).sort()).toEqual(['block', 'block_time', 'events', 'type'])
      expect(b.block_time).toBe(timeOf(Number(b.block)))
      expect(b.events).toEqual([])
    }
    for (const b of blocks) {
      expect(b.block_time).toBe(timeOf(Number(b.block)))
      for (const e of b.events) {
        expect(e.height).toBe(b.block)
        expect(e.time).toBe(b.block_time)
      }
      expect(b.events).toEqual(await blockEvents(f.api, Number(b.block)))
    }
    expect(await quiet.ws.quiet(400)).toBe(true)
    expect(await full.ws.quiet(100)).toBe(true)
  })

  // spec L1286, L1328: the epoch closing of block 874 is an item and reaches the unfiltered subscriber
  it('the epoch closing of block 874 is a block event', async () => {
    expect((await blockEvents(f.api, 874)).some((e: any) => e.event?.type === 'close_epoch')).toBe(true)
  })

  it('W4 W9 each subscriber gets its own filter: unfiltered and network=true over blocks 880-890 (884 holds a parameter update)', async () => {
    const all = await f.open()
    const net = await f.open()
    expect((await subscribe(all.ws, {})).block).toBe('880')
    expect((await subscribe(net.ws, { network: true })).block).toBe('880')
    await advance(f.db, 890)
    const a = await all.ws.blocks(11)
    const n = await net.ws.blocks(11)
    expect(a.map((b) => b.block)).toEqual(Array.from({ length: 11 }, (_, i) => String(880 + i)))
    expect(n.map((b) => b.block)).toEqual(a.map((b) => b.block))
    for (const b of a) expect(b.events).toEqual(await blockEvents(f.api, Number(b.block)))
    for (const b of n) expect(b.events).toEqual(await blockEvents(f.api, Number(b.block), 'network=true'))
    const at884 = a.find((b) => b.block === '884')
    expect(at884.events.some((e: any) => e.entity_type === 'MODULE_PARAMS' && e.entity_key === 'vs')).toBe(true)
    const net884 = n.find((b) => b.block === '884')
    expect(net884.events.some((e: any) => e.entity_type === 'MODULE_PARAMS')).toBe(true)
    // ids of every event are strictly increasing across the messages
    const ids = a.flatMap((b) => b.events.map((e: any) => BigInt(e.id)))
    expect([...ids].sort((x, y) => (x < y ? -1 : 1))).toEqual(ids)
  })

  it('W9 notifying after every block gives the same: one message per block, none twice', async () => {
    const { ws } = await f.open()
    await subscribe(ws, { network: true })
    const seen: string[] = []
    for (let h = 891; h <= 896; h++) {
      await advance(f.db, h)
      const [b] = await ws.blocks(1)
      seen.push(b.block)
    }
    expect(seen).toEqual(['891', '892', '893', '894', '895', '896'])
    expect(await ws.quiet(500)).toBe(true)
  })

  it('W10 the heartbeat keeps coming for blocks without any event', async () => {
    const { ws } = await f.open()
    await subscribe(ws, {})
    await advance(f.db, 900)
    const blocks = await ws.blocks(4)
    expect(blocks.map((b) => b.block)).toEqual(['897', '898', '899', '900'])
    for (const b of blocks) expect(b.events).toEqual([])
  })
})

describe('W5, W8 replacing subscribe, refused subscribe keeps the previous one, unsubscribe', () => {
  const f = fixture('sub_replace', 869)

  it('a refused subscribe leaves the previous (empty-list) subscription in place: blocks 870-875 stay heartbeats although 872-874 hold events', async () => {
    const { ws } = await f.open()
    await subscribe(ws, { accounts: [] })
    ws.send({ action: 'subscribe', foo: 1 })
    const err = await ws.until((m) => m.type === 'error' || m.type === 'subscribed')
    expect(err.type).toBe('error')
    await advance(f.db, 875)
    const blocks = await ws.blocks(6)
    expect(blocks.map((b) => b.block)).toEqual(['870', '871', '872', '873', '874', '875'])
    for (const b of blocks) expect(b.events).toEqual([])

    // a replacing subscribe changes what is delivered, from the block after the acknowledgement
    const sub = await subscribe(ws, {})
    expect(sub.block).toBe('876')
    await advance(f.db, 886)
    const later = await ws.blocks(11)
    expect(later.map((b) => b.block)).toEqual(Array.from({ length: 11 }, (_, i) => String(876 + i)))
    for (const b of later) expect(b.events).toEqual(await blockEvents(f.api, Number(b.block)))
    expect(later.some((b) => b.events.length > 0)).toBe(true)

    // unsubscribe stops delivery, with no acknowledgement
    ws.send({ action: 'unsubscribe' })
    await sleep(300)
    await advance(f.db, 890)
    expect(await ws.quiet(1500)).toBe(true)
    expect(ws.closed).toBeNull()
  })

  it('blocks 872-874 hold events that the empty-list subscription does not get', async () => {
    expect((await blockEvents(f.api, 874)).length).toBeGreaterThan(0)
  })

  it('closing the socket stops delivery and does not disturb other subscribers', async () => {
    const a = await f.open()
    await subscribe(a.ws, {})
    a.ws.close()
    await a.ws.waitClosed(5000)
    const b = await f.open()
    expect((await subscribe(b.ws, {})).type).toBe('subscribed')
    await advance(f.db, 891)
    const [blk] = await b.ws.blocks(1)
    expect(blk.block).toBe('891')
  })

  it('L5403 no history is delivered on connect, and a block processed before a later subscribe is not redelivered', async () => {
    const { ws } = await f.open()
    expect(await ws.quiet(500)).toBe(true)
    await advance(f.db, 895)
    expect(await ws.quiet(500)).toBe(true)
    const sub = await subscribe(ws, {})
    expect(sub.block).toBe('896')
    await advance(f.db, 896)
    const [b] = await ws.blocks(1)
    expect(b.block).toBe('896')
    expect(ws.messages.filter((m) => m.type === 'block')).toHaveLength(1)
  })
})

describe('W11 L5401-5409 the catch-up recipe: subscribe, QRY-6 with after_id, dedupe by id', () => {
  const recipe = (tag: string, query: string, filter: Record<string, unknown>) => {
    describe(`filter: ${tag}`, () => {
      // blocks 881-890 hold the parameter update of block 884, in both the catch-up pages and the buffered blocks
      const f = fixture(`sub_catchup_${tag}`, 880)

      it('the union of the catch-up pages and the buffered and live blocks has no gap, the overlap is removed by id', async () => {
        const known = await allEvents(f.api, query)
        const lastApplied = known.length > 0 ? known[known.length - 1].id : '0'
        const { ws } = await f.open()
        const sub = await subscribe(ws, filter)
        expect(sub.type).toBe('subscribed')
        const from = Number(sub.block)

        // blocks processed while the client is catching up: the stream buffers them
        const mid = from + 9
        await advance(f.db, mid)

        // catch-up: QRY-6 with the same filters and after_id, paged until a short page
        const limit = 4
        const caught: any[] = []
        let after = lastApplied
        for (let i = 0; i < 2000; i++) {
          const q = [query, `limit=${limit}`, `after_id=${after}`].filter(Boolean).join('&')
          const body = expectOk(await get(f.api, `/v5/indexer/events?${q}`))
          caught.push(...body.events)
          if (body.events.length < limit) break
          after = body.next_after_id
        }

        // more blocks arrive after the catch-up ended
        const last = mid + 8
        await advance(f.db, last)
        const blocks = await ws.blocks(last - from + 1)
        expect(blocks.map((b) => Number(b.block))).toEqual(Array.from({ length: last - from + 1 }, (_, i) => from + i))

        // apply the catch-up, then the buffered and live blocks, skipping applied ids
        const applied = new Map<string, any>()
        let overlap = 0
        for (const e of caught) applied.set(e.id, e)
        for (const b of blocks) {
          for (const e of b.events) {
            if (applied.has(e.id)) overlap++
            else applied.set(e.id, e)
          }
        }
        const expected = await allEvents(f.api, [query, `after_id=${lastApplied}`].filter(Boolean).join('&'))
        const got = [...applied.values()].sort((x, y) => (BigInt(x.id) < BigInt(y.id) ? -1 : 1))
        expect(got.map((e) => e.id)).toEqual(expected.map((e) => e.id))
        expect(expected.length).toBeGreaterThan(0)
        // the stream and the catch-up both cover the blocks processed during the catch-up
        expect(overlap).toBeGreaterThan(0)
      })
    })
  }

  recipe('all', '', {})
  recipe('network', 'network=true', { network: true })
})

describe('W9 A18 blocks of a restarted chain', () => {
  const f = fixture('sub_restart', 918)

  it('the stream continues over the segment start: 919 follows 918, the GENESIS items of the export first; ready names the new chain afterwards', async () => {
    const { ws, ready } = await f.open()
    expect(ready.chain_id).toBe('vna-idx5-1')
    expect(ready.block).toBe('919')
    const sub = await subscribe(ws, {})
    expect(sub.block).toBe('919')
    await syncRecording(f.db, SEG2, { to: 926 })
    await notifyProcessed(f.db)
    const blocks = await ws.blocks(8)
    expect(blocks.map((b) => b.block)).toEqual(['919', '920', '921', '922', '923', '924', '925', '926'])
    for (const b of blocks) expect(b.block_time).toBe(timeOf(Number(b.block)))
    const first = blocks[0]
    for (const e of first.events.filter((x: any) => x.origin === 'GENESIS')) expect(e.time).toBe(rec2.genesisTime)
    const rank: Record<string, number> = { GENESIS: 0, TX: 1, PROPOSAL: 1, END_BLOCK: 2 }
    const r = first.events.map((e: any) => rank[e.origin])
    expect([...r].sort((a: number, b: number) => a - b)).toEqual(r)
    expect(first.events).toEqual(await blockEvents(f.api, 919))
    for (const b of blocks) expect(b.events).toEqual(await blockEvents(f.api, Number(b.block)))

    const again = await f.open()
    expect(again.ready.chain_id).toBe('vna-idx5-2')
    expect(again.ready.block).toBe('927')
    expect(again.ready.block_time).toBe(timeOf(926))
  })

  // the first block of the new chain closes epoch 15
  it('block 919 carries the epoch closing as an END_BLOCK event', async () => {
    expect((await blockEvents(f.api, 919)).some((e: any) => e.origin === 'END_BLOCK')).toBe(true)
  })
})
