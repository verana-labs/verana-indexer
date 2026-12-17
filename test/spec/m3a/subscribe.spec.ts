// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// INDEXER-SUB-1 Subscribe Indexer Events (L5287-5413) for the events of ecosystems, schemas and exchange rates
import '../m1b/_env'
import { type Filter, queryOf, select } from '../m1b/_expect'
import { allEvents, at } from '../m1b/_http'
import { connect, subscribe, type WsClient } from '../m1b/_ws'
import { canon, dbName, expectedEvents, FakeNode, lineOf, m3aItems, worldFull } from './_fixture'
import { type Api, notifyProcessed, startApi, syncRecording } from './_harness'
import { SEG1 } from './_recording'

jest.setTimeout(240_000)

const w = worldFull()
const exp = expectedEvents(w)
const lines = (rows: any[]): string[] => canon(rows.map(lineOf))
const signerOf = (type: string): string => (w.items.find((i) => i.event?.type === type)?.signer as string).toLowerCase()

interface Window {
  tag: string
  from: number
  to: number
  filters: Record<string, Filter>
}

// Sync to from - 1, subscribe, sync to `to` in one notification, read the block messages of every subscriber
async function stream(win: Window): Promise<{ api: Api; blocks: Record<string, any[]>; close: () => Promise<void> }> {
  const db = dbName(win.tag)
  await syncRecording(db, SEG1, { to: win.from - 1 })
  const node = await new FakeNode().start()
  const api = await startApi(db, { proxy: node })
  const sockets: Record<string, WsClient> = {}
  for (const [name, f] of Object.entries(win.filters)) {
    const c = await connect(api)
    const sub = await subscribe(c.ws, { ...f })
    expect(sub.type).toBe('subscribed')
    expect(sub.block).toBe(String(win.from))
    sockets[name] = c.ws
  }
  await syncRecording(db, SEG1, { to: win.to })
  await notifyProcessed(db)
  const blocks: Record<string, any[]> = {}
  for (const [name, ws] of Object.entries(sockets)) blocks[name] = await ws.blocks(win.to - win.from + 1)
  return {
    api,
    blocks,
    close: async () => {
      for (const ws of Object.values(sockets)) ws.close()
      await api.close()
      await node.stop()
    },
  }
}

// The blocks are consecutive, each holds the QRY-6 events of its block, and its M3a items are the expected ones
async function check(win: Window, name: string, got: { api: Api; blocks: Record<string, any[]> }): Promise<void> {
  const f = win.filters[name]
  const blocks = got.blocks[name]
  expect(blocks.map((b) => b.block)).toEqual(
    Array.from({ length: win.to - win.from + 1 }, (_, i) => String(win.from + i))
  )
  for (const b of blocks) {
    const h = Number(b.block)
    expect(Object.keys(b).sort()).toEqual(['block', 'block_time', 'events', 'type'])
    expect(b.block_time).toBe(w.timeOf(h))
    const http = await allEvents(got.api, [queryOf(f), `after_block_height=${h - 1}`].filter(Boolean).join('&'), at(h))
    expect(b.events).toEqual(http)
    const want = select(
      exp.filter((e) => e.height === h),
      f
    )
    expect(lines(m3aItems(b.events, 919))).toEqual(lines(want))
    for (const e of b.events) expect([e.type, e.height, e.time]).toEqual(['indexer-event', b.block, b.block_time])
  }
}

describe('SUB-1 the ecosystem 1 update window (76-96): an entry rotated by its ecosystem, archived and unarchived', () => {
  const win: Window = {
    tag: 'sub_eco',
    from: 75,
    to: 96,
    filters: {
      all: {},
      entry13: { vs_ids: ['13'] },
      entry14: { vs_ids: ['14'] },
      network: { network: true },
      owner: { corporation_id: w.ownerOf('13') as string },
      none: { vs_ids: [] },
    },
  }
  let s: Awaited<ReturnType<typeof stream>>
  beforeAll(async () => {
    s = await stream(win)
  }, 600_000)
  afterAll(async () => {
    await s?.close()
  })

  it.each(
    Object.keys(win.filters)
  )('subscriber %s: every block message is the QRY-6 events of its block, with the expected M3a items', async (name) => {
    await check(win, name, s)
  })

  it('the update of ecosystem 1 (90) reaches the subscribers of both entries, 13 and 14, and an unfiltered one', () => {
    for (const name of ['all', 'entry13', 'entry14', 'owner']) {
      const b = s.blocks[name].find((x) => x.block === '90')
      expect(b.events.some((e: any) => e.event?.type === 'update_ecosystem')).toBe(true)
    }
    expect(
      s.blocks.network.find((x) => x.block === '90').events.some((e: any) => e.event?.type === 'update_ecosystem')
    ).toBe(false)
  })

  it('archive and unarchive (92, 94) reach the subscriber of the entry, in their blocks only', () => {
    const heights = s.blocks.entry14
      .filter((b) => b.events.some((e: any) => e.event?.type === 'archive_ecosystem'))
      .map((b) => b.block)
    expect(heights).toEqual(['92', '94'])
  })

  it('an empty list subscription stays a heartbeat', () => {
    for (const b of s.blocks.none) expect(b.events).toEqual([])
  })
})

describe('SUB-1 the exchange rate window (456-520): network scope', () => {
  const win: Window = {
    tag: 'sub_xr',
    from: 456,
    to: 520,
    filters: {
      all: {},
      network: { network: true },
      entry: { vs_ids: ['13'] },
      council: { accounts: [signerOf('create_exchange_rate')] },
    },
  }
  let s: Awaited<ReturnType<typeof stream>>
  beforeAll(async () => {
    s = await stream(win)
  }, 600_000)
  afterAll(async () => {
    await s?.close()
  })

  it.each(
    Object.keys(win.filters)
  )('subscriber %s: every block message is the QRY-6 events of its block, with the expected M3a items', async (name) => {
    await check(win, name, s)
  })

  it('the create (460) and the state changes (505, 518) reach the network and the unfiltered subscriber, not an entry subscriber', () => {
    const at = (name: string) =>
      s.blocks[name].filter((b) => b.events.some((e: any) => e.entity_type === 'EXCHANGE_RATE')).map((b) => b.block)
    expect(at('network')).toEqual(['460', '505', '518'])
    expect(at('all')).toEqual(['460', '505', '518'])
    expect(at('entry')).toEqual([])
    expect(at('council')).toEqual(['460', '505', '518'])
  })

  it('the exchange rate events have no entry, no identifier and network true', () => {
    expect(s.blocks.network.flatMap((b) => b.events).filter((x: any) => x.entity_type === 'EXCHANGE_RATE').length).toBe(
      3
    )
    for (const b of s.blocks.network)
      for (const e of b.events.filter((x: any) => x.entity_type === 'EXCHANGE_RATE'))
        expect([e.vs_ids, e.vids, e.network]).toEqual([[], [], true])
  })
})

describe('SUB-1 the schema window (817-824): thirteen creations in one transaction per block', () => {
  const eco = (): string => w.ecoAt(w.schemaAt('24', 818)?.ecosystem_id as string, 818)?.vs_id as string
  const win: Window = {
    tag: 'sub_cs',
    from: 817,
    to: 824,
    filters: { all: {}, entry: { vs_ids: [eco()] }, network: { network: true } },
  }
  let s: Awaited<ReturnType<typeof stream>>
  beforeAll(async () => {
    s = await stream(win)
  }, 600_000)
  afterAll(async () => {
    await s?.close()
  })

  it.each(
    Object.keys(win.filters)
  )('subscriber %s: every block message is the QRY-6 events of its block, with the expected M3a items', async (name) => {
    await check(win, name, s)
  })

  it('block 818 delivers the thirteen creations in one block message, in message order', () => {
    const b = s.blocks.all.find((x) => x.block === '818')
    const cs = b.events.filter((e: any) => e.entity_type === 'CREDENTIAL_SCHEMA')
    expect(cs.map((e: any) => e.entity_key)).toEqual(Array.from({ length: 13 }, (_, k) => String(24 + k)))
    expect(new Set(cs.map((e: any) => e.tx_hash)).size).toBe(1)
  })

  it('the archive of schema 25 (824) is delivered in its block', () => {
    const b = s.blocks.all.find((x) => x.block === '824')
    expect(b.events.some((e: any) => e.event?.type === 'archive_credential_schema' && e.entity_key === '25')).toBe(true)
  })

  it('a network subscriber receives no schema event, whereas the unfiltered one receives them', () => {
    expect(
      s.blocks.all.flatMap((b) => b.events).filter((x: any) => x.entity_type === 'CREDENTIAL_SCHEMA').length
    ).toBeGreaterThan(13)
    for (const b of s.blocks.network)
      expect(b.events.filter((e: any) => e.entity_type === 'CREDENTIAL_SCHEMA')).toEqual([])
  })
})
