// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Subscribe Indexer Events over the gf events: the block message holds the events QRY-6 serves for the block, the gf
// items among them, and each filter selects what the routing says (the M1b rules over the M3b routing)
import { checkItem, makeAccount, select } from '../m1b/_expect'
import { allEvents, at } from '../m1b/_http'
import { loadRecording } from '../m1b/_recording'
import { connect, subscribe, type WsClient } from '../m1b/_ws'
import { type Api, dbName, notifyProcessed, startApi, syncRecording } from './_harness'
import { apiIsM3b } from './_items'
import { type Item, isM3bItem } from './_model'
import { DATASETS } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(900_000)

const blockEvents = (api: Api, h: number) => allEvents(api, `after_block_height=${h - 1}`, at(h))
const keyOf = (e: any) =>
  [e.entity_type, e.entity_key, e.event ? `${e.event.module}/${e.event.type}` : '', e.origin, e.tx_hash ?? ''].join('|')
const modelKey = (i: Item): string =>
  [i.entity_type, i.entity_key, i.event ? `${i.event.module}/${i.event.type}` : '', i.origin, i.tx_hash ?? ''].join('|')

describe.each(DATASETS.filter((d) => d.name !== 'm0g'))('WebSocket filters over the gf events $name', (ds) => {
  const w = worldOf(ds)
  const recs = ds.files.map((f) => loadRecording(f))
  const DB = dbName(`sub_${ds.name}`)

  // Windows of three blocks around a gf event, a network event, an acceptance, and the restart
  const live = w.items.filter((i) => isM3bItem(i) && i.origin !== 'GENESIS')
  const picks = new Set<number>()
  if (live[0]) picks.add(live[0].height)
  const accept = live.find((i) => i.entity_type === 'ECOSYSTEM_ACCEPTANCE')
  if (accept) picks.add(accept.height)
  const net = live.find((i) => i.network)
  if (net) picks.add(net.height)
  const last = live[live.length - 1]
  if (last) picks.add(last.height)
  const windows: [number, number][] = []
  for (const h of [...picks].sort((a, b) => a - b)) {
    const seg = [...w.segStarts].reverse().find((s) => s <= h) ?? w.firstHeight
    const from = Math.max(h - 1, seg + 1)
    const to = Math.min(h + 1, w.lastHeight)
    const prev = windows[windows.length - 1]
    if (prev && from <= prev[1]) prev[1] = Math.max(prev[1], to)
    else windows.push([from, to])
  }
  if (w.segStarts.length > 1) {
    const edge = w.segStarts[1]
    const from = edge - 1
    const to = Math.min(edge + 1, w.lastHeight)
    const prev = windows[windows.length - 1]
    if (prev && from <= prev[1]) prev[1] = Math.max(prev[1], to)
    else windows.push([from, to])
  }

  let api: Api
  const sockets: WsClient[] = []
  let synced = 0

  const advance = async (to: number) => {
    const edge = w.segStarts[1]
    if (edge !== undefined && to >= edge) {
      if (synced < edge - 1) await syncRecording(DB, ds.files[0])
      await syncRecording(DB, ds.files[1], { to })
    } else {
      await syncRecording(DB, ds.files[0], { to })
    }
    synced = to
    await notifyProcessed(DB)
  }

  beforeAll(async () => {
    await syncRecording(DB, ds.files[0], { to: windows[0] ? windows[0][0] - 1 : 1 })
    synced = windows[0] ? windows[0][0] - 1 : 1
    api = await startApi(DB)
  }, 600_000)

  afterAll(async () => {
    for (const s of sockets) s.close()
    await api?.close()
  })

  const sub = async (filter: Record<string, unknown>) => {
    const c = await connect(api)
    sockets.push(c.ws)
    const subscribed = await subscribe(c.ws, filter)
    return { ws: c.ws, subscribed }
  }

  it('the dataset holds gf events to subscribe to', () => {
    expect(live.length).toBeGreaterThan(0)
    expect(windows.length).toBeGreaterThan(0)
  })

  it.each(
    windows.map((x) => [x[0], x[1]])
  )('blocks %i-%i: each subscriber gets the events of QRY-6 for its filter, in block order', async (from, to) => {
    if (synced < from - 1) await advance(from - 1)
    const inWindow = live.filter((i) => i.height >= from && i.height <= to)
    const vs = [...new Set(inWindow.flatMap((i) => i.vs_ids))].slice(0, 3)
    const corps = [...new Set(inWindow.flatMap((i) => w.corporationIdsOf(i)))].slice(0, 3)
    const filters: [string, Record<string, unknown>][] = [
      ['unfiltered', {}],
      ['network', { network: true }],
      ['corporation_ids', { corporation_ids: corps.length > 0 ? corps : ['1'] }],
      ['vs_ids', { vs_ids: vs.length > 0 ? vs : ['1'] }],
      ['empty lists', { vs_ids: [], corporation_ids: [], accounts: [] }],
      ['accounts', { accounts: [makeAccount(3)] }],
    ]
    const socks: [string, Record<string, unknown>, WsClient][] = []
    for (const [name, f] of filters) {
      const { ws, subscribed } = await sub(f)
      expect({ name, block: subscribed.block }).toEqual({ name, block: String(from) })
      socks.push([name, f, ws])
    }
    await advance(to)
    const n = to - from + 1
    for (const [name, f, ws] of socks) {
      const blocks = await ws.blocks(n)
      expect({ name, blocks: blocks.map((b) => b.block) }).toEqual({
        name,
        blocks: Array.from({ length: n }, (_, i) => String(from + i)),
      })
      for (const b of blocks) {
        expect(Object.keys(b).sort()).toEqual(['block', 'block_time', 'events', 'type'])
        const all = await blockEvents(api, Number(b.block))
        const want = select(all, f as any)
        expect({ name, h: b.block, ids: b.events.map((e: any) => e.id) }).toEqual({
          name,
          h: b.block,
          ids: want.map((e: any) => e.id),
        })
        const model = w.items.filter((i) => i.height === Number(b.block) && isM3bItem(i))
        const modelKeys = (items: typeof model) => items.map(modelKey).sort()
        if (name === 'unfiltered')
          expect({ h: b.block, got: b.events.filter(apiIsM3b).map(keyOf).sort() }).toEqual({
            h: b.block,
            got: modelKeys(model),
          })
        if (name === 'network')
          expect({ h: b.block, got: b.events.filter(apiIsM3b).map(keyOf).sort() }).toEqual({
            h: b.block,
            got: modelKeys(model.filter((i) => i.network)),
          })
        if (name === 'empty lists') expect(b.events).toEqual([])
        for (const e of b.events) {
          expect([e.height, e.time]).toEqual([b.block, b.block_time])
          if (apiIsM3b(e)) checkItem(e, recs)
        }
      }
    }
  })

  it.each(
    windows.map((x) => [x[0], x[1]])
  )('blocks %i-%i: List Indexer Events for the block holds exactly the gf items of the model', async (from, to) => {
    if (synced < to) await advance(to)
    for (let h = from; h <= to; h++) {
      const got = (await blockEvents(api, h)).filter(apiIsM3b).map(keyOf).sort()
      const want = w.items
        .filter((i) => i.height === h && isM3bItem(i))
        .map(modelKey)
        .sort()
      expect({ h, got }).toEqual({ h, got: want })
    }
  })
})
