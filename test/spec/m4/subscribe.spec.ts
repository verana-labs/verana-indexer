// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-INDEXER-SUB-1 filters with the delegation events: accounts, corporations and entries of delegation items
import { type Filter, queryOf, select } from '../m1b/_expect'
import { allEvents, at } from '../m1b/_http'
import { connect, subscribe, type WsClient } from '../m1b/_ws'
import { type Api, dbName, notifyProcessed, startApi, syncRecording } from './_harness'
import type { Item } from './_model'
import { DATASETS } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(300_000)

const sockets: WsClient[] = []
const apis: Api[] = []

// Each test releases its API and sockets: a file keeps no connection open between tests
afterEach(async () => {
  for (const s of sockets.splice(0)) s.close()
  for (const a of apis.splice(0)) await a.close()
})

const M4_TYPES = ['DELEGATE_AUTHORIZATION', 'FEE_GRANT', 'SPONSORSHIP', 'SPONSOR_FAILURE']

describe.each(DATASETS)('SUB-1 with the delegation events $name', (ds) => {
  const w = worldOf(ds)
  const seg1Last = w.segStarts.length > 1 ? w.segStarts[1] - 1 : w.lastHeight
  const inSeg1 = (i: Item) => i.origin !== 'GENESIS' && i.height >= 4 && i.height + 6 <= seg1Last
  const pick = (type: string): Item | undefined => w.items.find((i) => i.entity_type === type && inSeg1(i))

  const cases: { name: string; item: Item | undefined; filter: (i: Item) => Filter }[] = [
    {
      name: 'accounts: the delegate of a delegate authorization',
      item: pick('DELEGATE_AUTHORIZATION'),
      filter: (i) => ({ accounts: [i.accounts[0]] }),
    },
    {
      name: 'corporation_ids: the corporation of a delegate authorization',
      item: pick('DELEGATE_AUTHORIZATION'),
      filter: (i) => ({ corporation_ids: [i.corporations[0]] }),
    },
    {
      name: 'corporation_id: the grantor of a fee grant',
      item: pick('FEE_GRANT'),
      filter: (i) => ({ corporation_id: i.corporations[0] }),
    },
    {
      name: 'accounts: the grantee of a fee grant',
      item: pick('FEE_GRANT'),
      filter: (i) => ({ accounts: [i.accounts[0]] }),
    },
    {
      name: 'corporation_ids: the sponsored corporation of a sponsorship',
      item: pick('SPONSORSHIP'),
      filter: (i) => ({ corporation_ids: [i.corporations[i.corporations.length - 1]] }),
    },
    {
      name: 'corporation_id: the sponsor of a sponsor failure',
      item: pick('SPONSOR_FAILURE'),
      filter: (i) => ({ corporation_id: i.corporations[0] }),
    },
  ]

  it.each(cases.map((c, i) => [i, c.name, c] as const))('%#: %s', async (n, _name, c) => {
    if (!c.item) return
    const item = c.item
    const filter = c.filter(item)
    const from = item.height - 3
    const to = Math.min(item.height + 6, seg1Last)
    const db = dbName(`sub_${ds.name}_${n}`)
    await syncRecording(db, ds.files[0], { to: from })
    const api = await startApi(db)
    apis.push(api)
    const { ws, ready } = await connect(api)
    sockets.push(ws)
    expect(ready.block).toBe(String(from + 1))
    const sub = await subscribe(ws, filter as Record<string, unknown>)
    expect(sub.type).toBe('subscribed')
    await syncRecording(db, ds.files[0], { to })
    await notifyProcessed(db)
    const blocks = await ws.blocks(to - from)
    expect(blocks.map((b) => b.block)).toEqual(Array.from({ length: to - from }, (_, i) => String(from + 1 + i)))
    const streamed = blocks.flatMap((b) => b.events)
    expect(streamed.filter((e) => M4_TYPES.includes(e.entity_type)).length).toBeGreaterThan(0)
    for (const b of blocks) {
      const h = Number(b.block)
      expect(b.events).toEqual(await allEvents(api, [queryOf(filter), `after_block_height=${h - 1}`].join('&'), at(h)))
    }
    const unfiltered = await allEvents(api, `after_block_height=${from}`, at(to))
    expect(streamed.map((e) => e.id)).toEqual(select(unfiltered, filter).map((e) => e.id))
    ws.close()
  })

  it('an entry filter streams the events of the corporation that owns it', async () => {
    const item = pick('DELEGATE_AUTHORIZATION')
    if (!item) return
    const vs = w.entriesOf(item.corporations[0], item.height)[0]
    const from = item.height - 3
    const to = Math.min(item.height + 6, seg1Last)
    const db = dbName(`sub_${ds.name}_vs`)
    await syncRecording(db, ds.files[0], { to: from })
    const api = await startApi(db)
    apis.push(api)
    const { ws } = await connect(api)
    sockets.push(ws)
    await subscribe(ws, { vs_ids: [vs] })
    await syncRecording(db, ds.files[0], { to })
    await notifyProcessed(db)
    const streamed = (await ws.blocks(to - from)).flatMap((b) => b.events)
    expect(
      streamed.some(
        (e) => e.entity_type === 'DELEGATE_AUTHORIZATION' && e.entity_key.startsWith(`${item.corporations[0]}/`)
      )
    ).toBe(true)
    for (const e of streamed) expect(e.vs_ids).toContain(vs)
    ws.close()
  })
})
