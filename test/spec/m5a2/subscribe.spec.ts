// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-INDEXER-SUB-1 filters with the deposit, bar and epoch events
import { type Filter, queryOf, select } from '../m1b/_expect'
import { allEvents, at } from '../m1b/_http'
import { connect, subscribe, type WsClient } from '../m1b/_ws'
import { type Api, dbName, notifyProcessed, startApi, syncRecording } from './_harness'
import { isM5Api, isM5Model } from './_items'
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

describe.each(
  DATASETS.filter((d) => worldOf(d).items.some(isM5Model))
)('SUB-1 with the deposit, bar and epoch events $name', (ds) => {
  const w = worldOf(ds)
  const seg1Last = w.segStarts.length > 1 ? w.segStarts[1] - 1 : w.lastHeight
  const inSeg1 = (i: Item) => i.origin !== 'GENESIS' && i.height >= 4 && i.height + 6 <= seg1Last
  const pick = (type: string, event?: string): Item | undefined =>
    w.items.find(
      (i) =>
        i.entity_type === type && inSeg1(i) && (event === undefined || i.type === event) && (i.vs_ids?.length ?? 1) > 0
    )
  const owner = (corp: string): string => [...w.vsOwner].find(([, o]) => o === corp)?.[0] as string
  const corpOf = (i: Item): string => (i.entity_type === 'ECOSYSTEM_BAR' ? i.entity_key.split('/')[1] : i.entity_key)

  const cases: { name: string; item: Item | undefined; filter: (i: Item) => Filter }[] = [
    {
      name: 'vs_ids: the entry of a participation deposit',
      item: pick('PARTICIPATION_TRUST_DEPOSIT', 'mint_trust_units'),
      filter: (i) => ({ vs_ids: [(i.vs_ids as string[])[0]] }),
    },
    {
      name: 'vs_ids: an entry of the corporation of a trust deposit',
      item: pick('TRUST_DEPOSIT', 'mint_trust_units'),
      filter: (i) => ({ vs_ids: [(i.vs_ids as string[])[0]] }),
    },
    {
      name: 'corporation_id: the owner of a trust deposit',
      item: pick('TRUST_DEPOSIT'),
      filter: (i) => ({ corporation_id: corpOf(i) }),
    },
    {
      name: 'corporation_ids: the owner of a slashed participation',
      item: pick('PARTICIPATION_TRUST_DEPOSIT', 'slash_participation_trust_deposit'),
      filter: (i) => ({ corporation_ids: [w.ownerOf((i.vs_ids as string[])[0]) as string] }),
    },
    {
      name: 'vs_ids: an entry of the corporation barred in an ecosystem',
      item: pick('ECOSYSTEM_BAR'),
      filter: (i) => ({ vs_ids: [owner(corpOf(i))] }),
    },
    {
      name: 'corporation_id: the corporation barred in an ecosystem',
      item: pick('ECOSYSTEM_BAR'),
      filter: (i) => ({ corporation_id: corpOf(i) }),
    },
    {
      name: 'network: an epoch closing',
      item: w.items.find((i) => i.entity_type === 'EPOCH' && inSeg1(i)),
      filter: () => ({ network: true }),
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
    expect(streamed.filter(isM5Api).length).toBeGreaterThan(0)
    for (const b of blocks) {
      const h = Number(b.block)
      expect(b.events).toEqual(await allEvents(api, [queryOf(filter), `after_block_height=${h - 1}`].join('&'), at(h)))
    }
    const unfiltered = await allEvents(api, `after_block_height=${from}`, at(to))
    expect(streamed.map((e) => e.id)).toEqual(select(unfiltered, filter).map((e) => e.id))
    ws.close()
  })

  it('a scoped subscription without network does not receive the epoch closing', async () => {
    const e = w.items.find((i) => i.entity_type === 'EPOCH' && inSeg1(i))
    const t = w.items.find((i) => i.entity_type === 'TRUST_DEPOSIT' && inSeg1(i) && i.height <= (e?.height ?? 0))
    if (!e || !t) return
    const from = e.height - 3
    const to = Math.min(e.height + 6, seg1Last)
    const db = dbName(`sub_${ds.name}_nonet`)
    await syncRecording(db, ds.files[0], { to: from })
    const api = await startApi(db)
    apis.push(api)
    const { ws } = await connect(api)
    sockets.push(ws)
    await subscribe(ws, { corporation_id: corpOf(t) } as Record<string, unknown>)
    await syncRecording(db, ds.files[0], { to })
    await notifyProcessed(db)
    const blocks = await ws.blocks(to - from)
    expect(blocks.flatMap((b) => b.events).filter((x) => x.entity_type === 'EPOCH')).toEqual([])
    ws.close()
  })
})
