// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-INDEXER-SUB-1 filters with the digest, exchange record and payout events
import { type Filter, queryOf, select } from '../m1b/_expect'
import { allEvents, at } from '../m1b/_http'
import { connect, subscribe } from '../m1b/_ws'
import { dbName, notifyProcessed, startApi, syncRecording } from './_harness'
import { heuristicAnchoring, M6Model, type MItem } from './_model'
import { DATASETS, loadChain } from './_recording'

jest.setTimeout(300_000)

const isApi = (i: any): boolean =>
  ['DIGEST', 'EXCHANGE_RECORD', 'VALIDATOR'].includes(i.entity_type) ||
  (i.entity_type === 'EPOCH' && i.event?.module === 'ds')

describe.each(DATASETS)('SUB-1 with the M6 events $name', (ds) => {
  const chains = ds.files.map((f) => loadChain(f))
  const m = new M6Model(chains, heuristicAnchoring(chains))
  const seg1Last = chains[0].lastHeight
  const inSeg1 = (i: MItem) => i.origin !== 'GENESIS' && i.height >= 4 && i.height + 6 <= seg1Last

  const first = (f: (i: MItem) => boolean): MItem | undefined => m.items.find((i) => inSeg1(i) && f(i))
  const cases: { name: string; item: MItem | undefined; filter: (i: MItem) => Filter }[] = [
    {
      name: 'vs_ids: the entry of a digest created by store_digest',
      item: first((i) => i.type === 'DIGEST' && i.event === 'store_digest'),
      filter: (i) => ({ vs_ids: [m.digests[i.row as number].vs] }),
    },
    {
      name: 'vs_ids: the entry of a digest an issuance created',
      item: first((i) => i.type === 'DIGEST' && i.event === 'credential_issuance'),
      filter: (i) => ({ vs_ids: [m.digests[i.row as number].vs] }),
    },
    {
      name: 'vs_ids: the paying entry of an exchange record',
      item: first((i) => i.type === 'EXCHANGE_RECORD'),
      filter: (i) => ({ vs_ids: [m.recs[i.row as number].payerVs] }),
    },
    {
      name: 'exchange_ids: the id of an exchange record',
      item: first((i) => i.type === 'EXCHANGE_RECORD' && m.recs[i.row as number].exchange_id !== null),
      filter: (i) => ({ exchange_ids: [m.recs[i.row as number].exchange_id as string] }),
    },
    {
      name: 'exchange_ids: the id in upper case',
      item: first((i) => i.type === 'EXCHANGE_RECORD' && m.recs[i.row as number].exchange_id !== null),
      filter: (i) => ({ exchange_ids: [(m.recs[i.row as number].exchange_id as string).toUpperCase()] }),
    },
    {
      name: 'network: a ds close_epoch item',
      item: first((i) => i.type === 'EPOCH' && i.kind === 'payout'),
      filter: () => ({ network: true }),
    },
    {
      name: 'network: a pay_validator item',
      item: first((i) => i.type === 'VALIDATOR'),
      filter: () => ({ network: true }),
    },
    {
      name: 'vs_ids: the entry of a digest an expiry deleted',
      item: first((i) => i.type === 'DIGEST' && i.kind === 'delete'),
      filter: (i) => ({ vs_ids: [m.digests[i.row as number].vs] }),
    },
  ]

  const have = cases.map((c, i) => [i, c.name, c] as const).filter(([, , c]) => c.item !== undefined)
  if (have.length === 0) it.skip('no digest, record or payout item in the first segment', () => undefined)

  it.each(have)('%#: %s', async (n, _name, c) => {
    const item = c.item as MItem
    const filter = c.filter(item)
    const from = item.height - 3
    const to = Math.min(item.height + 6, seg1Last)
    const db = dbName(`sub_${ds.name}_${n}`)
    await syncRecording(db, ds.files[0], { to: from })
    const api = await startApi(db)
    const { ws, ready } = await connect(api)
    try {
      expect(ready.block).toBe(String(from + 1))
      const sub = await subscribe(ws, filter as Record<string, unknown>)
      expect(sub.type).toBe('subscribed')
      await syncRecording(db, ds.files[0], { to })
      await notifyProcessed(db)
      const blocks = await ws.blocks(to - from)
      expect(blocks.map((b) => b.block)).toEqual(Array.from({ length: to - from }, (_, i) => String(from + 1 + i)))
      const streamed = blocks.flatMap((b) => b.events)
      expect(streamed.filter(isApi).length).toBeGreaterThan(0)
      for (const b of blocks) {
        const h = Number(b.block)
        expect(b.events).toEqual(
          await allEvents(api, [queryOf(filter), `after_block_height=${h - 1}`].join('&'), at(h))
        )
      }
      const unfiltered = await allEvents(api, `after_block_height=${from}`, at(to))
      expect(streamed.map((e) => e.id)).toEqual(select(unfiltered, filter).map((e) => e.id))
    } finally {
      ws.close()
      await api.close()
    }
  })
})
