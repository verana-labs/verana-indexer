// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-INDEXER-SUB-1 filters with the M2 events: entries, identifiers, corporations, accounts, the network scope

import { type Filter, queryOf, select } from '../m1b/_expect'
import { type Api, dbName, notifyProcessed, startApi, syncRecording } from '../m1b/_harness'
import { allEvents, at } from '../m1b/_http'
import { connect, subscribe, type WsClient } from '../m1b/_ws'
import { model } from './_model'
import { SEG1 } from './_recording'

jest.setTimeout(240_000)

const FROM = 99
const TO = 140
const sockets: WsClient[] = []
const apis: Api[] = []

// Each test releases its API and sockets: a file keeps no connection open between tests
afterEach(async () => {
  for (const s of sockets.splice(0)) s.close()
  for (const a of apis.splice(0)) await a.close()
})

// A database synced to block 99 with an API over it
async function chain(tag: string, from = FROM): Promise<{ db: string; api: Api }> {
  const db = dbName(`m2_sub_${tag}`)
  await syncRecording(db, SEG1, { to: from })
  const api = await startApi(db)
  apis.push(api)
  return { db, api }
}
const m = model()
const M2_TYPES = new Set(['VERIFIABLE_SERVICE', 'CORPORATION', 'GROUP', 'GROUP_PROPOSAL', 'VALIDATOR'])
const OLD = 'did:example:18f1843ed0411eb19be4f76336ee7208'
const NEW = 'did:example:18f184403b21e70a8e077c6c3807a073'

const blockEvents = (api: Api, h: number, filter = '') =>
  allEvents(api, [filter, `after_block_height=${h - 1}`].filter(Boolean).join('&'), at(h))

// Filters over the blocks 100 to 140: block 105 registers entry 16, 109 and 110 update it, 114 rotates its identifier
// The pure network scope has no M2 events there, so it streams the blocks 364 to 395 with the council proposals
const NET_FROM = 363
const NET_TO = 395
const filters: [string, Filter][] = [
  ['vs_ids of entry 16', { vs_ids: ['16'] }],
  ['the old identifier of entry 16 (CURRENT, then FORMER from 114)', { vids: [OLD] }],
  ['the new identifier of entry 16', { vids: [NEW] }],
  ['corporation_id of the owner of entry 16', { corporation_id: '12' }],
  ['corporation_ids of two corporations', { corporation_ids: ['9', '12'] }],
  ['entry and corporation branches together', { vs_ids: ['16'], corporation_id: '12' }],
  ['an account that signs and proposes', { accounts: [(m.proposalAt('15', 961) as any).proposers[0]] }],
  ['network', { network: true }],
  ['network and an entry', { network: true, vs_ids: ['16'] }],
]

describe('SUB-1 W4 W9 W11 each filter streams the events the events method serves for the block', () => {
  it.each(filters.map((f, i) => [i, ...f] as const))('%#: %s', async (i, _name, filter) => {
    const pure = Object.keys(filter).join() === 'network'
    const from = pure ? NET_FROM : FROM
    const to = pure ? NET_TO : TO
    const { db, api } = await chain(`f${i}`, from)
    const { ws, ready } = await connect(api)
    sockets.push(ws)
    expect(ready.block).toBe(String(from + 1))
    const sub = await subscribe(ws, filter as Record<string, unknown>)
    expect(sub.type).toBe('subscribed')
    expect(sub.block).toBe(String(from + 1))
    await syncRecording(db, SEG1, { to })
    await notifyProcessed(db)
    const blocks = await ws.blocks(to - from)
    expect(blocks.map((b) => b.block)).toEqual(Array.from({ length: to - from }, (_, i) => String(from + 1 + i)))
    const streamed = blocks.flatMap((b) => b.events)
    // the filter reaches M2 events of the window
    expect(streamed.filter((e) => M2_TYPES.has(e.entity_type)).length).toBeGreaterThan(0)
    for (const b of blocks) {
      expect(b.events).toEqual(await blockEvents(api, Number(b.block), queryOf(filter)))
    }
    const unfiltered = await allEvents(api, `after_block_height=${from}`, at(to))
    expect(streamed.map((e) => e.id)).toEqual(select(unfiltered, filter).map((e) => e.id))
    ws.close()
  })
})

describe('the streamed events of the M2 entities', () => {
  it('the rotation of block 114 reaches vs_ids 16, the old and the new identifier, the corporation 12 and no other subscriber', async () => {
    const { db, api } = await chain('rot')
    await syncRecording(db, SEG1, { to: 114 })
    const ev = await allEvents(api, 'after_block_height=113', at(114))
    const rot = ev.find((e) => e.event?.type === 'rotate_verifiable_identifier')
    expect(rot).toBeDefined()
    expect(rot.vs_ids).toEqual(['16'])
    for (const f of [{ vs_ids: ['16'] }, { vids: [OLD] }, { vids: [NEW] }, { corporation_id: '12' }] as Filter[]) {
      expect(select(ev, f).map((e) => e.id)).toContain(rot.id)
    }
    expect(select(ev, { vs_ids: ['9'] } as Filter).map((e) => e.id)).not.toContain(rot.id)
    expect(select(ev, { vids: ['did:example:nobody'] } as Filter)).toEqual([])
  })
})
