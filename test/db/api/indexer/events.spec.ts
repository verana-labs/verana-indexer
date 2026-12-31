import { toBech32 } from '@cosmjs/encoding'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import eventsRoute from '../../../../src/api/indexer/events.route'
import {
  type RoutingResolver,
  registerRoutingResolver,
  unregisterRoutingResolver,
} from '../../../../src/api/indexer/routing'
import { encoders } from '../../../../src/core/encode'
import { createEntityTables } from '../../../../src/core/store/entity_table'
import type { DecodedMsg, EntityDef, Routing } from '../../../../src/core/types'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { chainEvent, handlerCtx, txBatch } from '../../core/harness'
import { type ApiFixture, GENESIS_ITEMS, ITEMS, LAST, openApiFixture, type Reply } from '../harness'

const account = (n: number): string => toBech32('verana', new Uint8Array(20).fill(n))
const ACC = { a: account(1), b: account(2), c: account(3), d: account(4) }

const ROUTED: EntityDef = {
  type: 'FX_ROUTED',
  table: 'fx_routed',
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  deletable: false,
  fields: [
    { name: 'name', kind: 'stored', sql: 'text', nullable: true, encode: encoders.text },
    { name: 'routing', kind: 'stored', sql: 'jsonb', nullable: true, encode: encoders.json },
  ],
  route: (_ctx, entry) => entry.fields.routing as Routing,
}

const routing = (over: Partial<Routing>): Routing => ({
  vsIds: [],
  corporationIds: [],
  corpAll: false,
  vidRefs: [],
  accounts: [],
  exchangeId: null,
  network: false,
  ...over,
})

interface Made {
  label: string
  height: number
  routing: Routing
  signer?: string
  corporation?: string
  subSecond?: boolean
}

// The synthetic events, in id order after the recorded items
const MADE: Made[] = [
  {
    label: 'A',
    height: 20,
    routing: routing({ vsIds: [1], corporationIds: [10] }),
    signer: ACC.a,
    corporation: '10',
    subSecond: true,
  },
  { label: 'B', height: 21, routing: routing({ vsIds: [2], corporationIds: [11] }), signer: ACC.b, corporation: '11' },
  { label: 'C', height: 22, routing: routing({ vsIds: [1, 2], corporationIds: [10, 11], exchangeId: 'Ex1' }) },
  { label: 'D', height: 23, routing: routing({ network: true }), signer: ACC.c },
  { label: 'E', height: 24, routing: routing({ corporationIds: [10], corpAll: true }) },
  { label: 'F', height: 25, routing: routing({ vsIds: [3], corporationIds: [12], accounts: [ACC.d, ACC.d] }) },
  { label: 'G', height: 26, routing: routing({ vsIds: [2], corporationIds: [11], vidRefs: [1] }) },
  { label: 'H', height: 27, routing: routing({}) },
  { label: 'I', height: 300, routing: routing({ vsIds: [1], corporationIds: [10], exchangeId: 'ex2' }) },
  { label: 'J', height: 962, routing: routing({ vsIds: [1], network: true }) },
]

const T0 = BigInt(1764597200) * BigInt(1000000000)
const SECOND = BigInt(1000000000)

let fx: ApiFixture
const id: Record<string, string> = {}

const msgOf = (made: Made): DecodedMsg | null =>
  made.corporation
    ? {
        typeUrl: '/verana.vs.v1.MsgRotateVerifiableIdentifier',
        value: { corporation: made.corporation, vsId: 1 },
        inner: null,
      }
    : null

async function emitAll(): Promise<void> {
  const t = fx.t
  await createEntityTables(t.db, ROUTED)
  for (const [i, made] of MADE.entries()) {
    await t.db.transaction(async (trx) => {
      const timeNs = T0 + BigInt(made.height) * SECOND + (made.subSecond ? BigInt(500000000) : BigInt(0))
      const batch = txBatch(msgOf(made), { signer: made.signer ?? null })
      const ctx = handlerCtx(
        t,
        trx,
        made.height,
        timeNs,
        batch,
        chainEvent('rotate_x', { vs_id: '1', module: 'vs', msg_index: '0', k: 'v' })
      )
      const fields = { name: made.label, routing: made.routing }
      const item = await t.items.emit(ctx, ROUTED, i + 1, String(i + 1), fields)
      await t.store.write(trx, ROUTED, i + 1, made.height, fields)
      await t.items.flush(trx)
      id[made.label] = String(item.id)
    })
  }
}

beforeAll(async () => {
  fx = await openApiFixture({ routes: [eventsRoute] })
  await emitAll()
})
afterAll(async () => {
  await fx.close()
})

const M1B = { milestone: 'M1b' } as const
const ids = (r: Pick<Reply, 'json'>): string[] => r.json.events.map((e: { id: string }) => e.id)
const RECORDED = Array.from({ length: ITEMS }, (_, i) => String(i + 1))
const labels = (...names: string[]): string[] => names.map((n) => id[n])
const get = (query = '', headers: Record<string, string> = {}) =>
  fx.get(`/v5/indexer/events${query ? `?${query}` : ''}`, headers)

describe('B41 response', () => {
  test('the recorded items come first, ids ascend, J above the processed block is not there', async () => {
    const r = await get('limit=1024')
    expect(r.status).toBe(200)
    expect(ids(r)).toEqual([...RECORDED, ...labels('A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I')])
    expect(r.json.count).toBe(ITEMS + 9)
    expect(r.json.block_height).toBe(String(LAST))
    expect(r.json.last_processed_height).toBe(String(LAST))
    expect(r.json.after_block_height).toBe('0')
    expect(r.json.next_after_id).toBe(id.I)
    expect(Object.keys(r.json)).toEqual([
      'block_height',
      'events',
      'count',
      'after_block_height',
      'next_after_id',
      'last_processed_height',
    ])
  })

  test('registry shape of the response and of every event', async () => {
    const r = await get('limit=1024')
    expectRegistryShape('ListIndexerEvents', r.json, M1B)
    for (const e of r.json.events) expectRegistryShape('IndexerEvent', e, { ...M1B, closed: true })
  })

  test('no event: count 0, next_after_id null, still 200', async () => {
    const r = await get('vs_ids=999')
    expect(r.status).toBe(200)
    expect(r.json.events).toEqual([])
    expect(r.json.count).toBe(0)
    expect(r.json.next_after_id).toBeNull()
    expectRegistryShape('ListIndexerEvents', r.json, M1B)
  })

  test('the default limit is 100 and 1024 is the largest', async () => {
    expect((await get('limit=1024')).status).toBe(200)
    expect((await get()).json.count).toBe(ITEMS + 9)
  })
})

describe('A2 paging', () => {
  test('after_id walks every event until a short page, no gap and no repeat', async () => {
    const seen: string[] = []
    let after: string | null = null
    let pages = 0
    for (;;) {
      const r: Reply = await get(`limit=4${after ? `&after_id=${after}` : ''}`)
      seen.push(...ids(r))
      pages++
      expect(r.json.next_after_id).toBe(r.json.events.length ? r.json.events[r.json.events.length - 1].id : null)
      if (r.json.count < 4) break
      after = r.json.next_after_id
    }
    expect(seen).toEqual([...RECORDED, ...labels('A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I')])
    expect(pages).toBe(6)
  })

  test('a page of exactly limit events is followed by an empty page', async () => {
    const r = await get(`limit=${ITEMS + 9}`)
    expect(r.json.count).toBe(ITEMS + 9)
    const next = await get(`limit=${ITEMS + 9}&after_id=${r.json.next_after_id}`)
    expect(next.json.events).toEqual([])
    expect(next.json.next_after_id).toBeNull()
  })

  test('with At-Block-Height the short page ends at the response block', async () => {
    const pinned = { 'At-Block-Height': '25' }
    const first = await get('limit=1024', pinned)
    expect(first.json.block_height).toBe('25')
    expect(first.json.last_processed_height).toBe(String(LAST))
    expect(ids(first)).toEqual([...RECORDED.slice(0, GENESIS_ITEMS), ...labels('A', 'B', 'C', 'D', 'E', 'F')])
    expect(first.json.count).toBeLessThan(1024)
    const after = await get(`after_id=${first.json.next_after_id}&limit=5`, pinned)
    expect(after.json.events).toEqual([])
    expect(after.json.block_height).toBe('25')
    expectRegistryShape('ListIndexerEvents', first.json, M1B)
  })

  test('no event of a later block, at the header block and below it', async () => {
    for (const h of [20, 21, 24]) {
      const r = await get('limit=1024', { 'At-Block-Height': String(h) })
      for (const e of r.json.events) expect(Number(e.height)).toBeLessThanOrEqual(h)
    }
    expect(ids(await get('limit=1024', { 'At-Block-Height': '20' }))).toEqual([
      ...RECORDED.slice(0, GENESIS_ITEMS),
      id.A,
    ])
  })
})

describe('A17 after_block_height and after_id combine', () => {
  test('after_block_height alone: only events of later blocks', async () => {
    const r = await get('after_block_height=22&limit=1024')
    expect(ids(r)).toEqual([...RECORDED.slice(GENESIS_ITEMS), ...labels('D', 'E', 'F', 'G', 'H', 'I')])
    expect(r.json.after_block_height).toBe('22')
  })

  test('both: an event must be after both, the last two recorded items are above the block bound but below the id', async () => {
    const r = await get(`after_block_height=22&after_id=${id.E}&limit=1024`)
    expect(ids(r)).toEqual(labels('F', 'G', 'H', 'I'))
    const r2 = await get(`after_block_height=25&after_id=${id.A}&limit=1024`)
    expect(ids(r2)).toEqual(labels('G', 'H', 'I'))
  })

  test('after_id alone', async () => {
    expect(ids(await get(`after_id=${id.H}&limit=1024`))).toEqual([id.I])
  })
})

describe('B40 filters on data', () => {
  test('no filter and network=false are every event', async () => {
    expect((await get('network=false&limit=1024')).json.count).toBe(ITEMS + 9)
  })

  test('recorded network items: network=true selects them and the synthetic network event', async () => {
    const r = await get('network=true&limit=1024')
    // network is vs_ids empty and not corp_all: D by its route, H (no routing at all) by data; E is a corporation as a whole
    expect(ids(r)).toEqual([...RECORDED, ...labels('D', 'H')])
    for (const e of r.json.events) expect(e.network).toBe(true)
  })

  test('vs_ids: events linked to one of the entries', async () => {
    expect(ids(await get('vs_ids=1'))).toEqual(labels('A', 'C', 'I'))
    expect(ids(await get('vs_ids=2'))).toEqual(labels('B', 'C', 'G'))
    expect(ids(await get('vs_ids=1,3'))).toEqual(labels('A', 'C', 'F', 'I'))
    expect(ids(await get('vs_ids=4'))).toEqual([])
  })

  test('corporation_id: the acting corporation and the corporation_ids column', async () => {
    expect(ids(await get('corporation_id=10'))).toEqual(labels('A', 'C', 'E', 'I'))
    expect(ids(await get('corporation_id=11'))).toEqual(labels('B', 'C', 'G'))
    expect(ids(await get('corporation_id=12'))).toEqual(labels('F'))
  })

  test('corporation_ids is the union with corporation_id', async () => {
    expect(ids(await get('corporation_ids=11,12'))).toEqual(labels('B', 'C', 'F', 'G'))
    expect(ids(await get('corporation_id=10&corporation_ids=12'))).toEqual(labels('A', 'C', 'E', 'F', 'I'))
  })

  test('rule 1: both branches must match', async () => {
    expect(ids(await get('vs_ids=1&corporation_id=10'))).toEqual(labels('A', 'C', 'I'))
    expect(ids(await get('vs_ids=2&corporation_id=10'))).toEqual(labels('C'))
    expect(ids(await get('vs_ids=3&corporation_ids=10,11'))).toEqual([])
  })

  test('rule 2 exchange_ids compare in lower case', async () => {
    expect(ids(await get('exchange_ids=EX1'))).toEqual(labels('C'))
    expect(ids(await get('exchange_ids=ex1,EX2'))).toEqual(labels('C', 'I'))
    expect(ids(await get('exchange_ids=ex9'))).toEqual([])
  })

  test('rule 2 accounts: the signer and the stored accounts, in any case', async () => {
    expect(ids(await get(`accounts=${ACC.a}`))).toEqual(labels('A'))
    expect(ids(await get(`accounts=${ACC.d.toUpperCase()}`))).toEqual(labels('F'))
    expect(ids(await get(`accounts=${ACC.a},${ACC.b},${ACC.c}`))).toEqual(labels('A', 'B', 'D'))
    expect(ids(await get(`accounts=${account(9)}`))).toEqual([])
  })

  test('rule 2 the additions join a branch', async () => {
    expect(ids(await get('vs_ids=3&exchange_ids=ex1&network=true&limit=1024'))).toEqual([
      ...RECORDED,
      ...labels('C', 'D', 'F', 'H'),
    ])
    expect(ids(await get(`corporation_id=12&accounts=${ACC.a}`))).toEqual(labels('A', 'F'))
  })

  test('rule 4 empty lists', async () => {
    expect(ids(await get('vs_ids='))).toEqual([])
    expect(ids(await get('vids='))).toEqual([])
    expect(ids(await get('corporation_ids='))).toEqual([])
    expect(ids(await get('exchange_ids='))).toEqual([])
    expect(ids(await get('accounts='))).toEqual([])
    expect(ids(await get('vs_ids=&corporation_id=10'))).toEqual([])
    expect(ids(await get('vs_ids=1&corporation_ids='))).toEqual([])
    expect(ids(await get('vs_ids=&network=true&limit=1024'))).toEqual([...RECORDED, ...labels('D', 'H')])
    expect(ids(await get('vs_ids=1&exchange_ids=&accounts='))).toEqual(labels('A', 'C', 'I'))
    expect((await get('vs_ids=')).status).toBe(200)
  })

  test('without a resolver a vid or a corporation owner expansion selects nothing extra', async () => {
    expect(ids(await get('vids=did:one'))).toEqual([])
    expect(ids(await get('vs_ids=7'))).toEqual([])
  })

  test('a filter respects the response block', async () => {
    expect(ids(await get('vs_ids=1', { 'At-Block-Height': '21' }))).toEqual(labels('A'))
    expect(ids(await get('vs_ids=1&limit=1024'))).toEqual(labels('A', 'C', 'I'))
    expect(ids(await get('network=true&limit=1024', { 'At-Block-Height': '30' }))).toEqual([
      ...RECORDED.slice(0, GENESIS_ITEMS),
      ...labels('D', 'H'),
    ])
  })
})

describe('B42 errors', () => {
  test.each([
    'limit=0',
    'limit=1025',
    'limit=-1',
    'limit=x',
    'limit=',
    'vs_ids=1,,2',
    'vs_ids=a',
    'vs_ids=0',
    'corporation_id=',
    'corporation_id=a',
    'corporation_ids=1,,2',
    'accounts=notanaccount',
    'network=1',
    'network=',
    'after_id=00',
    'after_id=-1',
    'after_id=+1',
    'after_id=1.0',
    'after_id=',
    'after_id=x',
    'after_block_height=-1',
    'after_block_height=x',
    'foo=1',
    'min_id=1',
    'sort=id',
    'vs_ids=1&vs_ids=2',
  ])('400: %s', async (q) => {
    const r = await get(q)
    expect(r.status).toBe(400)
    expect(r.headers['content-type']).toContain('application/problem+json')
  })

  test('A4 more than 64 corporation_ids or accounts is 400, 64 is not', async () => {
    const ids64 = Array.from({ length: 64 }, (_, i) => i + 1).join(',')
    expect((await get(`corporation_ids=${ids64}`)).status).toBe(200)
    expect((await get(`corporation_ids=${ids64},65`)).status).toBe(400)
    const accs = (n: number) => Array.from({ length: n }, (_, i) => account(i + 1)).join(',')
    expect((await get(`accounts=${accs(64)}`)).status).toBe(200)
    expect((await get(`accounts=${accs(65)}`)).status).toBe(400)
    const many = Array.from({ length: 200 }, (_, i) => i + 1).join(',')
    expect((await get(`vs_ids=${many}`)).status).toBe(200)
    expect((await get(`exchange_ids=${many}`)).status).toBe(200)
  })
})

describe('IndexerEvent rendering', () => {
  test('A: every ActivityItem field and the routing fields', async () => {
    const r = await get(`vs_ids=1&limit=1`)
    const e = r.json.events[0]
    expect(e).toEqual({
      type: 'indexer-event',
      id: id.A,
      origin: 'TX',
      height: '20',
      time: '2025-12-01T13:53:40.500Z',
      tx_hash: 'D3A1',
      msg_index: 0,
      proposal_id: null,
      msg: 'MsgRotateVerifiableIdentifier',
      msg_type_url: '/verana.vs.v1.MsgRotateVerifiableIdentifier',
      msg_type: null,
      message: { signer: '', transition: null, vid: '', vs_id: '1' },
      signer: ACC.a,
      corporation_id: '10',
      event: { module: 'vs', type: 'rotate_x' },
      attributes: { vs_id: '1', k: 'v' },
      entity_type: 'FX_ROUTED',
      entity_key: '1',
      changes: { name: 'A', routing: expect.any(Object) },
      previous: {},
      vs_ids: ['1'],
      vids: [],
      corporation_ids: ['10'],
      accounts: [ACC.a],
      exchange_id: null,
      network: false,
    })
    expect(Object.keys(e).slice(0, 3)).toEqual(['type', 'id', 'origin'])
    expect(Object.keys(e).slice(-6)).toEqual([
      'vs_ids',
      'vids',
      'corporation_ids',
      'accounts',
      'exchange_id',
      'network',
    ])
  })

  test('accounts are lower case, each once, sorted, with the signer', async () => {
    const f = (await get(`corporation_id=12`)).json.events[0]
    expect(f.accounts).toEqual([ACC.d])
    const d = (await get(`network=true&limit=1024`)).json.events.find((e: { id: string }) => e.id === id.D)
    expect(d.accounts).toEqual([ACC.c])
    expect(d.vs_ids).toEqual([])
    expect(d.vids).toEqual([])
    expect(d.corporation_ids).toEqual([])
    expect(d.network).toBe(true)
    expect(d.msg).toBeNull()
  })

  test('exchange_id is as recorded, a recorded network item has empty routing fields', async () => {
    const all = (await get('limit=1024')).json.events
    expect(all.find((e: { id: string }) => e.id === id.C).exchange_id).toBe('Ex1')
    const first = all[0]
    expect(first).toMatchObject({
      type: 'indexer-event',
      origin: 'GENESIS',
      vs_ids: [],
      vids: [],
      corporation_ids: [],
      network: true,
    })
    expect(first.tx_hash).toBeNull()
    expect(first.event).toBeNull()
    expect(first.entity_type).toBe('MODULE_PARAMS')
  })
})

describe('B40 read-time expansion with a registered resolver', () => {
  const resolver: RoutingResolver = {
    async owners(_db, q) {
      const all = [
        { entry: '1', corporation: '10', from: 1 },
        { entry: '2', corporation: '11', from: 1 },
        { entry: '3', corporation: '12', from: 1 },
        { entry: '4', corporation: '10', from: 23 },
      ]
      return all.filter((o) => q.entries?.includes(o.entry) || q.corporations?.includes(o.corporation))
    },
    async vidRows(_db, q) {
      const all = [
        { ref: '1', entry: '1', vid: 'did:old', from: 1, to: 24 },
        { ref: '2', entry: '1', vid: 'did:new', from: 25, to: null },
        { ref: '3', entry: '2', vid: 'did:two', from: 1, to: null },
      ]
      return all.filter((r) => q.vids?.includes(r.vid) || q.entries?.includes(r.entry) || q.refs?.includes(r.ref))
    },
  }

  beforeAll(() => registerRoutingResolver('test', resolver))
  afterAll(() => unregisterRoutingResolver('test'))

  test('a vid matches events linked to an entry that held it at the event block', async () => {
    expect(ids(await get('vids=did:old'))).toEqual(labels('A', 'C', 'E', 'G'))
    expect(ids(await get('vids=did:new'))).toEqual(labels('I'))
    expect(ids(await get('vids=did:two'))).toEqual(labels('B', 'C', 'G'))
    expect(ids(await get('vids=did:old,did:new'))).toEqual(labels('A', 'C', 'E', 'G', 'I'))
  })

  test('a vid and a corporation both: the intersection', async () => {
    expect(ids(await get('vids=did:old&corporation_id=10'))).toEqual(labels('A', 'C', 'E'))
    expect(ids(await get('vids=did:two&vs_ids=1'))).toEqual(labels('A', 'B', 'C', 'E', 'G', 'I'))
  })

  test('a corporation matches events linked to an entry it owns', async () => {
    expect(ids(await get('corporation_id=12'))).toEqual(labels('F'))
    expect(ids(await get('corporation_id=10&vs_ids=3'))).toEqual([])
  })

  test('a corp_all event is linked to the entries of its corporation', async () => {
    expect(ids(await get('vs_ids=1'))).toEqual(labels('A', 'C', 'E', 'I'))
    expect(ids(await get('vs_ids=4'))).toEqual(labels('E'))
    expect(ids(await get('vs_ids=3'))).toEqual(labels('F'))
  })

  test('the events carry the expanded vs_ids, corporation_ids and vids', async () => {
    const all = (await get('limit=1024')).json.events as {
      id: string
      vs_ids: string[]
      vids: string[]
      corporation_ids: string[]
    }[]
    const by = (label: string) => all.find((e) => e.id === id[label]) as (typeof all)[number]
    expect(by('E')).toMatchObject({ vs_ids: ['1', '4'], corporation_ids: ['10'] })
    expect(by('A')).toMatchObject({ vs_ids: ['1'], vids: ['did:old'], corporation_ids: ['10'] })
    expect(by('I')).toMatchObject({ vs_ids: ['1'], vids: ['did:new'] })
    expect(by('G').vids).toEqual(['did:two', 'did:old'])
    expect(by('C')).toMatchObject({ vs_ids: ['1', '2'], corporation_ids: ['10', '11'] })
    expect(by('F').corporation_ids).toEqual(['12'])
    expect(by('H')).toMatchObject({ vs_ids: [], vids: [], corporation_ids: [] })
    for (const e of all) expectRegistryShape('IndexerEvent', e, { ...M1B, closed: true })
  })
})
