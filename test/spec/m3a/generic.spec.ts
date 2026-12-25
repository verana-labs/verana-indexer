// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// INDEXER-QRY-5 List Changes (L5151-5167), INDEXER-QRY-6 List Indexer Events (L5169-5285), INDEXER-QRY-7 Get Entity History
// (L5415-5445) for the items of ecosystems, credential schemas and exchange rates
import '../m1b/_env'
import { type Filter, queryOf, select } from '../m1b/_expect'
import { allEvents, at, expectOk, expectProblem, get } from '../m1b/_http'
import {
  canon,
  close,
  enc,
  expectFeed,
  type Fx,
  getAt,
  LAST,
  lineOf,
  lineOfExp,
  m3aItems,
  openFull,
  routingOf,
} from './_fixture'
import type { Item } from './_model'

jest.setTimeout(480_000)

let fx: Fx
let events: any[] = []

beforeAll(async () => {
  fx = await openFull('generic')
  events = m3aItems(await allEvents(fx.api), 919)
}, 600_000)
afterAll(async () => {
  await close(fx)
})

const FEEDER = 'verana16mzeyu9l6kua2cdg9x0jk5g6e7h0kk8q6uadu4'
const items = (): Item[] => fx.w.items
const uniq = (a: string[]): string[] => [...new Set(a)]
const lines = (rows: any[]): string[] => canon(rows.map(lineOf))
const expLines = (rows: Item[]): string[] => canon(rows.map(lineOfExp))
const byLine = (): Map<string, any> => new Map(events.map((e) => [lineOf(e), e]))

const routing = (i: Item) => routingOf(fx.w, i)

describe('QRY-5 the items of one block (L5151-5167)', () => {
  const heights = (): number[] =>
    uniq(items().map((i) => String(i.height)))
      .map(Number)
      .sort((a, b) => a - b)

  it('the model holds items at the blocks of the recording that the tests below walk', () => {
    expect(heights()).toEqual(
      expect.arrayContaining([1, 76, 90, 92, 94, 141, 142, 187, 227, 460, 505, 518, 818, 822, 824, 955])
    )
    expect(items().length).toBeGreaterThan(140)
  })

  it('every block with items: the M3a items are the expected ones in processing order, with their contents', async () => {
    for (const h of heights()) {
      const body = expectOk(await get(fx.api, '/v5/indexer/changes?limit=1024', at(h)))
      expect(body.block_height).toBe(String(h))
      expectFeed(
        body.activity,
        items().filter((i) => i.height === h),
        919,
        `block ${h}`
      )
    }
  })

  it('a block without M3a items (2, 300, 600) has none of their entity types', async () => {
    for (const h of [2, 300, 600]) {
      const body = expectOk(await get(fx.api, '/v5/indexer/changes?limit=1024', at(h)))
      expect(m3aItems(body.activity, 919)).toEqual([])
    }
  })

  it('block 818 holds the thirteen schema creations of one transaction, in message order', async () => {
    const body = expectOk(await get(fx.api, '/v5/indexer/changes?limit=1024', at(818)))
    const cs = body.activity.filter((i: any) => i.entity_type === 'CREDENTIAL_SCHEMA')
    expect(cs.map((i: any) => i.entity_key)).toEqual(Array.from({ length: 13 }, (_, k) => String(24 + k)))
    expect(new Set(cs.map((i: any) => i.tx_hash)).size).toBe(1)
    expect(cs.map((i: any) => i.msg_index)).toEqual(cs.map((_: any, k: number) => cs[0].msg_index + k))
  })

  it('block 90 holds the update of ecosystem 1: vs_id, and modified (A5)', async () => {
    const body = expectOk(await get(fx.api, '/v5/indexer/changes?limit=1024', at(90)))
    const u = body.activity.find((i: any) => i.event?.type === 'update_ecosystem')
    expect(u.changes.vs_id).toBe('14')
    expect(u.changes.modified).toBe(fx.w.timeOf(90))
    expect(u.previous.vs_id).toBe('13')
    expect(typeof u.previous.modified).toBe('string')
  })

  it('A4: the state items of rate 2 (505, 518) carry state and usable, evaluated at the block time', async () => {
    for (const [h, state] of [
      [505, true],
      [518, false],
    ] as const) {
      const body = expectOk(await get(fx.api, '/v5/indexer/changes?limit=1024', at(h)))
      const s = body.activity.find((i: any) => i.event?.type === 'set_exchange_rate_state')
      expect(s.changes).toEqual({ state, usable: state })
      expect(s.previous).toEqual({ state: !state, usable: !state })
    }
  })

  it('the genesis block holds the GENESIS items of rate 1 and its authorization, before the events of the block', async () => {
    const body = expectOk(await get(fx.api, '/v5/indexer/changes?limit=1024', at(1)))
    const g = body.activity.filter((i: any) => ['EXCHANGE_RATE', 'EXCHANGE_RATE_AUTHORIZATION'].includes(i.entity_type))
    expect(g.map((i: any) => [i.origin, i.entity_type, i.entity_key]).sort()).toEqual([
      ['GENESIS', 'EXCHANGE_RATE', '1'],
      ['GENESIS', 'EXCHANGE_RATE_AUTHORIZATION', `1/${FEEDER}`],
    ])
    expect(body.activity[0].origin).toBe('GENESIS')
  })
})

describe('QRY-6 the events and their routing fields (L5195-5285)', () => {
  it('the events of ecosystems, schemas and rates are the model items, type indexer-event, ids ascending', () => {
    expect(lines(events)).toEqual(expLines(items()))
    for (let i = 1; i < events.length; i++) expect(BigInt(events[i].id) > BigInt(events[i - 1].id)).toBe(true)
    for (const e of events) expect(e.type).toBe('indexer-event')
  })

  it('every event is the ActivityItem of the model with the routing fields on top (field set)', () => {
    expect(events.length).toBe(items().length)
    for (const e of events) {
      for (const k of ['vs_ids', 'vids', 'corporation_ids', 'accounts', 'exchange_id', 'network'])
        expect(Object.hasOwn(e, k)).toBe(true)
      expect(
        Array.isArray(e.vs_ids) &&
          Array.isArray(e.vids) &&
          Array.isArray(e.corporation_ids) &&
          Array.isArray(e.accounts)
      ).toBe(true)
      expect(e.exchange_id).toBeNull()
      expect(e.network).toBe(e.vs_ids.length === 0)
    }
  })

  it('vs_ids, vids, corporation_ids and network are those of the model, as sets', () => {
    const got = byLine()
    for (const i of items()) {
      const e = got.get(lineOfExp(i))
      const want = routing(i)
      expect([...e.vs_ids].sort()).toEqual([...want.vs_ids].sort())
      expect([...e.vids].sort()).toEqual([...want.vids].sort())
      expect([...e.corporation_ids].sort()).toEqual([...want.corporation_ids].sort())
      expect(e.network).toBe(want.network)
    }
  })

  it('ecosystem events link to the entry of the ecosystem; the update of ecosystem 1 (90) links to the new and the former entry', () => {
    const upd = events.find((e) => e.event?.type === 'update_ecosystem')
    expect([...upd.vs_ids].sort()).toEqual(['13', '14'])
    const create = events.find((e) => e.event?.type === 'create_ecosystem' && e.entity_key === '2')
    expect(create.vs_ids).toEqual([fx.w.ecoAt('2', LAST)?.vs_id])
    expect(create.network).toBe(false)
  })

  it('exchange-rate events are network scope: no entry, no vids, no owner of an entry, network true', () => {
    const xr = events.filter((e) => e.entity_type.startsWith('EXCHANGE_RATE'))
    expect(xr.length).toBeGreaterThanOrEqual(5)
    for (const e of xr) expect([e.vs_ids, e.vids, e.network]).toEqual([[], [], true])
  })

  it('schema events link to the entry of their ecosystem', () => {
    expect(events.filter((x) => x.entity_type === 'CREDENTIAL_SCHEMA').length).toBe(
      items().filter((i) => i.entity_type === 'CREDENTIAL_SCHEMA').length
    )
    for (const e of events.filter((x) => x.entity_type === 'CREDENTIAL_SCHEMA' && x.origin !== 'GENESIS')) {
      const eco = fx.w.ecoAt(
        e.attributes.ecosystem_id ?? fx.w.schemaAt(e.entity_key, Number(e.height))?.ecosystem_id ?? '',
        Number(e.height)
      )
      expect(e.vs_ids).toEqual(eco ? [eco.vs_id] : [])
    }
  })

  it('accounts are lower case, sorted, once each, and hold the signer of the event', () => {
    expect(events.length).toBe(items().length)
    for (const e of events) {
      expect(e.accounts).toEqual([...new Set(e.accounts as string[])].sort())
      for (const a of e.accounts) expect(a).toBe(a.toLowerCase())
      if (e.signer) expect(e.accounts).toContain(e.signer.toLowerCase())
    }
  })

  it('a transaction event concerns its signer only', () => {
    expect(events.filter((x) => x.origin === 'TX').length).toBeGreaterThan(30)
    for (const e of events.filter((x) => x.origin === 'TX')) expect(e.accounts).toEqual([e.signer.toLowerCase()])
  })
})

describe('QRY-6 selection (L5171-5201)', () => {
  const run = async (f: Filter, extra = '', h?: number) =>
    m3aItems(await allEvents(fx.api, [queryOf(f), extra].filter(Boolean).join('&'), h === undefined ? {} : at(h)), 919)
  const want = (pred: (i: Item) => boolean): string[] => expLines(items().filter(pred))
  const owner13 = (): string => fx.w.ownerOf('13') as string
  const vid14 = (): string => fx.w.vidAt('14', LAST) as string

  it('vs_ids selects the events linked to one of the entries', async () => {
    expect(lines(await run({ vs_ids: ['13'] }))).toEqual(want((i) => i.vs_ids.includes('13')))
    expect(lines(await run({ vs_ids: ['14'] }))).toEqual(want((i) => i.vs_ids.includes('14')))
    expect(lines(await run({ vs_ids: ['13', '14'] }))).toEqual(
      want((i) => i.vs_ids.some((v) => ['13', '14'].includes(v)))
    )
    expect((await run({ vs_ids: ['13'] })).length).toBeGreaterThan(1)
  })

  it('vids selects the events of the entries the identifier matches at their block, former holders within their window included', async () => {
    const got = await run({ vids: [vid14()] })
    expect(lines(got)).toEqual(want((i) => routing(i).vids.includes(vid14())))
    expect(got.length).toBeGreaterThan(0)
    const former = fx.w.vidRowsAt('13', 90).find((r) => r.replaced_at !== null)
    if (former)
      expect(lines(await run({ vids: [former.vid] }))).toEqual(want((i) => routing(i).vids.includes(former.vid)))
  })

  it('corporation_id selects the events linked to an entry the corporation owns, and corporation_ids the same for a list', async () => {
    const c = owner13()
    expect(lines(await run({ corporation_id: c }))).toEqual(want((i) => routing(i).corporation_ids.includes(c)))
    expect(lines(await run({ corporation_ids: [c, '9999'] }))).toEqual(
      want((i) => routing(i).corporation_ids.includes(c))
    )
    expect((await run({ corporation_id: c })).length).toBeGreaterThan(0)
  })

  it('both branches must match: vs_ids with corporation_id is their intersection (rule 1)', async () => {
    const c = owner13()
    expect(lines(await run({ vs_ids: ['13'], corporation_id: c }))).toEqual(
      want((i) => i.vs_ids.includes('13') && routing(i).corporation_ids.includes(c))
    )
    expect(await run({ vs_ids: ['13'], corporation_id: '9999' })).toEqual([])
  })

  it('network=true alone selects the network-scope events: the exchange rates', async () => {
    const got = await run({ network: true })
    expect(lines(got)).toEqual(want((i) => i.network))
    expect(got.every((e) => e.entity_type.startsWith('EXCHANGE_RATE'))).toBe(true)
  })

  it('network adds to the entry branch (rule 2)', async () => {
    expect(lines(await run({ vs_ids: ['13'], network: true }))).toEqual(
      want((i) => i.vs_ids.includes('13') || i.network)
    )
  })

  it('accounts selects the events that concern the account', async () => {
    const signer = items().find((i) => i.event?.type === 'create_exchange_rate')?.signer as string
    const got = await run({ accounts: [signer.toUpperCase()] })
    expect(lines(got)).toEqual(want((i) => i.signer?.toLowerCase() === signer.toLowerCase()))
    expect(got.length).toBeGreaterThan(0)
  })

  it('the server agrees with the selection rules on the whole set of events', async () => {
    const signer = events.find((e) => e.event?.type === 'create_ecosystem')?.signer as string
    const filters: Filter[] = [
      { vs_ids: ['13'], accounts: [signer] },
      { corporation_id: owner13(), network: true },
      { vids: [vid14()], network: true },
      { accounts: [signer], network: true },
      { exchange_ids: ['abc'] },
    ]
    for (const f of filters) expect(lines(await run(f))).toEqual(lines(select(events, f)))
  })

  it('an empty list is a filter that matches no event (rule 4)', async () => {
    expectOk(await get(fx.api, '/v5/indexer/events?vs_ids=13'))
    for (const p of ['vs_ids=', 'vids=', 'corporation_ids=', 'accounts=', 'exchange_ids=']) {
      expect(m3aItems(expectOk(await get(fx.api, `/v5/indexer/events?${p}&limit=1024`)).events, 919)).toEqual([])
    }
  })

  it('after_block_height and after_id combine with the filters; At-Block-Height ends the stream', async () => {
    const all = lines(await run({ vs_ids: ['13', '14'] }))
    expect(lines(await run({ vs_ids: ['13', '14'] }, 'after_block_height=89'))).toEqual(
      want((i) => i.height > 89 && i.vs_ids.some((v) => ['13', '14'].includes(v)))
    )
    expect(lines(await run({ vs_ids: ['13', '14'] }, '', 90))).toEqual(
      want((i) => i.height <= 90 && i.vs_ids.some((v) => ['13', '14'].includes(v)))
    )
    const first = (await run({ vs_ids: ['13', '14'] }))[0]
    expect(lines(await run({ vs_ids: ['13', '14'] }, `after_id=${first.id}`))).toEqual(
      all.filter((l) => l !== lineOf(first))
    )
    const body = expectOk(await get(fx.api, `/v5/indexer/events?vs_ids=13&after_block_height=75&limit=1024`, at(90)))
    expect(body.block_height).toBe('90')
    expect(Math.max(...body.events.map((e: any) => Number(e.height)))).toBeLessThanOrEqual(90)
  })
})

describe('QRY-7 the history of an exchange rate authorization (L5415-5445, X25, A33)', () => {
  const q = (key: string, extra = '', h?: number) =>
    getAt(
      fx,
      `/v5/indexer/history?entity_type=EXCHANGE_RATE_AUTHORIZATION&entity_key=${key}${extra ? `&${extra}` : ''}`,
      h
    )

  it('answers the envelope with the key as given, one GENESIS item of the authorization', async () => {
    const body = expectOk(await q(enc(`1/${FEEDER}`)))
    expect(Object.keys(body).sort()).toEqual(['activity', 'block_height', 'entity_key', 'entity_type'])
    expect([body.entity_type, body.entity_key, body.block_height]).toEqual([
      'EXCHANGE_RATE_AUTHORIZATION',
      `1/${FEEDER}`,
      String(LAST),
    ])
    expect(body.activity.length).toBe(1)
    expect(body.activity[0]).toMatchObject({
      origin: 'GENESIS',
      height: '1',
      event: null,
      attributes: {},
      previous: {},
      msg: null,
    })
    expect(body.activity[0].changes).toMatchObject({
      xr_id: '1',
      feeder: FEEDER,
      expiration: '2100-01-01T00:00:00Z',
      min_interval: '0s',
      max_deviation_bps: 1000,
    })
  })

  it('an account in the key is compared on its bytes: upper case answers the lower-case key', async () => {
    const body = expectOk(await q(`1/${FEEDER.toUpperCase()}`))
    expect(body.entity_key).toBe(`1/${FEEDER}`)
    expect(body.activity.length).toBe(1)
  })

  it('the items equal the XR-QRY-5 items of the authorization', async () => {
    const a = expectOk(await q(`1/${FEEDER}`)).activity
    const b = expectOk(await getAt(fx, '/v5/exchange-rate/history/1?include_authorizations=true')).activity.filter(
      (i: any) => i.entity_type === 'EXCHANGE_RATE_AUTHORIZATION'
    )
    expect(a).toEqual(b)
  })

  it('pagination and At-Block-Height apply; 404 for a key with no item at or before the block', async () => {
    expect(expectOk(await q(`1/${FEEDER}`, 'sort=id&limit=1', 500)).activity.length).toBe(1)
    expectProblem(await q(`2/${FEEDER}`), 404)
    expectProblem(await q(`9999/${FEEDER}`), 404)
    expectProblem(await q(`1/verana12gcgak5qfgtr425z8cyhxqqj7cgzx9r0qunh9d`), 404)
  })

  it.each([
    '1',
    `1/`,
    `/${FEEDER}`,
    `x/${FEEDER}`,
    `0/${FEEDER}`,
    '1/notanaccount',
    `1/${FEEDER}/2`,
    `01/${FEEDER}`,
  ])('400 for the key %s', async (key) => {
    expectOk(await q(`1/${FEEDER}`))
    expectProblem(await q(enc(key)), 400)
  })

  it.each([
    'ECOSYSTEM',
    'CREDENTIAL_SCHEMA',
    'EXCHANGE_RATE',
  ])('400 for %s: it has a method of its own', async (type) => {
    expectOk(await q(`1/${FEEDER}`))
    expectProblem(await getAt(fx, `/v5/indexer/history?entity_type=${type}&entity_key=1`), 400)
  })
})
