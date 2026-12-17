// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Area 8: INDEXER-QRY-6 List Indexer Events (B39-B43, A2-A4, A17, S6, S7)
import { checkItem, checkOrder, type Filter, makeAccount, NETWORK_TYPES, queryOf, select } from './_expect'
import { type Api, dbName, startApi, syncRecording } from './_harness'
import { allEvents, at, expectOk, expectProblem, get, withQuery } from './_http'
import { eventsOf, loadRecording, SEG1, SEG2 } from './_recording'

jest.setTimeout(120_000)

const rec1 = loadRecording(SEG1)
const rec2 = loadRecording(SEG2)
const DB = dbName('events')
let api: Api
let all: any[] = []

// identifiers of the recording that real filters would use
const attrs = (module: string, type: string, key: string): string[] =>
  rec1.blocks.flatMap((b) =>
    eventsOf(b)
      .filter((e) => e.event.module === module && e.event.type === type && e.event.attrs[key] !== undefined)
      .map((e) => e.event.attrs[key])
  )
const RECORDED_VS = [...new Set(attrs('vs', 'register_verifiable_service', 'vs_id'))].slice(0, 3)
const RECORDED_CORPS = [...new Set(attrs('co', 'create_corporation', 'corporation_id'))].slice(0, 3)
const RECORDED_EXCHANGES = [...new Set(attrs('ac', 'credential_issuance', 'exchange_id'))].slice(0, 2)

beforeAll(async () => {
  await syncRecording(DB, SEG1)
  await syncRecording(DB, SEG2)
  api = await startApi(DB)
  all = await allEvents(api)
}, 900_000)

afterAll(async () => {
  await api?.close()
})

const idsOf = (events: any[]) => events.map((e) => e.id)
const run = async (f: Filter, headers: Record<string, string> = {}) => allEvents(api, queryOf(f), headers)

describe('B41 L5203-5213 response shape', () => {
  it('{ block_height, events, count, after_block_height, next_after_id, last_processed_height }', async () => {
    const body = expectOk(await get(api, '/v5/indexer/events?limit=4'))
    expect(Object.keys(body).sort()).toEqual([
      'after_block_height',
      'block_height',
      'count',
      'events',
      'last_processed_height',
      'next_after_id',
    ])
    expect(body.block_height).toBe('961')
    expect(body.last_processed_height).toBe('961')
    expect(body.count).toBe(4)
    expect(body.events).toHaveLength(4)
    expect(body.next_after_id).toBe(body.events[3].id)
  })

  it('the feed is not empty and holds GENESIS and PROPOSAL events', () => {
    expect(all.length).toBeGreaterThan(10)
    const origins = new Set(all.map((e) => e.origin))
    for (const o of ['GENESIS', 'PROPOSAL']) expect(origins.has(o)).toBe(true)
  })

  // spec L1286, L1328: close_epoch is an END_BLOCK EPOCH item; the td and ds handlers of the epoch come with M5a2
  it.failing('EPOCH items pending (M5a2): the feed holds END_BLOCK events', () => {
    expect(new Set(all.map((e) => e.origin)).has('END_BLOCK')).toBe(true)
  })
})

describe('S6 L5219-5232 IndexerEvent: an ActivityItem plus routing fields', () => {
  it('every event carries type "indexer-event" and the seven routing fields with their types', () => {
    for (const e of all) {
      expect(e.type).toBe('indexer-event')
      expect(Array.isArray(e.vs_ids)).toBe(true)
      expect(Array.isArray(e.vids)).toBe(true)
      expect(Array.isArray(e.corporation_ids)).toBe(true)
      expect(Array.isArray(e.accounts)).toBe(true)
      for (const list of [e.vs_ids, e.vids, e.corporation_ids, e.accounts])
        for (const x of list) expect(typeof x).toBe('string')
      expect(e.exchange_id === null || typeof e.exchange_id === 'string').toBe(true)
      expect(typeof e.network).toBe('boolean')
      // network is true when vs_ids is empty
      expect(e.network).toBe(e.vs_ids.length === 0)
    }
  })

  it('every event is a valid ActivityItem of the recording, in processing order', () => {
    for (const e of all) checkItem(e, [rec1, rec2])
    checkOrder(all, [rec1, rec2])
  })

  it('S8 L1412 network-scope entities (module params, epochs, validators) have no entry link: vs_ids [] and network true', () => {
    const scoped = all.filter((e) => NETWORK_TYPES.includes(e.entity_type))
    expect(scoped.length).toBeGreaterThan(10)
    for (const e of scoped) {
      expect(e.vs_ids).toEqual([])
      expect(e.network).toBe(true)
    }
  })

  it('S7 an event whose signer is A concerns A: the signer is in accounts', () => {
    const signed = all.filter((e) => e.signer !== null)
    expect(signed.length).toBeGreaterThan(0)
    for (const e of signed) expect(e.accounts).toContain(e.signer)
  })

  it('S6 acting corporation_id is in corporation_ids when set', () => {
    for (const e of all.filter((x) => x.corporation_id !== null)) expect(e.corporation_ids).toContain(e.corporation_id)
  })
})

describe('B40 L5186-5201 selection rules against the unfiltered feed', () => {
  const signer = (): string => all.find((e) => e.signer !== null).signer
  const vs = (): string => all.flatMap((e) => e.vs_ids)[0] ?? RECORDED_VS[0] ?? '1'
  const corp = (): string => all.flatMap((e) => e.corporation_ids)[0] ?? RECORDED_CORPS[0] ?? '1'
  const vid = (): string => all.flatMap((e) => e.vids)[0] ?? 'did:web:none.example.invalid'
  const exch = (): string => all.find((e) => e.exchange_id !== null)?.exchange_id ?? RECORDED_EXCHANGES[0] ?? 'x'

  const matrix: [string, () => Filter][] = [
    ['rule 3: no filter returns every event', () => ({})],
    ['A3 network=false equals omitting network', () => ({ network: false })],
    ['A3 network=true alone selects the network-scope events only', () => ({ network: true })],
    ['accounts: one signer', () => ({ accounts: [signer()] })],
    ['accounts + network add up', () => ({ accounts: [signer()], network: true })],
    ['accounts: a never-seen account', () => ({ accounts: [makeAccount(12345)] })],
    ['rule 4: accounts= (empty) matches no event', () => ({ accounts: [] })],
    ['rule 4: empty accounts adds nothing to network=true', () => ({ accounts: [], network: true })],
    ['rule 4: empty exchange_ids matches no event', () => ({ exchange_ids: [] })],
    ['rule 4: empty exchange_ids adds nothing to network=true', () => ({ exchange_ids: [], network: true })],
    ['rule 4: empty vs_ids selects nothing', () => ({ vs_ids: [] })],
    ['rule 4: empty vids selects nothing', () => ({ vids: [] })],
    ['rule 4: empty corporation_ids selects nothing', () => ({ corporation_ids: [] })],
    ['rule 4: an empty entry branch and network=true leave the network events', () => ({ vs_ids: [], network: true })],
    ['vs_ids: a recorded entry id', () => ({ vs_ids: [vs()] })],
    ['vs_ids: several ids', () => ({ vs_ids: [vs(), '2', '3'] })],
    ['vids: an identifier', () => ({ vids: [vid()] })],
    ['vids are exact, case-sensitive (E16)', () => ({ vids: [vid().toUpperCase()] })],
    ['corporation_id: one corporation', () => ({ corporation_id: corp() })],
    ['corporation_ids: two corporations', () => ({ corporation_ids: [corp(), '2'] })],
    ['corporation_id and corporation_ids are one union', () => ({ corporation_id: corp(), corporation_ids: ['2'] })],
    ['rule 1: entry branch and corporation branch must both match', () => ({ vs_ids: [vs()], corporation_id: corp() })],
    ['rule 4: an empty corporation branch empties the intersection', () => ({ vs_ids: [vs()], corporation_ids: [] })],
    ['rule 4: an empty entry branch empties the intersection', () => ({ vs_ids: [], corporation_id: corp() })],
    [
      'rule 2: exchange_ids add events, recorded exchange id',
      () => ({ exchange_ids: [RECORDED_EXCHANGES[0] ?? exch()] }),
    ],
    [
      'rule 2: exchange_ids compared in lower case',
      () => ({ exchange_ids: [(RECORDED_EXCHANGES[0] ?? exch()).toUpperCase()] }),
    ],
    [
      'rule 2: exchange_ids, accounts and network add up',
      () => ({ exchange_ids: [exch()], accounts: [signer()], network: true }),
    ],
    ['rule 2: entry branch plus accounts', () => ({ vs_ids: [vs()], accounts: [signer()] })],
    ['rule 2: both branches plus network', () => ({ vs_ids: [vs()], corporation_ids: [corp()], network: true })],
  ]

  it.each(matrix)('%s', async (_name, make) => {
    const f = make()
    const expected = select(all, f)
    const got = await run(f)
    expect(idsOf(got)).toEqual(idsOf(expected))
  })

  it('the selections are not all vacuous: network=true selects a non-empty proper subset, one signer a non-empty set', async () => {
    const network = await run({ network: true })
    expect(network.length).toBeGreaterThan(0)
    expect(network.every((e) => e.network)).toBe(true)
    const acct = await run({ accounts: [signer()] })
    expect(acct.length).toBeGreaterThan(0)
    expect(acct.every((e) => e.accounts.includes(signer()))).toBe(true)
    expect(await run({ accounts: [] })).toEqual([])
  })

  it('rule 4: an empty list is a given filter and is not an error, count 0, next_after_id null', async () => {
    const body = expectOk(await get(api, '/v5/indexer/events?accounts='))
    expect(body.count).toBe(0)
    expect(body.next_after_id).toBeNull()
    expect(body.events).toEqual([])
  })

  it('B19 accounts are compared on decoded bytes: an upper-case bech32 account selects the same events', async () => {
    const s = signer()
    const lower = await allEvents(api, `accounts=${s}`)
    const upper = await allEvents(api, `accounts=${s.toUpperCase()}`)
    expect(lower.length).toBeGreaterThan(0)
    expect(idsOf(upper)).toEqual(idsOf(lower))
  })

  it('B19 a mixed-case, wrongly checksummed or non-bech32 account is a malformed list: 400', async () => {
    const s = signer()
    const mixed = s.slice(0, 10) + s.slice(10).toUpperCase()
    expectProblem(await get(api, `/v5/indexer/events?accounts=${mixed}`), 400)
    const broken = s.slice(0, -1) + (s.endsWith('q') ? 'p' : 'q')
    expectProblem(await get(api, `/v5/indexer/events?accounts=${broken}`), 400)
    expectProblem(await get(api, '/v5/indexer/events?accounts=notanaccount'), 400)
    expectProblem(await get(api, `/v5/indexer/events?accounts=${s},notanaccount`), 400)
  })

  it('B19 a duplicated account in the list does not duplicate events', async () => {
    const s = signer()
    expect(idsOf(await allEvents(api, `accounts=${s},${s}`))).toEqual(idsOf(await allEvents(api, `accounts=${s}`)))
  })
})

describe('B42, A4, A6 malformed values and list limits', () => {
  it.each([
    'vs_ids=abc',
    'vs_ids=1,,2',
    'vs_ids=,',
    'vs_ids=-1',
    'vs_ids=1.5',
    'vs_ids=1%202',
    'corporation_id=abc',
    'corporation_id=1,2',
    'corporation_id=',
    'corporation_id=-3',
    'corporation_ids=1,x',
    'corporation_ids=1,,2',
    'network=maybe',
    'network=1',
    'network=',
    'limit=0',
    'limit=1025',
    'after_id=1x',
    'after_block_height=x',
  ])('%s is 400', async (q) => {
    expectProblem(await get(api, `/v5/indexer/events?${q}`), 400)
  })

  it('L5182 corporation_ids: 64 entries accepted, 65 refused', async () => {
    const ids = Array.from({ length: 65 }, (_, i) => String(i + 1))
    expectOk(await get(api, `/v5/indexer/events?corporation_ids=${ids.slice(0, 64).join(',')}`))
    expectProblem(await get(api, `/v5/indexer/events?corporation_ids=${ids.join(',')}`), 400)
  })

  it('L5184 accounts: 64 entries accepted, 65 refused', async () => {
    const accts = Array.from({ length: 65 }, (_, i) => makeAccount(i + 1))
    expectOk(await get(api, `/v5/indexer/events?accounts=${accts.slice(0, 64).join(',')}`))
    expectProblem(await get(api, `/v5/indexer/events?accounts=${accts.join(',')}`), 400)
  })

  it('A4 the 64 cap is only on corporation_ids and accounts: 200 entries of vs_ids, vids, exchange_ids are accepted', async () => {
    const ids = Array.from({ length: 200 }, (_, i) => String(i + 1))
    expectOk(await get(api, `/v5/indexer/events?vs_ids=${ids.join(',')}`))
    expectOk(await get(api, `/v5/indexer/events?vids=${ids.map((i) => `did:web:h${i}.example`).join(',')}`))
    expectOk(await get(api, `/v5/indexer/events?exchange_ids=${ids.map((i) => `x${i}`).join(',')}`))
  })

  it('A4 a query string over 16 KiB is 400', async () => {
    const ids = Array.from({ length: 3000 }, (_, i) => String(1000000 + i))
    const res = await get(api, `/v5/indexer/events?vs_ids=${ids.join(',')}`)
    expect(`${ids.join(',')}`.length).toBeGreaterThan(16 * 1024)
    expectProblem(res, 400)
  })

  it('B8 min_id, max_id, sort and cursor are not parameters of this method', async () => {
    for (const q of ['min_id=1', 'max_id=9', 'sort=id', 'sort=-id', 'cursor=a']) {
      expectProblem(await get(api, withQuery('/v5/indexer/events', q)), 400)
    }
  })
})

describe('B41 At-Block-Height is an upper bound, A2 short page', () => {
  it('no event above the header block; block_height echoes it; last_processed_height stays the real one', async () => {
    const body = expectOk(await get(api, '/v5/indexer/events?limit=1024', at(500)))
    expect(body.block_height).toBe('500')
    expect(body.last_processed_height).toBe('961')
    expect(body.events.every((e: any) => Number(e.height) <= 500)).toBe(true)
    const bounded = await allEvents(api, '', at(500))
    expect(idsOf(bounded)).toEqual(idsOf(all.filter((e) => Number(e.height) <= 500)))
    expect(bounded.length).toBeLessThan(all.length)
  })

  it('A2 a page shorter than limit has reached the response block, not last_processed_height', async () => {
    const total = all.filter((e) => Number(e.height) <= 60).length
    expect(total).toBeGreaterThan(0)
    expect(total).toBeLessThan(1024)
    const body = expectOk(await get(api, '/v5/indexer/events?limit=1024', at(60)))
    expect(body.events).toHaveLength(total)
    expect(body.block_height).toBe('60')
    // the next page after the last event is empty and says so
    const next = expectOk(await get(api, `/v5/indexer/events?after_id=${body.next_after_id}`, at(60)))
    expect(next.events).toEqual([])
    expect(next.next_after_id).toBeNull()
  })

  it('filters combine with the header', async () => {
    const f: Filter = { network: true }
    const got = await allEvents(api, queryOf(f), at(500))
    expect(idsOf(got)).toEqual(idsOf(select(all, f).filter((e) => Number(e.height) <= 500)))
  })

  it('B41 an at-header past the last processed block is 400', async () => {
    expectProblem(await get(api, '/v5/indexer/events', at(962)), 400)
  })

  it('the response block is the last processed block (961) without the header', async () => {
    const body = expectOk(await get(api, '/v5/indexer/events?limit=1'))
    expect(body.block_height).toBe('961')
    expect(Math.max(...all.map((e) => Number(e.height)))).toBeLessThanOrEqual(961)
  })
})

describe('B40 paging with filters until a short page', () => {
  it('a filtered feed pages by next_after_id with limit=3 and ends on a short page', async () => {
    const f: Filter = { network: true }
    const expected = select(all, f)
    const seen: any[] = []
    let after: string | null = null
    for (let i = 0; i < 5000; i++) {
      const q: string = `${queryOf(f)}&limit=3${after ? `&after_id=${after}` : ''}`
      const body: any = expectOk(await get(api, `/v5/indexer/events?${q}`))
      seen.push(...body.events)
      after = body.next_after_id
      if (body.events.length < 3) break
    }
    expect(idsOf(seen)).toEqual(idsOf(expected))
  })

  it('A17 msg_type is null when the message has no MsgType value', () => {
    for (const e of all) {
      if (e.msg === null) expect(e.msg_type).toBeNull()
      if (e.msg_type !== null) expect(e.msg_type).toMatch(/^MSG_TYPE_/)
    }
  })

  it('B43 the example shape: PROPOSAL items carry proposal_id, message and the proposal signer', () => {
    const p = all.filter((e) => e.origin === 'PROPOSAL')
    expect(p.length).toBeGreaterThan(0)
    for (const e of p) {
      expect(e.proposal_id).toMatch(/^[1-9][0-9]*$/)
      expect(typeof e.message).toBe('object')
      expect(e.message).not.toBeNull()
      expect(e.tx_hash).toMatch(/^[0-9A-F]{64}$/)
      expect(Number.isInteger(e.msg_index)).toBe(true)
    }
  })
})
