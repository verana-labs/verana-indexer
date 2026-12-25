// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-INDEXER-QRY-6 List Indexer Events (spec L5342-5395): the vs_accounts filter, GET and POST.
import { makeAccount } from '../m1b/_expect'
import { allEvents, at, expectOk, expectProblem, get } from '../m1b/_http'
import { accountsOf, lc, model, select } from './_accounts'
import { close, type Fx, open } from './_fixture'

jest.setTimeout(900_000)

const m = model()
let fx: Fx
let feed: any[] = []
const E = '/v5/indexer/events'

beforeAll(async () => {
  fx = await open('events')
  feed = await allEvents(fx.api)
}, 900_000)

afterAll(async () => {
  await close(fx)
})

const ids = (events: any[]): string[] => events.map((e) => e.id)
const q = (accounts: string[], extra = ''): string =>
  [`vs_accounts=${accounts.join(',')}`, extra].filter(Boolean).join('&')

// the accounts used by the tests, from the entry whose account changed at block 109
const X = lc(m.vsAt('16', 105)?.vs_account ?? '')
const Y = lc(m.vsAt('16', 109)?.vs_account ?? '')
const SHARED = [...accountsOf(m).entries()].find(([, entries]) => entries.size > 1)?.[0] ?? ''
const ALL = [...accountsOf(m).keys()]

async function post(body: unknown, headers: Record<string, string> = {}, raw?: string) {
  const res = await fetch(`${fx.api.url}${E}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...headers },
    body: raw ?? JSON.stringify(body),
  })
  const text = await res.text()
  let json: any
  try {
    json = JSON.parse(text)
  } catch {
    json = undefined
  }
  return { status: res.status, headers: res.headers, text, json }
}

describe('the recording', () => {
  it('has an entry whose account changed (16: 105 to 109), an account shared by two entries and many accounts', () => {
    expect(X).not.toBe('')
    expect(Y).not.toBe('')
    expect(X).not.toBe(Y)
    expect(SHARED).not.toBe('')
    expect(accountsOf(m).get(X)).toEqual(new Set(['16']))
    expect(ALL.length).toBeGreaterThanOrEqual(10)
    expect(feed.length).toBeGreaterThan(500)
    for (const e of feed.slice(0, 20)) expect(Array.isArray(e.vs_ids)).toBe(true)
  })
})

describe('L5352 vs_accounts: events linked to an entry that had the account at the event block or the block before', () => {
  it.each([
    ['the first account of entry 16', [X]],
    ['the second account of entry 16', [Y]],
    ['both accounts', [X, Y]],
    ['an account shared by two entries', [SHARED]],
    ['every account of the recording', ALL],
    ['an account in upper case (compared on decoded bytes)', [X.toUpperCase()]],
    ['the same account twice', [X, X]],
    ['an unused valid account', [makeAccount(77)]],
  ])('GET with %s', async (_n, accounts) => {
    const got = await allEvents(fx.api, q(accounts as string[]))
    const want = select(m, feed, accounts as string[])
    expect(ids(got)).toEqual(ids(want))
    expect(got).toEqual(want)
  })

  it('the block before counts: the update of entry 16 at block 109 is found by the old and the new account, later events only by the new one', async () => {
    const byX = await allEvents(fx.api, q([X]))
    const byY = await allEvents(fx.api, q([Y]))
    const own = (list: any[], h: number) => list.filter((e) => e.height === String(h) && e.vs_ids.includes('16'))
    expect(own(byX, 109).length).toBeGreaterThan(0)
    expect(own(byY, 109).length).toBeGreaterThan(0)
    expect(own(byX, 105).length).toBeGreaterThan(0)
    expect(own(byY, 105)).toEqual([])
    expect(own(byX, 110)).toEqual([])
    expect(own(byY, 110).length).toBeGreaterThan(0)
    for (const e of byX) expect(Number(e.height)).toBeLessThanOrEqual(109)
  })

  it('events come in id order and every one is an IndexerEvent', async () => {
    const got = await allEvents(fx.api, q([X, Y]))
    const order = ids(got).map(BigInt)
    expect([...order].sort((a, b) => (a < b ? -1 : 1))).toEqual(order)
    for (const e of got) expect(e.type).toBe('indexer-event')
  })

  it('the entry branch is the union of vs_ids, vids and vs_accounts', async () => {
    const vid = m.vsAt('4', 961)?.vid as string
    const got = await allEvents(fx.api, `vs_ids=16&vids=${encodeURIComponent(vid)}&${q([SHARED])}`)
    const a = await allEvents(fx.api, 'vs_ids=16')
    const b = await allEvents(fx.api, `vids=${encodeURIComponent(vid)}`)
    const c = await allEvents(fx.api, q([SHARED]))
    const want = new Map<string, any>()
    for (const e of [...a, ...b, ...c]) want.set(e.id, e)
    expect(ids(got)).toEqual([...want.keys()].sort((x, y) => (BigInt(x) < BigInt(y) ? -1 : 1)))
  })

  it('it intersects with the corporation branch', async () => {
    const owner = m.ownerOf('16')
    const got = await allEvents(fx.api, q([X, Y], `corporation_id=${owner}`))
    const want = (await allEvents(fx.api, q([X, Y]))).filter((e) => e.corporation_ids.includes(owner))
    expect(ids(got)).toEqual(ids(want))
    expect(got.length).toBeGreaterThan(0)
    const other = await allEvents(fx.api, q([X, Y], 'corporation_id=1'))
    expect(ids(other)).toEqual(ids((await allEvents(fx.api, q([X, Y]))).filter((e) => e.corporation_ids.includes('1'))))
  })

  it('exchange_ids, accounts and network add their events to the entry set', async () => {
    const base = await allEvents(fx.api, q([X]))
    const withNet = await allEvents(fx.api, q([X], 'network=true'))
    const net = await allEvents(fx.api, 'network=true')
    const want = new Map<string, any>()
    for (const e of [...base, ...net]) want.set(e.id, e)
    expect(ids(withNet)).toEqual([...want.keys()].sort((a, b) => (BigInt(a) < BigInt(b) ? -1 : 1)))
  })

  it('an account that is the signer is not selected by vs_accounts alone: only entry-linked events are', async () => {
    const got = await allEvents(fx.api, q([X]))
    for (const e of got) expect(e.vs_ids.length).toBeGreaterThan(0)
  })

  it('At-Block-Height bounds the answer and the account history it reads', async () => {
    const got = await allEvents(fx.api, q([Y]), at(108))
    expect(got.every((e: any) => Number(e.height) <= 108)).toBe(true)
    expect(got.filter((e: any) => e.vs_ids.includes('16'))).toEqual([])
    const later = await allEvents(fx.api, q([Y]), at(109))
    expect(later.some((e: any) => e.vs_ids.includes('16') && e.height === '109')).toBe(true)
  })

  it('after_block_height and after_id combine with it', async () => {
    const all = await allEvents(fx.api, q([X, Y]))
    const from = all[Math.floor(all.length / 2)]
    const got = await allEvents(fx.api, q([X, Y], `after_block_height=${from.height}&after_id=${from.id}`))
    expect(ids(got)).toEqual(
      ids(all.filter((e) => Number(e.height) > Number(from.height) && BigInt(e.id) > BigInt(from.id)))
    )
  })
})

describe('L5357 empty lists (Selection rule 4)', () => {
  it('an empty vs_accounts matches no event', async () => {
    expect(expectOk(await get(fx.api, `${E}?vs_accounts=`)).events).toEqual([])
    expect((await post({ vs_accounts: [] })).json.events).toEqual([])
  })

  it('an empty list beside a non-empty entry filter adds nothing', async () => {
    const got = await allEvents(fx.api, 'vs_ids=16&vs_accounts=')
    expect(ids(got)).toEqual(ids(await allEvents(fx.api, 'vs_ids=16')))
    expect(got.length).toBeGreaterThan(0)
  })

  it('an entry branch of empty lists only selects nothing, and so does its intersection with the corporation branch', async () => {
    expect(expectOk(await get(fx.api, `${E}?vs_accounts=&vs_ids=&corporation_id=1`)).events).toEqual([])
    expect(expectOk(await get(fx.api, `${E}?vs_accounts=&network=true`)).events.every((e: any) => e.network)).toBe(true)
  })
})

describe('L5391 errors', () => {
  it('10,000 accounts are accepted by POST, 10,001 are 400', async () => {
    const mk = (n: number) => Array.from({ length: n }, (_, i) => makeAccount(i + 1))
    const ok = await post({ vs_accounts: mk(10_000), limit: 1 })
    expect(ok.status).toBe(200)
    expectProblem(await post({ vs_accounts: mk(10_001) }), 400)
  })

  it('a GET query string above 8,192 bytes is 400, the same list by POST is answered', async () => {
    const accounts = Array.from({ length: 300 }, (_, i) => makeAccount(i + 1))
    expectProblem(await get(fx.api, `${E}?${q(accounts)}`), 400)
    expect((await post({ vs_accounts: accounts })).status).toBe(200)
  })

  it.each([
    ['not bech32', 'nope'],
    ['mixed case', `${makeAccount(3).slice(0, 12)}${makeAccount(3).slice(12).toUpperCase()}`],
    ['another prefix', makeAccount(3, 'cosmos')],
  ])('GET with a malformed account (%s) is 400', async (_n, bad) => {
    expectOk(await get(fx.api, `${E}?${q([X])}&limit=1`))
    expectProblem(await get(fx.api, `${E}?vs_accounts=${bad}`), 400)
    expectProblem(await get(fx.api, `${E}?vs_accounts=${makeAccount(1)},${bad}`), 400)
    expectProblem(await post({ vs_accounts: [bad] }), 400)
  })

  it('the 64 cap stays on corporation_ids and accounts, vs_accounts has its own', async () => {
    const many = Array.from({ length: 65 }, (_, i) => makeAccount(i + 1))
    expectProblem(await post({ accounts: many }), 400)
    expectProblem(await post({ corporation_ids: many.map((_, i) => String(i + 1)) }), 400)
    expect((await post({ vs_accounts: many })).status).toBe(200)
  })
})

describe('L5345 POST takes the same parameters as a JSON body, lists as arrays', () => {
  const same = async (body: Record<string, unknown>, query: string, headers: Record<string, string> = {}) => {
    const p = await post(body, headers)
    expect(p.status).toBe(200)
    const g = expectOk(await get(fx.api, `${E}?${query}`, headers))
    expect(p.json).toEqual(g)
    return p.json
  }

  it('answers what GET answers, with the same envelope', async () => {
    const b = await same({ vs_accounts: [X, Y], limit: 7 }, `${q([X, Y])}&limit=7`)
    expect(Object.keys(b).sort()).toEqual([
      'after_block_height',
      'block_height',
      'count',
      'events',
      'last_processed_height',
      'next_after_id',
    ])
    expect(b.count).toBeLessThanOrEqual(7)
  })

  it.each([
    ['vs_ids', { vs_ids: ['16', '4'] }, 'vs_ids=16,4'],
    ['corporation_ids', { corporation_ids: ['1', '2'] }, 'corporation_ids=1,2'],
    ['accounts', { accounts: [makeAccount(5)] }, `accounts=${makeAccount(5)}`],
    ['network', { network: true, limit: 5 }, 'network=true&limit=5'],
    [
      'after_block_height and after_id',
      { after_block_height: '100', after_id: '10', limit: 3 },
      'after_block_height=100&after_id=10&limit=3',
    ],
    [
      'everything',
      { vs_ids: ['16'], vs_accounts: [Y], corporation_id: m.ownerOf('16'), network: false },
      `vs_ids=16&${q([Y])}&corporation_id=${m.ownerOf('16')}&network=false`,
    ],
  ])('the %s parameters', async (_n, body, query) => {
    await same(body as any, query as string)
  })

  it('At-Block-Height is a header of the POST form too', async () => {
    const b = await same({ vs_accounts: [X, Y] }, q([X, Y]), at(120))
    expect(b.block_height).toBe('120')
  })

  it('paging by next_after_id walks the same events as GET', async () => {
    const want = await allEvents(fx.api, q([X, Y]))
    const got: any[] = []
    let after: string | null = null
    for (;;) {
      const r = await post({ vs_accounts: [X, Y], limit: 5, ...(after ? { after_id: after } : {}) })
      got.push(...r.json.events)
      if (r.json.events.length < 5) break
      after = r.json.next_after_id
    }
    expect(ids(got)).toEqual(ids(want))
  })

  it('the body is JSON whatever the Content-Type says', async () => {
    for (const type of ['text/plain', 'application/x-www-form-urlencoded', '']) {
      const res = await fetch(`${fx.api.url}${E}`, {
        method: 'POST',
        headers: type ? { 'content-type': type } : {},
        body: JSON.stringify({ vs_accounts: [Y], limit: 3 }),
      })
      expect(res.status).toBe(200)
      expect(((await res.json()) as any).events.length).toBeGreaterThan(0)
    }
  })

  it('a body that is not valid JSON is 400 (problem+json)', async () => {
    for (const raw of ['', 'not json', '{"vs_accounts": [', '{"limit":1}}']) {
      const res = await post(undefined, {}, raw)
      expectProblem({ status: res.status, headers: res.headers, text: res.text, json: res.json }, 400)
    }
  })

  it('a body that is not an object is 400', async () => {
    for (const raw of ['[]', '[{"limit":1}]', 'null', '1', '"vs_accounts"', 'true']) {
      const res = await post(undefined, {}, raw)
      expectProblem({ status: res.status, headers: res.headers, text: res.text, json: res.json }, 400)
    }
  })

  it('a malformed value is 400: limit out of range, a list that is not an array, an element of the wrong type', async () => {
    for (const body of [
      { limit: 0 },
      { limit: 1025 },
      { limit: 'ten' },
      { vs_accounts: makeAccount(1) },
      { vs_accounts: [1] },
      { vs_ids: ['abc'] },
      { vs_ids: 5 },
      { network: 'true' },
    ]) {
      const res = await post(body)
      expectProblem({ status: res.status, headers: res.headers, text: res.text, json: res.json }, 400)
    }
  })

  it('an At-Block-Height above the last block is 400, as for GET', async () => {
    const res = await post({}, { 'At-Block-Height': '962' })
    expectProblem({ status: res.status, headers: res.headers, text: res.text, json: res.json }, 400)
  })

  it('the body cap is 8 MiB: a body of exactly 8 MiB is read, one byte more is 413', async () => {
    const head = '{"limit":1}'
    const sized = (bytes: number) => `${head}${' '.repeat(bytes - head.length)}`
    const eight = 8 * 1024 * 1024
    const ok = await post(undefined, {}, sized(eight))
    expect(ok.status).toBe(200)
    const big = await post(undefined, {}, sized(eight + 1))
    expect(big.status).toBe(413)
    expect(big.headers.get('content-type') ?? '').toMatch(/^application\/problem\+json/)
  })

  it('other methods on the path are still refused, and GET still answers', async () => {
    for (const method of ['PUT', 'DELETE', 'PATCH']) {
      const res = await fetch(`${fx.api.url}${E}`, { method, body: '{}' })
      expect(res.status).toBe(405)
      expect(res.headers.get('allow')).toMatch(/^GET, POST(, OPTIONS)?$/)
    }
    expectOk(await get(fx.api, `${E}?limit=1`))
  })
})
