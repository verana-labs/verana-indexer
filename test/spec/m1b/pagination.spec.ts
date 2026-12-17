// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Area 3: pagination and sort on QRY-5, QRY-7 and QRY-6 (P1-P16)
import { type Api, dbName, startApi, syncRecording } from './_harness'
import { allEvents, at, expectOk, expectProblem, get, withQuery } from './_http'
import { SEG1 } from './_recording'

jest.setTimeout(120_000)

const DB = dbName('pag')
let api: Api

const HIST = '/v5/indexer/history?entity_type=MODULE_PARAMS&entity_key=td'
const ids = (items: any[]) => items.map((i) => BigInt(i.id))

beforeAll(async () => {
  await syncRecording(DB, SEG1)
  api = await startApi(DB)
}, 600_000)

afterAll(async () => {
  await api?.close()
})

describe('P2 L386 limit range 1 to 1024', () => {
  it.each([
    ['/v5/indexer/changes', 'QRY-5'],
    [HIST, 'QRY-7'],
    ['/v5/indexer/events', 'QRY-6'],
  ])('%s (%s) refuses limit 0, 1025, negative, non-numeric', async (path) => {
    for (const v of ['0', '1025', '-1', 'abc', '1.5', ''])
      expectProblem(await get(api, withQuery(path, `limit=${v}`)), 400)
  })

  it.each([
    ['/v5/indexer/changes', 'QRY-5'],
    [HIST, 'QRY-7'],
    ['/v5/indexer/events', 'QRY-6'],
  ])('%s (%s) accepts limit 1 and 1024', async (path) => {
    for (const v of ['1', '1024']) expectOk(await get(api, withQuery(path, `limit=${v}`)))
  })

  it('P2 limit bounds the number of items: limit=1 returns one', async () => {
    expect(expectOk(await get(api, withQuery(HIST, 'limit=1'))).activity).toHaveLength(1)
    expect(expectOk(await get(api, withQuery('/v5/indexer/changes', 'limit=1'), at(1))).activity).toHaveLength(1)
    expect(expectOk(await get(api, '/v5/indexer/events?limit=1')).events).toHaveLength(1)
  })

  it('P2 default limit of QRY-5 and QRY-7 is 64, of QRY-6 is 100 (P9)', async () => {
    const events = expectOk(await get(api, '/v5/indexer/events'))
    const all = await allEvents(api)
    // more than two pages of 7 once the EPOCH items exist (M5a2)
    expect(all.length).toBeGreaterThan(7)
    expect(events.events).toHaveLength(Math.min(100, all.length))
    const block1 = expectOk(await get(api, '/v5/indexer/changes?limit=1024', at(1))).activity
    const dflt = expectOk(await get(api, '/v5/indexer/changes', at(1))).activity
    expect(dflt).toHaveLength(Math.min(64, block1.length))
  })
})

describe('P1, P6 L393-397 sort: id, +id, -id; default -id', () => {
  it('QRY-7 default is newest first (id descending)', async () => {
    const body = expectOk(await get(api, HIST))
    expect(body.activity.length).toBeGreaterThanOrEqual(3)
    const v = ids(body.activity)
    expect([...v].sort((a, b) => (a < b ? 1 : -1))).toEqual(v)
  })

  it('QRY-7 sort=-id equals the default; sort=id and sort=%2Bid are its reverse', async () => {
    const dflt = expectOk(await get(api, HIST)).activity
    const desc = expectOk(await get(api, withQuery(HIST, 'sort=-id'))).activity
    const asc = expectOk(await get(api, withQuery(HIST, 'sort=id'))).activity
    const plus = expectOk(await get(api, withQuery(HIST, 'sort=%2Bid'))).activity
    expect(desc).toEqual(dflt)
    expect(asc).toEqual([...dflt].reverse())
    expect(plus).toEqual(asc)
  })

  it.each([
    '+id',
    'ID',
    'foo',
    'tu',
    'height',
    '-',
    '',
    'id,-id',
    '--id',
    '%2B%2Bid',
  ])('P6 QRY-7 sort=%s is 400', async (v) => {
    expectProblem(await get(api, withQuery(HIST, `sort=${v}`)), 400)
  })

  it.each(['id', '-id', '%2Bid', 'foo'])('P8 L5160 QRY-5 does not accept sort=%s', async (v) => {
    expectProblem(await get(api, withQuery('/v5/indexer/changes', `sort=${v}`)), 400)
  })

  it.each(['sort=id', 'min_id=1', 'max_id=99', 'cursor=abc'])('P9 L5176 QRY-6 refuses %s', async (q) => {
    expectProblem(await get(api, withQuery('/v5/indexer/events', q)), 400)
  })

  it('P7 L397 QRY-7 has no declared sort column: a cursor is 400, no next_cursor in the body', async () => {
    expectProblem(await get(api, withQuery(HIST, 'cursor=abc')), 400)
    expectProblem(await get(api, withQuery(HIST, 'sort=id&cursor=abc')), 400)
    const body = expectOk(await get(api, HIST))
    expect(Object.hasOwn(body, 'next_cursor')).toBe(false)
  })

  it('P7 QRY-5 and QRY-6 responses carry no next_cursor', async () => {
    expect(Object.hasOwn(expectOk(await get(api, '/v5/indexer/changes')), 'next_cursor')).toBe(false)
    expect(Object.hasOwn(expectOk(await get(api, '/v5/indexer/events')), 'next_cursor')).toBe(false)
  })
})

describe('P3, P4, P14 min_id inclusive, max_id exclusive, the stable cursor recipe', () => {
  it('QRY-7 min_id is inclusive and max_id exclusive on ActivityItem.id', async () => {
    const all = expectOk(await get(api, withQuery(HIST, 'sort=id'))).activity
    expect(all.length).toBeGreaterThanOrEqual(3)
    const mid = all[1].id
    const fromMid = expectOk(await get(api, withQuery(HIST, `sort=id&min_id=${mid}`))).activity
    expect(fromMid.map((i: any) => i.id)).toEqual(all.slice(1).map((i: any) => i.id))
    const beforeMid = expectOk(await get(api, withQuery(HIST, `sort=id&max_id=${mid}`))).activity
    expect(beforeMid.map((i: any) => i.id)).toEqual(all.slice(0, 1).map((i: any) => i.id))
    const both = expectOk(await get(api, withQuery(HIST, `sort=id&min_id=${all[0].id}&max_id=${all[2].id}`))).activity
    expect(both.map((i: any) => i.id)).toEqual(all.slice(0, 2).map((i: any) => i.id))
  })

  it('P4 newest first: page 1 limit=1, page 2 max_id=<last id> with At-Block-Height of page 1, union equals the full list', async () => {
    const full = expectOk(await get(api, HIST)).activity
    const seen: any[] = []
    let maxId: string | null = null
    let pinned: string | null = null
    for (let i = 0; i < full.length + 1; i++) {
      const q: string = maxId ? `limit=1&max_id=${maxId}` : 'limit=1'
      const body: any = expectOk(await get(api, withQuery(HIST, q), pinned ? at(pinned) : {}))
      if (!pinned) pinned = body.block_height
      expect(body.block_height).toBe(pinned)
      if (body.activity.length === 0) break
      seen.push(...body.activity)
      maxId = body.activity[body.activity.length - 1].id
    }
    expect(seen.map((i) => i.id)).toEqual(full.map((i: any) => i.id))
  })

  it('P4 oldest first: sort=id, min_id=<last id + 1>', async () => {
    const full = expectOk(await get(api, withQuery(HIST, 'sort=id'))).activity
    const seen: any[] = []
    let minId: bigint | null = null
    for (let i = 0; i < full.length + 1; i++) {
      const q: string = minId !== null ? `sort=id&limit=1&min_id=${minId}` : 'sort=id&limit=1'
      const body: any = expectOk(await get(api, withQuery(HIST, q)))
      if (body.activity.length === 0) break
      seen.push(...body.activity)
      minId = BigInt(body.activity[body.activity.length - 1].id) + 1n
    }
    expect(seen.map((i) => i.id)).toEqual(full.map((i: any) => i.id))
  })

  it('P3 min_id above every id is an empty page, 200', async () => {
    const body = expectOk(await get(api, withQuery(HIST, 'min_id=999999999999')))
    expect(body.activity).toEqual([])
  })

  it('P3 min_id above max_id is an empty page, 200', async () => {
    const all = expectOk(await get(api, withQuery(HIST, 'sort=id'))).activity
    const body = expectOk(await get(api, withQuery(HIST, `min_id=${all[2].id}&max_id=${all[0].id}`)))
    expect(body.activity).toEqual([])
  })

  it.each([
    'abc',
    '-1',
    '1.5',
    '0x1',
    '1e3',
    '',
  ])('B9 min_id=%s and max_id=%s are 400 on QRY-5 and QRY-7', async (v) => {
    for (const p of [HIST, '/v5/indexer/changes']) {
      expectProblem(await get(api, withQuery(p, `min_id=${v}`)), 400)
      expectProblem(await get(api, withQuery(p, `max_id=${v}`)), 400)
    }
  })

  it('P8 QRY-5 is always id ascending; min_id and max_id bound the ids of one block', async () => {
    const full = expectOk(await get(api, '/v5/indexer/changes?limit=1024', at(1))).activity
    expect(full.length).toBeGreaterThanOrEqual(3)
    const v = ids(full)
    expect([...v].sort((a, b) => (a < b ? -1 : 1))).toEqual(v)
    const mid = full[1].id
    const upper = expectOk(await get(api, withQuery('/v5/indexer/changes', `min_id=${mid}&limit=1024`), at(1))).activity
    expect(upper.map((i: any) => i.id)).toEqual(full.slice(1).map((i: any) => i.id))
    const lower = expectOk(await get(api, withQuery('/v5/indexer/changes', `max_id=${mid}&limit=1024`), at(1))).activity
    expect(lower.map((i: any) => i.id)).toEqual(full.slice(0, 1).map((i: any) => i.id))
    const limited = expectOk(await get(api, withQuery('/v5/indexer/changes', 'limit=2'), at(1))).activity
    expect(limited.map((i: any) => i.id)).toEqual(full.slice(0, 2).map((i: any) => i.id))
  })

  it('P3 QRY-5 pages of limit=2 with min_id=<last id + 1> cover the block exactly once', async () => {
    const full = expectOk(await get(api, '/v5/indexer/changes?limit=1024', at(1))).activity
    const seen: any[] = []
    let minId = 0n
    for (let i = 0; i < full.length + 1; i++) {
      const body = expectOk(await get(api, withQuery('/v5/indexer/changes', `limit=2&min_id=${minId}`), at(1)))
      if (body.activity.length === 0) break
      seen.push(...body.activity)
      minId = BigInt(body.activity[body.activity.length - 1].id) + 1n
    }
    expect(seen.map((i) => i.id)).toEqual(full.map((i: any) => i.id))
  })

  it('P14 block_height of every page is the pinned response block', async () => {
    const first = expectOk(await get(api, withQuery('/v5/indexer/events', 'limit=3')))
    const second = expectOk(
      await get(api, withQuery('/v5/indexer/events', `limit=3&after_id=${first.next_after_id}`), at(first.block_height))
    )
    expect(second.block_height).toBe(first.block_height)
  })
})

describe('P9 L5176-5213 QRY-6 cursor: after_id and after_block_height', () => {
  it('pages of limit=7 chained on next_after_id until a short page cover every event once, in id order', async () => {
    const all = await allEvents(api)
    // more than two pages of 7 once the EPOCH items exist (M5a2)
    expect(all.length).toBeGreaterThan(7)
    const seen: any[] = []
    let after: string | null = null
    let short = false
    for (let i = 0; i < 5000 && !short; i++) {
      const body: any = expectOk(
        await get(api, withQuery('/v5/indexer/events', `limit=7${after ? `&after_id=${after}` : ''}`))
      )
      expect(body.count).toBe(body.events.length)
      expect(body.next_after_id).toBe(body.events.length > 0 ? body.events[body.events.length - 1].id : null)
      seen.push(...body.events)
      short = body.events.length < 7
      after = body.next_after_id
    }
    expect(short).toBe(true)
    expect(seen.map((e) => e.id)).toEqual(all.map((e: any) => e.id))
    const v = ids(seen)
    expect([...v].sort((x, y) => (x < y ? -1 : 1))).toEqual(v)
    expect(new Set(v).size).toBe(v.length)
  })

  it('B41 a page of exactly the total ends with an empty page: count 0, next_after_id null', async () => {
    const total = (await allEvents(api, '', at(60))).length
    expect(total).toBeGreaterThan(0)
    expect(total).toBeLessThanOrEqual(1024)
    const full = expectOk(await get(api, `/v5/indexer/events?limit=${total}`, at(60)))
    expect(full.events).toHaveLength(total)
    const next = expectOk(await get(api, `/v5/indexer/events?limit=5&after_id=${full.next_after_id}`, at(60)))
    expect(next.count).toBe(0)
    expect(next.events).toEqual([])
    expect(next.next_after_id).toBeNull()
  })

  it('A17 after_id and after_block_height combine with AND', async () => {
    const all = await allEvents(api)
    const h = 400
    const x = all.filter((e) => Number(e.height) > h)[2]
    const afterId = x.id
    const both = await allEvents(api, `after_block_height=${h}&after_id=${afterId}`)
    expect(both.map((e: any) => e.id)).toEqual(
      all.filter((e) => Number(e.height) > h && BigInt(e.id) > BigInt(afterId)).map((e) => e.id)
    )
    const onlyH = await allEvents(api, `after_block_height=${h}`)
    expect(onlyH.map((e: any) => e.id)).toEqual(all.filter((e) => Number(e.height) > h).map((e) => e.id))
    const lateId = all[all.length - 1].id
    const none = expectOk(await get(api, `/v5/indexer/events?after_block_height=0&after_id=${lateId}`))
    expect(none.events).toEqual([])
    // an id above the block cut: AND leaves only the later ones
    const crossed = await allEvents(api, `after_block_height=900&after_id=${all[0].id}`)
    expect(crossed.map((e: any) => e.id)).toEqual(all.filter((e) => Number(e.height) > 900).map((e) => e.id))
  })

  it('P9 after_block_height echoes as a string, default "0"', async () => {
    expect(expectOk(await get(api, '/v5/indexer/events?limit=1')).after_block_height).toBe('0')
    expect(expectOk(await get(api, '/v5/indexer/events?limit=1&after_block_height=400')).after_block_height).toBe('400')
  })

  it.each(['abc', '-1', '1.5', ''])('B9 after_id=%s and after_block_height=%s are 400', async (v) => {
    expectProblem(await get(api, withQuery('/v5/indexer/events', `after_id=${v}`)), 400)
    expectProblem(await get(api, withQuery('/v5/indexer/events', `after_block_height=${v}`)), 400)
  })

  it('P15 ids are unique and increasing across the whole feed, also inside one block', async () => {
    const all = await allEvents(api)
    const v = ids(all)
    for (let i = 1; i < v.length; i++) expect(v[i]).toBeGreaterThan(v[i - 1])
  })
})
