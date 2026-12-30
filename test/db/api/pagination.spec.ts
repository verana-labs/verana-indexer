import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { TEST_REGISTRY } from '../../helper/api_routes'
import { expectRegistryShape } from '../../helper/registry_shape'
import { type ApiFixture, GENESIS_ITEMS, ITEMS, LAST, openApiFixture, type Reply } from './harness'

let fx: ApiFixture

beforeAll(async () => {
  fx = await openApiFixture()
})
afterAll(async () => {
  await fx.close()
})

const M1B = { milestone: 'M1b', registry: TEST_REGISTRY } as const
const up = (from: number, to: number) => Array.from({ length: to - from + 1 }, (_, i) => from + i)
const down = (from: number, to: number) => up(to, from).reverse()
const ids = (r: Pick<Reply, 'json'>) => r.json.activity.map((a: { id: string }) => Number(a.id))

describe('id ranges', () => {
  test('P1 default order is -id and limit 64', async () => {
    const r = await fx.get('/v5/test/items')
    expect(r.status).toBe(200)
    expect(ids(r)).toEqual(down(ITEMS, 1))
    expectRegistryShape('TestItems', r.json, M1B)
    expect(r.json.block_height).toBe(String(LAST))
  })

  test('P6 sort=id and %2Bid are ascending, -id descending, others 400', async () => {
    expect(ids(await fx.get('/v5/test/items?sort=id&limit=3'))).toEqual([1, 2, 3])
    expect(ids(await fx.get('/v5/test/items?sort=%2Bid&limit=3'))).toEqual([1, 2, 3])
    expect(ids(await fx.get('/v5/test/items?sort=-id&limit=3'))).toEqual(down(ITEMS, ITEMS - 2))
    for (const bad of ['sort=name', 'sort=+id', 'sort=ID', 'sort=height', 'sort=']) {
      expect((await fx.get(`/v5/test/items?${bad}`)).status).toBe(400)
    }
  })

  test('P3 min_id inclusive, max_id exclusive', async () => {
    expect(ids(await fx.get('/v5/test/items?sort=id&min_id=4&max_id=7'))).toEqual([4, 5, 6])
    expect(ids(await fx.get(`/v5/test/items?min_id=${ITEMS - 1}`))).toEqual([ITEMS, ITEMS - 1])
    expect(ids(await fx.get('/v5/test/items?max_id=3'))).toEqual([2, 1])
  })

  test('P2 limit range 1 to 1024', async () => {
    expect(ids(await fx.get('/v5/test/items?limit=1'))).toEqual([ITEMS])
    expect((await fx.get('/v5/test/items?limit=1024')).status).toBe(200)
    for (const bad of ['0', '1025', '-1', 'x', '', '1.5'])
      expect((await fx.get(`/v5/test/items?limit=${bad}`)).status).toBe(400)
  })

  test('P3 min_id and max_id are uint64 strings: 0 is valid, signs, leading zeros and words are 400', async () => {
    for (const bad of ['min_id=-1', 'max_id=abc', 'min_id=01', 'max_id=1.5']) {
      expect((await fx.get(`/v5/test/items?${bad}`)).status).toBe(400)
    }
    expect(ids(await fx.get('/v5/test/items?min_id=0&limit=2'))).toEqual([ITEMS, ITEMS - 1])
    expect(ids(await fx.get('/v5/test/items?max_id=0'))).toEqual([])
  })

  test('edges: an empty page, a page past the last id, max_id not above min_id', async () => {
    const past = await fx.get(`/v5/test/items?min_id=${ITEMS + 1}`)
    expect(past.status).toBe(200)
    expect(past.json.activity).toEqual([])
    expect(past.json.block_height).toBe(String(LAST))
    expect(ids(await fx.get('/v5/test/items?max_id=1'))).toEqual([])
    expect(ids(await fx.get('/v5/test/items?min_id=8&max_id=3'))).toEqual([])
    expect(ids(await fx.get('/v5/test/items?min_id=5&max_id=5'))).toEqual([])
    expect(ids(await fx.get('/v5/test/items?min_id=5&max_id=6'))).toEqual([5])
  })

  test('P4 the stable cursor recipe walks newest first without a gap or a repeat', async () => {
    const seen: number[] = []
    let first = await fx.get('/v5/test/items?limit=3')
    const pinned = first.json.block_height
    seen.push(...ids(first))
    for (let guard = 0; guard < 20; guard++) {
      const last = seen[seen.length - 1]
      const next = await fx.get(`/v5/test/items?limit=3&max_id=${last}`, { 'At-Block-Height': pinned })
      expect(next.json.block_height).toBe(pinned)
      if (next.json.activity.length === 0) break
      seen.push(...ids(next))
      first = next
    }
    expect(seen).toEqual(down(ITEMS, 1))
  })

  test('P4 oldest first: sort=id with min_id = last id + 1', async () => {
    const seen: number[] = []
    for (let min = 1, guard = 0; guard < 20; guard++) {
      const page = await fx.get(`/v5/test/items?sort=id&limit=4&min_id=${min}`)
      if (page.json.activity.length === 0) break
      seen.push(...ids(page))
      min = seen[seen.length - 1] + 1
    }
    expect(seen).toEqual(up(1, ITEMS))
  })

  test('P14 a page at an earlier block holds only the items up to it, and echoes that block', async () => {
    const r = await fx.get('/v5/test/items', { 'At-Block-Height': '36' })
    expect(r.json.block_height).toBe('36')
    expect(ids(r)).toEqual(down(GENESIS_ITEMS, 1))
    expect(ids(await fx.get('/v5/test/items', { 'At-Block-Height': '37' }))).toEqual(down(GENESIS_ITEMS + 1, 1))
    expect(ids(await fx.get('/v5/test/items?limit=2', { 'At-Block-Height': '340' }))).toEqual([
      GENESIS_ITEMS + 1,
      GENESIS_ITEMS,
    ])
    expect((await fx.get('/v5/test/items', { 'At-Block-Height': '962' })).status).toBe(400)
  })

  test('P15 a write after the pinned block does not move the pages', async () => {
    const pinned = String(LAST)
    const page1 = await fx.get('/v5/test/items?limit=4', { 'At-Block-Height': pinned })
    await fx.t.db('activity_items').insert({
      id: String(ITEMS + 1),
      height: String(LAST + 1),
      time_ns: '1',
      origin: 'TX',
      entity_type: 'MODULE_PARAMS',
      entity_key: 'vs',
    })
    await fx.t
      .db('indexer_state')
      .where('id', 1)
      .update({ processed_height: String(LAST + 1), chain_applied_height: String(LAST + 1) })
    fx.api.notifyProcessed()
    try {
      const page2 = await fx.get(`/v5/test/items?limit=4&max_id=${ids(page1)[3]}`, { 'At-Block-Height': pinned })
      expect(ids(page1)).toEqual(down(ITEMS, ITEMS - 3))
      expect(ids(page2)).toEqual(down(ITEMS - 4, ITEMS - 7))
      expect(ids(await fx.get('/v5/test/items?limit=2'))).toEqual([ITEMS + 1, ITEMS])
      expect(ids(await fx.get('/v5/test/items?limit=2', { 'At-Block-Height': pinned }))).toEqual([ITEMS, ITEMS - 1])
    } finally {
      await fx.t
        .db('activity_items')
        .where('id', String(ITEMS + 1))
        .delete()
      await fx.t
        .db('indexer_state')
        .where('id', 1)
        .update({ processed_height: String(LAST), chain_applied_height: String(LAST) })
      fx.api.notifyProcessed()
    }
  })

  test('P8 a method with a fixed order takes no sort, and orders ascending', async () => {
    expect((await fx.get('/v5/test/changes?sort=id')).status).toBe(400)
    expect((await fx.get('/v5/test/changes?cursor=x')).status).toBe(400)
    expect(ids(await fx.get('/v5/test/changes', { 'At-Block-Height': '1' }))).toEqual(up(1, GENESIS_ITEMS))
    expect(ids(await fx.get('/v5/test/changes?limit=2&min_id=3', { 'At-Block-Height': '1' }))).toEqual([3, 4])
    expect(ids(await fx.get('/v5/test/changes', { 'At-Block-Height': '37' }))).toEqual([GENESIS_ITEMS + 1])
  })

  test('A15 a block with no item answers 200 and an empty list', async () => {
    const r = await fx.get('/v5/test/changes', { 'At-Block-Height': '36' })
    expect(r.status).toBe(200)
    expect(r.json.activity).toEqual([])
    expect(r.json.block_height).toBe('36')
  })
})

describe('sort column and cursor', () => {
  const page = (query: string, headers: Record<string, string> = {}) => fx.get(`/v5/test/ranked?${query}`, headers)

  async function walk(sort: string, limit = 4, headers: Record<string, string> = {}) {
    const all: number[] = []
    const pages: Reply['json'][] = []
    let cursor: string | null = null
    for (let guard = 0; guard < 20; guard++) {
      const r: Awaited<ReturnType<typeof page>> = await page(
        `sort=${sort}&limit=${limit}${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ''}`,
        headers
      )
      expect(r.status).toBe(200)
      pages.push(r.json)
      all.push(...ids(r))
      cursor = r.json.next_cursor
      if (cursor === null) break
    }
    return { all, pages }
  }

  test('P7 ascending by the column, ties by id ascending, cursor to the end', async () => {
    const { all, pages } = await walk('height')
    expect(all).toEqual(up(1, ITEMS))
    expect(pages.map((p) => p.activity.length)).toEqual([4, 4, 4, 2])
    expect(pages[3].next_cursor).toBeNull()
    expect(typeof pages[0].next_cursor).toBe('string')
    for (const p of pages) expectRegistryShape('TestRanked', p, M1B)
  })

  test('P7 %2Bheight is ascending, -height descending with ties by id descending', async () => {
    expect((await walk('%2Bheight')).all).toEqual(up(1, ITEMS))
    expect((await walk('-height')).all).toEqual(down(ITEMS, 1))
    expect((await walk('-height', 3)).all).toEqual(down(ITEMS, 1))
    expect((await walk('height', 1)).all).toEqual(up(1, ITEMS))
  })

  test('P7 a page of exactly the remaining rows has no next cursor', async () => {
    const r = await page(`sort=height&limit=${ITEMS}`)
    expect(ids(r)).toHaveLength(ITEMS)
    expect(r.json.next_cursor).toBeNull()
  })

  test('P7 an id-sorted response carries no next_cursor', async () => {
    for (const q of ['', 'sort=id', 'sort=-id', 'sort=id&limit=2']) {
      const r = await page(q)
      expect(r.status).toBe(200)
      expect('next_cursor' in r.json).toBe(false)
    }
    expect(ids(await page('sort=id&min_id=3&max_id=6'))).toEqual([3, 4, 5])
  })

  test('P7 min_id and max_id with a column sort are 400', async () => {
    expect((await page('sort=height&min_id=2')).status).toBe(400)
    expect((await page('sort=-height&max_id=9')).status).toBe(400)
  })

  test('P7 an unknown column, and a limit above the route range, are 400', async () => {
    expect((await page('sort=tu')).status).toBe(400)
    expect((await page('sort=height&limit=51')).status).toBe(400)
    expect(ids(await page('sort=height')).length).toBe(4)
  })

  test('P7 B9 a cursor with other filters, sort, or header is 400', async () => {
    const cursor = encodeURIComponent((await page('sort=height&limit=3')).json.next_cursor)
    expect((await page(`sort=height&limit=3&cursor=${cursor}`)).status).toBe(200)
    expect((await page(`sort=height&limit=9&cursor=${cursor}`)).status).toBe(200)
    expect((await page(`sort=-height&limit=3&cursor=${cursor}`)).status).toBe(400)
    expect((await page(`sort=height&limit=3&entity_type=MODULE_PARAMS&cursor=${cursor}`)).status).toBe(400)
    expect((await page(`sort=height&limit=3&cursor=${cursor}`, { 'At-Block-Height': '500' })).status).toBe(400)
    expect((await page(`sort=height&limit=3&cursor=${cursor}`, { 'At-Block-Height': String(LAST) })).status).toBe(400)
    expect((await page(`sort=id&cursor=${cursor}`)).status).toBe(400)
    expect((await page(`cursor=${cursor}`)).status).toBe(400)
    expect((await fx.get(`/v5/test/items?cursor=${cursor}`)).status).toBe(400)
  })

  test('P7 a cursor issued under a header works with the same header', async () => {
    const headers = { 'At-Block-Height': '37' }
    const { all } = await walk('height', 3, headers)
    expect(all).toEqual(up(1, GENESIS_ITEMS + 1))
  })

  test('P7 a filter is part of the walk', async () => {
    const first = await page('sort=-height&limit=2&entity_type=MODULE_PARAMS')
    expect(ids(first)).toEqual([ITEMS, ITEMS - 1])
    const next = await page(
      `sort=-height&limit=2&entity_type=MODULE_PARAMS&cursor=${encodeURIComponent(first.json.next_cursor)}`
    )
    expect(ids(next)).toEqual([ITEMS - 2, ITEMS - 3])
    const none = await page('sort=height&entity_type=NOTHING')
    expect(none.json).toMatchObject({ activity: [], next_cursor: null })
  })

  test('P7 B9 a tampered cursor is 400', async () => {
    const cursor: string = (await page('sort=height&limit=3')).json.next_cursor
    const [body, sum] = cursor.split('.')
    const variants = [
      `${body.slice(0, 4)}${body[4] === 'A' ? 'B' : 'A'}${body.slice(5)}.${sum}`,
      `${body}.${sum.slice(0, -1)}${sum.endsWith('0') ? '1' : '0'}`,
      body,
      `.${sum}`,
      'not-a-cursor',
      cursor.slice(0, -4),
      `${cursor}x`,
    ]
    for (const bad of variants)
      expect((await page(`sort=height&limit=3&cursor=${encodeURIComponent(bad)}`)).status).toBe(400)
    expect((await page('sort=height&cursor=')).status).toBe(400)
  })

  test('P7 the page with the cursor repeats nothing and misses nothing when rows tie on the column', async () => {
    const a = await page('sort=height&limit=3')
    const b = await page(`sort=height&limit=3&cursor=${encodeURIComponent(a.json.next_cursor)}`)
    expect(ids(a)).toEqual([1, 2, 3])
    expect(ids(b)).toEqual([4, 5, 6])
  })
})

describe('after_id pagination', () => {
  const events = (query: string, headers: Record<string, string> = {}) => fx.get(`/v5/test/events?${query}`, headers)

  test('P9 events in id order, limit default 100, next_after_id is the last id', async () => {
    const r = await events('')
    expect(r.json.events.map((e: { id: string }) => Number(e.id))).toEqual(up(1, ITEMS))
    expect(r.json.next_after_id).toBe(String(ITEMS))
    expectRegistryShape('TestEvents', r.json, M1B)
  })

  test('P9 after_id gives the greater ids; limit pages them', async () => {
    const first = await events('limit=4')
    expect(first.json.next_after_id).toBe('4')
    const second = await events(`limit=4&after_id=${first.json.next_after_id}`)
    expect(second.json.events.map((e: { id: string }) => Number(e.id))).toEqual([5, 6, 7, 8])
    const last = await events(`after_id=${ITEMS}`)
    expect(last.json).toMatchObject({ events: [], next_after_id: null })
  })

  test('A17 after_id and after_block_height combine with AND', async () => {
    expect((await events('after_block_height=1')).json.events.map((e: { id: string }) => Number(e.id))).toEqual(
      up(GENESIS_ITEMS + 1, ITEMS)
    )
    expect(
      (await events(`after_block_height=1&after_id=${ITEMS - 2}`)).json.events.map((e: { id: string }) => Number(e.id))
    ).toEqual([ITEMS - 1, ITEMS])
    expect(
      (await events('after_block_height=37&after_id=1')).json.events.map((e: { id: string }) => Number(e.id))
    ).toEqual([ITEMS - 1, ITEMS])
    expect((await events('after_block_height=919')).json.events).toEqual([])
    expect(
      (await events(`after_block_height=0&after_id=${ITEMS - 1}`)).json.events.map((e: { id: string }) => Number(e.id))
    ).toEqual([ITEMS])
  })

  test('L5185 after_id=0 returns every event, like no after_id', async () => {
    const all = (await events('')).json.events.map((e: { id: string }) => e.id)
    const r = await events('after_id=0')
    expect(r.status).toBe(200)
    expect(r.json.events.map((e: { id: string }) => e.id)).toEqual(all)
    expect(all.length).toBeGreaterThan(0)
  })

  test('P9 At-Block-Height is an upper bound', async () => {
    const r = await events('', { 'At-Block-Height': '37' })
    expect(r.json.events.map((e: { id: string }) => Number(e.id))).toEqual(up(1, GENESIS_ITEMS + 1))
    expect(r.json.block_height).toBe('37')
  })

  test('P9 no min_id, max_id, sort or cursor; limit 1 to 1024; bad values are 400', async () => {
    for (const bad of [
      'min_id=1',
      'max_id=5',
      'sort=id',
      'cursor=x',
      'limit=0',
      'limit=1025',
      'after_id=00',
      'after_id=-1',
      'after_id=1.0',
      'after_id=x',
      'after_block_height=-1',
    ]) {
      expect((await events(bad)).status).toBe(400)
    }
    expect((await events('limit=1024&after_block_height=0')).status).toBe(200)
  })
})
