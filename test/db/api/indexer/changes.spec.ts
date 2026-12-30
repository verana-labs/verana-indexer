import { afterAll, afterEach, beforeAll, describe, expect, test } from '@jest/globals'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { GENESIS_ITEMS, ITEMS } from '../harness'
import {
  dropSynthetic,
  expectProblem,
  FIRST_END,
  type IndexerFixture,
  insertItems,
  LAST,
  openIndexerFixture,
  SECOND_START,
} from './fixture'

let f: IndexerFixture
let baseline: Record<string, unknown>

beforeAll(async () => {
  f = await openIndexerFixture()
  baseline = await f.fx.t.db('indexer_state').where('id', 1).first()
})
afterEach(async () => {
  await dropSynthetic(f.fx.t.db)
  await f.setState({
    is_running: baseline.is_running,
    processed_height: baseline.processed_height,
    chain_applied_height: baseline.chain_applied_height,
  })
})
afterAll(async () => {
  await f.close()
})

const at = (height: number | string, query = '') =>
  f.get(`/v5/indexer/changes${query}`, { 'At-Block-Height': String(height) })
const ids = (reply: { json: { activity: { id: string }[] } }) => reply.json.activity.map((i) => i.id)
const SHAPE = { milestone: 'M1b', closed: true } as const

const from = (first: number) => Array.from({ length: GENESIS_ITEMS - first + 1 }, (_, i) => String(first + i))

// Real data: the GENESIS items at block 1, one proposal item at 37, two GENESIS items at 919
describe('List Changes (L5125-5170)', () => {
  test('B37 the items of a block with next_change_at, in the registry shape', async () => {
    const r = await at(1)
    expect(r.status).toBe(200)
    expectRegistryShape('ListChanges', r.json, SHAPE)
    expect(Object.keys(r.json)).toEqual(['block_height', 'next_change_at', 'activity'])
    expect(r.json.block_height).toBe('1')
    expect(r.json.next_change_at).toBe('37')
    expect(ids(r)).toEqual(from(1))
    for (const item of r.json.activity) {
      expectRegistryShape('ActivityItem', item, SHAPE)
      expect(item).toMatchObject({ origin: 'GENESIS', height: '1', entity_type: 'MODULE_PARAMS' })
    }
  })

  test('B38 P8 the order is id ascending, processing order', async () => {
    const r = await at(1)
    const order = ids(r).map(Number)
    expect(order).toEqual([...order].sort((a, b) => a - b))
    expect(ids(await at(SECOND_START))).toEqual([String(ITEMS - 1), String(ITEMS)])
  })

  test('B37 a transaction or proposal item carries its transaction fields', async () => {
    const r = await at(37)
    expect(r.json.next_change_at).toBe(String(SECOND_START))
    expect(r.json.activity).toHaveLength(1)
    const item = r.json.activity[0]
    expectRegistryShape('ActivityItem', item, SHAPE)
    expect(item).toMatchObject({
      origin: 'PROPOSAL',
      height: '37',
      proposal_id: '3',
      msg: 'MsgUpdateParams',
      msg_type: null,
      event: { module: 'vs', type: 'update_module_parameters' },
      entity_key: 'vs',
    })
    expect(item.tx_hash).toMatch(/^[0-9A-F]{64}$/)
    expect(item.time).toMatch(/^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:]{8}(\.[0-9]{9})?Z$/)
  })

  test('B2 no header gives the last processed block, with no item and no later block', async () => {
    const r = await f.get('/v5/indexer/changes')
    expect(r.json).toEqual({ block_height: String(LAST), next_change_at: null, activity: [] })
    expectRegistryShape('ListChanges', r.json, SHAPE)
  })

  test('A15 a block with no item is 200 with an empty activity and the next block that has items', async () => {
    for (const [height, next] of [
      [2, '37'],
      [36, '37'],
      [38, String(SECOND_START)],
      [FIRST_END, String(SECOND_START)],
      [920, null],
    ] as const) {
      const r = await at(height)
      expect(r.status).toBe(200)
      expect(r.json).toEqual({ block_height: String(height), next_change_at: next, activity: [] })
    }
  })

  test('B37 next_change_at is null at the last block that has items and above', async () => {
    expect((await at(SECOND_START)).json.next_change_at).toBeNull()
  })

  test('B3 A11 a height above the tip or zero is 400', async () => {
    for (const h of [LAST + 1, 0]) expectProblem(await at(h), 400)
  })

  test('B37 the items of a block above the last processed one are not served and do not set next_change_at', async () => {
    await insertItems(f.fx.t.db, [{ id: 1000, height: LAST + 1, entity_key: 'ahead' }])
    await f.setState({ chain_applied_height: String(LAST + 1) })
    expect((await at(SECOND_START)).json.next_change_at).toBeNull()
    expect((await f.get('/v5/indexer/changes')).json.activity).toEqual([])
    expectProblem(await at(LAST + 1), 400)
  })

  test('B37 next_change_at sees an item in the last processed block', async () => {
    await insertItems(f.fx.t.db, [{ id: 1000, height: LAST }])
    expect((await at(SECOND_START)).json.next_change_at).toBe(String(LAST))
    expect(ids(await f.get('/v5/indexer/changes'))).toEqual(['1000'])
  })

  test('B37 the items of a later block are not in an earlier block', async () => {
    await insertItems(f.fx.t.db, [{ id: 1000, height: 100 }])
    expect(ids(await at(99))).toEqual([])
    expect(ids(await at(100))).toEqual(['1000'])
    expect(ids(await at(101))).toEqual([])
    expect((await at(99)).json.next_change_at).toBe('100')
  })

  test('B38 items inserted out of order come back by id', async () => {
    await insertItems(f.fx.t.db, [
      { id: 1002, height: 100, entity_key: 'b' },
      { id: 1001, height: 100, entity_key: 'a' },
      { id: 1003, height: 100, entity_key: 'c' },
    ])
    expect(ids(await at(100))).toEqual(['1001', '1002', '1003'])
  })
})

describe('List Changes pagination (P2, P3, P4, P8, P14)', () => {
  test('P2 limit cuts the page; the default is 64 and the range 1 to 1024', async () => {
    expect(ids(await at(1, '?limit=3'))).toEqual(['1', '2', '3'])
    expect(ids(await at(1, '?limit=1024'))).toHaveLength(GENESIS_ITEMS)
    for (const bad of ['0', '1025', '-1', 'x', '']) expectProblem(await at(1, `?limit=${bad}`), 400)
  })

  test('P3 min_id is inclusive and max_id exclusive', async () => {
    expect(ids(await at(1, '?min_id=4'))).toEqual(from(4))
    expect(ids(await at(1, '?max_id=4'))).toEqual(['1', '2', '3'])
    expect(ids(await at(1, '?min_id=3&max_id=5'))).toEqual(['3', '4'])
    expect(ids(await at(1, '?min_id=5&max_id=5'))).toEqual([])
    expect(ids(await at(1, '?min_id=9&max_id=2'))).toEqual([])
    expect(ids(await at(1, '?min_id=0'))).toEqual(ids(await at(1, '')))
    for (const bad of ['01', '-1', 'a', '18446744073709551616']) expectProblem(await at(1, `?min_id=${bad}`), 400)
  })

  test('P4 P8 paging oldest first with the id of the last item plus one covers the block once', async () => {
    const seen: string[] = []
    let min = 1
    for (let guard = 0; guard < 10; guard++) {
      const r = await at(1, `?limit=3&min_id=${min}`)
      if (r.json.activity.length === 0) break
      expect(r.json.block_height).toBe('1')
      seen.push(...ids(r))
      min = Number(ids(r).at(-1)) + 1
    }
    expect(seen).toEqual(from(1))
  })

  test('P8 sort is not accepted', async () => {
    for (const sort of ['id', '-id', '%2Bid', 'x']) expectProblem(await at(1, `?sort=${sort}`), 400)
    expectProblem(await at(1, '?cursor=abc'), 400)
  })

  test('B8 an unknown parameter is 400', async () => {
    expectProblem(await at(1, '?entity_type=GROUP'), 400)
  })

  test('P14 block_height echoes the pinned block over pages that follow writes', async () => {
    const first = await at(1, '?limit=2')
    await insertItems(f.fx.t.db, [{ id: 1000, height: LAST }])
    const second = await at(1, `?limit=2&min_id=${Number(ids(first).at(-1)) + 1}`)
    expect(first.json.block_height).toBe('1')
    expect(second.json.block_height).toBe('1')
    expect(ids(second)).toEqual(['3', '4'])
  })
})

describe('List Changes availability', () => {
  test('A1 not running is 503', async () => {
    await f.setState({ is_running: false })
    expectProblem(await f.get('/v5/indexer/changes'), 503)
  })
})
