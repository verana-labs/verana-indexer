import { afterAll, afterEach, beforeAll, describe, expect, test } from '@jest/globals'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { DATETIME, expectProblem, type IndexerFixture, LAST, openIndexerFixture } from './fixture'

let f: IndexerFixture
let baseline: Record<string, unknown>

beforeAll(async () => {
  f = await openIndexerFixture()
  baseline = await f.fx.t.db('indexer_state').where('id', 1).first()
})
afterEach(async () => {
  await f.setState({
    is_running: baseline.is_running,
    processed_height: baseline.processed_height,
    chain_applied_height: baseline.chain_applied_height,
    processed_time_ns: baseline.processed_time_ns,
    processed_at_ns: baseline.processed_at_ns,
  })
})
afterAll(async () => {
  await f.close()
})

const URL = '/v5/indexer/block-height'

describe('Get Block Height (L5040-5070)', () => {
  test('B33 the last processed block, its block time and the commit time, in the registry shape', async () => {
    await f.setState({ processed_time_ns: '1764597200123456789', processed_at_ns: '1764597202000000000' })
    const r = await f.get(URL)
    expect(r.status).toBe(200)
    expect(r.headers['content-type']).toBe('application/json')
    expect(r.json).toEqual({
      type: 'block-indexed',
      height: String(LAST),
      block_time: '2025-12-01T13:53:20.123456789Z',
      timestamp: '2025-12-01T13:53:22Z',
    })
    expectRegistryShape('BlockHeight', r.json, { milestone: 'M1b', closed: true })
  })

  test('B33 the replayed state answers with datetimes in the 0/3/6/9 digit form', async () => {
    const r = await f.get(URL)
    expect(r.json.block_time).toMatch(DATETIME)
    expect(r.json.timestamp).toMatch(DATETIME)
    expect(r.json.timestamp).toBe(
      new Date(Number(BigInt(baseline.processed_at_ns as string) / BigInt(1_000_000)))
        .toISOString()
        .replace(/\.000Z$/, 'Z')
    )
  })

  test('E1 the commit time keeps its sub-second part: 3 digits and 6 digits', async () => {
    await f.setState({ processed_at_ns: '1764597202120000000' })
    expect((await f.get(URL)).json.timestamp).toBe('2025-12-01T13:53:22.120Z')
    await f.setState({ processed_at_ns: '1764597202000001000' })
    expect((await f.get(URL)).json.timestamp).toBe('2025-12-01T13:53:22.000001Z')
  })

  test('B33 the header is ignored: a valid one, a malformed one, below and above the range', async () => {
    for (const h of ['37', '5', '0', 'abc', '-1', String(LAST + 100), '500', '']) {
      const r = await f.get(URL, { 'At-Block-Height': h })
      expect(r.status).toBe(200)
      expect(r.json.height).toBe(String(LAST))
    }
  })

  test('B33 the body has no block_height field', async () => {
    expect((await f.get(URL)).json).not.toHaveProperty('block_height')
  })

  test('B8 a parameter is refused', async () => {
    expectProblem(await f.get(`${URL}?limit=1`), 400)
    expectProblem(await f.get(`${URL}?at=5`), 400)
  })

  test('B14 the status headers are on the response', async () => {
    const r = await f.get(URL)
    expect(r.headers['x-indexer-status']).toBe('running')
    expect(r.headers['x-crawling-status']).toBe('active')
  })

  test('B11 A1 not running is 503 with Retry-After: only the status method answers then', async () => {
    await f.setState({ is_running: false })
    const r = await f.get(URL)
    expectProblem(r, 503)
    expect(r.headers['retry-after']).toBe('5')
  })

  test('B11 the initial height not processed is 503', async () => {
    await f.setState({ processed_height: '0', chain_applied_height: '0' })
    expectProblem(await f.get(URL), 503)
  })

  test('B33 a block processed later is reported after the notification', async () => {
    await f.setState({ processed_time_ns: '1764597300000000000', processed_at_ns: '1764597303000000000' })
    const r = await f.get(URL)
    expect(r.json).toMatchObject({ block_time: '2025-12-01T13:55:00Z', timestamp: '2025-12-01T13:55:03Z' })
  })
})
