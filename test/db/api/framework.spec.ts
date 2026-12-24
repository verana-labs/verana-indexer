import { Buffer } from 'node:buffer'
import { toBech32 } from '@cosmjs/encoding'
import { afterAll, afterEach, beforeAll, describe, expect, test } from '@jest/globals'
import knexFactory from 'knex'
import { defineRoute } from '../../../src/api/framework/route'
import { createApiServer } from '../../../src/api/server'
import { TEST_REGISTRY, testRoutes } from '../../helper/api_routes'
import { expectRegistryShape } from '../../helper/registry_shape'
import { type ApiFixture, FIRST_END, LAST, openApiFixture, type Reply, SECOND_START, testConfig } from './harness'

let fx: ApiFixture
let baseline: Record<string, unknown>

beforeAll(async () => {
  fx = await openApiFixture()
  baseline = await fx.t.db('indexer_state').where('id', 1).first()
})
afterEach(async () => {
  await fx.t.db('indexer_state').where('id', 1).update({
    is_running: baseline.is_running,
    is_crawling: baseline.is_crawling,
    stopped_at: baseline.stopped_at,
    stopped_reason: baseline.stopped_reason,
    last_error: baseline.last_error,
    processed_height: baseline.processed_height,
    chain_applied_height: baseline.chain_applied_height,
  })
  fx.api.notifyProcessed()
})
afterAll(async () => {
  await fx.close()
})

const M1B = { milestone: 'M1b', registry: TEST_REGISTRY } as const
const PROBLEM = { milestone: 'M1b', closed: true } as const

// A problem body as the registry has it, with the status and the media type of R1
function expectProblem(
  reply: { status: number; headers: Record<string, string>; json: Reply['json'] },
  status: number
) {
  expect(reply.status).toBe(status)
  expect(reply.headers['content-type']).toBe('application/problem+json')
  expectRegistryShape('ProblemDetails', reply.json, PROBLEM)
  expect(reply.json.type).toBe('about:blank')
  expect(reply.json.status).toBe(status)
  expect(typeof reply.json.detail).toBe('string')
  expect(reply.json.detail.length).toBeGreaterThan(0)
  expect(reply.json.detail.length).toBeLessThanOrEqual(240)
  return reply.json
}

describe('replay seeded database', () => {
  test('the two contiguous segments are what the tests below assume', async () => {
    const segments = await fx.t.db('segments').orderBy('seq')
    expect(
      segments.map((s: { initial_height: string; last_height: string | null }) => [s.initial_height, s.last_height])
    ).toEqual([
      ['1', String(FIRST_END)],
      [String(SECOND_START), null],
    ])
    expect(await fx.t.db('indexer_state').where('id', 1).first()).toMatchObject({ processed_height: String(LAST) })
  })
})

describe('envelope and encoding', () => {
  test('B7 B22 block_height is the last processed block as a decimal string', async () => {
    const r = await fx.get('/v5/test/versions?module=vs')
    expect(r.status).toBe(200)
    expect(r.headers['content-type']).toBe('application/json')
    expect(r.json.block_height).toBe(String(LAST))
    expect(typeof r.json.block_height).toBe('string')
    expectRegistryShape('TestVersions', r.json, M1B)
    expect(r.json.later).toBeUndefined()
  })

  test('the registry gate refuses a later-owned field that appears', async () => {
    const r = await fx.get('/v5/test/versions?module=vs')
    expect(() => expectRegistryShape('TestVersions', { ...r.json, later: 1 }, M1B)).toThrow(/later/)
    expect(() => expectRegistryShape('TestVersions', { block_height: '1' }, M1B)).toThrow(/versions/)
  })

  test('B7 a route can opt out of block_height and the header', async () => {
    const r = await fx.get('/v5/test/no-height', { 'At-Block-Height': 'not-a-number' })
    expect(r.status).toBe(200)
    expect(r.json).toEqual({ height: String(LAST) })
    expect('block_height' in r.json).toBe(false)
    expectRegistryShape('TestNoHeight', r.json, M1B)
    expect((await fx.get('/v5/test/no-height', { 'At-Block-Height': '5' })).json).toEqual({ height: String(LAST) })
  })

  test('E7 a bigint is serialised as a decimal string by the U1 encoder', async () => {
    const r = await fx.get('/v5/test/big')
    expect(r.json.params.n).toBe('18446744073709551615')
  })

  test('B16 the health route stays', async () => {
    const r = await fx.get('/health')
    expect(r.status).toBe(200)
    expect(r.json).toEqual({ status: 'ok' })
  })
})

describe('At-Block-Height', () => {
  const at = (h: string | number) => fx.get('/v5/test/at-height?module=vs', { 'At-Block-Height': String(h) })

  test('B2 the view as it was when that block finished: versions before, at and after the update', async () => {
    const before = await at(36)
    expect(before.json).toMatchObject({ block_height: '36', params: { valid_from: '1' } })
    const during = await at(37)
    expect(during.json).toMatchObject({ block_height: '37', params: { valid_from: '37' } })
    expect((await at(FIRST_END)).json.params).toMatchObject({ valid_from: '37', chain_id: 'vna-idx5-1' })
  })

  test('B3 B4 either segment, its first and last block, and the tip', async () => {
    expect((await at(1)).json.params).toMatchObject({ valid_from: '1', chain_id: 'vna-idx5-1' })
    expect((await at(SECOND_START)).json.params).toMatchObject({
      valid_from: String(SECOND_START),
      chain_id: 'vna-idx5-2',
    })
    expect((await at(LAST)).json).toMatchObject({ block_height: String(LAST), params: { chain_id: 'vna-idx5-2' } })
  })

  test('B2 no header gives the last processed block', async () => {
    const r = await fx.get('/v5/test/at-height?module=vs')
    expect(r.json.block_height).toBe(String(LAST))
    expect(r.json.params.shortcut).toBe(true)
  })

  test('P16 the current-version shortcut only at the processed block with nothing half applied', async () => {
    expect((await at(LAST)).json.params.shortcut).toBe(true)
    expect((await at(LAST - 1)).json.params.shortcut).toBe(false)
    await fx.setState({ chain_applied_height: String(LAST + 1) })
    const r = await fx.get('/v5/test/at-height?module=vs')
    expect(r.json).toMatchObject({
      block_height: String(LAST),
      params: { shortcut: false, valid_from: String(SECOND_START) },
    })
  })

  test('B3 the segments are contiguous: the block before the second one is the last of the first', async () => {
    expect((await at(500)).json.params).toMatchObject({ chain_id: 'vna-idx5-1' })
    expect((await at(SECOND_START - 1)).json.params).toMatchObject({ chain_id: 'vna-idx5-1' })
    expect((await at(SECOND_START)).json.params).toMatchObject({ chain_id: 'vna-idx5-2' })
  })

  test('B3 above the last processed block is 400, also when the chain applied block is ahead', async () => {
    expectProblem(await at(LAST + 1), 400)
    await fx.setState({ chain_applied_height: String(LAST + 5) })
    expectProblem(await at(LAST + 1), 400)
  })

  test('A10 not a positive integer is 400', async () => {
    for (const bad of [
      '0',
      '-1',
      '+5',
      '05',
      '5.0',
      '0x5',
      'abc',
      '',
      '9223372036854775808',
      '99999999999999999999999',
    ]) {
      expectProblem(await at(bad), 400)
    }
  })

  test('A10 a repeated header is 400', async () => {
    const r = await fx.raw(
      `GET /v5/test/at-height?module=vs HTTP/1.1\r\nHost: x\r\nAt-Block-Height: 5\r\nAt-Block-Height: 6\r\nConnection: close\r\n\r\n`
    )
    expectProblem(r, 400)
  })

  test('A10 B11 503 comes before 400 for the header', async () => {
    await fx.setState({ is_running: false })
    expectProblem(await at('abc'), 503)
    expectProblem(await at(5), 503)
  })

  test('B6 the history of versions at a height lists only versions at or before it', async () => {
    const r = await fx.get('/v5/test/versions?module=vs', { 'At-Block-Height': '36' })
    expect(r.json.versions).toEqual([{ valid_from: '1', valid_to: '37' }])
    const all = await fx.get('/v5/test/versions?module=vs')
    expect(all.json.versions.map((v: { valid_from: string }) => v.valid_from)).toEqual([
      '1',
      '37',
      String(SECOND_START),
    ])
  })
})

describe('503', () => {
  test('B11 A1 not running: every route but the one that answers when stopped', async () => {
    await fx.setState({ is_running: false })
    const r = await fx.get('/v5/test/versions?module=vs')
    const problem = expectProblem(r, 503)
    expect(problem.title).toBe('Service Unavailable')
    expect(r.headers['retry-after']).toBe('5')
    expectProblem(await fx.get('/v5/test/no-height'), 503)
    const stopped = await fx.get('/v5/test/stopped')
    expect(stopped.status).toBe(200)
    expect(stopped.json).toEqual({ is_running: false })
  })

  test('B11 the initial height not processed yet: 503 for every route', async () => {
    await fx.setState({ processed_height: '0', chain_applied_height: '0' })
    const r = await fx.get('/v5/test/versions?module=vs')
    expectProblem(r, 503)
    expect(r.headers['retry-after']).toBe('5')
    expectProblem(await fx.get('/v5/test/stopped'), 503)
  })

  test('B11 storage unavailable: 503 with Retry-After, and the process stays up', async () => {
    const dead = knexFactory({
      client: 'pg',
      connection: { host: '127.0.0.1', port: 1, user: 'x', password: 'x', database: 'x' },
      pool: { min: 0, max: 1 },
      acquireConnectionTimeout: 300,
    })
    const api = createApiServer({ db: dead, routes: testRoutes(), config: testConfig() })
    const port = await api.listen(0, '127.0.0.1')
    try {
      const r = await fetch(`http://127.0.0.1:${port}/v5/test/versions?module=vs`)
      expect(r.status).toBe(503)
      expect(r.headers.get('retry-after')).toBe('5')
      expect(r.headers.get('content-type')).toBe('application/problem+json')
      const body = await r.json()
      expectRegistryShape('ProblemDetails', body, PROBLEM)
      expect(JSON.stringify(body)).not.toMatch(/ECONNREFUSED|127\.0\.0\.1/)
      expect(r.headers.get('x-indexer-status')).toBeNull()
      expect((await fetch(`http://127.0.0.1:${port}/health`)).status).toBe(200)
      expect((await fetch(`http://127.0.0.1:${port}/v5/nope`)).status).toBe(404)
    } finally {
      await api.close()
      await dead.destroy()
    }
  })

  test('B11 a connection lost inside a handler is a 503, and the next request works', async () => {
    const r = await fx.get('/v5/test/connection-lost')
    expectProblem(r, 503)
    expect(r.headers['retry-after']).toBe('5')
    expect(r.text).not.toMatch(/pg_terminate|administrator/)
    expect((await fx.get('/v5/test/versions?module=vs')).status).toBe(200)
  })
})

describe('status headers', () => {
  test('A7 B14 running and crawling', async () => {
    const r = await fx.get('/v5/test/versions?module=vs')
    expect(r.headers['x-indexer-status']).toBe('running')
    expect(r.headers['x-crawling-status']).toBe('active')
    expect(r.headers['x-crawling-reason']).toBeUndefined()
    expect(r.headers['x-crawling-error']).toBeUndefined()
    expect(r.headers['x-crawling-stopped-at']).toBeUndefined()
  })

  test('A7 B14 stopped crawling: reason, short error, stop time, on success and on every error', async () => {
    await fx.setState({
      is_crawling: false,
      stopped_reason: 'fail-stop',
      stopped_at: String(BigInt(Date.UTC(2026, 11, 1, 16, 40, 0, 250)) * BigInt(1_000_000)),
      last_error: JSON.stringify({ message: 'bad block\nsecond line é', timestamp: 't', service: 'apply' }),
    })
    const replies = [
      await fx.get('/v5/test/versions?module=vs'),
      await fx.get('/v5/test/versions?module=nope'),
      await fx.get('/v5/test/missing'),
      await fx.get('/v5/nothing-here'),
      await fx.get('/v5/test/versions?module=vs', { 'At-Block-Height': String(LAST + 1) }),
    ]
    expect(replies.map((r) => r.status)).toEqual([200, 400, 404, 404, 400])
    for (const r of replies) {
      expect(r.headers['x-indexer-status']).toBe('running')
      expect(r.headers['x-crawling-status']).toBe('stopped')
      expect(r.headers['x-crawling-reason']).toBe('fail-stop')
      expect(r.headers['x-crawling-error']).toBe('bad block second line ?')
      expect(r.headers['x-crawling-stopped-at']).toBe('2026-12-01T16:40:00.250Z')
    }
  })

  test('A7 not running: stopped on both, also on the 503', async () => {
    await fx.setState({ is_running: false, is_crawling: false })
    const r = await fx.get('/v5/test/versions?module=vs')
    expect(r.status).toBe(503)
    expect(r.headers['x-indexer-status']).toBe('stopped')
    expect(r.headers['x-crawling-status']).toBe('stopped')
  })
})

describe('state cache', () => {
  test('a read inside one second is served from the cache until a notification clears it', async () => {
    const before = await fx.get('/v5/nothing-here')
    expect(before.headers['x-crawling-status']).toBe('active')
    await fx.t.db('indexer_state').where('id', 1).update({ is_crawling: false })
    const stale = await fx.get('/v5/nothing-here')
    expect(stale.headers['x-crawling-status']).toBe('active')
    fx.api.notifyProcessed()
    const fresh = await fx.get('/v5/nothing-here')
    expect(fresh.headers['x-crawling-status']).toBe('stopped')
  })

  test('an answer is built from the state of its own snapshot, not the cache', async () => {
    await fx.get('/v5/test/stopped')
    await fx.t.db('indexer_state').where('id', 1).update({ is_running: false })
    const r = await fx.get('/v5/test/stopped')
    expect(r.json).toEqual({ is_running: false })
    expect(r.headers['x-indexer-status']).toBe('stopped')
  })

  test('notifyProcessed calls the listeners with the height and the unsubscribe works', async () => {
    const seen: (number | null)[] = []
    const off = fx.api.onProcessed((h) => seen.push(h))
    fx.api.notifyProcessed(5)
    fx.api.notifyProcessed()
    off()
    fx.api.notifyProcessed(6)
    expect(seen).toEqual([5, null])
  })
})

describe('parameters', () => {
  const address = toBech32(
    'verana',
    Uint8Array.from({ length: 20 }, (_, i) => i + 1)
  )
  const sha384 = Buffer.alloc(48, 0xfb).toString('base64')

  test('B18 B19 D10 each kind of parameter is normalised', async () => {
    const q = [
      'ids=1,2,3',
      `accounts=${address.toUpperCase()},${address}`,
      `account=${address}`,
      `digest=${encodeURIComponent(sha384)}`,
      'at=2026-12-01T16:40:00.5Z',
      'rate=2.5',
      'flag=true',
      'role=ISSUER',
    ].join('&')
    const r = await fx.get(`/v5/test/echo?${q}`)
    expect(r.status).toBe(200)
    expectRegistryShape('TestEcho', r.json, M1B)
    expect(r.json.params).toEqual({
      ids: ['1', '2', '3'],
      accounts: [address, address],
      account: address,
      digest: sha384,
      at: String(BigInt(Date.UTC(2026, 11, 1, 16, 40, 0)) * BigInt(1_000_000) + BigInt(500_000_000)),
      rate: '2.500000000000000000',
      flag: true,
      role: 'ISSUER',
      d: '9',
    })
  })

  test('B42 an empty list is a given filter, not an error', async () => {
    const r = await fx.get('/v5/test/echo?ids=&accounts=')
    expect(r.status).toBe(200)
    expect(r.json.params.ids).toEqual([])
    expect(r.json.params.accounts).toEqual([])
  })

  test('B8 an unknown parameter is 400, also on a method with no parameters', async () => {
    expectProblem(await fx.get('/v5/test/echo?bogus=1'), 400)
    expectProblem(await fx.get('/v5/test/no-height?limit=5'), 400)
    expectProblem(await fx.get('/v5/test/no-height?sort=id'), 400)
    expectProblem(await fx.get('/v5/test/stopped?trust_data=1'), 400)
  })

  test('A4 B9 a repeated parameter is 400', async () => {
    expectProblem(await fx.get('/v5/test/echo?role=ISSUER&role=HOLDER'), 400)
    expectProblem(await fx.get('/v5/test/echo?ids=1&ids=2'), 400)
  })

  test('B9 malformed values are 400', async () => {
    const bad = [
      'ids=1,,2',
      'ids=0',
      'ids=abc',
      'accounts=cosmos1xyz',
      'account=verana1',
      'digest=AAAA',
      `digest=${sha384.slice(0, -4)}`,
      'at=2026-12-01T16:40:00%2B01:00',
      'at=2026-12-01',
      'rate=1.0000000000000000001',
      'rate=-1',
      'flag=1',
      'flag=TRUE',
      'role=1',
      'role=issuer',
      'a=%zz',
    ]
    for (const q of bad) expectProblem(await fx.get(`/v5/test/echo?${q}`), 400)
  })

  test('B21 a plus in a digest reads as a space and fails; %2B works', async () => {
    expectProblem(await fx.get(`/v5/test/echo?digest=${sha384}`), 400)
    expect((await fx.get(`/v5/test/echo?digest=${encodeURIComponent(sha384)}`)).status).toBe(200)
  })

  test('B9 mutually exclusive together, a parameter without the one it requires', async () => {
    expect((await fx.get('/v5/test/echo?a=1')).status).toBe(200)
    expect((await fx.get('/v5/test/echo?b=1')).status).toBe(200)
    expectProblem(await fx.get('/v5/test/echo?a=1&b=2'), 400)
    expectProblem(await fx.get('/v5/test/echo?c=1'), 400)
    expect((await fx.get('/v5/test/echo?a=1&c=1')).status).toBe(200)
  })

  test('B9 a required parameter missing, an unknown enum value', async () => {
    expectProblem(await fx.get('/v5/test/versions'), 400)
    expectProblem(await fx.get('/v5/test/versions?module=zz'), 400)
    expectProblem(await fx.get('/v5/test/versions?module=1'), 400)
    expect((await fx.get('/v5/test/versions?module=vs')).status).toBe(200)
  })

  test('A4 cap of 64 accounts', async () => {
    const list = (n: number) => Array.from({ length: n }, () => address).join(',')
    expect((await fx.get(`/v5/test/echo?accounts=${list(64)}`)).status).toBe(200)
    expectProblem(await fx.get(`/v5/test/echo?accounts=${list(65)}`), 400)
  })

  test('A4 a query string over 16 KiB is 400, at the limit it is read', async () => {
    const pad = (bytes: number) => {
      const list = `ids=${Array.from({ length: Math.floor((bytes - 5) / 2) + 1 }, () => '1').join(',')}`
      return list.length < bytes ? list.replace('ids=1', 'ids=11') : list
    }
    expect(pad(16384)).toHaveLength(16384)
    expect(pad(16385)).toHaveLength(16385)
    expect((await fx.get(`/v5/test/echo?${pad(16384)}`)).status).toBe(200)
    const over = expectProblem(await fx.get(`/v5/test/echo?${pad(16385)}`), 400)
    expect(over.detail).toMatch(/too long/)
  })

  test('A4 a query string of 60,000 bytes is the same 400 as one just over the limit', async () => {
    const r = await fx.raw(
      `GET /v5/test/echo?ids=${'1'.repeat(60000)} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n`
    )
    expect(expectProblem(r, 400).detail).toMatch(/too long/)
  })

  test('A4 a request line far over the limit is answered by us in problem+json', async () => {
    const r = await fx.raw(
      `GET /v5/test/echo?ids=${'1'.repeat(3 * 1024 * 1024)} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n`
    )
    expect(r.status).toBe(431)
    expect(r.headers['content-type']).toBe('application/problem+json')
    expect(r.json).toMatchObject({ type: 'about:blank', title: 'Request Header Fields Too Large', status: 431 })
  })
})

describe('errors', () => {
  test('B1 an unknown path is a 404 problem, with the status headers under /v5', async () => {
    const r = await fx.get('/v5/nothing-here')
    expectProblem(r, 404)
    expect(r.headers['x-indexer-status']).toBe('running')
    expectProblem(await fx.get('/elsewhere'), 404)
    expectProblem(await fx.get('/v5/test/versions/'), 404)
  })

  test('B10 a handler can answer 404 with its own message', async () => {
    const problem = expectProblem(await fx.get('/v5/test/missing'), 404)
    expect(problem.detail).toBe('no entry with that key')
    expect(problem.title).toBe('Not Found')
  })

  test('only GET is a method: others are 405 with Allow', async () => {
    for (const method of ['POST', 'PUT', 'DELETE', 'PATCH']) {
      const r = await fetch(`${fx.base}/v5/test/versions?module=vs`, { method })
      expect(r.status).toBe(405)
      expect(r.headers.get('allow')).toBe('GET')
      expect(r.headers.get('content-type')).toBe('application/problem+json')
    }
  })

  test('R1 a thrown non-ApiError is a 500 whose detail has no stack and no SQL', async () => {
    const r = await fx.get('/v5/test/boom')
    const problem = expectProblem(r, 500)
    expect(problem.detail).toBe('internal server error')
    expect(r.text).not.toMatch(/secret_table|token|\/srv\/app|at .*\.ts/)
  })

  test('R1 a query error of a handler is a 500 without the statement', async () => {
    const r = await fx.get('/v5/test/boom-sql')
    expectProblem(r, 500)
    expect(r.text).not.toMatch(/SELEC|nowhere|syntax/i)
  })

  test('R6 no body of an error uses the old {error, code} shape', async () => {
    const r = await fx.get('/v5/test/versions?module=zz')
    expect('error' in r.json).toBe(false)
    expect('code' in r.json).toBe(false)
  })
})

describe('limits', () => {
  let slow: ApiFixture

  beforeAll(async () => {
    slow = await openApiFixture({ config: { requestTimeoutMs: 400 }, replay: true })
  })
  afterAll(async () => {
    await slow.close()
  })

  test('spec point 12 a request past its deadline is 503 with Retry-After, never a partial page', async () => {
    const started = Date.now()
    const r = await slow.get('/v5/test/slow?ms=5000')
    expect(Date.now() - started).toBeLessThan(2000)
    const problem = expectProblem(r, 503)
    expect(problem.detail).toBe('the request did not finish in time')
    expect(r.headers['retry-after']).toBe('5')
    expect(r.json.activity).toBeUndefined()
  })

  test('spec point 12 a query that cannot finish is cancelled by the database and answered 503', async () => {
    const started = Date.now()
    const r = await slow.get('/v5/test/slow-sql')
    expect(Date.now() - started).toBeLessThan(3000)
    expectProblem(r, 503)
    expect(r.headers['retry-after']).toBe('5')
    let active = 1
    for (let i = 0; i < 20 && active > 0; i++) {
      const pending = await slow.t.db.raw(
        `SELECT count(*)::int AS n FROM pg_stat_activity WHERE datname = current_database() AND query LIKE '%pg_sleep(30)%' AND state = 'active' AND pid <> pg_backend_pid()`
      )
      active = pending.rows[0].n
      if (active > 0) await new Promise((resolve) => setTimeout(resolve, 100))
    }
    expect(active).toBe(0)
  })

  test('a handler of many statements stops at the deadline and gives its connection back', async () => {
    let started = 0
    const many = defineRoute({
      path: '/v5/test/many-statements',
      response: 'TestEcho',
      handler: async (ctx) => {
        for (let i = 0; i < 30; i++) {
          started++
          await ctx.db.raw('SELECT pg_sleep(0.1)')
        }
        return { params: {} }
      },
    })
    const f = await openApiFixture({ config: { requestTimeoutMs: 400 }, routes: [many] })
    try {
      const r = await f.get('/v5/test/many-statements')
      expectProblem(r, 503)
      expect(r.headers['retry-after']).toBe('5')
      await new Promise((resolve) => setTimeout(resolve, 800))
      expect(started).toBeLessThan(10)
      const busy = await f.t.db.raw(
        `SELECT count(*)::int AS n FROM pg_stat_activity WHERE datname = current_database() AND query LIKE '%pg_sleep(0.1)%' AND state <> 'idle' AND pid <> pg_backend_pid()`
      )
      expect(busy.rows[0].n).toBe(0)
    } finally {
      await f.close()
    }
  })

  test('storage that does not answer is a 503 at the deadline, not after the pool gives up', async () => {
    const dead = knexFactory({
      client: 'pg',
      connection: { host: '127.0.0.1', port: 1, user: 'x', password: 'x', database: 'x' },
      pool: { min: 0, max: 1, acquireTimeoutMillis: 4000, propagateCreateError: false, createRetryIntervalMillis: 50 },
      acquireConnectionTimeout: 4000,
    })
    const api = createApiServer({ db: dead, routes: testRoutes(), config: testConfig({ requestTimeoutMs: 300 }) })
    const port = await api.listen(0, '127.0.0.1')
    try {
      for (const path of ['/v5/test/versions?module=vs', '/v5/test/nothing-here']) {
        const started = Date.now()
        const r = await fetch(`http://127.0.0.1:${port}${path}`)
        expect(Date.now() - started).toBeLessThan(1500)
        expect(r.status).toBe(503)
        expect(r.headers.get('retry-after')).toBe('5')
      }
    } finally {
      await api.close()
      await dead.destroy()
    }
  })

  test('a request inside the deadline is unaffected, and the pool is not leaked', async () => {
    for (let i = 0; i < 12; i++) expect((await slow.get('/v5/test/slow?ms=1')).status).toBe(200)
    expect((await slow.get('/v5/test/versions?module=vs')).status).toBe(200)
  })

  test('a body over the limit is 413', async () => {
    const r = await fx.raw(
      `GET /v5/test/versions?module=vs HTTP/1.1\r\nHost: x\r\nContent-Length: 9000000\r\nConnection: close\r\n\r\nabc`
    )
    expectProblem(r, 413)
  })

  test('a GET body is held to 64 KiB: 65536 bytes pass, 65537 are refused', async () => {
    const head = (n: number) =>
      `GET /v5/test/posted HTTP/1.1\r\nHost: x\r\nContent-Length: ${n}\r\nConnection: close\r\n\r\n`
    expect((await slow.raw(head(65_536))).status).toBe(200)
    expectProblem(await slow.raw(head(65_537)), 413)
  })

  test('a GET body streamed past 64 KiB is refused without a Content-Length that says so', async () => {
    const r = await slow.raw(
      `GET /v5/test/posted HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n${(70_000).toString(16)}\r\n${'a'.repeat(70_000)}\r\n0\r\n\r\n`
    )
    expectProblem(r, 413)
  })

  test('a POST body may be larger than 64 KiB; 8 MiB is accepted and 8 MiB + 1 is 413', async () => {
    const post = async (n: number): Promise<number> =>
      (
        await fetch(`${slow.base}/v5/test/posted`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: `{}${' '.repeat(n - 2)}`,
        })
      ).status
    const eight = 8 * 1024 * 1024
    expect(await post(70_000)).toBe(200)
    expect(await post(eight)).toBe(200)
    expect(await post(eight + 1)).toBe(413)
  })

  test('a POST body that trickles in is cut at the request deadline: 503 and the socket is closed', async () => {
    const started = Date.now()
    const r = await slow.raw(
      'POST /v5/test/posted HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 1000\r\n\r\n{"a'
    )
    expect(Date.now() - started).toBeLessThan(3000)
    expectProblem(r, 503)
    expect(r.headers['retry-after']).toBe('5')
  })
})

describe('CORS', () => {
  let cors: ApiFixture
  beforeAll(async () => {
    cors = await openApiFixture({ config: { cors: { origin: '*', methods: ['GET', 'OPTIONS'] } } })
  })
  afterAll(async () => {
    await cors.close()
  })

  test('B17 allowed on success and on errors; the status headers are exposed', async () => {
    for (const path of ['/v5/test/versions?module=vs', '/v5/test/versions?module=zz', '/v5/none']) {
      const r = await cors.get(path, { Origin: 'https://example.org' })
      expect(r.headers['access-control-allow-origin']).toBe('*')
      expect(r.headers['access-control-expose-headers']).toMatch(/X-Indexer-Status/)
      expect(r.headers['access-control-expose-headers']).toMatch(/Retry-After/)
    }
  })

  test('a long query string is a 400 with the CORS headers', async () => {
    const r = await cors.raw(
      `GET /v5/test/echo?ids=${'1'.repeat(60000)} HTTP/1.1\r\nHost: x\r\nOrigin: https://example.org\r\nConnection: close\r\n\r\n`
    )
    expect(r.status).toBe(400)
    expect(r.headers['access-control-allow-origin']).toBe('*')
    expect(r.json.detail).toMatch(/too long/)
  })

  test('B17 a preflight answers 204 and allows the At-Block-Height header', async () => {
    const r = await fetch(`${cors.base}/v5/test/versions`, {
      method: 'OPTIONS',
      headers: { Origin: 'https://example.org', 'Access-Control-Request-Method': 'GET' },
    })
    expect(r.status).toBe(204)
    expect(r.headers.get('access-control-allow-methods')).toBe('GET, OPTIONS')
    expect(r.headers.get('access-control-allow-headers')).toMatch(/At-Block-Height/)
  })

  test('B17 a list of origins echoes the match only', async () => {
    const listed = await openApiFixture({
      config: { cors: { origin: ['https://a.org'], methods: ['GET'] } },
      replay: false,
    })
    try {
      expect((await listed.get('/health', { Origin: 'https://a.org' })).headers['access-control-allow-origin']).toBe(
        'https://a.org'
      )
      expect(
        (await listed.get('/health', { Origin: 'https://b.org' })).headers['access-control-allow-origin']
      ).toBeUndefined()
    } finally {
      await listed.close()
    }
  })

  test('CORS disabled: no headers, a preflight is 405', async () => {
    expect(
      (await fx.get('/health', { Origin: 'https://example.org' })).headers['access-control-allow-origin']
    ).toBeUndefined()
    const r = await fetch(`${fx.base}/v5/test/versions`, { method: 'OPTIONS' })
    expect(r.status).toBe(405)
  })
})

describe('block notification', () => {
  const until = async (check: () => boolean, ms = 3000) => {
    const end = Date.now() + ms
    while (!check() && Date.now() < end) await new Promise((resolve) => setTimeout(resolve, 20))
    return check()
  }

  test('a lost event is caught by the poll every block_interval_ms', async () => {
    const polled = await openApiFixture({ config: { blockIntervalMs: 40 }, replay: false })
    try {
      const seen: (number | null)[] = []
      polled.api.onProcessed((h) => seen.push(h))
      await new Promise((resolve) => setTimeout(resolve, 150))
      expect(seen).toEqual([])
      await polled.t.db('indexer_state').where('id', 1).update({ processed_height: '7' })
      expect(await until(() => seen.length > 0)).toBe(true)
      expect(seen).toEqual([7])
      await new Promise((resolve) => setTimeout(resolve, 150))
      expect(seen).toEqual([7])
    } finally {
      await polled.close()
    }
  })

  test('close is safe before listen and twice', async () => {
    const api = createApiServer({ db: fx.t.db, routes: [], config: testConfig() })
    await api.close()
    await api.close()
    const listening = createApiServer({ db: fx.t.db, routes: [], config: testConfig() })
    await listening.listen(0, '127.0.0.1')
    await listening.close()
    await listening.close()
  })

  test('a path defined twice fails the start', () => {
    const routes = testRoutes()
    expect(() => createApiServer({ db: fx.t.db, routes: [...routes, routes[0]], config: testConfig() })).toThrow(
      /defined twice/
    )
  })
})
