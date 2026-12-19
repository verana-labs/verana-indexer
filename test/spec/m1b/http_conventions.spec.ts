// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Area 1: HTTP conventions (B1-B22, A1, A6, A7, A10, A11)
import { RE } from './_expect'
import { type Api, dbName, notifyProcessed, setIndexerState, startApi, syncRecording } from './_harness'
import { AT, at, eventually, expectOk, expectProblem, get, METHODS, PARAMS_PATHS, post, withQuery } from './_http'
import { SEG1, SEG2 } from './_recording'
import { upgradeStatus } from './_ws'

jest.setTimeout(120_000)

const DB = dbName('http')
let api: Api

beforeAll(async () => {
  await syncRecording(DB, SEG1)
  await syncRecording(DB, SEG2)
  api = await startApi(DB)
}, 600_000)

afterAll(async () => {
  await api?.close()
})

const takers = METHODS.filter((m) => m.takesHeight)
const nonTakers = METHODS.filter((m) => !m.takesHeight)

describe('B1 L124 /v5 prefix, kebab-case paths, GET only', () => {
  it.each(METHODS)('$name answers 200 at $path', async ({ path }) => {
    const res = await get(api, path)
    expectOk(res)
    expect(res.headers.get('content-type') ?? '').toMatch(/^application\/json/)
  })

  it.each(METHODS)('$name is not served without the /v5 prefix', async ({ path }) => {
    const res = await get(api, path.replace('/v5/', '/'))
    expectProblem(res, 404)
  })

  it('an unknown path under /v5 is 404 problem+json', async () => {
    expectProblem(await get(api, '/v5/indexer/nothing'), 404)
  })

  it.each(METHODS.filter((m) => m.name !== 'INDEXER-QRY-6'))('$name is GET only', async ({ path }) => {
    const res = await fetch(`${api.url}${path}`, { method: 'POST', body: '{}' })
    expect(res.status).toBe(405)
    expect(res.headers.get('allow')).toMatch(/^GET\b/)
  })
})

describe('SP1 L273 POST on the methods the spec names it for', () => {
  const EVENTS = '/v5/indexer/events'

  it('POST List Indexer Events takes the GET parameters as a JSON body, lists as arrays', async () => {
    const viaGet = expectOk(await get(api, `${EVENTS}?limit=5`))
    const viaPost = expectOk(await post(api, EVENTS, { limit: 5 }))
    expect(viaPost).toEqual(viaGet)
    const ids = viaGet.events.flatMap((e: any) => e.vs_ids ?? []).filter(Boolean)
    const filtered = expectOk(await post(api, EVENTS, { vs_ids: ['1', '2'], corporation_ids: [], limit: 50 }))
    const same = expectOk(await get(api, `${EVENTS}?vs_ids=1,2&corporation_ids=&limit=50`))
    expect(filtered).toEqual(same)
    expect(ids).toBeDefined()
  })

  it('the At-Block-Height header applies as on GET', async () => {
    const viaGet = expectOk(await get(api, `${EVENTS}?limit=5`, at(37)))
    const viaPost = expectOk(await post(api, EVENTS, { limit: 5 }, at(37)))
    expect(viaPost.block_height).toBe('37')
    expect(viaPost).toEqual(viaGet)
  })

  it('the body is JSON whatever the Content-Type header says', async () => {
    for (const type of ['text/plain', 'application/x-www-form-urlencoded', 'application/json']) {
      expectOk(await post(api, EVENTS, { limit: 1 }, { 'Content-Type': type }))
    }
    expectOk(await post(api, EVENTS, JSON.stringify({ limit: 1 })))
  })

  it('a body that is not JSON, not an object or empty is 400, never 415', async () => {
    for (const body of ['{', 'limit=1', '[]', '"x"', '1', 'null', '']) {
      expectProblem(await post(api, EVENTS, body, { 'Content-Type': 'text/plain' }), 400)
    }
  })

  it('an unknown, repeated or mistyped member is 400', async () => {
    expectProblem(await post(api, EVENTS, { bogus: 1 }), 400)
    expectProblem(await post(api, `${EVENTS}?limit=1`, { limit: 1 }), 400)
    expectProblem(await post(api, EVENTS, { vs_ids: '1,2' }), 400)
    expectProblem(await post(api, EVENTS, { vs_ids: [1, 2] }), 400)
    expectProblem(await post(api, EVENTS, { vs_ids: ['x'] }), 400)
    expectProblem(await post(api, EVENTS, { network: 'true' }), 400)
    expectProblem(await post(api, EVENTS, { limit: null }), 400)
  })

  it('a list is not capped at the length of a query string', async () => {
    const ids = Array.from({ length: 5000 }, (_, i) => String(i + 1))
    expect(JSON.stringify({ vs_ids: ids }).length).toBeGreaterThan(8192)
    expectOk(await post(api, EVENTS, { vs_ids: ids, limit: 1 }))
  })

  it('a body over the limit is 413', async () => {
    const res = await post(api, EVENTS, `{"vids":["${'a'.repeat(9 * 1024 * 1024)}"]}`)
    expectProblem(res, 413)
  })

  it('the preflight lists the methods of the route', async () => {
    const res = await fetch(`${api.url}${EVENTS}`, { method: 'OPTIONS', headers: { Origin: 'https://example.org' } })
    expect(res.status).toBe(204)
    expect(res.headers.get('access-control-allow-methods')).toMatch(/GET/)
    expect(res.headers.get('access-control-allow-methods')).toMatch(/POST/)
    const getOnly = await fetch(`${api.url}/v5/indexer/status`, { method: 'OPTIONS' })
    expect(getOnly.headers.get('access-control-allow-methods')).not.toMatch(/POST/)
  })

  it('a method the route does not list is 405 with Allow', async () => {
    const res = await fetch(`${api.url}${EVENTS}`, { method: 'PUT', body: '{}' })
    expect(res.status).toBe(405)
    expect(res.headers.get('allow')).toMatch(/GET, POST/)
  })
})

describe('B8 L181 an unknown query parameter is HTTP 400, even on methods with no parameters', () => {
  it.each(METHODS)('$name refuses ?bogus=1', async ({ path }) => {
    expectProblem(await get(api, withQuery(path, 'bogus=1')), 400)
  })

  it.each([
    'limit=1',
    'sort=id',
    'min_id=1',
    'max_id=2',
    'cursor=x',
    'trust_data=summary',
    'after_id=1',
  ])('a params method refuses %s', async (q) => {
    for (const p of Object.values(PARAMS_PATHS)) expectProblem(await get(api, withQuery(p, q)), 400)
  })

  it.each(['limit=1', 'sort=id', 'trust_data=summary'])('block-height, status and version refuse %s', async (q) => {
    for (const p of ['/v5/indexer/block-height', '/v5/indexer/status', '/v5/indexer/version']) {
      expectProblem(await get(api, withQuery(p, q)), 400)
    }
  })
})

describe('B2-B3 L298-300, A10 At-Block-Height', () => {
  it.each(takers)('$name accepts a valid height and echoes it as block_height (B7)', async ({ path }) => {
    for (const h of [1, 37, 500, 918, 919, 961]) {
      const body = expectOk(await get(api, path, at(h)))
      expect(body.block_height).toBe(String(h))
    }
  })

  it.each(takers)('$name without the header answers at the last processed block', async ({ path }) => {
    const body = expectOk(await get(api, path))
    expect(body.block_height).toBe('961')
  })

  const bad: [string, string][] = [
    ['zero', '0'],
    ['leading zero', '0500'],
    ['leading zeros on a valid height', '00918'],
    ['plus sign', '+5'],
    ['minus sign', '-5'],
    ['non-numeric', 'abc'],
    ['decimal', '1.5'],
    ['hex', '0x10'],
    ['exponent', '1e2'],
    ['over int64', '9223372036854775808'],
    ['far over int64', '99999999999999999999999'],
    ['above the last processed block', '962'],
    ['int64 maximum, above the last processed block', '9223372036854775807'],
    ['empty value', ''],
    ['two values', '5, 6'],
  ]

  it.each(bad)('A10 %s is 400', async (_name, value) => {
    for (const p of [PARAMS_PATHS.xr, '/v5/indexer/changes', '/v5/indexer/events']) {
      expectProblem(await get(api, p, { [AT]: value }), 400)
    }
  })

  it('A10 the header sent twice is 400 (matched once)', async () => {
    const h = new Headers()
    h.append(AT, '5')
    h.append(AT, '5')
    const res = await fetch(`${api.url}${PARAMS_PATHS.xr}`, { headers: h })
    expect(res.status).toBe(400)
  })

  it('A10 case of the header name does not matter', async () => {
    const body = expectOk(await get(api, PARAMS_PATHS.xr, { 'at-block-height': '37' }))
    expect(body.block_height).toBe('37')
  })

  it('A11 both segments are served: 918 (earlier chain) and 919 (restart chain)', async () => {
    expect(expectOk(await get(api, PARAMS_PATHS.xr, at(918))).block_height).toBe('918')
    expect(expectOk(await get(api, PARAMS_PATHS.xr, at(919))).block_height).toBe('919')
  })

  it('B6 block-height, status and version ignore At-Block-Height, even an invalid one', async () => {
    for (const value of ['abc', '0', '5', '99999']) {
      const bh = expectOk(await get(api, '/v5/indexer/block-height', { [AT]: value }))
      expect(bh.height).toBe('961')
      const st = expectOk(await get(api, '/v5/indexer/status', { [AT]: value }))
      expect(st.last_processed_height).toBe('961')
      expectOk(await get(api, '/v5/indexer/version', { [AT]: value }))
    }
  })
})

describe('B7 L306 block_height echo and the methods exempt from it', () => {
  it.each(takers)('$name carries block_height as a decimal string', async ({ path }) => {
    const body = expectOk(await get(api, path, at(500)))
    expect(typeof body.block_height).toBe('string')
    expect(body.block_height).toMatch(RE.id)
  })

  it.each(nonTakers)('$name has no block_height field', async ({ path }) => {
    const body = expectOk(await get(api, path))
    expect(Object.hasOwn(body, 'block_height')).toBe(false)
  })
})

describe('B18, B20, B21 query value forms', () => {
  it.each([
    'limit=1e1',
    'limit=0x10',
    'limit=+5',
    'limit=-1',
    'limit=1.5',
    'limit=',
    'limit=abc',
  ])('B20 %s is 400', async (q) => {
    expectProblem(await get(api, withQuery('/v5/indexer/events', q)), 400)
    expectProblem(await get(api, withQuery('/v5/indexer/changes', q)), 400)
  })

  it('B21 sort=+id is a space in a query string: 400, sort=%2Bid and sort=id are ascending', async () => {
    const path = '/v5/indexer/history?entity_type=MODULE_PARAMS&entity_key=td'
    expectProblem(await get(api, withQuery(path, 'sort=+id')), 400)
    const a = expectOk(await get(api, withQuery(path, 'sort=%2Bid')))
    const b = expectOk(await get(api, withQuery(path, 'sort=id')))
    expect(a.activity.length).toBeGreaterThan(1)
    expect(a.activity).toEqual(b.activity)
    const ids = a.activity.map((i: any) => BigInt(i.id))
    expect([...ids].sort((x, y) => (x < y ? -1 : 1))).toEqual(ids)
  })

  it('B18 network accepts true and false only (ruling A6: boolean)', async () => {
    for (const v of ['true', 'false']) expectOk(await get(api, withQuery('/v5/indexer/events', `network=${v}`)))
    for (const v of ['1', '0', 'TRUE', 'yes', '']) {
      expectProblem(await get(api, withQuery('/v5/indexer/events', `network=${v}`)), 400)
    }
  })
})

describe('B14, A7 status headers', () => {
  it('running and crawling: X-Indexer-Status running, X-Crawling-Status active (ruling 1b), the others absent', async () => {
    const res = await get(api, '/v5/indexer/status')
    const body = expectOk(res)
    expect(body.is_running).toBe(true)
    expect(body.is_crawling).toBe(true)
    expect(res.headers.get('x-indexer-status')).toBe('running')
    expect(res.headers.get('x-crawling-status')).toBe('active')
    expect(res.headers.get('x-crawling-reason')).toBeNull()
    expect(res.headers.get('x-crawling-error')).toBeNull()
    if (body.stopped_at === null) expect(res.headers.get('x-crawling-stopped-at')).toBeNull()
  })
})

describe('B11, A1, A10, A18 503 while the indexer cannot answer', () => {
  const DB_STATE = dbName('http_state')
  let sapi: Api

  beforeAll(async () => {
    await syncRecording(DB_STATE, SEG1, { to: 300 })
    sapi = await startApi(DB_STATE)
  }, 600_000)

  afterAll(async () => {
    await setIndexerState(DB_STATE, { is_running: true, is_crawling: true, stopped_reason: null, last_error: null })
    await sapi?.close()
  })

  const stop = async () => {
    await setIndexerState(DB_STATE, { is_running: false })
    await eventually(
      () => get(sapi, PARAMS_PATHS.xr),
      (r) => r.status === 503
    )
  }

  const resume = async () => {
    await setIndexerState(DB_STATE, { is_running: true })
    await eventually(
      () => get(sapi, PARAMS_PATHS.xr),
      (r) => r.status === 200
    )
  }

  it('A1 L821 is_running false: every method except status is 503 with Retry-After', async () => {
    await stop()
    for (const m of METHODS.filter((x) => x.name !== 'INDEXER-QRY-2')) {
      const res = await get(sapi, m.path)
      expectProblem(res, 503)
      expect(res.headers.get('retry-after')).toMatch(/^[0-9]+$/)
    }
    await resume()
  })

  it('A1 block height and version are 503 too (read literally)', async () => {
    await stop()
    expectProblem(await get(sapi, '/v5/indexer/block-height'), 503)
    expectProblem(await get(sapi, '/v5/indexer/version'), 503)
    await resume()
  })

  it('B14 get status still answers 200 with is_running false and X-Indexer-Status stopped', async () => {
    await stop()
    const res = await get(sapi, '/v5/indexer/status')
    const body = expectOk(res)
    expect(body.is_running).toBe(false)
    expect(res.headers.get('x-indexer-status')).toBe('stopped')
    await resume()
    const again = await get(sapi, '/v5/indexer/status')
    expect(again.json.is_running).toBe(true)
    expect(again.headers.get('x-indexer-status')).toBe('running')
  })

  it('A10 503 comes before 400: an invalid At-Block-Height or an unknown parameter while not running is 503', async () => {
    await stop()
    expectProblem(await get(sapi, PARAMS_PATHS.xr, { [AT]: 'abc' }), 503)
    expectProblem(await get(sapi, PARAMS_PATHS.xr, { [AT]: '999999' }), 503)
    expectProblem(await get(sapi, withQuery(PARAMS_PATHS.xr, 'bogus=1')), 503)
    await resume()
  })

  it('A18 the WebSocket upgrade answers HTTP 503 while the indexer cannot answer', async () => {
    await stop()
    expect(await upgradeStatus(sapi)).toBe(503)
    await resume()
    expect(await upgradeStatus(sapi)).toBe(101)
  })

  it('A7 is_crawling false and a stop reason: X-Crawling-Status stopped (ruling 1b), X-Crawling-Reason set', async () => {
    await setIndexerState(DB_STATE, { is_crawling: false, stopped_reason: 'maintenance window' })
    const res = await eventually(
      () => get(sapi, '/v5/indexer/status'),
      (r) => r.json?.is_crawling === false
    )
    const body = expectOk(res)
    expect(body.is_crawling).toBe(false)
    expect(body.stopped_reason).toBe('maintenance window')
    expect(res.headers.get('x-crawling-status')).toBe('stopped')
    expect(res.headers.get('x-crawling-reason')).toBe('maintenance window')
    expect(res.headers.get('x-indexer-status')).toBe('running')
    if (body.stopped_at !== null) {
      expect(body.stopped_at).toMatch(RE.time)
      expect(res.headers.get('x-crawling-stopped-at')).toBe(body.stopped_at)
    } else {
      expect(res.headers.get('x-crawling-stopped-at')).toBeNull()
    }
    // methods still answer while crawling is paused
    expectOk(await get(sapi, PARAMS_PATHS.xr))
    await setIndexerState(DB_STATE, { is_crawling: true, stopped_reason: null })
  })

  it('B14 last_error is { message, timestamp, service } and X-Crawling-Error carries the message', async () => {
    // the header appears while crawling is stopped (ruling 1b)
    await setIndexerState(DB_STATE, {
      is_crawling: false,
      last_error: { message: 'node unreachable', service: 'fetch' },
    })
    const res = await eventually(
      () => get(sapi, '/v5/indexer/status'),
      (r) => r.json?.last_error !== null
    )
    const body = expectOk(res)
    expect(Object.keys(body.last_error).sort()).toEqual(['message', 'service', 'timestamp'])
    expect(body.last_error.message).toBe('node unreachable')
    expect(body.last_error.service).toBe('fetch')
    expect(body.last_error.timestamp).toMatch(RE.time)
    expect(res.headers.get('x-crawling-error')).toBe('node unreachable')
    await setIndexerState(DB_STATE, { is_crawling: true, last_error: null })
    const cleared = await eventually(
      () => get(sapi, '/v5/indexer/status'),
      (r) => r.json?.last_error === null
    )
    expect(cleared.json.last_error).toBeNull()
    expect(cleared.headers.get('x-crawling-error')).toBeNull()
  })

  it('B14 L5096 last_error.message carries no stack trace and no internal address (reading of the spec sentence)', async () => {
    const dirty =
      'connect ECONNREFUSED 10.0.0.5:26657\n    at TCPConnectWrap.afterConnect (node:net:1555:16)\n    at /srv/indexer/dist/x.js:1:1'
    await setIndexerState(DB_STATE, { is_crawling: false, last_error: { message: dirty, service: 'fetch' } })
    const res = await eventually(
      () => get(sapi, '/v5/indexer/status'),
      (r) => r.json?.last_error !== null
    )
    const body = expectOk(res)
    expect(body.last_error.message).not.toMatch(/\n/)
    expect(body.last_error.message).not.toMatch(/\bat \S+ \(|\bat \/|\.js:\d+/)
    expect(body.last_error.message).not.toMatch(/\b\d{1,3}(\.\d{1,3}){3}(:\d+)?\b/)
    const header = res.headers.get('x-crawling-error') ?? ''
    expect(header).not.toMatch(/\bat \S+ \(|\bat \/|\.js:\d+/)
    expect(header).not.toMatch(/\b\d{1,3}(\.\d{1,3}){3}(:\d+)?\b/)
    expect(header.length).toBeGreaterThan(0)
    await setIndexerState(DB_STATE, { is_crawling: true, last_error: null })
  })

  it('A14 last_error.service takes the values fetch, decode, apply, resolver, api', async () => {
    for (const service of ['fetch', 'decode', 'apply', 'resolver', 'api']) {
      await setIndexerState(DB_STATE, { last_error: { message: `failed in ${service}`, service } })
      const res = await eventually(
        () => get(sapi, '/v5/indexer/status'),
        (r) => r.json?.last_error?.service === service
      )
      expect(res.json.last_error.service).toBe(service)
    }
    await setIndexerState(DB_STATE, { last_error: null })
  })
})

describe('B11 L821 503 before the initial height is processed', () => {
  const DB_EMPTY = dbName('http_empty')
  let eapi: Api

  beforeAll(async () => {
    await syncRecording(DB_EMPTY, SEG1, { to: 0 })
    eapi = await startApi(DB_EMPTY)
  }, 600_000)

  afterAll(async () => {
    await eapi?.close()
  })

  it.each(METHODS.filter((m) => m.name !== 'INDEXER-QRY-2'))('$name is 503 with Retry-After', async ({ path }) => {
    const res = await get(eapi, path)
    expectProblem(res, 503)
    expect(res.headers.get('retry-after')).toMatch(/^[0-9]+$/)
  })

  it('A18 the WebSocket upgrade is 503', async () => {
    expect(await upgradeStatus(eapi)).toBe(503)
  })

  it('answers 200 once the initial height is processed', async () => {
    await syncRecording(DB_EMPTY, SEG1, { to: 5 })
    await notifyProcessed(DB_EMPTY)
    const res = await eventually(
      () => get(eapi, PARAMS_PATHS.xr),
      (r) => r.status === 200
    )
    expect(res.json.block_height).toBe('5')
  })
})
