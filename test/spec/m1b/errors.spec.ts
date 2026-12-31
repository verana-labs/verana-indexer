// Area 4: error responses (R1-R6, B8-B12)
import { makeAccount } from './_expect'
import { type Api, dbName, startApi, syncRecording } from './_harness'
import { AT, expectOk, expectProblem, get, METHODS, PARAMS_PATHS, withQuery } from './_http'
import { SEG1 } from './_recording'
import { connect, subscribe } from './_ws'

jest.setTimeout(120_000)

const DB = dbName('errors')
let api: Api

beforeAll(async () => {
  await syncRecording(DB, SEG1)
  api = await startApi(DB)
}, 600_000)

afterAll(async () => {
  await api?.close()
})

const nums = (n: number) => Array.from({ length: n }, (_, i) => String(i + 1))

describe('R1 L815 problem details body', () => {
  const four00: [string, string, Record<string, string>?][] = [
    ['unknown query parameter', withQuery(PARAMS_PATHS.vs, 'x=1')],
    ['limit out of range', '/v5/indexer/events?limit=0'],
    ['limit non-numeric', '/v5/indexer/changes?limit=abc'],
    ['non-numeric id', '/v5/indexer/events?after_id=abc'],
    ['unknown sort', '/v5/indexer/history?entity_type=MODULE_PARAMS&entity_key=td&sort=foo'],
    ['cursor without a sort column', '/v5/indexer/history?entity_type=MODULE_PARAMS&entity_key=td&cursor=x'],
    ['required parameter missing', '/v5/indexer/history?entity_type=MODULE_PARAMS'],
    ['both required parameters missing', '/v5/indexer/history'],
    ['unknown enum name', '/v5/indexer/history?entity_type=NOPE&entity_key=1'],
    ['numeric enum code', '/v5/indexer/history?entity_type=21&entity_key=td'],
    ['malformed list', '/v5/indexer/events?vs_ids=1,,2'],
    ['At-Block-Height not a positive integer', PARAMS_PATHS.xr, { [AT]: 'x' }],
    ['At-Block-Height above the last processed block', PARAMS_PATHS.xr, { [AT]: '919' }],
    ['At-Block-Height zero', PARAMS_PATHS.xr, { [AT]: '0' }],
  ]

  // every row has a headers element, else jest-each takes the callback for the missing argument
  it.each(
    four00.map(([name, path, headers]) => [name, path, headers ?? {}] as const)
  )('400: %s', async (_name, path, headers) => {
    expectProblem(await get(api, path, headers), 400)
  })

  it('404: a history key with no item', async () => {
    expectProblem(await get(api, '/v5/indexer/history?entity_type=GROUP&entity_key=999999'), 404)
  })

  it('404: an unknown route', async () => {
    expectProblem(await get(api, '/v5/nothing/here'), 404)
  })

  it('B12 title is the reason phrase, status a number equal to the HTTP status', async () => {
    const r400 = await get(api, '/v5/indexer/events?limit=0')
    expect(r400.json.title).toBe('Bad Request')
    expect(typeof r400.json.status).toBe('number')
    const r404 = await get(api, '/v5/indexer/history?entity_type=GROUP&entity_key=999999')
    expect(r404.json.title).toBe('Not Found')
    expect(r404.json.status).toBe(404)
  })

  it('R6 L815 the old {error, code} shape is gone: no error body has an `error` or `code` field', async () => {
    for (const [, path, headers] of four00) {
      const res = await get(api, path, headers)
      expect(Object.hasOwn(res.json, 'error')).toBe(false)
      expect(Object.hasOwn(res.json, 'code')).toBe(false)
    }
  })

  it('B12 an error body is not served for a success: 200 responses are application/json, not problem+json', async () => {
    for (const m of METHODS) {
      const res = await get(api, m.path)
      expect(res.headers.get('content-type') ?? '').not.toMatch(/problem/)
    }
  })
})

describe('R4 L5214, L5445 method-specific cases', () => {
  it('QRY-6 limit out of range is 400', async () => {
    for (const v of ['0', '1025', '-5', 'x']) expectProblem(await get(api, `/v5/indexer/events?limit=${v}`), 400)
  })

  it('QRY-6 more than 64 corporation_ids or accounts is 400, exactly 64 is accepted', async () => {
    expectOk(await get(api, `/v5/indexer/events?corporation_ids=${nums(64).join(',')}`))
    expectProblem(await get(api, `/v5/indexer/events?corporation_ids=${nums(65).join(',')}`), 400)
    const accounts = Array.from({ length: 65 }, (_, i) => makeAccount(i + 1))
    expectOk(await get(api, `/v5/indexer/events?accounts=${accounts.slice(0, 64).join(',')}`))
    expectProblem(await get(api, `/v5/indexer/events?accounts=${accounts.join(',')}`), 400)
  })

  it('QRY-6 an empty list is not an error: 200 with no events (rule 4)', async () => {
    for (const f of ['vs_ids=', 'vids=', 'corporation_ids=', 'exchange_ids=', 'accounts=']) {
      const body = expectOk(await get(api, `/v5/indexer/events?${f}`))
      expect(body.events).toEqual([])
      expect(body.count).toBe(0)
    }
  })

  it('QRY-7 unknown, served-elsewhere and malformed types are 400, a key without item is 404', async () => {
    expectProblem(await get(api, '/v5/indexer/history?entity_type=CORPORATION&entity_key=1'), 400)
    expectProblem(await get(api, '/v5/indexer/history?entity_type=NOPE&entity_key=1'), 400)
    expectProblem(await get(api, '/v5/indexer/history?entity_type=GROUP&entity_key=abc'), 400)
    expectProblem(await get(api, '/v5/indexer/history?entity_type=GROUP&entity_key=424242'), 404)
  })
})

describe('R5 L5363-5378 WebSocket error message', () => {
  it('code 400 and a message equal to the detail of the same HTTP error (64-entry cap)', async () => {
    const http = await get(api, `/v5/indexer/events?corporation_ids=${nums(65).join(',')}`)
    expectProblem(http, 400)
    const { ws } = await connect(api)
    const reply = await subscribe(ws, { corporation_ids: nums(65) })
    expect(reply.type).toBe('error')
    expect(reply.code).toBe(400)
    expect(typeof reply.message).toBe('string')
    expect(reply.message).toBe(http.json.detail)
    expect(Object.keys(reply).sort()).toEqual(['code', 'message', 'type'])
    ws.close()
  })
})
