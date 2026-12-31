import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { defineRoute, param, parseUint64, stringParser } from '../../../src/api/framework'
import { type ApiFixture, openApiFixture } from './harness'

let fx: ApiFixture

const echo = (ctx: { params: Record<string, unknown> }) => ({
  params: Object.fromEntries(Object.entries(ctx.params).map(([k, v]) => [k, String(v)])),
})

const routes = () => [
  defineRoute({
    path: '/v5/test/item/get',
    response: 'TestEcho',
    params: [param('vid', stringParser(), { required: true })],
    handler: echo,
  }),
  defineRoute({ path: '/v5/test/item/get/{id}', response: 'TestEcho', handler: echo }),
  defineRoute({
    path: '/v5/test/item/get/latest',
    response: 'TestEcho',
    handler: () => ({ params: { which: 'latest' } }),
  }),
  defineRoute({
    path: '/v5/test/item/list',
    response: 'TestEcho',
    later: ['trust_data'],
    params: [param('corporation_id', parseUint64)],
    handler: echo,
  }),
  defineRoute({
    path: '/v5/test/group/{corporation_id}/member/{account}',
    response: 'TestEcho',
    pathParams: { account: stringParser(10) },
    handler: echo,
  }),
]

beforeAll(async () => {
  fx = await openApiFixture({ routes: routes() })
})
afterAll(async () => {
  await fx.close()
})

describe('path-parameter routes (A1)', () => {
  test('get?vid= and get/{id} are two methods under one prefix', async () => {
    const byVid = await fx.get('/v5/test/item/get?vid=did%3Aexample%3Aa')
    expect(byVid.status).toBe(200)
    expect(byVid.json.params).toEqual({ vid: 'did:example:a' })
    const byId = await fx.get('/v5/test/item/get/12')
    expect(byId.status).toBe(200)
    expect(byId.json.params).toEqual({ id: '12' })
    expect(byId.json.block_height).toMatch(/^[1-9][0-9]*$/)
  })

  test('the template does not take a query vid and the exact path does not take an id', async () => {
    expect((await fx.get('/v5/test/item/get/12?vid=x')).status).toBe(400)
    expect((await fx.get('/v5/test/item/get')).status).toBe(400)
  })

  test('an exact path wins over the template that also fits', async () => {
    expect((await fx.get('/v5/test/item/get/latest')).json.params).toEqual({ which: 'latest' })
  })

  test('a segment that is not a positive uint64 is 400, zero included', async () => {
    for (const bad of ['0', '00', 'abc', '-1', '1.5', '18446744073709551616', '1%2F2', '%zz']) {
      const reply = await fx.get(`/v5/test/item/get/${bad}`)
      expect({ bad, status: reply.status }).toEqual({ bad, status: 400 })
      expect(reply.headers['content-type']).toBe('application/problem+json')
    }
    expect((await fx.get('/v5/test/item/get/1')).status).toBe(200)
  })

  test('a percent-escaped segment is decoded once', async () => {
    expect((await fx.get('/v5/test/item/get/%31%32')).json.params).toEqual({ id: '12' })
  })

  test('a missing, empty or extra segment is 404', async () => {
    for (const path of ['/v5/test/item/get/', '/v5/test/item/get/1/2', '/v5/test/item/list/1', '/v5/test/item/']) {
      expect({ path, status: (await fx.get(path)).status }).toEqual({ path, status: 404 })
    }
  })

  test('two segments, each with its own parser', async () => {
    const ok = await fx.get('/v5/test/group/5/member/verana1x')
    expect(ok.json.params).toEqual({ corporation_id: '5', account: 'verana1x' })
    expect((await fx.get('/v5/test/group/0/member/a')).status).toBe(400)
    expect((await fx.get('/v5/test/group/5/member/abcdefghijk')).status).toBe(400)
  })

  test('At-Block-Height applies to a template route', async () => {
    const reply = await fx.get('/v5/test/item/get/3', { 'At-Block-Height': '5' })
    expect(reply.json.block_height).toBe('5')
  })

  test('a method other than GET is 405', async () => {
    const reply = await fx.raw(
      'POST /v5/test/item/get/3 HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\nConnection: close\r\n\r\n'
    )
    expect(reply.status).toBe(405)
  })

  test('the not-running 503 comes before the 400 of a bad segment', async () => {
    await fx.setState({ is_running: false })
    try {
      expect((await fx.get('/v5/test/item/get/0')).status).toBe(503)
    } finally {
      await fx.setState({ is_running: true })
    }
    expect((await fx.get('/v5/test/item/get/0')).status).toBe(400)
  })
})

describe('later parameters (A11)', () => {
  test('a parameter of a later version is 400 with the plan text, valid or not', async () => {
    for (const q of ['trust_data=true', 'trust_data=nonsense', 'corporation_id=1&trust_data=']) {
      const reply = await fx.get(`/v5/test/item/list?${q}`)
      expect(reply.status).toBe(400)
      expect(reply.json.detail).toBe('parameter trust_data is not available in this version')
    }
  })

  test('the routes keep answering without it, and other unknown parameters stay unknown', async () => {
    expect((await fx.get('/v5/test/item/list?corporation_id=1')).status).toBe(200)
    const reply = await fx.get('/v5/test/item/list?trust=1')
    expect(reply.status).toBe(400)
    expect(reply.json.detail).toMatch(/unknown parameter/)
  })
})
