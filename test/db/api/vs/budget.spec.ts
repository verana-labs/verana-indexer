import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { createApiServer } from '../../../../src/api/server'
import { ProxyClient } from '../../../../src/core/proxy'
import { withoutM6 } from '../../../helper/m5a1_fields'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { type ApiFixture, testConfig } from '../harness'
import { openVsFixture } from './fixture'

jest.setTimeout(120000)

let fx: ApiFixture
let base: string
let close: () => Promise<void>
const calls: { route: string; height: number }[] = []
// the fee allowance of an account is asked from the node too
const vsCalls = () => calls.filter((c) => c.route.startsWith('/vs/'))
let answer: (route: string) => unknown = () => null

beforeAll(async () => {
  fx = await openVsFixture()
  const proxy = {
    client: {
      earliestProxyHeight: async () => 1,
      get: async (route: string, height: number) => {
        calls.push({ route, height })
        return answer(route)
      },
    },
    node: { nodeInfo: async () => null, nodeLatestHeight: async () => null },
  }
  const api = createApiServer({ db: fx.t.db, routes: await loadRoutes(), proxy, config: testConfig() })
  base = `http://127.0.0.1:${await api.listen(0, '127.0.0.1')}`
  close = () => api.close()
})
afterAll(async () => {
  await close?.()
  await fx?.close()
})

const get = async (p: string) => {
  const res = await fetch(`${base}${p}`)
  // biome-ignore lint/suspicious/noExplicitAny: tests read the body freely
  return { status: res.status, json: (await res.json()) as any }
}

interface Row {
  msg_types: string[]
  budget: unknown
}

describe('budget is the node answer for the entry at the response block', () => {
  test('an entry with message types carries the budget the node returns', async () => {
    calls.length = 0
    const budget = { period_start: '2026-12-15T00:00:00Z', spent: [{ denom: 'uvna', amount: '3' }] }
    answer = () => ({ budget })
    const reply = await get('/v5/verifiable-service/get/7')
    expect(reply.status).toBe(200)
    expect(reply.json.verifiable_service.msg_types.length).toBeGreaterThan(0)
    expect(reply.json.verifiable_service.budget).toEqual(budget)
    expect(vsCalls()).toEqual([{ route: '/vs/v1/get?id=7', height: Number(reply.json.block_height) }])
    expectRegistryShape('VerifiableService', withoutM6('VerifiableService', reply.json.verifiable_service), {
      milestone: 'M5a1',
      optional: ['fee_allowance'],
    })
  })

  test('the node failing, or answering without a budget, gives null', async () => {
    answer = () => null
    expect((await get('/v5/verifiable-service/get/7')).json.verifiable_service.budget).toBeNull()
    answer = () => ({})
    expect((await get('/v5/verifiable-service/get/7')).json.verifiable_service.budget).toBeNull()
  })

  test('an entry without message types is not asked', async () => {
    calls.length = 0
    answer = () => ({ budget: { x: 1 } })
    const reply = await get('/v5/verifiable-service/get/1')
    expect(reply.json.verifiable_service.budget).toBeNull()
    expect(vsCalls()).toEqual([])
  })

  test('the list asks for every entry that has message types', async () => {
    calls.length = 0
    answer = () => ({ budget: { x: 1 } })
    const reply = await get('/v5/verifiable-service/list?limit=1024')
    const withTypes = reply.json.verifiable_services.filter((s: { msg_types: string[] }) => s.msg_types.length > 0)
    expect(withTypes.length).toBeGreaterThan(0)
    expect(vsCalls().length).toBe(withTypes.length)
    for (const s of reply.json.verifiable_services) expect(s.budget).toEqual(s.msg_types.length > 0 ? { x: 1 } : null)
  })
})

describe('a stalled node', () => {
  test('the answer is 200 with budget null inside the request time', async () => {
    const chainId = 'test-1'
    const stalled = new ProxyClient({
      segmentFor: () => ({ chainId, initialHeight: 1 }),
      urls: { [chainId]: 'http://node.invalid' },
      processedHeight: () => 0,
      transport: () => new Promise(() => undefined),
    })
    const proxy = { client: stalled, node: { nodeInfo: async () => null, nodeLatestHeight: async () => null } }
    const api = createApiServer({
      db: fx.t.db,
      routes: await loadRoutes(),
      proxy,
      config: testConfig({ requestTimeoutMs: 1000 }),
    })
    const url = `http://127.0.0.1:${await api.listen(0, '127.0.0.1')}`
    try {
      for (const p of ['/v5/verifiable-service/get/7', '/v5/verifiable-service/list?limit=1024']) {
        const t0 = Date.now()
        const res = await fetch(url + p)
        const json = (await res.json()) as {
          verifiable_service?: Row
          verifiable_services: Row[]
        }
        expect(res.status).toBe(200)
        expect(Date.now() - t0).toBeLessThan(1000)
        const rows = json.verifiable_service ? [json.verifiable_service] : json.verifiable_services
        expect(rows.some((r) => r.msg_types.length > 0)).toBe(true)
        for (const r of rows) expect(r.budget).toBeNull()
      }
    } finally {
      await api.close()
    }
  })
})
