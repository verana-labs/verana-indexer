import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../src/api/framework/registry'
import { loadRegistry } from '../../../src/core/registry'
import { M3A_DIR } from '../../helper/recordings'
import { type ApiFixture, openApiFixture } from './harness'

let fx: ApiFixture

beforeAll(async () => {
  const files = [path.join(M3A_DIR, 'seg1.jsonl.gz')]
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
}, 600000)
afterAll(async () => {
  await fx?.close()
})

const BIG = ['9007199254740992', '9223372036854775807', '9223372036854775808', '18446744073709551615']

describe('identifiers above the stored range answer 404 or an empty list, never 500', () => {
  test.each([
    '/v5/ecosystem/get/',
    '/v5/ecosystem/history/',
    '/v5/credential-schema/get/',
    '/v5/credential-schema/js/',
    '/v5/credential-schema/history/',
    '/v5/exchange-rate/history/',
  ])('%s{id}', async (path) => {
    for (const id of BIG) expect([path + id, (await fx.get(path + id)).status]).toEqual([path + id, 404])
  })

  test.each([
    ['/v5/ecosystem/list?vs_id=', 'ecosystems'],
    ['/v5/ecosystem/list?corporation_id=', 'ecosystems'],
    ['/v5/credential-schema/list?ecosystem_id=', 'schemas'],
    ['/v5/credential-schema/list?verifier_credential_schema_id=', 'schemas'],
    ['/v5/exchange-rate/authorizations?xr_id=', 'authorizations'],
  ])('%s{id}', async (prefix, field) => {
    for (const id of BIG) {
      const reply = await fx.get(prefix + id)
      expect([prefix + id, reply.status]).toEqual([prefix + id, 200])
      expect(reply.json[field]).toEqual([])
    }
  })

  test.each([
    ['/v5/ecosystem/list', 'ecosystems'],
    ['/v5/credential-schema/list', 'schemas'],
    ['/v5/exchange-rate/list', 'exchange_rates'],
  ])('%s max_id above every id lists the page of all ids', async (path, field) => {
    const all = (await fx.get(`${path}?limit=5`)).json[field]
    for (const id of BIG) {
      const reply = await fx.get(`${path}?limit=5&max_id=${id}`)
      expect([path, id, reply.status]).toEqual([path, id, 200])
      expect(reply.json[field]).toEqual(all)
    }
    const min = await fx.get(`${path}?min_id=${BIG[3]}`)
    expect([min.status, min.json[field]]).toEqual([200, []])
  })

  test('the exchange rate by id is 404', async () => {
    for (const id of BIG) expect((await fx.get(`/v5/exchange-rate/get?id=${id}`)).status).toBe(404)
  })

  test('above 2^64-1 is still 400', async () => {
    expect((await fx.get('/v5/exchange-rate/get?id=18446744073709551616')).status).toBe(400)
    expect((await fx.get('/v5/ecosystem/get/18446744073709551616')).status).toBe(400)
  })
})

describe('times below the stored range keep every row', () => {
  const EARLY = '0001-01-01T00:00:00Z'

  test.each([
    ['/v5/ecosystem/list', 'modified_after', 'ecosystems'],
    ['/v5/credential-schema/list', 'modified_after', 'schemas'],
    ['/v5/exchange-rate/list', 'expires', 'exchange_rates'],
  ])('%s?%s', async (path, name, field) => {
    const all = (await fx.get(`${path}?limit=1024`)).json[field]
    expect(all.length).toBeGreaterThan(0)
    const reply = await fx.get(`${path}?limit=1024&${name}=${EARLY}`)
    expect([path, reply.status]).toEqual([path, 200])
    expect(reply.json[field]).toEqual(all)
  })

  test('the exchange rate by id with an early expires', async () => {
    const reply = await fx.get(`/v5/exchange-rate/get?id=1&expires=${EARLY}`)
    expect(reply.status).toBe(200)
    expect(reply.json.exchange_rate.id).toBe('1')
  })
})
