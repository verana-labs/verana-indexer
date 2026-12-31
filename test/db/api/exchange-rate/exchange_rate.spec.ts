import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { loadRegistry } from '../../../../src/core/registry'
import { recordingFile } from '../../../helper/recordings'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { type ApiFixture, openApiFixture } from '../harness'

const M3A = { milestone: 'M3a', closed: true } as const

let fx: ApiFixture

// m0: rate 1 and its authorization from the genesis, rate 2 (SYP to KHR) created at 460, enabled at 505, disabled at 518
beforeAll(async () => {
  fx = await openApiFixture({
    routes: await loadRoutes(),
    registry: await loadRegistry(),
    files: [recordingFile('seg1.jsonl.gz'), recordingFile('seg2.jsonl.gz')],
  })
}, 300000)
afterAll(async () => {
  await fx.close()
})

const at = (height: number) => ({ 'At-Block-Height': String(height) })
const USD = 'base_asset_type=FIAT&base_asset=USD&quote_asset_type=COIN&quote_asset=uvna'
const SYP = 'base_asset_type=FIAT&base_asset=SYP&quote_asset_type=FIAT&quote_asset=KHR'
const price = (pair: string, amount: string, height?: number) =>
  fx.get(`/v5/exchange-rate/price?${pair}&amount=${amount}`, height === undefined ? {} : at(height))

describe('XR-QRY-1 get', () => {
  test('by id and by pair give the rate and its live authorizations, in the registry shape', async () => {
    const byId = await fx.get('/v5/exchange-rate/get?id=1')
    const byPair = await fx.get(`/v5/exchange-rate/get?${USD}`)
    expect(byId.status).toBe(200)
    expect(byPair.json).toEqual(byId.json)
    expectRegistryShape('GetExchangeRateResponse', byId.json, M3A)
    expect(byId.json.exchange_rate).toMatchObject({
      id: '1',
      state: true,
      expired: false,
      usable: true,
      last_feeder: null,
    })
    expect(byId.json.authorizations).toHaveLength(1)
    expectRegistryShape('ExchangeRateAuthorization', byId.json.authorizations[0], M3A)
  })

  test('X9 the rate is read at the response block: 404 before it exists, usable follows state', async () => {
    expect((await fx.get('/v5/exchange-rate/get?id=2', at(459))).status).toBe(404)
    expect((await fx.get('/v5/exchange-rate/get?id=2', at(460))).json.exchange_rate).toMatchObject({
      state: false,
      usable: false,
    })
    expect((await fx.get('/v5/exchange-rate/get?id=2', at(505))).json.exchange_rate).toMatchObject({
      state: true,
      usable: true,
    })
    expect((await fx.get('/v5/exchange-rate/get?id=2', at(518))).json.exchange_rate).toMatchObject({
      state: false,
      usable: false,
    })
  })

  test('Q24 id and pair together, neither, a partial pair or a bad value are 400; a filter that rejects is 404', async () => {
    for (const q of [
      `id=1&${USD}`,
      '',
      'base_asset_type=FIAT&base_asset=USD',
      'id=0',
      'id=1&state=1',
      'id=1&expires=x',
    ])
      expect((await fx.get(`/v5/exchange-rate/get?${q}`)).status).toBe(400)
    expect((await fx.get('/v5/exchange-rate/get?id=1&state=false')).status).toBe(404)
    expect((await fx.get('/v5/exchange-rate/get?id=1&expires=2100-01-01T00:00:00Z')).status).toBe(404)
    expect((await fx.get('/v5/exchange-rate/get?id=1&expires=2099-12-31T23:59:59Z')).status).toBe(200)
  })
})

describe('XR-QRY-2 list', () => {
  test('newest first, usable and state filters at the response block', async () => {
    const all = await fx.get('/v5/exchange-rate/list')
    expect(all.json.exchange_rates.map((r: { id: string }) => r.id)).toEqual(['2', '1'])
    expect((await fx.get('/v5/exchange-rate/list?usable=true', at(505))).json.exchange_rates).toHaveLength(2)
    expect((await fx.get('/v5/exchange-rate/list?usable=true', at(504))).json.exchange_rates).toHaveLength(1)
    expect((await fx.get('/v5/exchange-rate/list?usable=false', at(504))).json.exchange_rates).toHaveLength(1)
    expect((await fx.get('/v5/exchange-rate/list?base_asset=SYP&state=false')).json.exchange_rates).toHaveLength(1)
    expect((await fx.get('/v5/exchange-rate/list?base_asset=syp')).json.exchange_rates).toEqual([])
  })
})

describe('XR-QRY-3 price', () => {
  test('X28 the floor of amount times rate over 10^scale, in BigInt', async () => {
    expect((await price(USD, '500')).json).toMatchObject({
      price: '500000000',
      xr_id: '1',
      rate: '1000000',
      rate_scale: 0,
    })
    const big = (10n ** 30n + 7n).toString()
    expect((await price(USD, big)).json.price).toBe(((10n ** 30n + 7n) * 1000000n).toString())
    expect((await price(SYP, '999999', 510)).json.price).toBe(((999999n * 1234567n) / 10n ** 6n).toString())
  })

  test('A17 order: zero first, then asset strings, identical assets, rate (404), state (410), exact product', async () => {
    expect(
      (await price('base_asset_type=COIN&base_asset=1x&quote_asset_type=COIN&quote_asset=y', '0')).json
    ).toMatchObject({
      price: '0',
      xr_id: null,
      rate: null,
    })
    expect((await price('base_asset_type=COIN&base_asset=1x&quote_asset_type=COIN&quote_asset=1x', '5')).status).toBe(
      400
    )
    expect(
      (await price('base_asset_type=COIN&base_asset=uvna&quote_asset_type=COIN&quote_asset=uvna', '5')).json.price
    ).toBe('5')
    expect(
      (await price('base_asset_type=COIN&base_asset=uvna&quote_asset_type=FIAT&quote_asset=USD', '5')).status
    ).toBe(404)
    expect((await price(SYP, '5', 459)).status).toBe(404)
    expect((await price(SYP, '5', 460)).status).toBe(410)
    expect((await price(SYP, '5', 505)).status).toBe(200)
    expect((await price(USD, (10n ** 72n).toString())).json.price).toBe((10n ** 78n).toString())
    const largest = 2n ** 256n - 1n
    expect((await price(USD, largest.toString())).json.price).toBe((largest * 1000000n).toString())
    expect((await price(USD, (10n ** 90n).toString())).json.price).toBe((10n ** 96n).toString())
  })

  test('a rate past its expires is 410 whatever its state', async () => {
    await fx.t.db('exchange_rate_v').where({ entry_id: 1 }).whereNull('valid_to').update({ expires: '1' })
    expect((await price(USD, '5')).status).toBe(410)
    await fx.t
      .db('exchange_rate_v')
      .where({ entry_id: 1 })
      .whereNull('valid_to')
      .update({ expires: '4102444800000000000' })
    expect((await price(USD, '5')).status).toBe(200)
  })
})

describe('XR-QRY-4 authorizations and XR-QRY-5 history', () => {
  test('the authorization of the genesis, filters, include_deleted and empty answers', async () => {
    const all = await fx.get('/v5/exchange-rate/authorizations')
    expect(all.json.authorizations).toHaveLength(1)
    const feeder = all.json.authorizations[0].feeder
    expect(
      (await fx.get(`/v5/exchange-rate/authorizations?feeder=${feeder}&xr_id=1&only_active=true`)).json.authorizations
    ).toHaveLength(1)
    expect((await fx.get('/v5/exchange-rate/authorizations?xr_id=2')).json.authorizations).toEqual([])
    expect((await fx.get('/v5/exchange-rate/authorizations?feeder=nope')).status).toBe(400)
  })

  test('only_active drops an expired authorization, include_deleted adds an ended row', async () => {
    const db = fx.t.db('exchange_rate_authorization_v').where({ entry_id: 1 }).whereNull('valid_to')
    await db.clone().update({ expiration: '1' })
    expect((await fx.get('/v5/exchange-rate/authorizations?only_active=true')).json.authorizations).toEqual([])
    expect((await fx.get('/v5/exchange-rate/authorizations')).json.authorizations[0].expired).toBe(true)
    await db.clone().update({ expiration: '4102444800000000000', deleted: true, end_reason: 'REVOKED' })
    expect((await fx.get('/v5/exchange-rate/authorizations')).json.authorizations).toEqual([])
    const withDeleted = (await fx.get('/v5/exchange-rate/authorizations?include_deleted=true')).json.authorizations
    expect(withDeleted).toMatchObject([{ deleted: true, end_reason: 'REVOKED' }])
    await db.clone().update({ deleted: false, end_reason: null })
  })

  test('the history of a rate holds its items; include_authorizations adds those of its authorizations', async () => {
    const plain = await fx.get('/v5/exchange-rate/history/1')
    expect(plain.json.entity_type).toBe('EXCHANGE_RATE')
    expect(plain.json.activity.map((i: { entity_type: string }) => i.entity_type)).toEqual(['EXCHANGE_RATE'])
    const full = await fx.get('/v5/exchange-rate/history/1?include_authorizations=true')
    expect(full.json.activity.map((i: { entity_type: string }) => i.entity_type).sort()).toEqual([
      'EXCHANGE_RATE',
      'EXCHANGE_RATE_AUTHORIZATION',
    ])
    expect((await fx.get('/v5/exchange-rate/history/2', at(459))).status).toBe(404)
    expect(
      (await fx.get('/v5/exchange-rate/history/2', at(506))).json.activity.map((i: { height: string }) => i.height)
    ).toEqual(['505', '460'])
  })

  test('include_authorizations reads the items of the authorization keys, not a key prefix', async () => {
    const sqls: { sql: string; bindings: unknown[] }[] = []
    const listener = (q: { sql: string; bindings: unknown[] }) => sqls.push(q)
    fx.t.db.on('query', listener)
    try {
      expect((await fx.get('/v5/exchange-rate/history/1?include_authorizations=true')).status).toBe(200)
    } finally {
      fx.t.db.removeListener('query', listener)
    }
    const items = sqls.filter((q) => q.sql.includes('from "activity_items"'))
    expect(items).toHaveLength(1)
    expect(items[0].sql).not.toMatch(/\blike\b/i)
    expect(items[0].sql).toMatch(/"entity_key" in \(/)
  })
})
