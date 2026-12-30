// biome-ignore-all lint/suspicious/noExplicitAny: tests read the body freely
import path from 'node:path'
import { afterAll, beforeAll, beforeEach, describe, expect, jest, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { createApiServer } from '../../../../src/api/server'
import { loadRegistry } from '../../../../src/core/registry'
import { M6_DIR } from '../../../helper/recordings'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { type ApiFixture, openApiFixture, testConfig } from '../harness'

jest.setTimeout(900000)

type Any = any

let fx: ApiFixture
let base = ''
let closeApi: () => Promise<void> = async () => undefined
const calls: string[] = []

// What the fake node answers: balances by address and denom, the budget of an entry, the beneficiaries
let balances: (address: string, denom: string) => string | null = () => '1000000000'
const RECORDED = [{ denom: 'uvna', amount: '500000000' }]
const whole = (): Any => ({ budget: { vs_id: '10', spend_limit: RECORDED, remaining_spend: RECORDED } })
let budget: (id: string) => Any = whole
const beneficiaries: (query: string) => Any = () => ({ kind: 'unavailable' })
const sponsorship: (query: string) => Any = () => null
const grant: (route: string) => Any = () => null

const STORED = 'PFTETVZKwoSPOPpqe2yHYj%2BXSlmbGBJGHAd7Sx6MZzQDZ4reT4ZDuPE6Ywbyv5gl'
const REVOKED = 'xmVdUp3RnSQd3Kp3utM0TcjXw4tw903Yjvg8xU7rRe55YXB8XbL8BXxk%2FuWylS5L'
const UNKNOWN = 'AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA'
const STORE = 'vs_id=5&msg_type=MSG_TYPE_STORE_DIGEST'
const LATER = '9000000000000000000'

beforeAll(async () => {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(M6_DIR, f))
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
  const proxy = {
    client: {
      earliestProxyHeight: async () => 1,
      get: async (route: string) => {
        calls.push(route)
        if (route.startsWith('/cosmos/bank/v1beta1/spendable_balances/')) {
          const m = /spendable_balances\/([^/]+)\/by_denom\?denom=(.+)$/.exec(route)
          const amount = m ? balances(m[1], decodeURIComponent(m[2])) : null
          return amount === null ? null : { balance: { denom: m?.[2], amount } }
        }
        if (route.startsWith('/vs/v1/get?id=')) return budget(route.split('=')[1])
        if (route.startsWith('/de/v1/sponsorship/get?')) return sponsorship(route.split('?')[1])
        if (route.startsWith('/cosmos/feegrant/v1beta1/allowance/')) return grant(route)
        return null
      },
      answer: async (route: string) =>
        route.startsWith('/ac/v1/beneficiaries') ? beneficiaries(route) : { kind: 'unavailable' },
    },
    node: { nodeInfo: async () => null, nodeLatestHeight: async () => null },
  }
  const api = createApiServer({ db: fx.t.db, routes: await loadRoutes(), proxy, config: testConfig() })
  base = `http://127.0.0.1:${await api.listen(0, '127.0.0.1')}`
  closeApi = () => api.close()
  // the genesis pair at 0.3 uvna per minor unit of fiat
  await rate({ rate: '3', rate_scale: 1, state: true, expires: LATER })
}, 900000)
afterAll(async () => {
  await closeApi()
  await fx?.close()
})

const check = async (q: string): Promise<{ status: number; json: Any }> => {
  const res = await fetch(`${base}/v5/verifiable-service/check?${q}`)
  return { status: res.status, json: await res.json() }
}

const fee = (value: string) => fx.t.db('module_params_di_v').update({ digest_creation_fee: value })
const rate = (over: Record<string, unknown>) =>
  fx.t.db('exchange_rate_v').where({ base_asset_type: 'FIAT', quote_asset: 'uvna' }).update(over)
const uvna = (amount: string) => [{ denom: 'uvna', amount }]
const NOT_EVALUATED = ['BUDGET_EXCEEDED', 'INSUFFICIENT_FUNDS']

beforeEach(async () => {
  await fee('100')
  await rate({ state: true, expires: LATER })
  balances = () => '1000000000'
  budget = whole
})

describe('Store Digest debit', () => {
  test.each([
    ['without a digest', STORE],
    ['with a digest nobody stored', `${STORE}&digest=${UNKNOWN}`],
  ])('a creation fee of 0 debits nothing and needs no rate, %s', async (_, q) => {
    await fee('0')
    await rate({ state: false })
    const r = await check(q)
    expect(r.status).toBe(200)
    expect(r.json).toMatchObject({ allowed: true, reasons: [], unevaluated: [], transaction_required: true })
    expect(r.json.fees).toEqual({ debit: [] })
    expectRegistryShape('CheckVsAccountMessageResponse', r.json, { milestone: 'RP' })
  })

  test('a digest nobody stored pays the creation fee converted to uvna', async () => {
    const r = await check(`${STORE}&digest=${UNKNOWN}`)
    expect(r.json).toMatchObject({ allowed: true, reasons: [], unevaluated: [] })
    expect(r.json.fees).toEqual({ debit: uvna('30') })
    expect(r.json.funding_account).toMatchObject({ kind: 'CORPORATION', corporation_id: '4' })
    expect(r.json.funding_account.spendable_balance).toEqual(uvna('1000000000'))
  })

  test.each([
    ['7', uvna('2')],
    ['1', []],
  ])('the conversion of a fee of %s rounds down', async (value, debit) => {
    await fee(value)
    expect((await check(`${STORE}&digest=${UNKNOWN}`)).json.fees).toEqual({ debit })
  })

  test.each([
    ['a stored', STORED],
    ['a revoked', REVOKED],
  ])('%s digest is live: nothing is debited and no rate is needed', async (_, digest) => {
    await rate({ state: false })
    const r = await check(`${STORE}&digest=${digest}`)
    expect(r.json).toMatchObject({ allowed: true, reasons: [], unevaluated: [], fees: { debit: [] } })
  })

  test('an expired digest is replaced, so it pays the fee', async () => {
    const held = fx.t.db('digest_v').whereNull('valid_to')
    const before = await held.clone().select('entry_id', 'expires')
    await held.clone().update({ expires: '1' })
    expect((await check(`${STORE}&digest=${STORED}`)).json.fees).toEqual({ debit: uvna('30') })
    for (const row of before) await held.clone().where('entry_id', row.entry_id).update({ expires: row.expires })
  })

  test('without a digest the debit is unknown', async () => {
    const r = await check(STORE)
    expect(r.json).toMatchObject({ allowed: null, reasons: [], unevaluated: NOT_EVALUATED })
    expect(r.json.fees).toEqual({ debit: null })
    expect(r.json.funding_account).toMatchObject({ kind: 'CORPORATION', corporation_id: '4' })
    expect(r.json.funding_account.spendable_balance).toEqual(uvna('1000000000'))
    expectRegistryShape('CheckVsAccountMessageResponse', r.json, { milestone: 'RP' })
  })

  test.each([
    ['disabled', { state: false }],
    ['expired', { expires: '1' }],
  ])('without a digest and with the rate %s, NO_EXCHANGE_RATE is unevaluated too', async (_, over) => {
    await rate(over)
    const r = await check(STORE)
    expect(r.json).toMatchObject({ allowed: null, reasons: [] })
    expect(r.json.unevaluated).toEqual([...NOT_EVALUATED, 'NO_EXCHANGE_RATE'])
  })

  test.each([
    ['disabled', { state: false }],
    ['expired', { expires: '1' }],
  ])('a digest to create with the rate %s is NO_EXCHANGE_RATE', async (_, over) => {
    await rate(over)
    const r = await check(`${STORE}&digest=${UNKNOWN}`)
    expect(r.json).toMatchObject({ allowed: false, reasons: ['NO_EXCHANGE_RATE'], unevaluated: NOT_EVALUATED })
    expect(r.json.fees).toEqual({ debit: null })
    expect(r.json.funding_account).toMatchObject({ kind: 'CORPORATION', corporation_id: '4' })
  })

  test('an account without the creation fee is INSUFFICIENT_FUNDS', async () => {
    balances = () => '29'
    const r = await check(`${STORE}&digest=${UNKNOWN}`)
    expect(r.json).toMatchObject({ allowed: false, reasons: ['INSUFFICIENT_FUNDS'] })
    balances = () => '30'
    expect((await check(`${STORE}&digest=${UNKNOWN}`)).json.allowed).toBe(true)
  })

  test('the creation fee counts in the budget of the entry', async () => {
    const versions = fx.t.db('verifiable_service_v').where('entry_id', '5')
    await versions.clone().update({ spend_limit: JSON.stringify(uvna('100')) })
    const left = (amount: string) => () => ({ budget: { vs_id: '5', remaining_spend: uvna(amount) } })
    budget = left('29')
    expect((await check(`${STORE}&digest=${UNKNOWN}`)).json.reasons).toEqual(['BUDGET_EXCEEDED'])
    expect((await check(`${STORE}&digest=${STORED}`)).json.reasons).toEqual([])
    budget = left('30')
    expect((await check(`${STORE}&digest=${UNKNOWN}`)).json.reasons).toEqual([])
    budget = () => null
    expect((await check(`${STORE}&digest=${UNKNOWN}`)).json.unevaluated).toEqual(['BUDGET_EXCEEDED'])
    await versions.clone().update({ spend_limit: JSON.stringify([]) })
  })

  test('an account without the message type, with a fee of 0', async () => {
    await fee('0')
    const r = await check('vs_id=1&msg_type=MSG_TYPE_STORE_DIGEST')
    expect(r.json).toMatchObject({
      allowed: false,
      reasons: ['VS_ACCOUNT_NOT_AUTHORIZED'],
      unevaluated: [],
      transaction_required: true,
      fees: { debit: [] },
    })
  })
})
