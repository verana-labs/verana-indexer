// biome-ignore-all lint/suspicious/noExplicitAny: tests read the body freely
import path from 'node:path'
import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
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
let beneficiaries: (query: string) => Any = () => ({ kind: 'unavailable' })
let sponsorship: (query: string) => Any = () => null
const grant: (route: string) => Any = () => null

const STORED = 'PFTETVZKwoSPOPpqe2yHYj%2BXSlmbGBJGHAd7Sx6MZzQDZ4reT4ZDuPE6Ywbyv5gl'
const REVOKED = 'xmVdUp3RnSQd3Kp3utM0TcjXw4tw903Yjvg8xU7rRe55YXB8XbL8BXxk%2FuWylS5L'
const RESTORED = 'MuIRLSkQ4RHoYupt7qmN2UaMuVeXmrTkFOjsN3h5%2Flo3jqpEv3RV27uCqLzFkD5s'
const UNKNOWN = 'AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA'
const ISS = 'MSG_TYPE_RECORD_CREDENTIAL_ISSUANCE'
const PRES = 'MSG_TYPE_RECORD_CREDENTIAL_PRESENTATION'

const entry = (id: number, vs: number, role: string, fees: [string, string]) => ({
  id,
  schema_id: 1,
  role,
  vs_id: vs,
  issuance_fees: fees[0],
  verification_fees: fees[1],
  onboarding_state: 'ACTIVE',
})
// schema 1 of the recording: the ecosystem entry of service 8 and the issuer entry 2 of service 10
const FEES = {
  kind: 'ok',
  body: {
    accreditations: [entry(1, 8, 'ECOSYSTEM', ['1000000', '500000']), entry(2, 10, 'ISSUER', ['200000', '100000'])],
  },
}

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
}, 900000)
afterAll(async () => {
  await closeApi()
  await fx?.close()
})

const check = async (q: string): Promise<{ status: number; json: Any }> => {
  const res = await fetch(`${base}/v5/verifiable-service/check?${q}`)
  return { status: res.status, json: await res.json() }
}

const issue = (extra = '') => `vs_id=10&msg_type=${ISS}&schema_id=1&issuer_accreditation_id=2${extra}`

describe('IDX-VS-QRY-6: the 400 and 404 matrix', () => {
  test.each([
    ['no msg_type', 'vs_id=5', 400],
    ['no vs_id', 'msg_type=MSG_TYPE_STORE_DIGEST', 400],
    ['an unknown msg_type', 'vs_id=5&msg_type=MSG_TYPE_SEND', 400],
    ['a foreign parameter', 'vs_id=5&msg_type=MSG_TYPE_STORE_DIGEST&schema_id=1', 400],
    ['no schema for an issuance', `vs_id=10&msg_type=${ISS}&issuer_accreditation_id=2`, 400],
    ['both issuer references', `${issue()}&issuer_vs_id=10`, 400],
    ['an unknown parameter', 'vs_id=5&msg_type=MSG_TYPE_STORE_DIGEST&foo=1', 400],
    ['a digest that is not base64', 'vs_id=5&msg_type=MSG_TYPE_REVOKE_DIGEST&digest=!!', 400],
    ['the entry of another service', `vs_id=12&msg_type=${ISS}&schema_id=1&issuer_accreditation_id=2`, 400],
    ['an unknown service', 'vs_id=99999&msg_type=MSG_TYPE_STORE_DIGEST', 404],
    ['a service above the id range', 'vs_id=18446744073709551615&msg_type=MSG_TYPE_STORE_DIGEST', 404],
    ['an unknown schema', `vs_id=10&msg_type=${ISS}&schema_id=99999&issuer_accreditation_id=2`, 404],
    ['an unknown entry to validate', 'vs_id=10&msg_type=MSG_TYPE_VALIDATE_ONBOARDING&id=99999', 404],
    ['an unknown entry to trigger', 'vs_id=10&msg_type=MSG_TYPE_TRIGGER_RESOLVER&id=99999', 404],
    ['a trigger entry above the id range', 'vs_id=10&msg_type=MSG_TYPE_TRIGGER_RESOLVER&id=18446744073709551615', 404],
  ])('%s', async (_, q, status) => {
    expect((await check(q)).status).toBe(status)
  })
})

describe('Store Digest and Revoke Digest', () => {
  test('a service with the message type is allowed and the body has every field', async () => {
    const r = await check('vs_id=5&msg_type=MSG_TYPE_STORE_DIGEST')
    expect(r.status).toBe(200)
    expect(r.json).toMatchObject({ allowed: true, reasons: [], unevaluated: [], transaction_required: true })
    expect(Object.keys(r.json)).toEqual([
      'block_height',
      'allowed',
      'reasons',
      'unevaluated',
      'transaction_required',
      'fees',
      'network_fee',
      'funding_account',
      'fee_payer',
      'budget',
      'fee_allowance',
    ])
    expectRegistryShape('CheckVsAccountMessageResponse', r.json, { milestone: 'RP' })
    expect(r.json.fees).toEqual({ debit: [] })
    expect(r.json.network_fee).toBeNull()
    expect(r.json.fee_payer).toBeNull()
    expect(r.json.funding_account).toMatchObject({ kind: 'CORPORATION', corporation_id: '4' })
    expect(r.json.funding_account.spendable_balance).toEqual([{ denom: 'uvna', amount: '1000000000' }])
  })

  test('a service without an account or message types is not authorized', async () => {
    const r = await check('vs_id=1&msg_type=MSG_TYPE_STORE_DIGEST')
    expect(r.json).toMatchObject({ allowed: false, reasons: ['VS_ACCOUNT_NOT_AUTHORIZED'] })
  })

  test('a message type the account does not hold is not authorized', async () => {
    const r = await check(`vs_id=5&msg_type=${ISS}&schema_id=1&issuer_vs_id=5`)
    expect(r.json.reasons).toContain('VS_ACCOUNT_NOT_AUTHORIZED')
  })

  test('Revoke finds a stored digest, and a revoked one still exists', async () => {
    for (const digest of [STORED, REVOKED]) {
      const r = await check(`vs_id=5&msg_type=MSG_TYPE_REVOKE_DIGEST&digest=${digest}`)
      expect(r.json).toMatchObject({ allowed: true, reasons: [] })
    }
  })

  test('Revoke of a digest nobody stored is DIGEST_NOT_FOUND', async () => {
    const r = await check(`vs_id=5&msg_type=MSG_TYPE_REVOKE_DIGEST&digest=${UNKNOWN}`)
    expect(r.json).toMatchObject({ allowed: false, reasons: ['DIGEST_NOT_FOUND'] })
  })

  test('Revoke of a digest of another corporation is REFERENCE_MISMATCH', async () => {
    const other = await check(`vs_id=8&msg_type=MSG_TYPE_REVOKE_DIGEST&digest=${STORED}`)
    expect(other.json).toMatchObject({ allowed: false, reasons: ['REFERENCE_MISMATCH'] })
    const restored = await check(`vs_id=5&msg_type=MSG_TYPE_REVOKE_DIGEST&digest=${RESTORED}`)
    expect(restored.json.reasons).toEqual(['VS_ACCOUNT_NOT_AUTHORIZED', 'REFERENCE_MISMATCH'])
  })
})

describe('Record Credential Issuance and Presentation', () => {
  test('the fees of the node are settled into the debit of the corporation', async () => {
    beneficiaries = () => FEES
    const r = await check(issue())
    expect(r.json).toMatchObject({ allowed: true, reasons: [], transaction_required: true })
    expect(r.json.fees).toEqual({
      trust_fees: '1200000.000000000000000000',
      pricing_asset_type: 'COIN',
      pricing_asset: 'uvna',
      debit: [{ denom: 'uvna', amount: '1260000' }],
    })
    expect(r.json.funding_account).toMatchObject({ kind: 'CORPORATION', corporation_id: '6' })
  })

  test('without a gas limit there is no network fee and no fee payer', async () => {
    const r = await check(issue())
    expect(r.json.network_fee).toBeNull()
    expect(r.json.fee_payer).toBeNull()
  })

  test('a gas limit gives the network fee and the account of the service as fee payer', async () => {
    const r = await check(issue('&gas_limit=100000'))
    expect(r.json.network_fee).toEqual({ denom: 'uvna', amount: '25000' })
    expect(r.json.fee_payer).toMatchObject({
      kind: 'VS_ACCOUNT',
      spendable_balance: { denom: 'uvna', amount: '1000000000' },
    })
  })

  test('a fee payer without funds is FEE_PAYER_INSUFFICIENT_FUNDS', async () => {
    balances = (address) => (address.startsWith('verana1gke294') ? '24999' : '1000000000')
    const r = await check(issue('&gas_limit=100000'))
    expect(r.json).toMatchObject({ allowed: false, reasons: ['FEE_PAYER_INSUFFICIENT_FUNDS'] })
    balances = () => '1000000000'
  })

  test('a corporation that cannot pay the debit is INSUFFICIENT_FUNDS', async () => {
    balances = (address) => (address.startsWith('verana142498n') ? '1259999' : '1000000000')
    const r = await check(issue())
    expect(r.json).toMatchObject({ allowed: false, reasons: ['INSUFFICIENT_FUNDS'] })
    balances = (address) => (address.startsWith('verana142498n') ? '1260000' : '1000000000')
    expect((await check(issue())).json.allowed).toBe(true)
    balances = () => '1000000000'
  })

  test('the node failing leaves the checks that need it unevaluated', async () => {
    beneficiaries = () => ({ kind: 'unavailable' })
    const r = await check(issue())
    expect(r.json).toMatchObject({ allowed: null, reasons: [], fees: null, transaction_required: true })
    expect(r.json.unevaluated).toEqual(expect.arrayContaining(['BUDGET_EXCEEDED', 'INSUFFICIENT_FUNDS']))
    beneficiaries = () => FEES
    balances = () => null
    const dry = await check(issue())
    expect(dry.json.allowed).toBeNull()
    expect(dry.json.unevaluated).toEqual(['INSUFFICIENT_FUNDS'])
    expect(dry.json.funding_account.spendable_balance).toBeNull()
    balances = () => '1000000000'
  })

  test('a refusal of the beneficiaries gives no fees, not an error', async () => {
    beneficiaries = () => ({ kind: 'notFound', message: 'x' })
    const r = await check(issue())
    expect(r.status).toBe(200)
    expect(r.json.fees).toBeNull()
    beneficiaries = () => FEES
  })

  test('a budget the debit does not fit in is BUDGET_EXCEEDED', async () => {
    const held = (v: unknown) =>
      fx.t
        .db('verifiable_service_v')
        .where({ entry_id: 10 })
        .update({ spend_limit: JSON.stringify(v) })
    const left = (amount: string) => () => ({
      budget: { vs_id: '10', spend_limit: RECORDED, remaining_spend: [{ denom: 'uvna', amount }] },
    })
    budget = left('1259999')
    const over = await check(issue())
    expect(over.json).toMatchObject({ allowed: false, reasons: ['BUDGET_EXCEEDED'] })
    expect(over.json.budget).toMatchObject({ vs_id: '10' })
    budget = left('1260000')
    expect((await check(issue())).json.allowed).toBe(true)
    // the node holds no budget or cannot answer while the index holds one: not evaluated
    for (const answer of [() => ({}), () => null]) {
      budget = answer
      const open = await check(issue())
      expect(open.json.allowed).toBeNull()
      expect(open.json.unevaluated).toEqual(['BUDGET_EXCEEDED'])
    }
    // no spend limit in the index: no budget, whatever the node says
    await held([])
    budget = left('0')
    const none = await check(issue())
    expect(none.json.allowed).toBe(true)
    await held(RECORDED)
    budget = whole
  })

  test('a fee granted without an allowance is FEE_ALLOWANCE_EXHAUSTED', async () => {
    const r = await check(issue('&gas_limit=100000&fee_granted=true'))
    expect(r.json.reasons).toEqual(['FEE_ALLOWANCE_EXHAUSTED'])
    expect(r.json.fee_payer).toMatchObject({ kind: 'CORPORATION' })
  })

  test('a gas limit above the cap of the message is GAS_LIMIT_EXCEEDED', async () => {
    const r = await check(issue('&gas_limit=99999999999&fee_granted=true'))
    expect(r.json.reasons).toContain('GAS_LIMIT_EXCEEDED')
  })

  test('the entry of the issuer must be an active one of the schema', async () => {
    beneficiaries = () => FEES
    const wrong = await check(`vs_id=10&msg_type=${ISS}&schema_id=2&issuer_accreditation_id=2`)
    expect(wrong.json.reasons).toContain('NO_ACCREDITATION')
  })

  test('an open schema needs no entry, and a digest the schema anchors must be shown', async () => {
    beneficiaries = () => ({ kind: 'ok', body: { accreditations: [entry(5, 15, 'ECOSYSTEM', ['100', '50'])] } })
    const iss = await check(`vs_id=17&msg_type=${ISS}&schema_id=2&issuer_vs_id=17`)
    expect(iss.json.reasons).not.toContain('NO_ACCREDITATION')
    const pres = await check(`vs_id=17&msg_type=${PRES}&schema_id=2&verifier_vs_id=17&issuer_vs_id=19`)
    expect(pres.json.reasons).toContain('PRESENTATION_DIGEST_REQUIRED')
    const shown = await check(`vs_id=17&msg_type=${PRES}&schema_id=2&verifier_vs_id=17&issuer_vs_id=19&anchored=true`)
    expect(shown.json.reasons).not.toContain('PRESENTATION_DIGEST_REQUIRED')
    expect(pres.json.fees.pricing_asset_type).toBe('FIAT')
    beneficiaries = () => FEES
  })

  test('without anchoring the need for a transaction follows the fees', async () => {
    const q = `vs_id=17&msg_type=${ISS}&schema_id=3&issuer_vs_id=17`
    beneficiaries = () => ({ kind: 'ok', body: { accreditations: [entry(6, 15, 'ECOSYSTEM', ['0', '0'])] } })
    expect((await check(q)).json).toMatchObject({ transaction_required: false, fees: { debit: [] } })
    beneficiaries = () => ({ kind: 'ok', body: { accreditations: [entry(6, 15, 'ECOSYSTEM', ['200000', '0'])] } })
    expect((await check(q)).json.transaction_required).toBe(true)
    beneficiaries = () => ({ kind: 'unavailable' })
    expect((await check(q)).json.transaction_required).toBeNull()
    beneficiaries = () => FEES
  })

  describe('the corporation of the service has a sponsor', () => {
    // corporation 10 is sponsored by 12 for issuances, up to 50000000 uvna
    const q = `vs_id=17&msg_type=${ISS}&schema_id=3&issuer_vs_id=17`
    let sponsorAddress = ''
    let ownAddress = ''
    const sponsored = (remaining: string | null) => {
      sponsorship = () =>
        remaining === null ? null : { sponsorship: { remaining_spend: [{ denom: 'uvna', amount: remaining }] } }
    }

    beforeAll(async () => {
      const rows = await fx.t
        .db('corporation_v')
        .whereNull('valid_to')
        .whereIn('entry_id', ['10', '12'])
        .select('entry_id', 'policy_address')
      sponsorAddress = String(rows.find((r: Any) => String(r.entry_id) === '12')?.policy_address)
      ownAddress = String(rows.find((r: Any) => String(r.entry_id) === '10')?.policy_address)
      beneficiaries = () => ({ kind: 'ok', body: { accreditations: [entry(6, 15, 'ECOSYSTEM', ['200000', '0'])] } })
    })
    afterAll(() => {
      sponsorship = () => null
      beneficiaries = () => FEES
      balances = () => '1000000000'
    })

    test('the sponsor funds the debit while its budget and balance allow', async () => {
      sponsored('50000000')
      const r = await check(q)
      expect(r.json.allowed).toBe(true)
      expect(r.json.funding_account).toMatchObject({ kind: 'SPONSOR', corporation_id: '12', address: sponsorAddress })
    })

    test('a sponsorship with nothing left falls back to the corporation', async () => {
      sponsored('1')
      const r = await check(q)
      expect(r.json.funding_account).toMatchObject({ kind: 'CORPORATION', corporation_id: '10', address: ownAddress })
      expect(r.json.allowed).toBe(true)
    })

    test('a sponsor without the funds falls back to the corporation, and neither paying is INSUFFICIENT_FUNDS', async () => {
      sponsored('50000000')
      balances = (address) => (address === sponsorAddress ? '1' : '1000000000')
      expect((await check(q)).json.funding_account.kind).toBe('CORPORATION')
      balances = () => '1'
      expect((await check(q)).json).toMatchObject({ allowed: false, reasons: ['INSUFFICIENT_FUNDS'] })
      balances = () => '1000000000'
    })

    test('a sponsorship the node cannot answer leaves the choice open', async () => {
      sponsored(null)
      balances = (address) => (address === ownAddress ? '1' : '1000000000')
      const r = await check(q)
      expect(r.json.allowed).toBeNull()
      expect(r.json.unevaluated).toEqual(['INSUFFICIENT_FUNDS'])
      balances = () => '1000000000'
      expect((await check(q)).json.allowed).toBe(true)
    })
  })

  test('a presentation settles the verification fees', async () => {
    const r = await check(`vs_id=14&msg_type=${PRES}&schema_id=1&verifier_accreditation_id=4&issuer_accreditation_id=2`)
    expect(r.json).toMatchObject({ allowed: true, reasons: [] })
    expect(r.json.fees).toMatchObject({
      trust_fees: '600000.000000000000000000',
      debit: [{ denom: 'uvna', amount: '630000' }],
    })
  })
})
