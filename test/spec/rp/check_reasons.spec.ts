// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-VS-QRY-6 Check VS Account Message (L1754-1914), the answer: reason codes and their order, `unevaluated`,
// `allowed`, `transaction_required`, the funding account, the fee payer, the network fee. Recording m6, last block; the
// node is scripted.
import {
  beneficiaries,
  check,
  checkOk,
  E,
  MSG,
  networkFee,
  ORDER,
  type P,
  policyOf,
  URL_OF,
  type World,
  world,
} from './_check'
import { close, expectOk, type Fx, fresh, getAt, M6_FILES, open } from './_fixture'
import { sortCoins, spendAt, timeline } from './_spend'

jest.setTimeout(900_000)

let fx: Fx
let w: World
let last = 0
let limits: Map<string, any[]>
const ECO = '7'
const ZERO_DIGEST = 'A'.repeat(64)

const KEYS = [
  'allowed',
  'block_height',
  'budget',
  'fee_allowance',
  'fee_payer',
  'fees',
  'funding_account',
  'network_fee',
  'reasons',
  'transaction_required',
  'unevaluated',
]

const ISS: P = { vs_id: E.issuerVs, msg_type: MSG.ISS, schema_id: E.schema, issuer_accreditation_id: E.issuerAcc }
const PRES: P = {
  vs_id: E.verifierVs,
  msg_type: MSG.PRES,
  schema_id: E.schema,
  verifier_accreditation_id: E.verifierAcc,
  issuer_accreditation_id: E.issuerAcc,
}

// What every answer holds, whatever the scenario
function invariants(b: any): void {
  expect(Object.keys(b).sort()).toEqual(KEYS)
  const idx = (c: string) => ORDER.indexOf(c)
  for (const list of [b.reasons, b.unevaluated]) {
    expect(new Set(list).size).toBe(list.length)
    expect(list.every((c: string) => idx(c) >= 0)).toBe(true)
    expect(list.map(idx)).toEqual([...list.map(idx)].sort((a, c) => a - c))
  }
  expect(b.allowed).toBe(b.reasons.length > 0 ? false : b.unevaluated.length > 0 ? null : true)
  expect(Object.keys(b.funding_account).sort()).toEqual(['address', 'corporation_id', 'kind', 'spendable_balance'])
  if (b.fee_payer !== null) expect(Object.keys(b.fee_payer).sort()).toEqual(['address', 'kind', 'spendable_balance'])
}

const run = async (p: P, h?: number): Promise<any> => {
  const b = await checkOk(fx, p, h)
  invariants(b)
  return b
}

const corpOf = (vs: string): string => w.vs.get(vs).corporation_id

beforeAll(async () => {
  fx = await open('chkr', M6_FILES)
  w = await world(fx)
  last = Number(w.gas.block_height)
  limits = timeline(M6_FILES)
})
afterAll(async () => close(fx))

beforeEach(async () => {
  fx.node.reset()
  await fresh(fx)
  for (const c of w.corps.values()) fx.node.setBalance(c.policy_address, { uvna: '1000000000000' })
  for (const v of w.vs.values()) if (v.vs_account) fx.node.setBalance(v.vs_account, { uvna: '1000000000000' })
  beneficiaries(fx, [w.ac.get(ECO)])
  for (const v of w.vs.values()) {
    const l = spendAt(limits, v.id, last) ?? []
    if (l.length > 0)
      fx.node.budgets.set(v.id, {
        vs_id: v.id,
        spend_limit: sortCoins(l),
        remaining_spend: sortCoins(l),
        expiration: null,
      })
  }
})

const budgeted = (): string => {
  const id = ['10', '12', '43', '45', '17', '19', '14', '47'].find((i) => (spendAt(limits, i, last) ?? []).length > 0)
  if (!id) throw new Error('no entry of the recording has a spend limit')
  return id
}

describe('the recording holds what the cases rely on', () => {
  it('the entries named by the cases exist and the corporations are in good standing', () => {
    for (const v of ['5', '41', '43', '45', '46', '47']) expect(w.vs.has(v)).toBe(true)
    expect(w.vs.get('46').vs_account).toBe('')
    expect(w.vs.get('41').msg_types).toEqual([MSG.REVOKE])
    expect(w.vs.get('5').msg_types).toEqual([MSG.STORE, MSG.REVOKE])
    for (const c of w.corps.values()) expect(c.trust_deposit?.barred ?? false).toBe(false)
    expect(budgeted()).toBeDefined()
  })
})

describe('shape', () => {
  it('the example of the specification: a message the VS account is not authorized for', async () => {
    fx.node.bankDefault = 'error'
    fx.node.budgets.delete('41')
    const b = await run({ vs_id: '41', msg_type: MSG.STORE })
    expect(b).toEqual({
      allowed: false,
      reasons: ['VS_ACCOUNT_NOT_AUTHORIZED'],
      unevaluated: [],
      transaction_required: true,
      fees: { debit: [] },
      network_fee: null,
      funding_account: {
        address: policyOf(w, corpOf('41')),
        corporation_id: corpOf('41'),
        kind: 'CORPORATION',
        spendable_balance: null,
      },
      fee_payer: null,
      budget: null,
      fee_allowance: null,
      block_height: String(last),
    })
  })

  it('the spendable balance of the funding account is in uvna when nothing is debited', async () => {
    fx.node.setBalance(policyOf(w, corpOf('41')), { uvna: '777', uatom: '5' })
    const b = await run({ vs_id: '41', msg_type: MSG.STORE })
    expect(b.funding_account.spendable_balance).toEqual([{ denom: 'uvna', amount: '777' }])
  })

  it('an authorized message of an entry in good standing is allowed', async () => {
    const b = await run({ vs_id: '5', msg_type: MSG.STORE })
    expect(b).toMatchObject({
      allowed: true,
      reasons: [],
      unevaluated: [],
      transaction_required: true,
      fees: { debit: [] },
    })
  })

  it('block_height is the requested block, and the node is asked for that block', async () => {
    fx.node.calls = []
    const b = await run({ ...ISS, gas_limit: 10 }, last - 5)
    expect(b.block_height).toBe(String(last - 5))
    expect(fx.node.requests.length).toBeGreaterThan(0)
    expect(fx.node.requests.every((r) => r.height === String(last - 5))).toBe(true)
    expect(fx.node.calls.every((c) => c.height === String(last - 5))).toBe(true)
  })

  it('the beneficiaries are asked for the schema, the verification flag and the references given', async () => {
    await run(ISS)
    expect(fx.node.requests[0].query).toMatchObject({ schema_id: E.schema, issuer_accreditation_id: E.issuerAcc })
    expect(fx.node.requests[0].query.verification).not.toBe('true')
    fx.node.requests = []
    await fresh(fx)
    await run(PRES)
    expect(fx.node.requests[0].query).toMatchObject({
      schema_id: E.schema,
      verification: 'true',
      issuer_accreditation_id: E.issuerAcc,
      verifier_accreditation_id: E.verifierAcc,
    })
  })
})

describe('VS_ACCOUNT_NOT_AUTHORIZED, and the fee payer of an entry without an account', () => {
  it('an entry without a VS account: every message, and no fee payer', async () => {
    for (const msg of [MSG.STORE, MSG.REVOKE, MSG.TRIG]) {
      const p: P = { vs_id: E.noAccountVs, msg_type: msg, ...(msg === MSG.REVOKE ? { digest: ZERO_DIGEST } : {}) }
      const b = await run({ ...p, gas_limit: 1000000 })
      expect(b.reasons).toContain('VS_ACCOUNT_NOT_AUTHORIZED')
      expect(b.fee_payer).toBeNull()
      expect(b.network_fee).toEqual({ denom: 'uvna', amount: '250000' })
      expect(b.reasons).not.toContain('FEE_PAYER_INSUFFICIENT_FUNDS')
    }
  })

  it('a message type outside msg_types', async () => {
    for (const [vs, msg] of [
      ['5', MSG.TRIG],
      ['41', MSG.STORE],
      ['41', MSG.TRIG],
      ['41', MSG.VAL],
    ] as const)
      expect((await run({ vs_id: vs, msg_type: msg, ...(msg === MSG.VAL ? { id: '10' } : {}) })).reasons).toContain(
        'VS_ACCOUNT_NOT_AUTHORIZED'
      )
  })

  it('a message type inside msg_types does not give the code', async () => {
    expect((await run({ vs_id: '5', msg_type: MSG.REVOKE, digest: ZERO_DIGEST })).reasons).not.toContain(
      'VS_ACCOUNT_NOT_AUTHORIZED'
    )
  })

  it('Trigger of an entry that serves no entry of vs_id is NO_ACCREDITATION, listed before the authorization code', async () => {
    const b = await run({ vs_id: E.issuerVs, msg_type: MSG.TRIG, id: E.verifierAcc })
    expect(b.reasons).toEqual(['NO_ACCREDITATION', 'VS_ACCOUNT_NOT_AUTHORIZED'])
  })

  it('Trigger with an id that names no live entry at H is 404 (L1887)', async () => {
    expect((await check(fx, { vs_id: E.verifierVs, msg_type: MSG.TRIG, id: '99999' })).status).toBe(404)
    expect((await check(fx, { vs_id: E.verifierVs, msg_type: MSG.TRIG, id: '18446744073709551615' })).status).toBe(404)
  })
})

describe('Validation', () => {
  it('the applicant is validated already: WRONG_STATE, then the authorization code', async () => {
    const b = await run({ vs_id: '41', msg_type: MSG.VAL, id: E.applicant })
    expect(b.reasons).toEqual(['WRONG_STATE', 'VS_ACCOUNT_NOT_AUTHORIZED'])
    expect(b.fees).toBeNull()
    expect(b.transaction_required).toBe(true)
  })

  it('debits nothing and has no fees: no budget or funds code, nothing to evaluate', async () => {
    const b = await run({ vs_id: '41', msg_type: MSG.VAL, id: E.applicant })
    expect(b.unevaluated).toEqual([])
    expect(b.funding_account.kind).toBe('CORPORATION')
  })
})

describe('Issuance', () => {
  it('a plain issuance by an active issuer entry is allowed, with its fees', async () => {
    const b = await run({ ...ISS, credential_digest: 'B'.repeat(64) })
    expect(b.reasons).toEqual([])
    expect(b.allowed).toBe(true)
    expect(b.fees).toMatchObject({ pricing_asset_type: 'COIN', pricing_asset: 'uvna' })
    expect(b.transaction_required).toBe(true)
  })

  it('the entry is not an ISSUER entry: NO_ACCREDITATION', async () => {
    expect((await run({ ...ISS, vs_id: E.verifierVs, issuer_accreditation_id: E.verifierAcc })).reasons).toContain(
      'NO_ACCREDITATION'
    )
  })

  it('the entry is an ISSUER entry of another schema: NO_ACCREDITATION', async () => {
    const b = await run({ vs_id: '12', msg_type: MSG.ISS, schema_id: E.schema, issuer_accreditation_id: '3' })
    expect(b.reasons).toContain('NO_ACCREDITATION')
  })

  it('issuer_vs_id while the participation lists an active entry: REFERENCE_MISMATCH', async () => {
    const mode = w.schemas.get('1').issuer_onboarding_mode
    const b = await run({ vs_id: '12', msg_type: MSG.ISS, schema_id: '1', issuer_vs_id: '12' })
    const open = mode === 'ISSUER_ONBOARDING_MODE_OPEN'
    expect(b.reasons).toEqual([...(open ? [] : ['NO_ACCREDITATION']), 'REFERENCE_MISMATCH'])
  })

  it('a credential digest held by another service under REVOKABLE_DIGEST: REFERENCE_MISMATCH', async () => {
    const held = w.digests.find((d: any) => d.vs_id === E.issuerVs && !d.revoked && !d.deleted)
    expect(held).toBeDefined()
    const other = await run({
      vs_id: '45',
      msg_type: MSG.ISS,
      schema_id: E.schema,
      issuer_accreditation_id: '9',
      credential_digest: held.digest,
    })
    expect(other.reasons).toContain('REFERENCE_MISMATCH')
    const same = await run({ ...ISS, credential_digest: held.digest })
    expect(same.reasons).not.toContain('REFERENCE_MISMATCH')
  })

  it('a Verifiable User Agent entry that is not an ISSUER entry: REFERENCE_MISMATCH; a live one is not', async () => {
    expect((await run({ ...ISS, vua_issuer_accreditation_id: ECO })).reasons).toContain('REFERENCE_MISMATCH')
    expect((await run({ ...ISS, vua_issuer_accreditation_id: '9' })).reasons).not.toContain('REFERENCE_MISMATCH')
    expect((await run({ ...ISS, vua_issuer_accreditation_id: '99999' })).reasons).toContain('REFERENCE_MISMATCH')
  })
})

describe('Presentation', () => {
  it('a plain presentation is allowed', async () => {
    const b = await run(PRES)
    expect(b.reasons).toEqual([])
    expect(b.allowed).toBe(true)
  })

  it('an issuer reference that is not an ISSUER entry of the schema: REFERENCE_MISMATCH', async () => {
    expect((await run({ ...PRES, issuer_accreditation_id: E.verifierAcc })).reasons).toContain('REFERENCE_MISMATCH')
    expect((await run({ ...PRES, issuer_accreditation_id: '3' })).reasons).toContain('REFERENCE_MISMATCH')
  })

  it('an issuer_vs_id that names no entry: REFERENCE_MISMATCH, not 404', async () => {
    const b = await run({
      vs_id: E.verifierVs,
      msg_type: MSG.PRES,
      schema_id: E.schema,
      verifier_accreditation_id: E.verifierAcc,
      issuer_vs_id: '99999',
    })
    expect(b.reasons).toContain('REFERENCE_MISMATCH')
  })

  it('verifier_vs_id while the participation lists an active entry: REFERENCE_MISMATCH', async () => {
    const b = await run({
      vs_id: E.verifierVs,
      msg_type: MSG.PRES,
      schema_id: E.schema,
      verifier_vs_id: E.verifierVs,
      issuer_accreditation_id: E.issuerAcc,
    })
    expect(b.reasons).toContain('REFERENCE_MISMATCH')
  })

  it('a schema that keeps presentations for a validity period needs a digest', async () => {
    const p: P = { vs_id: '19', msg_type: MSG.PRES, schema_id: '2', verifier_vs_id: '19', issuer_vs_id: '17' }
    expect((await run(p)).reasons).toContain('PRESENTATION_DIGEST_REQUIRED')
    expect((await run({ ...p, anchored: true })).reasons).not.toContain('PRESENTATION_DIGEST_REQUIRED')
    expect((await run(PRES)).reasons).not.toContain('PRESENTATION_DIGEST_REQUIRED')
  })
})

describe('Revoke', () => {
  it('no live digest: DIGEST_NOT_FOUND', async () => {
    const b = await run({ vs_id: '5', msg_type: MSG.REVOKE, digest: ZERO_DIGEST })
    expect(b.reasons).toEqual(['DIGEST_NOT_FOUND'])
  })

  it('a live digest of the service itself', async () => {
    const d = w.digests.find((x: any) => x.vs_id === E.issuerVs && !x.revoked && !x.deleted)
    const b = await run({ vs_id: E.issuerVs, msg_type: MSG.REVOKE, digest: d.digest })
    expect(b.reasons).toEqual([])
  })

  it('a live digest of a service of another corporation, without accreditation_id: REFERENCE_MISMATCH', async () => {
    const d = w.digests.find((x: any) => x.vs_id === E.issuerVs && !x.revoked && !x.deleted)
    const b = await run({ vs_id: '5', msg_type: MSG.REVOKE, digest: d.digest })
    expect(b.reasons).toEqual(['REFERENCE_MISMATCH'])
  })
})

describe('transaction_required', () => {
  const schema3Issuance: P = { vs_id: '17', msg_type: MSG.ISS, schema_id: '3', issuer_vs_id: '17' }

  it('Issuance: true when the trust fees are above 0, or the schema anchors digests', async () => {
    expect((await run(ISS)).transaction_required).toBe(true)
    beneficiaries(fx, [])
    await fresh(fx)
    expect((await run(ISS)).transaction_required).toBe(true)
    expect(w.schemas.get('3').credential_anchoring).toBe('CREDENTIAL_ANCHORING_NO_DIGEST')
    expect((await run(schema3Issuance)).transaction_required).toBe(false)
  })

  it('Issuance without fees under a schema without digests needs a transaction once fees are above 0', async () => {
    beneficiaries(fx, [w.ac.get('6')])
    expect((await run(schema3Issuance)).transaction_required).toBe(true)
  })

  it('Presentation: fees, a validity period or an anchored digest', async () => {
    beneficiaries(fx, [])
    const p3: P = { vs_id: '19', msg_type: MSG.PRES, schema_id: '3', verifier_vs_id: '19', issuer_vs_id: '17' }
    expect((await run(p3)).transaction_required).toBe(false)
    expect((await run({ ...p3, anchored: true })).transaction_required).toBe(true)
    const p2: P = { ...p3, schema_id: '2' }
    expect((await run(p2)).transaction_required).toBe(true)
    beneficiaries(fx, [w.ac.get('6')])
    expect((await run(p3)).transaction_required).toBe(true)
  })

  it('Validation, Store, Revoke and Trigger: always true', async () => {
    for (const p of [
      { vs_id: '41', msg_type: MSG.VAL, id: E.applicant },
      { vs_id: '5', msg_type: MSG.STORE },
      { vs_id: '5', msg_type: MSG.REVOKE, digest: ZERO_DIGEST },
      { vs_id: '47', msg_type: MSG.TRIG },
    ])
      expect((await run(p)).transaction_required).toBe(true)
  })

  it('null when the answer depends on fees that are not known; true when it does not', async () => {
    fx.node.rule = () => ({ status: 404, body: { code: 5, message: 'not found', details: [] } })
    await fresh(fx)
    expect((await run(schema3Issuance)).transaction_required).toBeNull()
    expect((await run(ISS)).transaction_required).toBe(true)
  })
})

describe('fees null: the beneficiaries cannot be determined', () => {
  const answers: [string, () => void][] = [
    [
      'the node refuses the reference',
      () => (fx.node.rule = () => ({ status: 404, body: { code: 5, message: 'not found', details: [] } })),
    ],
    [
      'the node fails',
      () => (fx.node.rule = () => ({ status: 500, body: { code: 13, message: 'internal error', details: [] } })),
    ],
    [
      'the node has pruned the block',
      () =>
        (fx.node.rule = () => ({
          status: 500,
          body: { code: 2, message: 'height 1 is not available, lowest height is 9999', details: [] },
        })),
    ],
  ]
  it.each(answers)('%s', async (_n, script) => {
    script()
    await fresh(fx)
    const b = await run(ISS)
    expect(b.fees).toBeNull()
    expect(b.unevaluated).toEqual(['BUDGET_EXCEEDED', 'INSUFFICIENT_FUNDS'])
    expect(b.reasons).toEqual([])
    expect(b.allowed).toBeNull()
    expect(b.funding_account).toMatchObject({ address: policyOf(w, corpOf(E.issuerVs)), kind: 'CORPORATION' })
    expect(b.funding_account.spendable_balance).toEqual([{ denom: 'uvna', amount: '1000000000000' }])
  })

  it('the codes of the references and entries are still evaluated', async () => {
    fx.node.rule = () => ({ status: 500, body: { code: 13, message: 'internal error', details: [] } })
    await fresh(fx)
    const b = await run({ ...ISS, vs_id: E.verifierVs, issuer_accreditation_id: E.verifierAcc })
    expect(b.reasons).toContain('NO_ACCREDITATION')
    expect(b.allowed).toBe(false)
    expect(b.unevaluated).toEqual(['BUDGET_EXCEEDED', 'INSUFFICIENT_FUNDS'])
  })
})

describe('the budget', () => {
  const issuance = (): P => {
    const id = budgeted()
    const v = w.vs.get(id)
    const row = [...w.ac.values()].find((a: any) => a.vs_id === id && a.role === 'ISSUER' && a.active)
    return row
      ? { vs_id: id, msg_type: MSG.ISS, schema_id: row.schema_id, issuer_accreditation_id: row.id }
      : { vs_id: v.id, msg_type: MSG.ISS, schema_id: '3', issuer_vs_id: v.id }
  }
  const eco = (schema: string) => [...w.ac.values()].find((a: any) => a.schema_id === schema && a.role === 'ECOSYSTEM')

  it('the budget of the node is shown as Get Verifiable Service shows it', async () => {
    const p = issuance()
    beneficiaries(fx, [eco(p.schema_id as string)])
    const b = await run(p)
    const g = expectOk(await getAt(fx, `/v5/verifiable-service/get/${p.vs_id}`))
    expect(b.budget).toEqual((g.verifiable_service ?? g).budget)
    expect(b.budget).not.toBeNull()
  })

  it('the remaining spend covers the debit exactly: allowed; one below: BUDGET_EXCEEDED', async () => {
    const p = issuance()
    beneficiaries(fx, [eco(p.schema_id as string)])
    const ref = await run(p)
    const debit = BigInt(ref.fees.debit[0].amount)
    const set = (rem: any[]) => {
      const bud = fx.node.budgets.get(p.vs_id as string)
      if (bud) bud.remaining_spend = rem
    }
    set([{ denom: 'uvna', amount: debit.toString() }])
    await fresh(fx)
    expect((await run(p)).reasons).not.toContain('BUDGET_EXCEEDED')
    set([{ denom: 'uvna', amount: (debit - 1n).toString() }])
    await fresh(fx)
    expect((await run(p)).reasons).toContain('BUDGET_EXCEEDED')
    set([{ denom: 'uatom', amount: '999999999999' }])
    await fresh(fx)
    expect((await run(p)).reasons).toContain('BUDGET_EXCEEDED')
  })

  it('the node cannot give the budget: BUDGET_EXCEEDED is unevaluated and the budget is null', async () => {
    const p = issuance()
    beneficiaries(fx, [eco(p.schema_id as string)])
    fx.node.vsMode = 'error'
    await fresh(fx)
    const b = await run(p)
    expect(b.budget).toBeNull()
    expect(b.unevaluated).toEqual(['BUDGET_EXCEEDED'])
    expect(b.reasons).toEqual([])
    expect(b.allowed).toBeNull()
  })

  it('a message that debits nothing never meets the budget', async () => {
    const id = budgeted()
    fx.node.budgets.get(id)!.remaining_spend = []
    await fresh(fx)
    const v = w.vs.get(id)
    const m = v.msg_types.includes(MSG.STORE) ? MSG.STORE : v.msg_types[0]
    const b = await run({ vs_id: id, msg_type: m, ...(m === MSG.REVOKE ? { digest: ZERO_DIGEST } : {}) })
    expect(b.reasons).not.toContain('BUDGET_EXCEEDED')
  })
})

describe('network fee and fee payer', () => {
  it.each([
    [1, '1'],
    [3, '1'],
    [4, '1'],
    [5, '2'],
    [7, '2'],
    [1000000, '250000'],
    [1000001, '250001'],
  ])('gas_limit %d: network_fee %s', async (gas, fee) => {
    expect(networkFee(BigInt(gas), w.gas.network_gas_price_native)).toBe(fee)
    const b = await run({ vs_id: '5', msg_type: MSG.STORE, gas_limit: gas })
    expect(b.network_fee).toEqual({ denom: 'uvna', amount: fee })
  })

  it('without gas_limit there is no network fee and no fee payer', async () => {
    const b = await run({ vs_id: '5', msg_type: MSG.STORE })
    expect(b.network_fee).toBeNull()
    expect(b.fee_payer).toBeNull()
  })

  it('the VS account pays when the transaction is not fee granted', async () => {
    const acct = w.vs.get('5').vs_account
    fx.node.setBalance(acct, { uvna: '4321' })
    const b = await run({ vs_id: '5', msg_type: MSG.STORE, gas_limit: 100 })
    expect(b.fee_payer).toEqual({
      address: acct,
      kind: 'VS_ACCOUNT',
      spendable_balance: { denom: 'uvna', amount: '4321' },
    })
  })

  it('FEE_PAYER_INSUFFICIENT_FUNDS: one uvna short, and exactly enough', async () => {
    const acct = w.vs.get('5').vs_account
    fx.node.setBalance(acct, { uvna: '24999' })
    const short = await run({ vs_id: '5', msg_type: MSG.STORE, gas_limit: 100000 })
    expect(short.reasons).toEqual(['FEE_PAYER_INSUFFICIENT_FUNDS'])
    fx.node.setBalance(acct, { uvna: '25000' })
    await fresh(fx)
    expect((await run({ vs_id: '5', msg_type: MSG.STORE, gas_limit: 100000 })).reasons).toEqual([])
  })

  it('the balance of the fee payer is unknown: unevaluated', async () => {
    const acct = w.vs.get('5').vs_account
    fx.node.bankMode.set(acct, 'error')
    const b = await run({ vs_id: '5', msg_type: MSG.STORE, gas_limit: 100000 })
    expect(b.fee_payer.spendable_balance).toBeNull()
    expect(b.unevaluated).toEqual(['FEE_PAYER_INSUFFICIENT_FUNDS'])
    expect(b.allowed).toBeNull()
  })

  it('fee_granted: the entry has no fee budget, so the corporation cannot pay: FEE_ALLOWANCE_EXHAUSTED', async () => {
    expect(w.vs.get('5').fee_spend_limit).toEqual([])
    const b = await run({ vs_id: '5', msg_type: MSG.STORE, fee_granted: true })
    expect(b.reasons).toEqual(['FEE_ALLOWANCE_EXHAUSTED'])
    const g = await run({ vs_id: '5', msg_type: MSG.STORE, fee_granted: true, gas_limit: 100000 })
    expect(g.reasons).toContain('FEE_ALLOWANCE_EXHAUSTED')
    expect(g.fee_payer).toMatchObject({ address: policyOf(w, corpOf('5')), kind: 'CORPORATION' })
  })

  it('without fee_granted neither fee grant code is given', async () => {
    const b = await run({ vs_id: '5', msg_type: MSG.STORE, gas_limit: 100000000 })
    expect(b.reasons).not.toContain('FEE_ALLOWANCE_EXHAUSTED')
    expect(b.reasons).not.toContain('GAS_LIMIT_EXCEEDED')
  })

  it('GAS_LIMIT_EXCEEDED: above the cap of the message, with fee_granted and gas_limit only', async () => {
    const cap = Number(w.gas.max_gas_per_msg_type.find((m: any) => m.msg_type_url === URL_OF[MSG.STORE]).max_gas)
    expect((await run({ vs_id: '5', msg_type: MSG.STORE, fee_granted: true, gas_limit: cap + 1 })).reasons).toContain(
      'GAS_LIMIT_EXCEEDED'
    )
    expect((await run({ vs_id: '5', msg_type: MSG.STORE, fee_granted: true, gas_limit: cap })).reasons).not.toContain(
      'GAS_LIMIT_EXCEEDED'
    )
    expect((await run({ vs_id: '5', msg_type: MSG.STORE, fee_granted: true })).reasons).not.toContain(
      'GAS_LIMIT_EXCEEDED'
    )
  })

  it('the cap is that of the message type: each of the six', async () => {
    const msgs: [string, P][] = [
      [MSG.ISS, ISS],
      [MSG.PRES, PRES],
      [MSG.STORE, { vs_id: '5', msg_type: MSG.STORE }],
      [MSG.REVOKE, { vs_id: '5', msg_type: MSG.REVOKE, digest: ZERO_DIGEST }],
      [MSG.TRIG, { vs_id: '47', msg_type: MSG.TRIG }],
      [MSG.VAL, { vs_id: '41', msg_type: MSG.VAL, id: E.applicant }],
    ]
    for (const [m, p] of msgs) {
      const cap = Number(w.gas.max_gas_per_msg_type.find((x: any) => x.msg_type_url === URL_OF[m]).max_gas)
      const over = await run({ ...p, fee_granted: true, gas_limit: cap + 1 })
      expect(over.reasons).toContain('GAS_LIMIT_EXCEEDED')
      const at = await run({ ...p, fee_granted: true, gas_limit: cap })
      expect(at.reasons).not.toContain('GAS_LIMIT_EXCEEDED')
    }
  })

  it('a corporation that pays the fee holds it back from the debit it must also cover', async () => {
    const p = { ...ISS, fee_granted: true, gas_limit: 1000000 }
    const ref = await run(p)
    const debit = BigInt(ref.fees.debit[0].amount)
    fx.node.setBalance(policyOf(w, corpOf(E.issuerVs)), { uvna: debit.toString() })
    await fresh(fx)
    expect((await run(p)).reasons).toContain('INSUFFICIENT_FUNDS')
    fx.node.setBalance(policyOf(w, corpOf(E.issuerVs)), { uvna: (debit + 250000n).toString() })
    await fresh(fx)
    expect((await run(p)).reasons).not.toContain('INSUFFICIENT_FUNDS')
    fx.node.setBalance(policyOf(w, corpOf(E.issuerVs)), { uvna: (debit + 249999n).toString() })
    await fresh(fx)
    expect((await run(p)).reasons).toContain('INSUFFICIENT_FUNDS')
  })
})

describe('funding', () => {
  it('INSUFFICIENT_FUNDS: one uvna short, and exactly enough', async () => {
    const acct = policyOf(w, corpOf(E.issuerVs))
    const ref = await run(ISS)
    const debit = BigInt(ref.fees.debit[0].amount)
    fx.node.setBalance(acct, { uvna: (debit - 1n).toString() })
    await fresh(fx)
    const short = await run(ISS)
    expect(short.reasons).toEqual(['INSUFFICIENT_FUNDS'])
    expect(short.funding_account).toMatchObject({
      address: acct,
      corporation_id: corpOf(E.issuerVs),
      kind: 'CORPORATION',
    })
    expect(short.funding_account.spendable_balance).toEqual([{ denom: 'uvna', amount: (debit - 1n).toString() }])
    fx.node.setBalance(acct, { uvna: debit.toString() })
    await fresh(fx)
    expect((await run(ISS)).reasons).toEqual([])
  })

  it('the balance of the funding account is unknown: INSUFFICIENT_FUNDS is unevaluated', async () => {
    const acct = policyOf(w, corpOf(E.issuerVs))
    fx.node.bankMode.set(acct, 'error')
    const b = await run(ISS)
    expect(b.funding_account.spendable_balance).toBeNull()
    expect(b.unevaluated).toEqual(['INSUFFICIENT_FUNDS'])
    expect(b.allowed).toBeNull()
  })

  describe('a sponsor', () => {
    const corp = '10'
    const sponsor = '12'
    const iss: P = { vs_id: '17', msg_type: MSG.ISS, schema_id: '3', issuer_vs_id: '17' }
    const sp = (remaining: any[] = [{ denom: 'uvna', amount: '50000000' }]) =>
      fx.node.sponsorships.set(`${sponsor}/${corp}`, {
        sponsor_corporation_id: sponsor,
        sponsored_corporation_id: corp,
        remaining_spend: remaining,
        expiration: null,
      })

    it('an active sponsorship that covers the message and the debit pays', async () => {
      expect(w.sponsorships.find((s: any) => s.sponsored_corporation_id === corp)).toMatchObject({ active: true })
      beneficiaries(fx, [w.ac.get('6')])
      sp()
      await fresh(fx)
      const b = await run(iss)
      expect(b.funding_account).toMatchObject({
        address: policyOf(w, sponsor),
        corporation_id: sponsor,
        kind: 'SPONSOR',
      })
      expect(b.funding_account.spendable_balance).toEqual([{ denom: 'uvna', amount: '1000000000000' }])
    })

    it('not when the sponsor cannot cover the debit', async () => {
      beneficiaries(fx, [w.ac.get('6')])
      sp()
      fx.node.setBalance(policyOf(w, sponsor), { uvna: '1' })
      await fresh(fx)
      const b = await run(iss)
      expect(b.funding_account).toMatchObject({ address: policyOf(w, corp), kind: 'CORPORATION' })
    })

    it('not when the remaining spend of the sponsorship cannot cover the debit', async () => {
      beneficiaries(fx, [w.ac.get('6')])
      sp([{ denom: 'uvna', amount: '1' }])
      await fresh(fx)
      expect((await run(iss)).funding_account.kind).toBe('CORPORATION')
      sp([{ denom: 'uatom', amount: '50000000' }])
      await fresh(fx)
      expect((await run(iss)).funding_account.kind).toBe('CORPORATION')
    })

    it('not when the sponsorship does not list the message type', async () => {
      beneficiaries(fx, [w.ac.get('6')])
      sp()
      await fresh(fx)
      const pres: P = { vs_id: '17', msg_type: MSG.PRES, schema_id: '3', verifier_vs_id: '17', issuer_vs_id: '17' }
      expect((await run(pres)).funding_account.kind).toBe('CORPORATION')
    })

    it('not before the sponsorship existed', async () => {
      beneficiaries(fx, [w.ac.get('6')])
      sp()
      await fresh(fx)
      const exists = async (h: number): Promise<boolean> =>
        (
          await getAt(
            fx,
            `/v5/delegation/sponsorship?sponsor_corporation_id=${sponsor}&sponsored_corporation_id=${corp}`,
            h
          )
        ).status === 200
      let lo = 1
      let hi = last
      while (lo < hi) {
        const mid = Math.floor((lo + hi) / 2)
        if (await exists(mid)) hi = mid
        else lo = mid + 1
      }
      const earlier = lo - 1
      const b = await run(iss, earlier)
      expect(b.funding_account.kind).toBe('CORPORATION')
    })
  })
})

describe('FIAT and NO_EXCHANGE_RATE', () => {
  it('a FIAT schema debits in uvna only', async () => {
    beneficiaries(fx, [w.ac.get('5')])
    const b = await run({ vs_id: '17', msg_type: MSG.ISS, schema_id: '2', issuer_vs_id: '17' })
    expect(b.fees).toMatchObject({ pricing_asset_type: 'FIAT', pricing_asset: 'USD' })
    expect(b.fees.debit.every((c: any) => c.denom === 'uvna')).toBe(true)
  })

  it('the rate of the fiat is enabled at the last block: no NO_EXCHANGE_RATE', async () => {
    beneficiaries(fx, [w.ac.get('5')])
    const b = await run({ vs_id: '17', msg_type: MSG.ISS, schema_id: '2', issuer_vs_id: '17' })
    expect(b.reasons).not.toContain('NO_EXCHANGE_RATE')
    expect(b.fees.debit).not.toBeNull()
  })

  it('a beneficiary fee of 0 under a foreign pricing needs no rate', async () => {
    beneficiaries(fx, [])
    const b = await run({ vs_id: '17', msg_type: MSG.ISS, schema_id: '2', issuer_vs_id: '17' })
    expect(b.reasons).not.toContain('NO_EXCHANGE_RATE')
  })
})
