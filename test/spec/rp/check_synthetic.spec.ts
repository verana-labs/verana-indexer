// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-VS-QRY-6 Check VS Account Message: the cases no recording holds. The state of recording m6 is changed row by row
// (and put back after each case) and the answer is the one the specification text gives; L is a line of the
// specification, V a line of the VPR text it refers to. Every case reads one block before the last, so the entry states
// come from the stored versions.
import { beneficiaries, check, checkOk, E, MSG, ORDER, type P, policyOf, URL_OF, type World, world } from './_check'
import { close, type Fx, fresh, M6_FILES, open } from './_fixture'
import { FAR, json, Seeds, sqlOf } from './_sql'

jest.setTimeout(900_000)

let fx: Fx
let w: World
let seeds: Seeds
let H = 0
const ECO = '7'
let ECOSYSTEM = ''
let CTRL = ''
const ISSUER_VS = E.issuerVs
const ISSUER_ACC = E.issuerAcc
const SCHEMA = E.schema
const ISSUER_CORP = '16'
const VERIFIER_VS = E.verifierVs
const VERIFIER_CORP = '18'
const PAST = '1'
const SCALE = 10n ** 18n

const ISS: P = { vs_id: ISSUER_VS, msg_type: MSG.ISS, schema_id: SCHEMA, issuer_accreditation_id: ISSUER_ACC }
const PRES: P = {
  vs_id: VERIFIER_VS,
  msg_type: MSG.PRES,
  schema_id: SCHEMA,
  verifier_accreditation_id: E.verifierAcc,
  issuer_accreditation_id: ISSUER_ACC,
}

const run = async (p: P): Promise<any> => {
  await fresh(fx)
  const b = await checkOk(fx, p, H)
  const at = (l: string[]) => l.map((c) => ORDER.indexOf(c))
  for (const list of [b.reasons, b.unevaluated]) {
    expect(new Set(list).size).toBe(list.length)
    expect(at(list)).toEqual([...at(list)].sort((a, c) => a - c))
  }
  expect(b.allowed).toBe(b.reasons.length > 0 ? false : b.unevaluated.length > 0 ? null : true)
  return b
}

const corpOf = (vs: string): string => w.vs.get(vs).corporation_id
const policy = (corp: string): string => policyOf(w, corp)

beforeAll(async () => {
  fx = await open('chks', M6_FILES)
  w = await world(fx)
  H = Number(w.gas.block_height) - 1
  seeds = new Seeds(sqlOf(fx.db), H)
  ECOSYSTEM = String(w.schemas.get(SCHEMA).ecosystem_id)
  const owner = await seeds
    .db('ecosystem_v as e')
    .join('verifiable_service_v as s', 's.entry_id', 'e.vs_id')
    .where('e.entry_id', ECOSYSTEM)
    .whereNull('e.valid_to')
    .whereNull('s.valid_to')
    .first('s.corporation_id')
  CTRL = String(owner.corporation_id)
})
afterAll(async () => {
  await seeds?.db.destroy()
  await close(fx)
})

beforeEach(async () => {
  fx.node.reset()
  for (const c of w.corps.values()) fx.node.setBalance(c.policy_address, { uvna: '1000000000000' })
  for (const v of w.vs.values()) if (v.vs_account) fx.node.setBalance(v.vs_account, { uvna: '1000000000000' })
  beneficiaries(fx, [w.ac.get(ECO)])
  // the node holds the whole budget of each entry that has a spend limit
  for (const v of w.vs.values())
    if (v.spend_limit.length > 0)
      fx.node.budgets.set(v.id, {
        vs_id: v.id,
        spend_limit: v.spend_limit,
        remaining_spend: v.spend_limit,
        expiration: null,
      })
})
afterEach(async () => {
  await seeds.reset()
})

const entry = (id: string) => ({ entry_id: id, valid_to: null })

// An entry whose window has ended at T
const expire = (id: string) => seeds.patch('accreditation_v', entry(id), { effective_until: PAST })

// A deposit of the participation or of the corporation with an unrepaid slash
const slashParticipation = (vs: string, schema: string, role: string, ids: string, extra = {}) =>
  seeds.upsert(
    'participation_trust_deposit_v',
    { vs_id: vs, schema_id: schema, role },
    { unrepaid_slash: '5', ...extra },
    `9${vs}${schema}${role === 'ISSUER' ? 1 : 2}`,
    { tu: '0', fiat_cost: '0', unrepaid_fiat: '0', slash_count: 1, excluded: false, accreditation_ids: ids }
  )
const slashCorporation = (corp: string, extra: Record<string, unknown> = {}) =>
  seeds.upsert('trust_deposit_v', { entry_id: corp }, { unrepaid_slash: '5', ...extra }, corp, {
    corporation_id: corp,
    tu: '0',
    fiat_cost: '0',
    unrepaid_fiat: '0',
    slash_count: 1,
    excluded: false,
  })
const bar = (ecosystem: string, corp: string, extra = {}) =>
  seeds.insert(
    'ecosystem_bar_v',
    {
      entry_id: `9${ecosystem}${corp}`,
      valid_from: '1',
      ecosystem_id: ecosystem,
      corporation_id: corp,
      participations: '[]',
      ...extra,
    },
    ['entry_id', 'valid_from']
  )

describe('the control: the cases below start from an issuance that passes', () => {
  it('a plain issuance one block before the last is allowed', async () => {
    const b = await run(ISS)
    expect(b.reasons).toEqual([])
    expect(b.unevaluated).toEqual([])
    expect(b.allowed).toBe(true)
  })
})

describe('NGF_BLOCKED (L1854): ngf_ok(co) fails, GF-CHECK-1 (L440 ngf_ok: the version in force accepted, or T before the deadline)', () => {
  const network = () => seeds.db('network_governance_v').whereNull('valid_to').first()

  it('the corporation has not accepted the version in force and the deadline has passed', async () => {
    expect(await network()).toBeDefined()
    await seeds.patch('corporation_v', entry(ISSUER_CORP), { accepted_ngf_version: 0 })
    await seeds.patch('network_governance_v', { valid_to: null }, { ngf_acceptance_deadline: PAST })
    expect((await run(ISS)).reasons).toEqual(['NGF_BLOCKED'])
  })

  it('every message is refused by it, not only the exchanges', async () => {
    await seeds.patch('corporation_v', entry(ISSUER_CORP), { accepted_ngf_version: 0 })
    await seeds.patch('network_governance_v', { valid_to: null }, { ngf_acceptance_deadline: PAST })
    expect((await run({ vs_id: ISSUER_VS, msg_type: MSG.STORE })).reasons).toEqual(['NGF_BLOCKED'])
  })

  it('a deadline that is still ahead leaves the corporation in its grace period', async () => {
    await seeds.patch('corporation_v', entry(ISSUER_CORP), { accepted_ngf_version: 0 })
    await seeds.patch('network_governance_v', { valid_to: null }, { ngf_acceptance_deadline: FAR })
    expect((await run(ISS)).reasons).toEqual([])
  })

  it('no deadline and an older version is blocked', async () => {
    await seeds.patch('corporation_v', entry(ISSUER_CORP), { accepted_ngf_version: 0 })
    await seeds.patch('network_governance_v', { valid_to: null }, { ngf_acceptance_deadline: null })
    expect((await run(ISS)).reasons).toEqual(['NGF_BLOCKED'])
  })
})

describe('EGF_REQUIRED (L1855): GF-CHECK-3 for (ecosystem, co) fails (L2464-2466: accepted, or in grace, or the controller)', () => {
  const acceptance = () => ({ ecosystem_id: ECOSYSTEM, corporation_id: ISSUER_CORP, valid_to: null })
  const deadlines = async (value: string | null) => {
    await seeds.patch('ecosystem_v', entry(ECOSYSTEM), { acceptance_deadline: value })
    await seeds.patch(
      'governance_framework_version_v',
      { ecosystem_id: ECOSYSTEM, valid_to: null },
      { acceptance_deadline: value }
    )
  }

  it('an acceptance of an older version, with no deadline ahead, fails', async () => {
    await seeds.patch('ecosystem_acceptance_v', acceptance(), { version: 0 })
    await deadlines(PAST)
    expect((await run(ISS)).reasons).toEqual(['EGF_REQUIRED'])
  })

  it('an acceptance of an older version inside the grace period of the activation passes', async () => {
    await seeds.patch('ecosystem_acceptance_v', acceptance(), { version: 0 })
    await deadlines(FAR)
    expect((await run(ISS)).reasons).toEqual([])
  })

  it('no acceptance at all fails even with a deadline ahead: the grace period needs an acceptance (step 4)', async () => {
    await seeds.patch('ecosystem_acceptance_v', acceptance(), { corporation_id: '999999' })
    await deadlines(FAR)
    expect((await run(ISS)).reasons).toEqual(['EGF_REQUIRED'])
  })

  it('the controller of the ecosystem accepts nothing and passes', async () => {
    await seeds.patch('ecosystem_acceptance_v', acceptance(), { version: 0 })
    await deadlines(PAST)
    expect((await run(ISS)).reasons).toEqual(['EGF_REQUIRED'])
    const owner = await seeds.db('ecosystem_v').where(entry(ECOSYSTEM)).first('vs_id')
    await seeds.patch('verifiable_service_v', entry(String(owner.vs_id)), { corporation_id: ISSUER_CORP })
    expect((await run(ISS)).reasons).toEqual([])
  })

  it('not evaluated for Store, which names no ecosystem', async () => {
    await seeds.patch('ecosystem_acceptance_v', acceptance(), { corporation_id: '999999' })
    await deadlines(PAST)
    expect((await run({ vs_id: ISSUER_VS, msg_type: MSG.STORE })).reasons).toEqual([])
  })
})

describe('BARRED_IN_ECOSYSTEM (L1856): an EcosystemBar (ecosystem, co) is live, the controller excepted (L2467-2468)', () => {
  it('a live bar refuses Issuance and Presentation, and the entry stays active (L1082)', async () => {
    await bar(ECOSYSTEM, ISSUER_CORP)
    expect((await run(ISS)).reasons).toEqual(['BARRED_IN_ECOSYSTEM'])
    await bar(ECOSYSTEM, VERIFIER_CORP)
    expect((await run(PRES)).reasons).toContain('BARRED_IN_ECOSYSTEM')
    expect((await run(PRES)).reasons).not.toContain('NO_ACCREDITATION')
  })

  it('a deleted bar does not refuse', async () => {
    await bar(ECOSYSTEM, ISSUER_CORP, { deleted: true, end_reason: 'CLEARED' })
    expect((await run(ISS)).reasons).toEqual([])
  })

  it('the bar of another ecosystem or corporation does not refuse', async () => {
    await bar('99', ISSUER_CORP)
    await bar(ECOSYSTEM, '99')
    expect((await run(ISS)).reasons).toEqual([])
  })

  it('Store is not refused by it (Messages: Issuance, Presentation, Validation)', async () => {
    await bar(ECOSYSTEM, ISSUER_CORP)
    expect((await run({ vs_id: ISSUER_VS, msg_type: MSG.STORE })).reasons).toEqual([])
  })

  it('the controller is exempt from the bar of its own ecosystem', async () => {
    await bar(ECOSYSTEM, CTRL)
    await seeds.patch('accreditation_v', entry(E.applicant), {
      effective_from: null,
      effective_until: null,
      onboarding_state: 'PENDING',
    })
    const b = await run({ vs_id: E.validatorVs, msg_type: MSG.VAL, id: E.applicant })
    expect(b.reasons).not.toContain('BARRED_IN_ECOSYSTEM')
  })
})

describe('PARTICIPATION_BARRED and CORPORATION_BARRED (L1857-1858): the bars of the paying participation and of co', () => {
  it('an unrepaid slash of the participation, the entry window open: PARTICIPATION_BARRED, not NO_ACCREDITATION', async () => {
    await slashParticipation(ISSUER_VS, SCHEMA, 'ISSUER', '{8}')
    expect((await run(ISS)).reasons).toEqual(['PARTICIPATION_BARRED'])
  })

  it('an exclusion of the participation gives the same code', async () => {
    await slashParticipation(ISSUER_VS, SCHEMA, 'ISSUER', '{8}', { unrepaid_slash: '0', excluded: true })
    expect((await run(ISS)).reasons).toEqual(['PARTICIPATION_BARRED'])
  })

  it('an unrepaid slash or an exclusion of the trust deposit of co: CORPORATION_BARRED', async () => {
    await slashCorporation(ISSUER_CORP)
    expect((await run(ISS)).reasons).toEqual(['CORPORATION_BARRED'])
  })

  it('an exclusion of the trust deposit of co', async () => {
    await slashCorporation(ISSUER_CORP, { unrepaid_slash: '0', excluded: true })
    expect((await run(ISS)).reasons).toEqual(['CORPORATION_BARRED'])
  })

  it('both bars give both codes, in the order of the table', async () => {
    await slashParticipation(ISSUER_VS, SCHEMA, 'ISSUER', '{8}')
    await slashCorporation(ISSUER_CORP)
    expect((await run(ISS)).reasons).toEqual(['PARTICIPATION_BARRED', 'CORPORATION_BARRED'])
  })

  it('a repaid slash bars nothing', async () => {
    await slashParticipation(ISSUER_VS, SCHEMA, 'ISSUER', '{8}', { unrepaid_slash: '0' })
    await slashCorporation(ISSUER_CORP, { unrepaid_slash: '0' })
    expect((await run(ISS)).reasons).toEqual([])
  })

  it('the entry window is not open: only NO_ACCREDITATION, the bars are not coded', async () => {
    await slashParticipation(ISSUER_VS, SCHEMA, 'ISSUER', '{8}')
    await slashCorporation(ISSUER_CORP)
    await expire(ISSUER_ACC)
    expect((await run(ISS)).reasons).toEqual(['NO_ACCREDITATION'])
  })

  it('a Presentation reports the bars of the VERIFIER participation', async () => {
    await slashParticipation(VERIFIER_VS, SCHEMA, 'VERIFIER', '{10}')
    expect((await run(PRES)).reasons).toContain('PARTICIPATION_BARRED')
    expect((await run(PRES)).reasons).not.toContain('NO_ACCREDITATION')
  })
})

describe('Validation (L1859-1861): WRONG_STATE, VALIDATOR_NOT_ACTIVE, COUNTERPARTY_BARRED, with the applicant pending', () => {
  const val: P = { vs_id: E.validatorVs, msg_type: MSG.VAL, id: E.applicant }
  const pending = () =>
    seeds.patch('accreditation_v', entry(E.applicant), {
      effective_from: null,
      effective_until: null,
      onboarding_state: 'PENDING',
    })

  it('control: a pending applicant, an active validator and no bar: only the account refusal remains', async () => {
    await pending()
    const b = await run(val)
    expect(b.reasons).toEqual(['VS_ACCOUNT_NOT_AUTHORIZED'])
    expect(b.fees).toBeNull()
    expect(b.transaction_required).toBe(true)
  })

  it('the validator entry is not active: VALIDATOR_NOT_ACTIVE, before the account refusal', async () => {
    await pending()
    await expire('7')
    expect((await run(val)).reasons).toEqual(['VALIDATOR_NOT_ACTIVE', 'VS_ACCOUNT_NOT_AUTHORIZED'])
  })

  it('a slashed participation of the applicant: COUNTERPARTY_BARRED', async () => {
    await pending()
    await slashParticipation(VERIFIER_VS, SCHEMA, 'VERIFIER', '{10}')
    expect((await run(val)).reasons).toEqual(['COUNTERPARTY_BARRED', 'VS_ACCOUNT_NOT_AUTHORIZED'])
  })

  it('a slashed trust deposit of the owner of the applicant: COUNTERPARTY_BARRED', async () => {
    await pending()
    await slashCorporation(VERIFIER_CORP)
    expect((await run(val)).reasons).toEqual(['COUNTERPARTY_BARRED', 'VS_ACCOUNT_NOT_AUTHORIZED'])
  })

  it('an ecosystem bar of the owner of the applicant: COUNTERPARTY_BARRED (o_clear needs bar_ok(O))', async () => {
    await pending()
    await bar(ECOSYSTEM, VERIFIER_CORP)
    expect((await run(val)).reasons).toEqual(['COUNTERPARTY_BARRED', 'VS_ACCOUNT_NOT_AUTHORIZED'])
  })

  it('both at once, in the order of the table', async () => {
    await pending()
    await expire('7')
    await slashCorporation(VERIFIER_CORP)
    expect((await run(val)).reasons).toEqual([
      'VALIDATOR_NOT_ACTIVE',
      'COUNTERPARTY_BARRED',
      'VS_ACCOUNT_NOT_AUTHORIZED',
    ])
  })

  it('a validated applicant is WRONG_STATE, and the other codes of the checks are still given (L1865)', async () => {
    await slashCorporation(VERIFIER_CORP)
    await expire('7')
    expect((await run(val)).reasons).toEqual([
      'WRONG_STATE',
      'VALIDATOR_NOT_ACTIVE',
      'COUNTERPARTY_BARRED',
      'VS_ACCOUNT_NOT_AUTHORIZED',
    ])
  })

  it('a validated applicant with no bar and an active validator is WRONG_STATE alone', async () => {
    expect((await run(val)).reasons).toEqual(['WRONG_STATE', 'VS_ACCOUNT_NOT_AUTHORIZED'])
  })
})

describe('Trigger (L1862): Path 1 and Path 3', () => {
  const trig = (vs: string, id: string): P => ({ vs_id: vs, msg_type: MSG.TRIG, id })

  it('Path 1: the entry id is an entry of vs_id and active', async () => {
    expect((await run(trig(VERIFIER_VS, E.verifierAcc))).reasons).not.toContain('NO_ACCREDITATION')
  })

  it('Path 3: an entry above it, of vs_id, is active', async () => {
    expect((await run(trig(E.validatorVs, E.verifierAcc))).reasons).not.toContain('NO_ACCREDITATION')
  })

  it('Path 3 finds no entry of vs_id above: NO_ACCREDITATION, before the account refusal', async () => {
    expect((await run(trig(ISSUER_VS, E.verifierAcc))).reasons).toEqual([
      'NO_ACCREDITATION',
      'VS_ACCOUNT_NOT_AUTHORIZED',
    ])
  })

  it('Path 3 with the entry of vs_id above no longer active', async () => {
    await expire('7')
    expect((await run(trig(E.validatorVs, E.verifierAcc))).reasons).toContain('NO_ACCREDITATION')
  })

  it('an entry id that is not active, on Path 1', async () => {
    await expire(E.verifierAcc)
    expect((await run(trig(VERIFIER_VS, E.verifierAcc))).reasons).toContain('NO_ACCREDITATION')
  })

  it('a deleted entry id names no live entry: 404 (L1887)', async () => {
    await seeds.patch('accreditation_v', entry(E.verifierAcc), { deleted: true, end_reason: 'REVOKED' })
    await fresh(fx)
    expect((await check(fx, trig(VERIFIER_VS, E.verifierAcc), H)).status).toBe(404)
  })
})

describe('deleted entries named by a reference (L1887): 400 when they belong to another vs_id, else evaluated', () => {
  it('a deleted entry of another service is 400, as a live one is', async () => {
    await seeds.patch('accreditation_v', entry('9'), { deleted: true, end_reason: 'REVOKED' })
    await fresh(fx)
    const res = await check(fx, { ...ISS, issuer_accreditation_id: '9' }, H)
    expect(res.status).toBe(400)
  })

  it('a deleted entry of vs_id is NO_ACCREDITATION', async () => {
    await seeds.patch('accreditation_v', entry(ISSUER_ACC), { deleted: true, end_reason: 'REVOKED' })
    const b = await run(ISS)
    expect(b.reasons).toEqual(['NO_ACCREDITATION'])
  })

  it('a deleted entry named as the Revoke context of another service is 400', async () => {
    await seeds.patch('accreditation_v', entry('9'), { deleted: true, end_reason: 'REVOKED' })
    await fresh(fx)
    const res = await check(
      fx,
      { vs_id: ISSUER_VS, msg_type: MSG.REVOKE, digest: 'A'.repeat(64), accreditation_id: '9' },
      H
    )
    expect(res.status).toBe(400)
  })
})

describe('Revoke with accreditation_id (L1862, V: authority_set of MOD-DI-MSG-2-2)', () => {
  const DIGEST = 'Q'.repeat(64)
  const revoke = (vs: string, acc: string): P => ({
    vs_id: vs,
    msg_type: MSG.REVOKE,
    digest: DIGEST,
    accreditation_id: acc,
  })

  beforeEach(async () => {
    await seeds.insert(
      'digest_v',
      {
        entry_id: '990001',
        valid_from: '1',
        digest: DIGEST,
        vs_id: ISSUER_VS,
        schema_id: SCHEMA,
        created: '1',
        source: 'STORE_DIGEST',
        created_height: '1',
      },
      ['entry_id', 'valid_from']
    )
    await seeds.upsert(
      'participation_trust_deposit_v',
      { vs_id: ISSUER_VS, schema_id: SCHEMA, role: 'ISSUER' },
      { accreditation_ids: '{8}', unrepaid_slash: '0', excluded: false },
      `9${ISSUER_VS}${SCHEMA}1`,
      { tu: '0', fiat_cost: '0', unrepaid_fiat: '0', slash_count: 0 }
    )
  })

  it('an entry listed by the participation of the digest is in the authority set', async () => {
    expect((await run(revoke(ISSUER_VS, ISSUER_ACC))).reasons).toEqual([])
  })

  it('an entry the participation does not list is not: NO_ACCREDITATION', async () => {
    await seeds.patch(
      'participation_trust_deposit_v',
      { vs_id: ISSUER_VS, schema_id: SCHEMA, role: 'ISSUER', valid_to: null },
      { accreditation_ids: '{}' }
    )
    expect((await run(revoke(ISSUER_VS, ISSUER_ACC))).reasons).toEqual(['NO_ACCREDITATION'])
  })

  it('an ancestor reached by validator_accreditation_id is', async () => {
    expect((await run(revoke(E.validatorVs, '7'))).reasons).toEqual([])
  })

  it('an ancestor that is no longer active is not', async () => {
    await expire('7')
    expect((await run(revoke(E.validatorVs, '7'))).reasons).toEqual(['NO_ACCREDITATION'])
  })

  it('a slashed participation confers no authority', async () => {
    await seeds.patch(
      'participation_trust_deposit_v',
      { vs_id: ISSUER_VS, schema_id: SCHEMA, role: 'ISSUER', valid_to: null },
      { unrepaid_slash: '5' }
    )
    expect((await run(revoke(ISSUER_VS, ISSUER_ACC))).reasons).toEqual(['NO_ACCREDITATION'])
  })

  it('a pending entry confers nothing', async () => {
    await seeds.patch('accreditation_v', entry(ISSUER_ACC), { effective_from: null })
    expect((await run(revoke(ISSUER_VS, ISSUER_ACC))).reasons).toEqual(['NO_ACCREDITATION'])
  })

  it('an expired digest is not live: DIGEST_NOT_FOUND, and no check of the authority', async () => {
    await seeds.patch('digest_v', { entry_id: '990001', valid_to: null }, { expires: PAST })
    const b = await run(revoke(ISSUER_VS, ISSUER_ACC))
    expect(b.reasons).toContain('DIGEST_NOT_FOUND')
  })

  it('a revoked digest still exists (L1872: only none or expired is not found)', async () => {
    await seeds.patch('digest_v', { entry_id: '990001', valid_to: null }, { revoked: '2', revoked_height: '2' })
    expect((await run(revoke(ISSUER_VS, ISSUER_ACC))).reasons).not.toContain('DIGEST_NOT_FOUND')
  })
})

describe('fees with discounts (L1805-1807, V MOD-AC-MSG-17-3 and 17-4: each share rounded down)', () => {
  const FEES = ['1000003', '200007']
  const D = '0.123456789012345678'
  const rows = (field: 'issuance_fees' | 'verification_fees') => [
    { ...w.ac.get(ECO), [field]: FEES[0] },
    { ...w.ac.get(ISSUER_ACC), [field]: FEES[1] },
  ]
  const rate = (name: string): bigint => {
    const [i, f = ''] = String(w.params[name]).split('.')
    return BigInt(i) * SCALE + BigInt(f.padEnd(18, '0').slice(0, 18))
  }
  const dec = (v: bigint): string => `${v / SCALE}.${(v % SCALE).toString().padStart(18, '0')}`
  const scaledOf = (s: string): bigint => rate0(s)
  const rate0 = (s: string): bigint => {
    const [i, f = ''] = s.split('.')
    return BigInt(i) * SCALE + BigInt(f.padEnd(18, '0').slice(0, 18))
  }

  // trust_fees (the sum of fee x (1 - d)) and the debit: each share rounded down
  function expected(discount: string, vua: bigint | null) {
    const keep = SCALE - scaledOf(discount)
    const deposit = rate('trust_deposit_rate')
    let trust = 0n
    let debit = 0n
    for (const f of FEES) {
      const fee = (BigInt(f) * keep) / SCALE
      trust += fee * SCALE
      debit += fee + (fee * deposit) / SCALE
      if (vua !== null) debit += (fee * vua) / SCALE
    }
    return { trust: dec(trust), debit: debit.toString() }
  }

  it('Issuance: the discount of the issuer entry applies to every beneficiary fee', async () => {
    await seeds.patch('accreditation_v', entry(ISSUER_ACC), { issuance_fee_discount: D })
    beneficiaries(fx, rows('issuance_fees'))
    const b = await run(ISS)
    const want = expected(D, null)
    expect(b.fees).toEqual({
      trust_fees: want.trust,
      pricing_asset_type: 'COIN',
      pricing_asset: 'uvna',
      debit: [{ denom: 'uvna', amount: want.debit }],
    })
    expect(b.reasons).toEqual([])
  })

  it('Presentation: the discount of the verifier entry, not the issuer one', async () => {
    await seeds.patch('accreditation_v', entry(E.verifierAcc), { verification_fee_discount: D })
    await seeds.patch('accreditation_v', entry(ISSUER_ACC), {
      issuance_fee_discount: '0.5',
      verification_fee_discount: '0.9',
    })
    beneficiaries(fx, rows('verification_fees'))
    const b = await run({ ...PRES, anchored: true })
    const want = expected(D, null)
    expect(b.fees).toMatchObject({ trust_fees: want.trust, debit: [{ denom: 'uvna', amount: want.debit }] })
  })

  it('the discount 1 leaves nothing to pay', async () => {
    await seeds.patch('accreditation_v', entry(ISSUER_ACC), { issuance_fee_discount: '1' })
    beneficiaries(fx, rows('issuance_fees'))
    const b = await run(ISS)
    expect(b.fees).toMatchObject({ trust_fees: '0.000000000000000000', debit: [] })
  })

  it('the Verifiable User Agent reward is each share x min(entry rate, global rate), rounded down', async () => {
    const vua = '2'
    const global = rate('vua_reward_rate')
    for (const own of ['0.000000000000000001', '0.01', '0.9999']) {
      await seeds.patch('accreditation_v', entry(vua), { vua_reward_rate: own })
      beneficiaries(fx, rows('issuance_fees'))
      const entryRate = rate0(own)
      const use = entryRate < global ? entryRate : global
      const b = await run({ ...ISS, vua_issuer_accreditation_id: vua })
      expect(b.fees.debit).toEqual([{ denom: 'uvna', amount: expected('0', use).debit }])
    }
  })

  it('the reward is the global rate when the entry sets none, and 0 when the entry is barred', async () => {
    const vua = '2'
    await seeds.patch('accreditation_v', entry(vua), { vua_reward_rate: null })
    beneficiaries(fx, rows('issuance_fees'))
    const open = await run({ ...ISS, vua_issuer_accreditation_id: vua })
    expect(open.fees.debit).toEqual([{ denom: 'uvna', amount: expected('0', rate('vua_reward_rate')).debit }])
    await slashParticipation('10', '1', 'ISSUER', '{2}')
    const barred = await run({ ...ISS, vua_issuer_accreditation_id: vua })
    expect(barred.fees.debit).toEqual([{ denom: 'uvna', amount: expected('0', null).debit }])
  })
})

describe('NO_EXCHANGE_RATE (L1869) and the budget of a finished cycle (L1864, L1426)', () => {
  const FIAT_ISS: P = { vs_id: '17', msg_type: MSG.ISS, schema_id: '2', issuer_vs_id: '17' }

  it('control: the rate of the fiat is enabled, the debit is known', async () => {
    beneficiaries(fx, [w.ac.get('5')])
    const b = await run(FIAT_ISS)
    expect(b.reasons).toEqual([])
    expect(b.fees.debit).not.toBeNull()
  })

  it('a conversion that finds no rate: NO_EXCHANGE_RATE, debit null, BUDGET_EXCEEDED and INSUFFICIENT_FUNDS not evaluated', async () => {
    beneficiaries(fx, [w.ac.get('5')])
    await seeds.patch(
      'exchange_rate_v',
      { base_asset_type: 'FIAT', base_asset: 'USD', valid_to: null },
      { state: false }
    )
    const b = await run(FIAT_ISS)
    expect(b.reasons).toEqual(['NO_EXCHANGE_RATE'])
    expect(b.unevaluated).toEqual(['BUDGET_EXCEEDED', 'INSUFFICIENT_FUNDS'])
    expect(b.allowed).toBe(false)
    expect(b.fees.debit).toBeNull()
    expect(b.funding_account).toMatchObject({
      address: policy(corpOf('17')),
      corporation_id: corpOf('17'),
      kind: 'CORPORATION',
    })
  })

  it('an expired rate is no rate', async () => {
    beneficiaries(fx, [w.ac.get('5')])
    await seeds.patch(
      'exchange_rate_v',
      { base_asset_type: 'FIAT', base_asset: 'USD', valid_to: null },
      { expires: PAST }
    )
    expect((await run(FIAT_ISS)).reasons).toEqual(['NO_EXCHANGE_RATE'])
  })

  it('no beneficiary fee under a foreign pricing needs no rate', async () => {
    beneficiaries(fx, [])
    await seeds.patch(
      'exchange_rate_v',
      { base_asset_type: 'FIAT', base_asset: 'USD', valid_to: null },
      { state: false }
    )
    expect((await run(FIAT_ISS)).reasons).not.toContain('NO_EXCHANGE_RATE')
  })

  describe('the genesis exchange rate disabled: a message that mints trust units has no rate', () => {
    const disableXrg = async () => {
      const params = await seeds.db('module_params_td_v').whereNull('valid_to').first('main_fiat_currency')
      await seeds.patch(
        'exchange_rate_v',
        {
          base_asset_type: 'FIAT',
          base_asset: params.main_fiat_currency,
          quote_asset_type: 'COIN',
          quote_asset: 'uvna',
        },
        { state: false }
      )
    }

    it('Issuance with a deposit-bound amount above 0: NO_EXCHANGE_RATE, the debit stays known under native pricing', async () => {
      await disableXrg()
      const b = await run(ISS)
      expect(b.reasons).toEqual(['NO_EXCHANGE_RATE'])
      expect(b.fees.debit).not.toBeNull()
      expect(b.unevaluated).toEqual([])
    })

    it('no fee, so no deposit-bound amount: no code', async () => {
      await disableXrg()
      beneficiaries(fx, [])
      expect((await run(ISS)).reasons).toEqual([])
    })

    it('Validation whose escrow mints', async () => {
      await disableXrg()
      await seeds.patch('accreditation_v', entry(E.applicant), {
        effective_from: null,
        effective_until: null,
        onboarding_state: 'PENDING',
        onboarding_fees: '100',
        onboarding_deposit: '100',
      })
      const b = await run({ vs_id: E.validatorVs, msg_type: MSG.VAL, id: E.applicant })
      expect(b.reasons).toEqual(['VS_ACCOUNT_NOT_AUTHORIZED', 'NO_EXCHANGE_RATE'])
    })
  })

  describe('a budget whose cycle has finished', () => {
    // the node shows the reset value (L1426): the remaining spend is the whole spend limit
    const limit = (amount: string) => [{ denom: 'uvna', amount }]
    const cycle = (amount: string) => {
      fx.node.budgets.set(ISSUER_VS, {
        vs_id: ISSUER_VS,
        spend_limit: limit(amount),
        remaining_spend: limit(amount),
        expiration: '2000-01-01T00:00:00Z',
      })
    }

    it('is read as reset: a debit within the limit passes', async () => {
      await seeds.patch('verifiable_service_v', entry(ISSUER_VS), {
        spend_limit: json(limit('2000000')),
        period: '3600000000000',
      })
      cycle('2000000')
      beneficiaries(fx, [w.ac.get(ECO), w.ac.get(ISSUER_ACC)])
      const ref = await run(ISS)
      const debit = BigInt(ref.fees.debit[0].amount)
      expect(ref.reasons).toEqual([])
      cycle(debit.toString())
      expect((await run(ISS)).reasons).toEqual([])
    })

    it('a debit above the whole limit is BUDGET_EXCEEDED however old the cycle', async () => {
      beneficiaries(fx, [w.ac.get(ECO), w.ac.get(ISSUER_ACC)])
      const ref = await run(ISS)
      const debit = BigInt(ref.fees.debit[0].amount)
      await seeds.patch('verifiable_service_v', entry(ISSUER_VS), {
        spend_limit: json(limit((debit - 1n).toString())),
        period: '3600000000000',
      })
      cycle((debit - 1n).toString())
      const b = await run(ISS)
      expect(b.reasons).toEqual(['BUDGET_EXCEEDED'])
      expect(b.budget).toMatchObject({ vs_id: ISSUER_VS, expiration: '2000-01-01T00:00:00Z' })
    })
  })
})

describe('the fee allowance and the fee payer (L1811, L1865, L3824-3828)', () => {
  const FEE = 25000n
  const GAS = 100000
  const BASIC = '/cosmos.feegrant.v1beta1.BasicAllowance'
  const PERIODIC = '/cosmos.feegrant.v1beta1.PeriodicAllowance'
  const ALLOWED = '/cosmos.feegrant.v1beta1.AllowedMsgAllowance'
  const coins = (a: bigint | string) => [{ denom: 'uvna', amount: String(a) }]
  const grantee = () => String(w.vs.get(ISSUER_VS).vs_account).toLowerCase()
  const paid: P = { vs_id: ISSUER_VS, msg_type: MSG.STORE, fee_granted: true, gas_limit: GAS }

  // the VS account grant of the corporation: the entry's fee budget, the row, the slot and the node allowance
  async function grant(inner: any | null, present = true) {
    await seeds.patch('verifiable_service_v', entry(ISSUER_VS), { fee_spend_limit: json(coins('10000000')) })
    await seeds.insert(
      'fee_grant_v',
      {
        entry_id: '990010',
        valid_from: '1',
        kind: 'VS_ACCOUNT',
        grantor_corporation_id: ISSUER_CORP,
        grantee: grantee(),
        msg_types: '{}',
        spend_limit: json(coins('10000000')),
        granted_at: '1',
        granted_height: '1',
      },
      ['entry_id', 'valid_from']
    )
    if (present)
      await seeds.insert(
        'feegrant_slot',
        {
          granter: policy(ISSUER_CORP).toLowerCase(),
          grantee: grantee(),
          valid_from: '1',
          valid_to: null,
          expires_at: null,
        },
        ['granter', 'grantee', 'valid_from']
      )
    if (inner)
      fx.node.allowances.set(`${policy(ISSUER_CORP)}|${grantee()}`, {
        granter: policy(ISSUER_CORP),
        grantee: grantee(),
        allowance: inner,
      })
  }
  const basic = (limit: any[], expiration: string | null = null) => ({ '@type': BASIC, spend_limit: limit, expiration })
  const periodic = (over: Record<string, unknown>) => ({
    '@type': PERIODIC,
    basic: { spend_limit: [], expiration: null },
    period: '3600s',
    period_spend_limit: coins('30000'),
    period_can_spend: coins('30000'),
    period_reset: '2999-01-01T00:00:00Z',
    ...over,
  })

  it('an entry with a fee budget and no fee_granted needs no allowance', async () => {
    await seeds.patch('verifiable_service_v', entry(ISSUER_VS), { fee_spend_limit: json(coins('10000000')) })
    expect((await run({ ...paid, fee_granted: false })).reasons).toEqual([])
  })

  it('fee_granted without gas_limit passes once the entry has a fee budget', async () => {
    await seeds.patch('verifiable_service_v', entry(ISSUER_VS), { fee_spend_limit: json(coins('10000000')) })
    expect((await run({ ...paid, gas_limit: undefined })).reasons).toEqual([])
  })

  it('with gas_limit and no fee grant row of the entry: fee_allowance is null, FEE_ALLOWANCE_EXHAUSTED', async () => {
    await seeds.patch('verifiable_service_v', entry(ISSUER_VS), { fee_spend_limit: json(coins('10000000')) })
    const b = await run(paid)
    expect(b.fee_allowance).toBeNull()
    expect(b.reasons).toEqual(['FEE_ALLOWANCE_EXHAUSTED'])
  })

  it('a slot that holds no allowance: allowance_present false, FEE_ALLOWANCE_EXHAUSTED', async () => {
    await grant(basic(coins(FEE)), false)
    const b = await run(paid)
    expect(b.fee_allowance).toMatchObject({ allowance_present: false })
    expect(b.reasons).toEqual(['FEE_ALLOWANCE_EXHAUSTED'])
  })

  it('a BasicAllowance that covers the fee exactly passes, one uvna short does not', async () => {
    await grant(basic(coins(FEE)))
    const ok = await run(paid)
    expect(ok.reasons).toEqual([])
    expect(ok.fee_allowance).toMatchObject({ allowance_present: true, available_fee_spend: coins(FEE) })
    fx.node.allowances.clear()
    fx.node.allowances.set(`${policy(ISSUER_CORP)}|${grantee()}`, {
      granter: policy(ISSUER_CORP),
      grantee: grantee(),
      allowance: basic(coins(FEE - 1n)),
    })
    expect((await run(paid)).reasons).toEqual(['FEE_ALLOWANCE_EXHAUSTED'])
  })

  it('a BasicAllowance without a limit that has not expired accepts any fee; an expired one accepts none', async () => {
    await grant(basic([]))
    const open = await run(paid)
    expect(open.reasons).toEqual([])
    expect(open.fee_allowance.available_fee_spend).toBeNull()
    fx.node.allowances.set(`${policy(ISSUER_CORP)}|${grantee()}`, {
      granter: policy(ISSUER_CORP),
      grantee: grantee(),
      allowance: basic([], '2000-01-01T00:00:00Z'),
    })
    expect((await run(paid)).reasons).toEqual(['FEE_ALLOWANCE_EXHAUSTED'])
  })

  it('an AllowedMsgAllowance is read through its inner allowance', async () => {
    await grant({ '@type': ALLOWED, allowance: basic(coins(FEE)), allowed_messages: [URL_OF[MSG.STORE]] })
    expect((await run(paid)).reasons).toEqual([])
  })

  it('a PeriodicAllowance: period_can_spend, or the full period limit once period_reset has passed', async () => {
    await grant(periodic({ period_can_spend: coins(FEE) }))
    expect((await run(paid)).reasons).toEqual([])
    const key = `${policy(ISSUER_CORP)}|${grantee()}`
    const set = (inner: any) =>
      fx.node.allowances.set(key, { granter: policy(ISSUER_CORP), grantee: grantee(), allowance: inner })
    set(periodic({ period_can_spend: coins(FEE - 1n) }))
    expect((await run(paid)).reasons).toEqual(['FEE_ALLOWANCE_EXHAUSTED'])
    set(periodic({ period_can_spend: coins('0'), period_reset: '2000-01-01T00:00:00Z' }))
    const reset = await run(paid)
    expect(reset.reasons).toEqual([])
    expect(reset.fee_allowance.available_fee_spend).toEqual(coins('30000'))
    set(
      periodic({
        period_can_spend: coins('0'),
        period_reset: '2000-01-01T00:00:00Z',
        period_spend_limit: coins(FEE - 1n),
      })
    )
    expect((await run(paid)).reasons).toEqual(['FEE_ALLOWANCE_EXHAUSTED'])
  })

  it('the network fee is gas_limit x the gas price, rounded up, and the corporation is the fee payer', async () => {
    await grant(basic(coins(FEE)))
    const b = await run(paid)
    expect(b.network_fee).toEqual({ denom: 'uvna', amount: FEE.toString() })
    expect(b.fee_payer).toMatchObject({ kind: 'CORPORATION', address: policy(ISSUER_CORP) })
  })

  describe('a sponsor that covers fees', () => {
    const SPONSOR = '12'
    const SPONSORED = '10'
    const vs = '17'
    const msg: P = { vs_id: vs, msg_type: MSG.STORE, fee_granted: true, gas_limit: GAS }
    const sponsorAddress = () => policy(SPONSOR)
    const sponsoredAddress = () => policy(SPONSORED)
    const url = URL_OF[MSG.STORE]

    async function cover(opts: { covers?: boolean; urls?: string[]; allowance?: any; present?: boolean } = {}) {
      await seeds.patch('verifiable_service_v', entry(vs), { fee_spend_limit: json(coins('10000000')) })
      await seeds.patch(
        'sponsorship_v',
        { sponsor_corporation_id: SPONSOR, sponsored_corporation_id: SPONSORED, valid_to: null },
        { covers_fees: opts.covers ?? true }
      )
      await seeds.insert(
        'fee_grant_v',
        {
          entry_id: '990020',
          valid_from: '1',
          kind: 'SPONSORSHIP',
          grantor_corporation_id: SPONSOR,
          grantee: sponsoredAddress().toLowerCase(),
          msg_types: '{}',
          allowed_msg_type_urls: `{${(opts.urls ?? [url]).join(',')}}`,
          spend_limit: '[]',
          granted_at: '1',
          granted_height: '1',
        },
        ['entry_id', 'valid_from']
      )
      if (opts.present !== false)
        await seeds.insert(
          'feegrant_slot',
          {
            granter: sponsorAddress().toLowerCase(),
            grantee: sponsoredAddress().toLowerCase(),
            valid_from: '1',
            valid_to: null,
            expires_at: null,
          },
          ['granter', 'grantee', 'valid_from']
        )
      fx.node.allowances.set(`${sponsorAddress()}|${sponsoredAddress().toLowerCase()}`, {
        granter: sponsorAddress(),
        grantee: sponsoredAddress(),
        allowance: opts.allowance ?? basic([]),
      })
      fx.node.sponsorships.set(`${SPONSOR}/${SPONSORED}`, {
        sponsor_corporation_id: SPONSOR,
        sponsored_corporation_id: SPONSORED,
        remaining_spend: [],
        expiration: null,
      })
    }

    it('the sponsor pays: an active sponsorship with covers_fees, a grant listing the type URL that accepts the fee', async () => {
      await cover()
      const b = await run(msg)
      expect(b.fee_payer).toMatchObject({ kind: 'SPONSOR', address: sponsorAddress() })
    })

    it('not when the sponsorship does not cover fees', async () => {
      await cover({ covers: false })
      expect((await run(msg)).fee_payer).toMatchObject({ kind: 'CORPORATION', address: sponsoredAddress() })
    })

    it('not when the grant does not list the type URL of the message', async () => {
      await cover({ urls: [URL_OF[MSG.REVOKE]] })
      expect((await run(msg)).fee_payer).toMatchObject({ kind: 'CORPORATION' })
    })

    it('not when the grant slot holds no allowance', async () => {
      await cover({ present: false })
      expect((await run(msg)).fee_payer).toMatchObject({ kind: 'CORPORATION' })
    })

    it('not when the allowance cannot take the fee, or has expired', async () => {
      await cover({ allowance: basic(coins(FEE - 1n)) })
      expect((await run(msg)).fee_payer).toMatchObject({ kind: 'CORPORATION' })
      fx.node.allowances.set(`${sponsorAddress()}|${sponsoredAddress().toLowerCase()}`, {
        granter: sponsorAddress(),
        grantee: sponsoredAddress(),
        allowance: basic([], '2000-01-01T00:00:00Z'),
      })
      expect((await run(msg)).fee_payer).toMatchObject({ kind: 'CORPORATION' })
    })

    it('not when the sponsor cannot pay the fee itself', async () => {
      await cover()
      fx.node.setBalance(sponsorAddress(), { uvna: (FEE - 1n).toString() })
      expect((await run(msg)).fee_payer).toMatchObject({ kind: 'CORPORATION' })
      fx.node.setBalance(sponsorAddress(), { uvna: FEE.toString() })
      expect((await run(msg)).fee_payer).toMatchObject({ kind: 'SPONSOR' })
    })

    describe('a sponsor that cannot be judged (L1827)', () => {
      const fee = FEE.toString()
      const covered = async (): Promise<void> => {
        await cover()
        fx.node.setBalance(sponsoredAddress(), { uvna: '1000000000000' })
      }
      const undecided: [string, () => void][] = [
        ['the balance of the sponsor is unknown', () => fx.node.bankMode.set(sponsorAddress(), 'error')],
        [
          'the allowance of the fee grant is unknown',
          () => fx.node.allowances.delete(`${sponsorAddress()}|${sponsoredAddress().toLowerCase()}`),
        ],
      ]

      it.each(
        undecided
      )('%s: the payer is co.policy_address with its balance, nothing is listed when it covers the fee', async (_n, script) => {
        await covered()
        script()
        const b = await run(msg)
        expect(b.fee_payer).toEqual({
          address: sponsoredAddress(),
          kind: 'CORPORATION',
          spendable_balance: { denom: 'uvna', amount: '1000000000000' },
        })
        expect(b.reasons).not.toContain('FEE_PAYER_INSUFFICIENT_FUNDS')
        expect(b.unevaluated).not.toContain('FEE_PAYER_INSUFFICIENT_FUNDS')
      })

      it.each(
        undecided
      )('%s: FEE_PAYER_INSUFFICIENT_FUNDS is unevaluated, not failed, when co.policy_address is short', async (_n, script) => {
        await covered()
        script()
        fx.node.setBalance(sponsoredAddress(), { uvna: (FEE - 1n).toString() })
        const b = await run(msg)
        expect(b.fee_payer).toMatchObject({ address: sponsoredAddress(), kind: 'CORPORATION' })
        expect(b.fee_payer.spendable_balance).toEqual({ denom: 'uvna', amount: (FEE - 1n).toString() })
        expect(b.reasons).not.toContain('FEE_PAYER_INSUFFICIENT_FUNDS')
        expect(b.unevaluated).toContain('FEE_PAYER_INSUFFICIENT_FUNDS')
      })

      it('co.policy_address exactly at the fee covers it', async () => {
        await covered()
        fx.node.bankMode.set(sponsorAddress(), 'error')
        fx.node.setBalance(sponsoredAddress(), { uvna: fee })
        const b = await run(msg)
        expect(b.unevaluated).not.toContain('FEE_PAYER_INSUFFICIENT_FUNDS')
      })

      it('a sponsor that is judged and falls short leaves the corporation as a decided payer: the code fails', async () => {
        await cover()
        fx.node.setBalance(sponsorAddress(), { uvna: (FEE - 1n).toString() })
        fx.node.setBalance(sponsoredAddress(), { uvna: (FEE - 1n).toString() })
        const b = await run(msg)
        expect(b.reasons).toContain('FEE_PAYER_INSUFFICIENT_FUNDS')
        expect(b.unevaluated).not.toContain('FEE_PAYER_INSUFFICIENT_FUNDS')
      })
    })

    it('without fee_granted the VS account pays, whatever the sponsor offers', async () => {
      await cover()
      expect((await run({ ...msg, fee_granted: false })).fee_payer).toMatchObject({ kind: 'VS_ACCOUNT' })
    })
  })
})

describe('a VS account with an account but no message types (L1863)', () => {
  it('every message is VS_ACCOUNT_NOT_AUTHORIZED, and the fee payer is the account', async () => {
    const acct = String(w.vs.get(ISSUER_VS).vs_account)
    expect(acct).not.toBe('')
    await seeds.patch('verifiable_service_v', entry(ISSUER_VS), {
      msg_types: '{}',
      fee_spend_limit: '[]',
      spend_limit: '[]',
      period: null,
    })
    for (const msg of [MSG.ISS, MSG.STORE, MSG.TRIG]) {
      const p: P =
        msg === MSG.ISS
          ? { ...ISS, gas_limit: 100000 }
          : msg === MSG.TRIG
            ? { vs_id: ISSUER_VS, msg_type: msg, gas_limit: 100000 }
            : { vs_id: ISSUER_VS, msg_type: msg, gas_limit: 100000 }
      const b = await run(p)
      expect(b.reasons).toContain('VS_ACCOUNT_NOT_AUTHORIZED')
      expect(b.fee_payer).toMatchObject({ kind: 'VS_ACCOUNT', address: acct })
    }
  })
})

describe('fees null and the rates (L1818)', () => {
  const FIAT_ISS: P = { vs_id: '17', msg_type: MSG.ISS, schema_id: '2', issuer_vs_id: '17' }
  const refused = () =>
    (fx.node.rule = () => ({ status: 500, body: { code: 13, message: 'internal error', details: [] } }))
  const rateRow = { base_asset_type: 'FIAT', base_asset: 'USD', valid_to: null }
  const xrgRow = async () => {
    const params = await seeds.db('module_params_td_v').whereNull('valid_to').first('main_fiat_currency')
    return {
      base_asset_type: 'FIAT',
      base_asset: params.main_fiat_currency,
      quote_asset_type: 'COIN',
      quote_asset: 'uvna',
    }
  }

  it.each([
    ['Issuance', ISS],
    ['Presentation', PRES],
  ])('%s: BUDGET_EXCEEDED and INSUFFICIENT_FUNDS are unevaluated and funding is co.policy_address', async (_n, p) => {
    refused()
    const b = await run(p)
    expect(b.fees).toBeNull()
    expect(b.unevaluated).toEqual(['BUDGET_EXCEEDED', 'INSUFFICIENT_FUNDS'])
    expect(b.funding_account).toMatchObject({ address: policy(corpOf(p.vs_id as string)), kind: 'CORPORATION' })
  })

  it('Store: fees holds the debit alone, nothing with no creation fee', async () => {
    refused()
    const b = await run({ vs_id: '5', msg_type: MSG.STORE })
    expect(b.fees).toEqual({ debit: [] })
    expect(b.unevaluated).toEqual([])
  })

  it.each([
    ['Revoke', { vs_id: '5', msg_type: MSG.REVOKE, digest: 'A'.repeat(64) }],
    ['Trigger', { vs_id: VERIFIER_VS, msg_type: MSG.TRIG, id: E.verifierAcc }],
    ['Validation', { vs_id: E.validatorVs, msg_type: MSG.VAL, id: E.applicant }],
  ])('%s: fees is always null and nothing is unevaluated', async (_n, p) => {
    refused()
    const b = await run(p as P)
    expect(b.fees).toBeNull()
    expect(b.unevaluated).toEqual([])
  })

  it('native pricing with the genesis rate in force: NO_EXCHANGE_RATE is not listed', async () => {
    refused()
    expect((await run(ISS)).unevaluated).toEqual(['BUDGET_EXCEEDED', 'INSUFFICIENT_FUNDS'])
  })

  it('native pricing with the genesis rate disabled or expired: NO_EXCHANGE_RATE is unevaluated', async () => {
    refused()
    await seeds.patch('exchange_rate_v', { ...(await xrgRow()), valid_to: null }, { state: false })
    expect((await run(ISS)).unevaluated).toEqual(['BUDGET_EXCEEDED', 'INSUFFICIENT_FUNDS', 'NO_EXCHANGE_RATE'])
    await seeds.reset()
    await seeds.patch('exchange_rate_v', { ...(await xrgRow()), valid_to: null }, { expires: PAST })
    expect((await run(ISS)).unevaluated).toEqual(['BUDGET_EXCEEDED', 'INSUFFICIENT_FUNDS', 'NO_EXCHANGE_RATE'])
  })

  it('a foreign pricing with every rate in force: not listed', async () => {
    refused()
    expect((await run(FIAT_ISS)).unevaluated).toEqual(['BUDGET_EXCEEDED', 'INSUFFICIENT_FUNDS'])
  })

  it('a foreign pricing whose rate to uvna is disabled or expired: listed, never failed', async () => {
    refused()
    await seeds.patch('exchange_rate_v', rateRow, { state: false })
    const off = await run(FIAT_ISS)
    expect(off.unevaluated).toEqual(['BUDGET_EXCEEDED', 'INSUFFICIENT_FUNDS', 'NO_EXCHANGE_RATE'])
    expect(off.reasons).not.toContain('NO_EXCHANGE_RATE')
    await seeds.reset()
    await seeds.patch('exchange_rate_v', rateRow, { expires: PAST })
    expect((await run(FIAT_ISS)).unevaluated).toEqual(['BUDGET_EXCEEDED', 'INSUFFICIENT_FUNDS', 'NO_EXCHANGE_RATE'])
  })

  it('a foreign pricing whose genesis rate is disabled: listed', async () => {
    refused()
    await seeds.patch('exchange_rate_v', { ...(await xrgRow()), valid_to: null }, { state: false })
    expect((await run(FIAT_ISS)).unevaluated).toContain('NO_EXCHANGE_RATE')
  })
})

describe('FUND-CHECK step 1 undecided (L1827)', () => {
  const CORP = '10'
  const SPONSOR_CORP = '12'
  const iss: P = { vs_id: '17', msg_type: MSG.ISS, schema_id: '3', issuer_vs_id: '17' }
  const known = (remaining = [{ denom: 'uvna', amount: '50000000' }]) =>
    fx.node.sponsorships.set(`${SPONSOR_CORP}/${CORP}`, {
      sponsor_corporation_id: SPONSOR_CORP,
      sponsored_corporation_id: CORP,
      remaining_spend: remaining,
      expiration: null,
    })

  beforeEach(() => beneficiaries(fx, [w.ac.get('6')]))

  it('the sponsorship available_spend is null while its spend_limit is set: INSUFFICIENT_FUNDS is unevaluated when co is short', async () => {
    fx.node.setBalance(policy(CORP), { uvna: '1' })
    const b = await run(iss)
    expect(b.reasons).not.toContain('INSUFFICIENT_FUNDS')
    expect(b.unevaluated).toEqual(['INSUFFICIENT_FUNDS'])
    expect(b.funding_account).toMatchObject({ address: policy(CORP), corporation_id: CORP, kind: 'CORPORATION' })
  })

  it('... and not listed when step 2 qualifies: co covers the debit', async () => {
    const b = await run(iss)
    expect(b.reasons).not.toContain('INSUFFICIENT_FUNDS')
    expect(b.unevaluated).not.toContain('INSUFFICIENT_FUNDS')
    expect(b.funding_account).toMatchObject({ address: policy(CORP), kind: 'CORPORATION' })
  })

  it('the sponsor balance is null: step 1 is undecided, co.policy_address is named', async () => {
    known()
    fx.node.bankMode.set(policy(SPONSOR_CORP), 'error')
    fx.node.setBalance(policy(CORP), { uvna: '1' })
    const b = await run(iss)
    expect(b.reasons).not.toContain('INSUFFICIENT_FUNDS')
    expect(b.unevaluated).toEqual(['INSUFFICIENT_FUNDS'])
    expect(b.funding_account).toMatchObject({ address: policy(CORP), kind: 'CORPORATION' })
    fx.node.setBalance(policy(CORP), { uvna: '1000000000000' })
    const covered = await run(iss)
    expect(covered.unevaluated).toEqual([])
    expect(covered.funding_account).toMatchObject({ address: policy(CORP), kind: 'CORPORATION' })
  })

  it('a value that is known decides: the sponsor that cannot pay and a short co fail the code', async () => {
    known()
    fx.node.setBalance(policy(SPONSOR_CORP), { uvna: '1' })
    fx.node.setBalance(policy(CORP), { uvna: '1' })
    const b = await run(iss)
    expect(b.reasons).toEqual(['INSUFFICIENT_FUNDS'])
    expect(b.unevaluated).toEqual([])
  })
})

describe('fee_payer is null only with gas_limit and an empty vs_account (L1854)', () => {
  const NO_ACCOUNT = E.noAccountVs
  const store = (extra: P = {}): P => ({ vs_id: NO_ACCOUNT, msg_type: MSG.STORE, ...extra })

  it('with gas_limit, the VS account as payer and no account: null, VS_ACCOUNT_NOT_AUTHORIZED, no funds code', async () => {
    const b = await run(store({ gas_limit: 100000 }))
    expect(b.fee_payer).toBeNull()
    expect(b.reasons).toContain('VS_ACCOUNT_NOT_AUTHORIZED')
    expect(b.reasons).not.toContain('FEE_PAYER_INSUFFICIENT_FUNDS')
    expect(b.unevaluated).not.toContain('FEE_PAYER_INSUFFICIENT_FUNDS')
  })

  it('without gas_limit: null, with or without fee_granted', async () => {
    expect((await run(store())).fee_payer).toBeNull()
    expect((await run(store({ fee_granted: true }))).fee_payer).toBeNull()
  })

  it('with gas_limit and fee_granted the corporation is the payer, not null, and its funds are checked', async () => {
    const co = policy(corpOf(NO_ACCOUNT))
    fx.node.setBalance(co, { uvna: '1' })
    const b = await run(store({ gas_limit: 100000, fee_granted: true }))
    expect(b.fee_payer).toEqual({ address: co, kind: 'CORPORATION', spendable_balance: { denom: 'uvna', amount: '1' } })
    expect(b.reasons).toContain('FEE_PAYER_INSUFFICIENT_FUNDS')
  })
})

describe('spendable_balance keeps zero amounts (L1853, L1855)', () => {
  it('funding_account: one Coin in uvna for an empty debit, zero kept', async () => {
    fx.node.setBalance(policy(corpOf('5')), {})
    const b = await run({ vs_id: '5', msg_type: MSG.STORE })
    expect(b.funding_account.spendable_balance).toEqual([{ denom: 'uvna', amount: '0' }])
  })

  it('funding_account: one Coin per denom of the debit, zero kept', async () => {
    await seeds.patch('credential_schema_v', { entry_id: SCHEMA, valid_to: null }, { pricing_asset: 'uatom' })
    const usd = await seeds
      .db('exchange_rate_v')
      .where({ base_asset_type: 'FIAT', base_asset: 'USD', valid_to: null })
      .first()
    await seeds.insert(
      'exchange_rate_v',
      { ...usd, entry_id: '990100', id: '990100', base_asset_type: 'COIN', base_asset: 'uatom' },
      ['entry_id', 'valid_from']
    )
    fx.node.setBalance(policy(ISSUER_CORP), { uvna: '7' })
    const b = await run(ISS)
    const denoms = b.fees.debit.map((c: any) => c.denom)
    expect(denoms).toEqual(['uatom', 'uvna'])
    expect(b.funding_account.spendable_balance).toEqual([
      { denom: 'uatom', amount: '0' },
      { denom: 'uvna', amount: '7' },
    ])
  })

  it('fee_payer: a zero balance is a Coin of amount 0', async () => {
    fx.node.setBalance(w.vs.get('5').vs_account, {})
    const b = await run({ vs_id: '5', msg_type: MSG.STORE, gas_limit: 100000 })
    expect(b.fee_payer.spendable_balance).toEqual({ denom: 'uvna', amount: '0' })
    expect(b.reasons).toContain('FEE_PAYER_INSUFFICIENT_FUNDS')
  })
})
