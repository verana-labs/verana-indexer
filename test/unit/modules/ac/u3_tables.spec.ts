import { describe, expect, test } from '@jest/globals'
import {
  type ActionMsgType,
  ELIGIBILITY_REASONS,
  type EligibilityReason,
  REASON_CODES,
  type ReasonCode,
  validatorRoleFor,
} from '../../../../src/modules/ac/derived'
import type { SchemaRow } from '../../../../src/modules/ac/derived/u3_reads'
import {
  actionsFor,
  ancestorTable,
  availableOf,
  controllerTable,
  type EntryFacts,
  eligibilityOf,
  ownerTable,
  type Party,
  participationTables,
  RENEW,
  REPAY,
  REVOKE,
  SET_EXCLUSION,
  SET_UNTIL,
  SLASH,
  TRIGGER,
  VALIDATE,
  validatorTable,
  WITHDRAW,
} from '../../../../src/modules/ac/derived/u3_tables'

const party = (id: number, over: Partial<Party> = {}): Party => ({ id, ngfOk: true, gfOk: true, barOk: true, ...over })

const facts = (over: Partial<EntryFacts> = {}): EntryFacts => ({
  creationPath: 'ONBOARDING',
  deleted: false,
  state: 'ACTIVE',
  pending: false,
  effectiveFromSet: true,
  rootCondition: true,
  validatorLive: true,
  validatorActive: true,
  participationDebt: false,
  participationTu: true,
  participationBarred: false,
  ownerNetworkDebt: false,
  ownerBarred: false,
  singlePending: true,
  ...over,
})

const O = party(1)
const V = party(2)
const owner = (f: EntryFacts, o = O, v: Party | null = V) => availableOf(ownerTable(f, o, v), o)
const validator = (f: EntryFacts, v = V, o = O) => availableOf(validatorTable(f, v, o), v)
const controller = (f: EntryFacts, c = party(3)) => availableOf(controllerTable(f), c)

const sorted = (xs: ActionMsgType[]): ActionMsgType[] => [...xs]

describe('AV8 the corporation-owner table', () => {
  const cases: { name: string; f: Partial<EntryFacts>; want: ActionMsgType[] }[] = [
    {
      name: 'ONBOARDING PENDING PENDING: withdraw',
      f: { state: 'PENDING', pending: true, effectiveFromSet: false },
      want: [WITHDRAW],
    },
    { name: 'ONBOARDING ACTIVE VALIDATED: renew and revoke', f: {}, want: [RENEW, REVOKE] },
    { name: 'ONBOARDING FUTURE VALIDATED: revoke', f: { state: 'FUTURE' }, want: [REVOKE] },
    { name: 'ONBOARDING BARRED VALIDATED: revoke', f: { state: 'BARRED' }, want: [REVOKE] },
    { name: 'ONBOARDING EXPIRED VALIDATED: nothing', f: { state: 'EXPIRED' }, want: [] },
    ...['ACTIVE', 'FUTURE', 'BARRED', 'EXPIRED'].map((state) => ({
      name: `ONBOARDING ${state} renewal PENDING: withdraw and revoke`,
      f: { state, pending: true },
      want: [WITHDRAW, REVOKE],
    })),
    { name: 'ROOT ACTIVE: set until and revoke', f: { creationPath: 'ROOT' as const }, want: [SET_UNTIL, REVOKE] },
    {
      name: 'ROOT FUTURE: set until and revoke',
      f: { creationPath: 'ROOT' as const, state: 'FUTURE' },
      want: [SET_UNTIL, REVOKE],
    },
    { name: 'ROOT EXPIRED: nothing', f: { creationPath: 'ROOT' as const, state: 'EXPIRED' }, want: [] },
    {
      name: 'SELF_CREATED BARRED: set until and revoke',
      f: { creationPath: 'SELF_CREATED' as const, state: 'BARRED' },
      want: [SET_UNTIL, REVOKE],
    },
    {
      name: 'SELF_CREATED with no governing root: revoke only',
      f: { creationPath: 'SELF_CREATED' as const, rootCondition: false },
      want: [REVOKE],
    },
  ]
  test.each(cases)('$name', ({ f, want }) => {
    expect(owner(facts(f))).toEqual(sorted(want))
  })

  test('AV8 renew needs w_active, bar_ok(V), single_pending and eco_ok(O)', () => {
    expect(owner(facts({ validatorActive: false }))).toEqual([REVOKE])
    expect(owner(facts({ singlePending: false }))).toEqual([REVOKE])
    expect(availableOf(ownerTable(facts(), O, party(2, { barOk: false })), O)).toEqual([REVOKE])
    const blocked = party(1, { gfOk: false })
    expect(availableOf(ownerTable(facts(), blocked, V), blocked)).toEqual([REVOKE])
    const barred = party(1, { barOk: false })
    expect(availableOf(ownerTable(facts(), barred, V), barred)).toEqual([REVOKE])
  })

  test('AV9 a self-created entry has no renew', () => {
    expect(ownerTable(facts({ creationPath: 'SELF_CREATED' }), O, V).has(RENEW)).toBe(true)
    expect(owner(facts({ creationPath: 'SELF_CREATED' }))).not.toContain(RENEW)
  })

  test('AV10 withdraw and revoke of the owner ignore the ecosystem checks', () => {
    const blocked = party(1, { gfOk: false, barOk: false })
    const t = ownerTable(facts({ state: 'ACTIVE', pending: true }), blocked, V)
    expect(availableOf(t, blocked)).toEqual([WITHDRAW, REVOKE])
  })

  test('AV8 REPAY_SLASH is added when p_debt holds, also with no other action', () => {
    expect(availableOf(ownerTable(facts({ state: 'EXPIRED' }), O, V), O, [REPAY])).toEqual([REPAY])
  })

  test('AV7 an owner that fails ngf_ok has no action', () => {
    const blocked = party(1, { ngfOk: false })
    expect(availableOf(ownerTable(facts(), blocked, V), blocked, [REPAY])).toEqual([])
  })
})

describe('AV11 the validator table', () => {
  test.each([
    ['ONBOARDING PENDING PENDING', { state: 'PENDING', pending: true, effectiveFromSet: false }, [VALIDATE]],
    ['ONBOARDING ACTIVE renewal', { pending: true }, [VALIDATE, SET_UNTIL, REVOKE, SLASH]],
    ['ONBOARDING EXPIRED renewal', { pending: true, state: 'EXPIRED' }, [REVOKE, SLASH]],
    ['ONBOARDING ACTIVE VALIDATED', {}, [SET_UNTIL, REVOKE, SLASH]],
    ['ONBOARDING BARRED VALIDATED', { state: 'BARRED' }, [SET_UNTIL, REVOKE, SLASH]],
    ['ONBOARDING EXPIRED VALIDATED', { state: 'EXPIRED' }, []],
    ['SELF_CREATED ACTIVE VALIDATED', { creationPath: 'SELF_CREATED' as const }, [REVOKE, SLASH]],
    ['ROOT', { creationPath: 'ROOT' as const }, []],
  ] as [string, Partial<EntryFacts>, ActionMsgType[]][])('%s', (_name, f, want) => {
    expect(validator(facts(f))).toEqual(want)
  })

  test('a renewal whose window has ended has empty validate and set-until cells', () => {
    const table = validatorTable(facts({ pending: true, state: 'EXPIRED' }), V, O)
    expect([table.get(VALIDATE)?.offered, table.get(SET_UNTIL)?.offered]).toEqual([false, false])
  })

  test('AV11 validate needs w_active, o_clear and eco_ok(V)', () => {
    const base = { pending: true }
    expect(validator(facts({ ...base, validatorActive: false }))).toEqual([])
    expect(validator(facts({ ...base, participationBarred: true }))).toEqual([SET_UNTIL, REVOKE, SLASH])
    expect(validator(facts({ ...base, ownerBarred: true }))).toEqual([SET_UNTIL, REVOKE, SLASH])
    expect(validatorTable(facts(base), V, party(1, { barOk: false })).get(VALIDATE)?.conditions).toEqual([
      'COUNTERPARTY_BARRED',
    ])
    const blocked = party(2, { gfOk: false })
    expect(validator(facts(base), blocked)).toEqual([SLASH])
  })

  test('AV11 slash needs bar_ok(V), p_tu and no owner network debt, set until and revoke do not', () => {
    expect(validator(facts({ participationTu: false }))).toEqual([SET_UNTIL, REVOKE])
    expect(validator(facts({ ownerNetworkDebt: true }))).toEqual([SET_UNTIL, REVOKE])
    expect(validator(facts(), party(2, { barOk: false }))).toEqual([])
  })

  test('AV14 a deleted entry and an entry with no live validator have no validator table', () => {
    expect(validatorTable(facts({ deleted: true }), V, O).size).toBe(0)
    expect(validatorTable(facts(), null, O).size).toBe(0)
  })
})

describe('AV13 the controller actions', () => {
  test('revoke needs effective_from, slash needs p_tu and no owner network debt, set exclusion always', () => {
    expect(controller(facts())).toEqual([REVOKE, SLASH, SET_EXCLUSION])
    expect(controller(facts({ effectiveFromSet: false, state: 'PENDING', pending: true }))).toEqual([
      SLASH,
      SET_EXCLUSION,
    ])
    expect(controller(facts({ participationTu: false }))).toEqual([REVOKE, SET_EXCLUSION])
    expect(controller(facts({ ownerNetworkDebt: true }))).toEqual([REVOKE, SET_EXCLUSION])
  })

  test('the controller is exempt from the ecosystem checks and fails only on ngf', () => {
    expect(controller(facts({ participationBarred: true, ownerBarred: true }))).toEqual([REVOKE, SLASH, SET_EXCLUSION])
    expect(controller(facts(), party(3, { ngfOk: false }))).toEqual([])
  })

  test('AV14 on a deleted entry the controller keeps the participation actions only', () => {
    expect(controller(facts({ deleted: true }))).toEqual([SLASH, SET_EXCLUSION])
    expect(ownerTable(facts({ deleted: true }), O, V).size).toBe(0)
  })
})

describe('AV15 the ancestor actions', () => {
  test('revoke and slash need effective_from, trigger needs the ACTIVE state', () => {
    const x = party(9)
    expect(availableOf(ancestorTable(facts(), x), x)).toEqual([REVOKE, SLASH, TRIGGER])
    expect(availableOf(ancestorTable(facts({ state: 'FUTURE' }), x), x)).toEqual([REVOKE, SLASH])
    expect(
      availableOf(ancestorTable(facts({ state: 'PENDING', effectiveFromSet: false, pending: true }), x), x)
    ).toEqual([])
  })

  test('revoke needs eco_ok(X), slash bar_ok(X), p_tu and no owner network debt, trigger runs no ecosystem check', () => {
    const noGf = party(9, { gfOk: false })
    expect(availableOf(ancestorTable(facts(), noGf), noGf)).toEqual([SLASH, TRIGGER])
    const barred = party(9, { barOk: false })
    expect(availableOf(ancestorTable(facts(), barred), barred)).toEqual([TRIGGER])
    const x = party(9)
    expect(availableOf(ancestorTable(facts({ participationTu: false }), x), x)).toEqual([REVOKE, TRIGGER])
    expect(availableOf(ancestorTable(facts({ ownerNetworkDebt: true }), x), x)).toEqual([REVOKE, TRIGGER])
  })
})

describe('AV21-AV24 the reasons of unavailable actions', () => {
  const reasonsOf = (x: Party, t: Parameters<typeof actionsFor>[1]) => actionsFor(x, t).unavailable

  test('AV22 an empty cell gives WRONG_STATE alone', () => {
    const f = facts({ state: 'FUTURE' })
    expect(reasonsOf(O, [{ table: ownerTable(f, O, V) }])).toEqual([
      { msg_type: RENEW, reasons: ['WRONG_STATE'] },
      { msg_type: WITHDRAW, reasons: ['WRONG_STATE'] },
      { msg_type: SET_UNTIL, reasons: ['WRONG_STATE'] },
    ])
  })

  test('AV23 owner renew lists each failing condition in table order', () => {
    const x = party(1, { gfOk: false, barOk: false })
    const f = facts({ validatorActive: false, singlePending: false })
    const t = ownerTable(f, x, party(2, { barOk: false }))
    expect(reasonsOf(x, [{ table: t }])).toEqual([
      {
        msg_type: RENEW,
        reasons: [
          'EGF_REQUIRED',
          'BARRED_IN_ECOSYSTEM',
          'VALIDATOR_NOT_ACTIVE',
          'COUNTERPARTY_BARRED',
          'ONBOARDING_PENDING',
        ],
      },
      { msg_type: WITHDRAW, reasons: ['WRONG_STATE'] },
      { msg_type: SET_UNTIL, reasons: ['WRONG_STATE'] },
    ])
  })

  test('AV21 NGF_BLOCKED comes first, beside the other failing conditions and none for WRONG_STATE', () => {
    const x = party(1, { ngfOk: false, gfOk: false })
    const t = ownerTable(facts({ singlePending: false }), x, V)
    const got = actionsFor(x, [{ table: t }])
    expect(got.available).toEqual([])
    expect(got.unavailable.find((u) => u.msg_type === RENEW)?.reasons).toEqual([
      'NGF_BLOCKED',
      'EGF_REQUIRED',
      'ONBOARDING_PENDING',
    ])
    expect(got.unavailable.find((u) => u.msg_type === REVOKE)?.reasons).toEqual(['NGF_BLOCKED'])
    expect(got.unavailable.find((u) => u.msg_type === WITHDRAW)?.reasons).toEqual(['WRONG_STATE'])
  })

  test('AV23 validator slash reasons: VALIDATOR_NOT_ACTIVE, BARRED_IN_ECOSYSTEM, NO_TRUST_UNITS, OWNER_NETWORK_DEBT', () => {
    const x = party(2, { barOk: false })
    const f = facts({ validatorActive: false, participationTu: false, ownerNetworkDebt: true })
    const t = validatorTable(f, x, O)
    expect(t.get(SLASH)?.conditions).toEqual(
      ['BARRED_IN_ECOSYSTEM', 'VALIDATOR_NOT_ACTIVE', 'NO_TRUST_UNITS', 'OWNER_NETWORK_DEBT'].sort(
        (a, b) => REASON_CODES.indexOf(a as ReasonCode) - REASON_CODES.indexOf(b as ReasonCode)
      )
    )
  })

  test('AV22 the codes of several relations are joined once, in table order', () => {
    // X is the validator and an ancestor: slash is offered by both tables with different conditions
    const x = party(2, { barOk: false })
    const f = facts({ participationTu: false })
    const got = actionsFor(x, [{ table: validatorTable(f, x, O) }, { table: ancestorTable(f, x) }])
    expect(got.unavailable.find((u) => u.msg_type === SLASH)?.reasons).toEqual([
      'BARRED_IN_ECOSYSTEM',
      'NO_TRUST_UNITS',
    ])
  })

  test('AV22 a relation with an empty cell adds WRONG_STATE to the codes of the other', () => {
    // the owner of the entry is also its validator: set until is not in the owner row, and the validator row asks for w_active
    const x = party(1)
    const f = facts({ validatorActive: false })
    const got = actionsFor(x, [{ table: ownerTable(f, x, x) }, { table: validatorTable(f, x, x) }])
    expect(got.unavailable.find((u) => u.msg_type === SET_UNTIL)?.reasons).toEqual([
      'WRONG_STATE',
      'VALIDATOR_NOT_ACTIVE',
    ])
  })

  test('AV4 an action offered by one relation is available, whatever the other says', () => {
    const c = party(1, { gfOk: false })
    const f = facts({ state: 'FUTURE' })
    const got = actionsFor(c, [{ table: ownerTable(f, c, V) }, { table: controllerTable(f) }])
    expect(got.available).toEqual([REVOKE, SLASH, SET_EXCLUSION])
    expect(got.unavailable.map((u) => u.msg_type)).toEqual([RENEW, WITHDRAW, SET_UNTIL])
  })

  test('AV24 a corporation holding no relation gets nothing', () => {
    expect(actionsFor(party(9), [])).toEqual({ available: [], unavailable: [] })
  })

  test('AV5 REPAY_SLASH on an entry is available with p_debt and never unavailable', () => {
    const got = actionsFor(O, [{ table: ownerTable(facts(), O, V), extra: [] }])
    expect(got.unavailable.map((u) => u.msg_type)).not.toContain(REPAY)
    const debt = actionsFor(O, [{ table: ownerTable(facts(), O, V), extra: [REPAY] }])
    expect(debt.available).toContain(REPAY)
  })

  test('AV42 every code is one of the nine, every action one of the enum', () => {
    const x = party(1, { ngfOk: false, gfOk: false, barOk: false })
    for (const state of ['PENDING', 'ACTIVE', 'FUTURE', 'BARRED', 'EXPIRED'])
      for (const creationPath of ['ROOT', 'SELF_CREATED', 'ONBOARDING'] as const)
        for (const pending of [false, true]) {
          const f = facts({ state, creationPath, pending })
          const got = actionsFor(x, [
            { table: ownerTable(f, x, V) },
            { table: validatorTable(f, x, x) },
            { table: controllerTable(f) },
            { table: ancestorTable(f, x) },
          ])
          for (const u of got.unavailable) {
            expect(u.reasons.length).toBeGreaterThan(0)
            for (const r of u.reasons) expect(REASON_CODES).toContain(r)
          }
        }
  })
})

describe('AV19 the participation tables', () => {
  const owner = party(1)
  const ctrl = party(3)
  test('repay needs p_debt, slash p_tu and no owner network debt, exclusion always', () => {
    const t = participationTables({ debt: true, tu: true, ownerNetworkDebt: false })
    expect(availableOf(t.owner, owner)).toEqual([REPAY])
    expect(availableOf(t.controller, ctrl)).toEqual([SLASH, SET_EXCLUSION])
    const none = participationTables({ debt: false, tu: false, ownerNetworkDebt: true })
    expect(availableOf(none.owner, owner)).toEqual([])
    expect(availableOf(none.controller, ctrl)).toEqual([SET_EXCLUSION])
    expect(actionsFor(owner, [{ table: none.owner }]).unavailable).toEqual([
      { msg_type: REPAY, reasons: ['WRONG_STATE'] },
    ])
    expect(actionsFor(ctrl, [{ table: none.controller }]).unavailable).toEqual([
      { msg_type: SLASH, reasons: ['NO_TRUST_UNITS', 'OWNER_NETWORK_DEBT'] },
    ])
  })

  test('a corporation failing ngf_ok gets NGF_BLOCKED beside the failing conditions, never beside WRONG_STATE', () => {
    const x = party(1, { ngfOk: false })
    const t = participationTables({ debt: false, tu: true, ownerNetworkDebt: false })
    expect(actionsFor(x, [{ table: t.owner }]).unavailable).toEqual([{ msg_type: REPAY, reasons: ['WRONG_STATE'] }])
    const y = party(3, { ngfOk: false })
    const u = participationTables({ debt: false, tu: false, ownerNetworkDebt: false })
    expect(actionsFor(y, [{ table: u.controller }]).unavailable).toEqual([
      { msg_type: SLASH, reasons: ['NGF_BLOCKED', 'NO_TRUST_UNITS'] },
      { msg_type: SET_EXCLUSION, reasons: ['NGF_BLOCKED'] },
    ])
  })

  test('the owner who is also the controller holds both tables', () => {
    const x = party(1)
    const t = participationTables({ debt: true, tu: true, ownerNetworkDebt: false })
    expect(actionsFor(x, [{ table: t.owner }, { table: t.controller }]).available).toEqual([
      SLASH,
      REPAY,
      SET_EXCLUSION,
    ])
  })
})

describe('AV28-AV29 onboarding eligibility', () => {
  const base = {
    applicant: party(5),
    corporationBarred: false,
    participationBarred: false,
    validatorActive: true,
    validatorCorporationBarOk: true,
    underPending: false,
    underNeverEnding: false,
    underCount: 0,
    liveCount: 0,
    maxEntries: 4,
  }

  test('an applicant with nothing in the way is eligible', () => {
    expect(eligibilityOf(base)).toEqual({ eligible: true, reasons: [] })
  })

  test.each([
    ['NGF_BLOCKED', { applicant: party(5, { ngfOk: false }) }],
    ['EGF_REQUIRED', { applicant: party(5, { gfOk: false }) }],
    ['BARRED_IN_ECOSYSTEM', { applicant: party(5, { barOk: false }) }],
    ['CORPORATION_BARRED', { corporationBarred: true }],
    ['PARTICIPATION_BARRED', { participationBarred: true }],
    ['VALIDATOR_NOT_ACTIVE', { validatorActive: false }],
    ['COUNTERPARTY_BARRED', { validatorCorporationBarOk: false }],
    ['ONBOARDING_PENDING', { underPending: true }],
    ['SUCCESSOR_BLOCKED', { underNeverEnding: true }],
    ['ENTRY_LIMIT', { underCount: 2 }],
    ['ENTRY_LIMIT', { liveCount: 4 }],
  ] as [EligibilityReason, Partial<Parameters<typeof eligibilityOf>[0]>][])('%s', (code, over) => {
    expect(eligibilityOf({ ...base, ...over })).toEqual({ eligible: false, reasons: [code] })
  })

  test('the reasons come once each in the order of the table', () => {
    const got = eligibilityOf({
      ...base,
      applicant: party(5, { ngfOk: false, gfOk: false, barOk: false }),
      corporationBarred: true,
      participationBarred: true,
      validatorActive: false,
      validatorCorporationBarOk: false,
      underPending: true,
      underNeverEnding: true,
      underCount: 3,
      liveCount: 9,
    })
    expect(got.reasons).toEqual([...ELIGIBILITY_REASONS])
    expect(got.eligible).toBe(false)
  })

  test('one entry under the validator and fewer than the maximum in all is not a limit', () => {
    expect(eligibilityOf({ ...base, underCount: 1, liveCount: 3 }).eligible).toBe(true)
  })
})

describe('AV28 the validator role of an applicant role, and AV26 the genesis creation path', () => {
  const schema = (over: Partial<SchemaRow> = {}): SchemaRow => ({
    id: 1,
    ecosystemId: 1,
    issuerMode: 'ISSUER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS',
    verifierMode: 'VERIFIER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS',
    holderMode: 'HOLDER_ONBOARDING_MODE_ISSUER_ONBOARDING_PROCESS',
    rootIds: [],
    ...over,
  })

  test('the modes of the node validatorRole', () => {
    const grantor = schema({
      issuerMode: 'ISSUER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS',
      verifierMode: 'VERIFIER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS',
    })
    expect(validatorRoleFor('ISSUER', schema())).toBe('ECOSYSTEM')
    expect(validatorRoleFor('ISSUER', grantor)).toBe('ISSUER_GRANTOR')
    expect(validatorRoleFor('ISSUER_GRANTOR', grantor)).toBe('ECOSYSTEM')
    expect(validatorRoleFor('ISSUER_GRANTOR', schema())).toBeNull()
    expect(validatorRoleFor('VERIFIER', schema())).toBe('ECOSYSTEM')
    expect(validatorRoleFor('VERIFIER', grantor)).toBe('VERIFIER_GRANTOR')
    expect(validatorRoleFor('VERIFIER_GRANTOR', grantor)).toBe('ECOSYSTEM')
    expect(validatorRoleFor('VERIFIER_GRANTOR', schema())).toBeNull()
    expect(validatorRoleFor('HOLDER', schema())).toBe('ISSUER')
    expect(
      validatorRoleFor('HOLDER', schema({ holderMode: 'HOLDER_ONBOARDING_MODE_NO_ONBOARDING_PROCESS' }))
    ).toBeNull()
    expect(validatorRoleFor('ISSUER', schema({ issuerMode: 'ISSUER_ONBOARDING_MODE_OPEN' }))).toBeNull()
    expect(validatorRoleFor('ECOSYSTEM', schema())).toBeNull()
  })
})
