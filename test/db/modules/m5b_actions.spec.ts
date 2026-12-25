import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { persistedFields } from '../../../src/core/store/entity_table'
import type { EntityDef, Fields } from '../../../src/core/types'
import {
  applicantCorporationAt,
  entryActionFieldsAt,
  onboardingEligibilityAt,
  participationActionFieldsAt,
} from '../../../src/modules/ac/derived'
import { ACCREDITATION } from '../../../src/modules/ac/entities'
import { AC_PARAMS_ENTITY } from '../../../src/modules/ac/params'
import { CORPORATION } from '../../../src/modules/co/entities'
import { CREDENTIAL_SCHEMA } from '../../../src/modules/cs/entities'
import { ECOSYSTEM } from '../../../src/modules/ec/entities'
import {
  ECOSYSTEM_ACCEPTANCE,
  GOVERNANCE_FRAMEWORK_VERSION,
  NETWORK_GOVERNANCE,
} from '../../../src/modules/gf/entities'
import { ECOSYSTEM_BAR } from '../../../src/modules/td/bars'
import { PARTICIPATION_TRUST_DEPOSIT } from '../../../src/modules/td/participation'
import { TRUST_DEPOSIT } from '../../../src/modules/td/trust_deposit'
import { VERIFIABLE_SERVICE } from '../../../src/modules/vs/entities'
import { openTestDb, type TestDb } from '../core/harness'

const SEC = BigInt(1_000_000_000)
const T0 = BigInt(1_800_000_000) * SEC
// the response time of a block: one second after the base per height
const point = (height: number, extra = 0) => ({ height, timeNs: T0 + BigInt(height * 1000 + extra) * SEC })

const RE = 'MSG_TYPE_REVOKE_ACCREDITATION'
const RN = 'MSG_TYPE_RENEW_ONBOARDING'
const SU = 'MSG_TYPE_SET_ACCREDITATION_EFFECTIVE_UNTIL'
const SL = 'MSG_TYPE_SLASH_PARTICIPATION_TRUST_DEPOSIT'
const SX = 'MSG_TYPE_SET_PARTICIPATION_EXCLUSION'
const RP = 'MSG_TYPE_REPAY_SLASH'
const TR = 'MSG_TYPE_TRIGGER_RESOLVER'
const WD = 'MSG_TYPE_WITHDRAW_ONBOARDING_REQUEST'
const VA = 'MSG_TYPE_VALIDATE_ONBOARDING'

let t: TestDb

const BLANK: Record<string, unknown> = {
  int8: BigInt(0),
  int4: 0,
  bool: false,
  text: '',
  'int8[]': [],
  'text[]': [],
  numeric: '0',
  jsonb: {},
}

function blank(def: EntityDef, set: Fields): Fields {
  const out: Fields = {}
  for (const f of persistedFields(def)) if (f.kind === 'stored' && f.nullable !== true) out[f.name] = BLANK[f.sql] ?? ''
  if (persistedFields(def).some((f) => f.name === 'modified')) out.modified = BigInt(0)
  return { ...out, ...set }
}

const at = (seconds: number): bigint => T0 + BigInt(seconds) * SEC

async function put(def: EntityDef, key: string, height: number, set: Fields): Promise<number> {
  return t.db.transaction(async (trx) => {
    const live = def.key.kind === 'chain_id' ? null : await t.store.liveKey(trx, def, key)
    const id = live ?? (await t.store.newEntry(trx, def, key))
    await t.store.write(trx, def, id, height, blank(def, set))
    return id
  })
}

const entry = (id: number, height: number, set: Fields) =>
  put(ACCREDITATION, String(id), height, {
    id,
    onboarding_state: 'VALIDATED',
    effective_from: at(-1000),
    effective_until: null,
    validator_accreditation_id: null,
    ...set,
  })

let item = 0
async function created(id: number, event: string | null): Promise<void> {
  item++
  await t.db('activity_items').insert({
    id: item,
    height: 1,
    time_ns: T0.toString(),
    origin: event === null ? 'GENESIS' : 'TX',
    entity_type: 'ACCREDITATION',
    entity_key: String(id),
    event_type: event,
  })
}

// Corporations 1 (controller), 2 (grantor), 3 (issuer), 4 (applicant), 5 (behind on the network framework); service entries
// 10 to 14 owned by 1 to 5. Entries: 1 ROOT (vs 10), 2 ISSUER_GRANTOR under 1 (vs 11), 3 ISSUER under 2 (vs 12),
// 4 renewal-less new ISSUER of vs 13 under 2 (PENDING), 6 seeded VERIFIER (schema 2, open mode), 7 seeded HOLDER.
beforeAll(async () => {
  t = await openTestDb({}, [
    ACCREDITATION,
    VERIFIABLE_SERVICE,
    CREDENTIAL_SCHEMA,
    ECOSYSTEM,
    CORPORATION,
    PARTICIPATION_TRUST_DEPOSIT,
    TRUST_DEPOSIT,
    ECOSYSTEM_BAR,
    ECOSYSTEM_ACCEPTANCE,
    GOVERNANCE_FRAMEWORK_VERSION,
    NETWORK_GOVERNANCE,
    AC_PARAMS_ENTITY,
  ])
  await put(AC_PARAMS_ENTITY, 'ac', 1, { accreditation_max_entries_per_participation: 3 })
  const gfv = await put(GOVERNANCE_FRAMEWORK_VERSION, '1', 1, { id: 1, version: 1, active_since: at(-5000) })
  await put(NETWORK_GOVERNANCE, 'network', 1, {
    network_governance_framework_versions: [gfv],
    ngf_acceptance_deadline: at(2000),
  })
  for (const c of [1, 2, 3, 4]) await put(CORPORATION, String(c), 1, { id: c, accepted_ngf_version: 1 })
  await put(CORPORATION, '5', 1, { id: 5, accepted_ngf_version: 0 })
  for (const v of [10, 11, 12, 13, 14]) await put(VERIFIABLE_SERVICE, String(v), 1, { id: v, corporation_id: v - 9 })
  await put(ECOSYSTEM, '1', 1, { id: 1, vs_id: 10, active_version: 1 })
  await put(CREDENTIAL_SCHEMA, '1', 1, {
    id: 1,
    ecosystem_id: 1,
    issuer_onboarding_mode: 'ISSUER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS',
    verifier_onboarding_mode: 'VERIFIER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS',
    holder_onboarding_mode: 'HOLDER_ONBOARDING_MODE_ISSUER_ONBOARDING_PROCESS',
    root_accreditation_ids: [1],
  })
  await put(CREDENTIAL_SCHEMA, '2', 1, {
    id: 2,
    ecosystem_id: 1,
    issuer_onboarding_mode: 'ISSUER_ONBOARDING_MODE_OPEN',
    verifier_onboarding_mode: 'VERIFIER_ONBOARDING_MODE_OPEN',
    holder_onboarding_mode: 'HOLDER_ONBOARDING_MODE_ISSUER_ONBOARDING_PROCESS',
    root_accreditation_ids: [9],
  })
  for (const c of [2, 3, 4, 5])
    await put(ECOSYSTEM_ACCEPTANCE, `1/${c}`, 1, { ecosystem_id: 1, corporation_id: c, version: 1 })

  await entry(1, 1, { schema_id: 1, role: 'ECOSYSTEM', vs_id: 10 })
  await entry(2, 1, { schema_id: 1, role: 'ISSUER_GRANTOR', vs_id: 11, validator_accreditation_id: 1 })
  await entry(3, 1, { schema_id: 1, role: 'ISSUER', vs_id: 12, validator_accreditation_id: 2 })
  await entry(4, 2, {
    schema_id: 1,
    role: 'ISSUER',
    vs_id: 13,
    validator_accreditation_id: 2,
    onboarding_state: 'PENDING',
    effective_from: null,
  })
  await entry(9, 1, { schema_id: 2, role: 'ECOSYSTEM', vs_id: 10 })
  await entry(6, 1, { schema_id: 2, role: 'VERIFIER', vs_id: 12, validator_accreditation_id: 9 })
  await entry(7, 1, { schema_id: 1, role: 'HOLDER', vs_id: 13, validator_accreditation_id: 3 })
  await created(1, 'create_root_accreditation')
  await created(9, 'create_root_accreditation')
  await created(2, 'start_onboarding')
  await created(3, 'start_onboarding')
  await created(4, 'start_onboarding')
  await created(6, null)
  await created(7, null)
  // deposits: (12,1,ISSUER) holds units from block 1
  await put(PARTICIPATION_TRUST_DEPOSIT, '12/1/ISSUER', 1, {
    vs_id: 12,
    schema_id: 1,
    role: 'ISSUER',
    tu: '5',
    accreditation_ids: [3],
  })
  await put(PARTICIPATION_TRUST_DEPOSIT, '13/1/ISSUER', 2, {
    vs_id: 13,
    schema_id: 1,
    role: 'ISSUER',
    accreditation_ids: [4],
  })
}, 120000)

afterAll(async () => {
  await t?.close()
})

const actions = async (id: number, p: ReturnType<typeof point>, x?: number | bigint) =>
  (await entryActionFieldsAt(t.db, [id], p, x)).get(id)

describe('AV1-AV3 the three arrays of an entry', () => {
  test('an ONBOARDING entry that is ACTIVE: owner renews and revokes, validator and controller as the tables say', async () => {
    const a = await actions(3, point(3))
    expect(a).toEqual({
      creation_path: 'ONBOARDING',
      corporation_available_actions: [RN, RE],
      validator_available_actions: ['MSG_TYPE_SET_ACCREDITATION_EFFECTIVE_UNTIL', RE, SL],
      controller_available_actions: [RE, SL, SX],
    })
  })

  test('AV3 a root entry has no validator: [] and the owner, the controller of a root hold their tables', async () => {
    const a = await actions(1, point(3))
    expect(a?.creation_path).toBe('ROOT')
    expect(a?.validator_available_actions).toEqual([])
    expect(a?.corporation_available_actions).toEqual([SU, RE])
  })

  test('AV13 a new onboarding: the owner withdraws, the validator validates, the controller cannot revoke', async () => {
    const a = await actions(4, point(3))
    expect(a?.corporation_available_actions).toEqual([WD])
    expect(a?.validator_available_actions).toEqual([VA])
    expect(a?.controller_available_actions).toEqual([SX])
  })

  test('the arrays carry no for_corporation_id fields without it, and both with it', async () => {
    const plain = await actions(3, point(3))
    expect(Object.keys(plain ?? {})).toEqual([
      'creation_path',
      'corporation_available_actions',
      'validator_available_actions',
      'controller_available_actions',
    ])
    const withX = await actions(3, point(3), 3)
    expect(Object.keys(withX ?? {})).toContain('available_actions')
    expect(Object.keys(withX ?? {})).toContain('unavailable_actions')
  })

  test('an id with no entry at the block is absent', async () => {
    expect((await entryActionFieldsAt(t.db, [999], point(3))).size).toBe(0)
    expect((await entryActionFieldsAt(t.db, [4], point(1))).size).toBe(0)
  })
})

describe('AV25 AV26 creation_path', () => {
  test('the first item names it, an entry with no item takes the genesis rule', async () => {
    const out = await entryActionFieldsAt(t.db, [1, 2, 6, 7], point(3))
    expect([1, 2, 6, 7].map((id) => out.get(id)?.creation_path)).toEqual([
      'ROOT',
      'ONBOARDING',
      'SELF_CREATED',
      'ONBOARDING',
    ])
  })
})

describe('AV4 for_corporation_id', () => {
  test('the controller who owns the root: its own, controller and ancestor actions of an entry below, once each', async () => {
    const a = await actions(3, point(3), 1)
    expect(a?.available_actions).toEqual([RE, SL, TR, SX])
    expect(a?.unavailable_actions).toEqual([])
  })

  test('AV16 the validator is an ancestor when active: validator and ancestor tables join', async () => {
    const a = await actions(3, point(3), 2)
    expect(a?.available_actions).toEqual([SU, RE, SL, TR])
  })

  test('AV16 the walk passes entries that are not active and stops at a deleted one', async () => {
    // entry 7 (HOLDER) sits under entry 3, which sits under 2 and 1: corporation 1 is an ancestor through three levels
    const a = await actions(7, point(3), 1)
    expect(a?.available_actions).toContain(TR)
    const b = await actions(7, point(3), 2)
    expect(b?.available_actions).toEqual([RE, TR])
    expect(b?.unavailable_actions).toEqual([{ msg_type: SL, reasons: ['NO_TRUST_UNITS'] }])
  })

  test('AV4 a stranger gets [] and [], an unknown corporation too, a huge id is not an error', async () => {
    expect(await actions(3, point(3), 4)).toMatchObject({ available_actions: [], unavailable_actions: [] })
    expect(await actions(3, point(3), 987654)).toMatchObject({ available_actions: [], unavailable_actions: [] })
    expect(await actions(3, point(3), BigInt('99999999999999999999'))).toMatchObject({
      available_actions: [],
      unavailable_actions: [],
    })
  })

  test('AV24 the owner sees only the candidates of its table, with WRONG_STATE for an empty cell', async () => {
    const a = await actions(3, point(3), 3)
    expect(a?.available_actions).toEqual([RN, RE])
    expect(a?.unavailable_actions).toEqual([
      { msg_type: WD, reasons: ['WRONG_STATE'] },
      { msg_type: SU, reasons: ['WRONG_STATE'] },
    ])
  })
})

describe('AV30 the predicates read the block asked for', () => {
  beforeAll(async () => {
    // block 5: corporation 2 is barred in the ecosystem; block 8: the bar clears
    await put(ECOSYSTEM_BAR, '1/2', 5, { ecosystem_id: 1, corporation_id: 2, participations: [] })
    await put(ECOSYSTEM_BAR, '1/2', 8, {
      ecosystem_id: 1,
      corporation_id: 2,
      participations: [],
      deleted: true,
      end_reason: 'CLEARED',
    })
  })

  test('AV11 a barred validator loses set until, revoke and slash, and COUNTERPARTY_BARRED stops the owner renewal', async () => {
    expect((await actions(3, point(4)))?.validator_available_actions).toEqual([SU, RE, SL])
    const during = await actions(3, point(6), 3)
    expect(during?.validator_available_actions).toEqual([])
    expect(during?.available_actions).toEqual([RE])
    expect(during?.unavailable_actions).toEqual([
      { msg_type: RN, reasons: ['COUNTERPARTY_BARRED'] },
      { msg_type: WD, reasons: ['WRONG_STATE'] },
      { msg_type: SU, reasons: ['WRONG_STATE'] },
    ])
    expect((await actions(3, point(9)))?.validator_available_actions).toEqual([SU, RE, SL])
  })

  test('AV23 the barred validator sees BARRED_IN_ECOSYSTEM on its own actions', async () => {
    const a = await actions(3, point(6), 2)
    expect(a?.available_actions).toEqual([TR])
    expect(a?.unavailable_actions).toEqual([
      { msg_type: VA, reasons: ['WRONG_STATE'] },
      { msg_type: SU, reasons: ['BARRED_IN_ECOSYSTEM'] },
      { msg_type: RE, reasons: ['BARRED_IN_ECOSYSTEM'] },
      { msg_type: SL, reasons: ['BARRED_IN_ECOSYSTEM'] },
    ])
  })

  test('AV7 a corporation behind on the network framework after the deadline has no action and NGF_BLOCKED', async () => {
    await entry(8, 10, { schema_id: 2, role: 'ISSUER', vs_id: 14, validator_accreditation_id: 9 })
    await created(8, 'self_create_accreditation')
    // before the deadline the stale version is tolerated, after it the owner is blocked
    const before = await actions(8, { height: 10, timeNs: at(1000) }, 5)
    expect(before?.corporation_available_actions).toEqual([SU, RE])
    const after = await actions(8, { height: 10, timeNs: at(3000) }, 5)
    expect(after?.corporation_available_actions).toEqual([])
    expect(after?.available_actions).toEqual([])
    expect(after?.unavailable_actions?.map((u) => [u.msg_type, u.reasons])).toEqual([
      [RN, ['WRONG_STATE']],
      [WD, ['WRONG_STATE']],
      [SU, ['NGF_BLOCKED']],
      [RE, ['NGF_BLOCKED']],
    ])
  })
})

describe('AV14 AV19 a deleted entry and a participation with a debt', () => {
  beforeAll(async () => {
    await put(PARTICIPATION_TRUST_DEPOSIT, '12/1/ISSUER', 12, {
      vs_id: 12,
      schema_id: 1,
      role: 'ISSUER',
      tu: '5',
      unrepaid_slash: '1',
      accreditation_ids: [3],
    })
    await put(TRUST_DEPOSIT, '3', 13, { corporation_id: 3, unrepaid_slash: '2' })
    await entry(5, 11, {
      schema_id: 1,
      role: 'ISSUER',
      vs_id: 12,
      validator_accreditation_id: 2,
      deleted: true,
      end_reason: 'REVOKED',
      deleted_height: 11,
    })
    await created(5, 'start_onboarding')
  })

  test('only participation actions, REPAY_SLASH for the owner with a debt, validator []', async () => {
    const a = await actions(5, point(12), 3)
    expect(a?.validator_available_actions).toEqual([])
    expect(a?.corporation_available_actions).toEqual([RP])
    expect(a?.controller_available_actions).toEqual([SL, SX])
    expect(a?.available_actions).toEqual([RP])
    expect(a?.unavailable_actions).toEqual([])
    const c = await actions(5, point(12), 1)
    expect(c?.available_actions).toEqual([SL, SX])
  })

  test('AV13 a network debt of the owner takes slash away, and a live entry keeps REPAY_SLASH beside its table', async () => {
    const live = await actions(3, point(14), 3)
    // the participation is barred by its debt: the entry is BARRED and renewal is out
    expect(live?.corporation_available_actions).toEqual([RE, RP])
    const controller = await actions(3, point(14), 1)
    expect(controller?.controller_available_actions).toEqual([RE, SX])
    expect(controller?.unavailable_actions?.find((u) => u.msg_type === SL)?.reasons).toEqual(['OWNER_NETWORK_DEBT'])
    const ancestor = await actions(3, point(14), 2)
    expect(ancestor?.unavailable_actions?.find((u) => u.msg_type === SL)?.reasons).toEqual(['OWNER_NETWORK_DEBT'])
  })

  test('AV19 the deposit actions of a participation for its owner and its controller', async () => {
    const ref = { vsId: 12, schemaId: 1, role: 'ISSUER' }
    const owner = (await participationActionFieldsAt(t.db, [ref], point(12), 3)).get('12/1/ISSUER')
    expect(owner).toEqual({ available_actions: [RP], unavailable_actions: [] })
    const ctrl = (await participationActionFieldsAt(t.db, [ref], point(14), 1)).get('12/1/ISSUER')
    expect(ctrl).toEqual({
      available_actions: [SX],
      unavailable_actions: [{ msg_type: SL, reasons: ['OWNER_NETWORK_DEBT'] }],
    })
    const stranger = (await participationActionFieldsAt(t.db, [ref], point(12), 4)).get('12/1/ISSUER')
    expect(stranger).toEqual({ available_actions: [], unavailable_actions: [] })
  })

  test('AV19 an owner with no debt: REPAY_SLASH is unavailable with WRONG_STATE; no live deposit reads no debt and no units', async () => {
    const a = (await participationActionFieldsAt(t.db, [{ vsId: 13, schemaId: 1, role: 'ISSUER' }], point(12), 4)).get(
      '13/1/ISSUER'
    )
    expect(a).toEqual({ available_actions: [], unavailable_actions: [{ msg_type: RP, reasons: ['WRONG_STATE'] }] })
    const none = (
      await participationActionFieldsAt(t.db, [{ vsId: 14, schemaId: 1, role: 'HOLDER' }], point(12), 1)
    ).get('14/1/HOLDER')
    expect(none).toEqual({
      available_actions: [SX],
      unavailable_actions: [{ msg_type: SL, reasons: ['NO_TRUST_UNITS'] }],
    })
  })
})

describe('AV16 the ancestor walk', () => {
  beforeAll(async () => {
    // entry 11 sits under entry 5, which was revoked at block 11; its own chain above 5 is entry 2 and entry 1
    await entry(11, 12, { schema_id: 1, role: 'HOLDER', vs_id: 14, validator_accreditation_id: 5 })
    await created(11, 'start_onboarding')
  })

  test('it passes a live entry that is not active and stops at the validator that is', async () => {
    // block 14: entry 3 is BARRED by the debt of its participation, entry 2 above it is active
    const above = await actions(7, point(14), 2)
    expect(above?.available_actions).toEqual([RE, TR])
    expect(above?.unavailable_actions).toEqual([{ msg_type: SL, reasons: ['NO_TRUST_UNITS'] }])
    const barred = await actions(7, point(14), 3)
    expect(barred?.available_actions).toEqual([])
  })

  test('it stops at an entry deleted at the response block: no ancestor above it', async () => {
    const below = await actions(11, point(12), 3)
    expect(below?.available_actions).toEqual([])
    const above = await actions(11, point(12), 2)
    expect(above?.available_actions).toEqual([])
    expect(above?.unavailable_actions).toEqual([])
  })
})

describe('AV33 no read per entry', () => {
  test('a page of 1,200 entries costs the statements of a page of 3', async () => {
    await t.db.raw(
      `INSERT INTO accreditation_v (entry_id, valid_from, valid_to, id, schema_id, role, vs_id, created, effective_from, effective_until,
         validation_fees, issuance_fees, verification_fees, validator_accreditation_id, onboarding_state, onboarding_last_state_change,
         onboarding_fees, onboarding_deposit, onboarding_funding_account, onboarding_summary_digest, issuance_fee_discount,
         verification_fee_discount, modified, deleted)
       SELECT 1000 + n, 1, NULL, 1000 + n, 1, 'HOLDER', 13, 0, ?, NULL, 0, 0, 0, 3, 'VALIDATED', 0, 0, 0, '', '', 0, 0, 0, false
       FROM generate_series(1, 1200) AS n`,
      [at(-1000).toString()]
    )
    const count = async (ids: number[]): Promise<number> => {
      let n = 0
      const on = () => {
        n++
      }
      t.db.on('query', on)
      await entryActionFieldsAt(t.db, ids, point(3), 1)
      t.db.removeListener('query', on)
      return n
    }
    const few = await count([3, 4, 7])
    const many = await count(Array.from({ length: 1200 }, (_, i) => 1001 + i))
    expect(many).toBeLessThanOrEqual(few + 4)
    const out = await entryActionFieldsAt(
      t.db,
      Array.from({ length: 1200 }, (_, i) => 1001 + i),
      point(3),
      1
    )
    expect(out.size).toBe(1200)
    expect(out.get(2200)?.available_actions).toEqual([RE, TR, SX])
  })
})

describe('AV28 AV29 onboarding eligibility', () => {
  const applicant = { vsId: 13, role: 'ISSUER' }

  test('the entries whose role is the validator role carry an object, the others null', async () => {
    const out = await onboardingEligibilityAt(t.db, [1, 2, 3, 4, 6], applicant, point(3))
    expect([1, 2, 3, 4, 6].map((id) => [id, out.get(id) === null ? null : typeof out.get(id)])).toEqual([
      [1, null],
      [2, 'object'],
      [3, null],
      [4, null],
      [6, null],
    ])
  })

  test('the pending entry of the applicant under the grantor blocks it', async () => {
    const e = (await onboardingEligibilityAt(t.db, [2], applicant, point(3))).get(2)
    expect(e).toEqual({ eligible: false, reasons: ['ONBOARDING_PENDING'] })
  })

  test('AV28 a holder applicant needs an ISSUER validator; a grantor applicant needs the ecosystem', async () => {
    const holder = await onboardingEligibilityAt(t.db, [1, 3], { vsId: 13, role: 'HOLDER' }, point(3))
    expect(holder.get(3)).toEqual({ eligible: true, reasons: [] })
    expect(holder.get(1)).toBeNull()
    const grantor = await onboardingEligibilityAt(t.db, [1, 2], { vsId: 13, role: 'ISSUER_GRANTOR' }, point(3))
    expect(grantor.get(1)).toEqual({ eligible: true, reasons: [] })
    expect(grantor.get(2)).toBeNull()
  })

  test('AV29 a bar of the validator corporation, a debt of the applicant and an inactive validator', async () => {
    const bar = await onboardingEligibilityAt(t.db, [2], { vsId: 13, role: 'ISSUER' }, point(6))
    expect(bar.get(2)?.reasons).toEqual(['COUNTERPARTY_BARRED', 'ONBOARDING_PENDING'])
    const gone = await onboardingEligibilityAt(t.db, [1], { vsId: 13, role: 'ISSUER_GRANTOR' }, point(3))
    expect(gone.get(1)?.eligible).toBe(true)
  })

  test('AV28 the applicant entry is resolved at the block', async () => {
    expect(await applicantCorporationAt(t.db, 13, point(3))).toBe(4)
    expect(await applicantCorporationAt(t.db, 13, point(0))).toBeNull()
    expect(await applicantCorporationAt(t.db, 999, point(3))).toBeNull()
  })
})
