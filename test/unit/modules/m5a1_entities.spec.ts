import { describe, expect, test } from '@jest/globals'
import { SERVED_TYPES } from '../../../src/api/indexer/entity_keys'
import { dispatchKey, moduleOfEvent } from '../../../src/core/apply/event_key'
import { loadRegistry } from '../../../src/core/registry'
import { entityTableSql, persistedFields } from '../../../src/core/store/entity_table'
import type { Batch, ChainEvent, EntityDef, Fields } from '../../../src/core/types'
import { mergeModuleUnits } from '../../../src/modules/_unit'
import { accreditationUnit } from '../../../src/modules/ac/accreditation'
import { endedAtGenesis, endMarker, expiredMarker, isDue } from '../../../src/modules/ac/end'
import { ACCREDITATION, ACCREDITATION_TYPE } from '../../../src/modules/ac/entities'
import { IGNORED_EVENTS } from '../../../src/modules/ac/ignored'
import { participationAcUnit } from '../../../src/modules/ac/participation'
import {
  ACCREDITATION_END_REASONS,
  ACCREDITATION_ROLES,
  PARTICIPATION_END_REASONS,
  roleName,
  roleOrderSql,
} from '../../../src/modules/ac/roles'
import {
  isEmptyDeposit,
  isLastChangingEvent,
  isZeroDecimal,
  PARTICIPATION_EVENTS,
  participationOfEvent,
  testEmptinessAfterBatch,
} from '../../../src/modules/td/deposit'
import { ledgerUnit } from '../../../src/modules/td/ledger'
import {
  emptyDepositFields,
  PARTICIPATION_TRUST_DEPOSIT,
  participationKey,
} from '../../../src/modules/td/participation'
import { loadFieldRegistry } from '../../helper/registry_shape'

const field = (def: EntityDef, name: string) =>
  def.fields.find((f) => f.name === name) ?? persistedFields(def).find((f) => f.name === name)
const MARKERS = ['deleted', 'deleted_at', 'deleted_height', 'swept_height', 'end_reason', 'deleted_tx_hash']
const names = (def: EntityDef) =>
  persistedFields(def)
    .map((f) => f.name)
    .filter((n) => !MARKERS.includes(n))

const SEC = 1_000_000_000n
const T = 1_800_000_000n * SEC

describe('roles and end reasons', () => {
  test('the roles are in the chain numeric order and the numbers 1 to 6 map to them', () => {
    expect([...ACCREDITATION_ROLES]).toEqual([
      'ISSUER',
      'VERIFIER',
      'ISSUER_GRANTOR',
      'VERIFIER_GRANTOR',
      'ECOSYSTEM',
      'HOLDER',
    ])
    expect([1, 2, 3, 4, 5, 6].map(roleName)).toEqual([...ACCREDITATION_ROLES])
    expect(['1', '6'].map(roleName)).toEqual(['ISSUER', 'HOLDER'])
    expect(roleName('HOLDER')).toBe('HOLDER')
    expect([0, 7, 'x', 'holder', null, undefined].map(roleName)).toEqual([null, null, null, null, null, null])
  })

  test('A6 the order is numeric, not alphabetic', () => {
    expect([...ACCREDITATION_ROLES].sort()).not.toEqual([...ACCREDITATION_ROLES])
    expect(roleOrderSql('role')).toBe(
      "CASE role WHEN 'ISSUER' THEN 1 WHEN 'VERIFIER' THEN 2 WHEN 'ISSUER_GRANTOR' THEN 3 WHEN 'VERIFIER_GRANTOR' THEN 4 WHEN 'ECOSYSTEM' THEN 5 WHEN 'HOLDER' THEN 6 ELSE 0 END"
    )
  })

  test('the end reasons are the rows of the spec table', () => {
    expect([...ACCREDITATION_END_REASONS]).toEqual(['REVOKED', 'SLASHED', 'EXPIRED', 'WITHDRAWN', 'GENESIS_REMOVED'])
    expect([...PARTICIPATION_END_REASONS]).toEqual(['EMPTIED', 'GENESIS_REMOVED'])
  })
})

describe('the Accreditation entity', () => {
  test('its table, key and flags', () => {
    expect(ACCREDITATION.type).toBe(ACCREDITATION_TYPE)
    expect(ACCREDITATION.key).toEqual({ kind: 'chain_id', parts: ['id'], reusable: false })
    expect(ACCREDITATION.deletable).toBe(true)
    expect(ACCREDITATION.seeded).toBe(true)
    expect(entityTableSql(ACCREDITATION)[0]).toContain('CREATE TABLE "accreditation_v"')
    expect(entityTableSql(ACCREDITATION)).toHaveLength(3)
  })

  test('the stored columns are the on-chain fields, the item fields and the marker', () => {
    expect(names(ACCREDITATION)).toEqual([
      'id',
      'schema_id',
      'role',
      'vs_id',
      'created',
      'effective_from',
      'effective_until',
      'validation_fees',
      'issuance_fees',
      'verification_fees',
      'validator_accreditation_id',
      'onboarding_state',
      'onboarding_exp',
      'onboarding_last_state_change',
      'onboarding_fees',
      'onboarding_deposit',
      'onboarding_funding_account',
      'onboarding_summary_digest',
      'issuance_fee_discount',
      'verification_fee_discount',
      'vua_reward_rate',
      'modified',
      'adjusted',
    ])
    expect(persistedFields(ACCREDITATION).map((f) => f.name)).toEqual([...names(ACCREDITATION), ...MARKERS])
  })

  test('R1 nullable fields: the window, the validator, the expiry of the onboarding and the reward rate', () => {
    const nullable = persistedFields(ACCREDITATION)
      .filter((f) => f.nullable)
      .map((f) => f.name)
    expect(nullable).toEqual([
      'effective_from',
      'effective_until',
      'validator_accreditation_id',
      'onboarding_exp',
      'vua_reward_rate',
      'adjusted',
      'deleted_at',
      'deleted_height',
      'swept_height',
      'end_reason',
      'deleted_tx_hash',
    ])
  })

  test('R1 times are whole seconds, fees exact integers, discounts 18 digit decimals', () => {
    expect(field(ACCREDITATION, 'created')?.encode(T + 700_000_000n)).toBe('2027-01-15T08:00:00Z')
    expect(field(ACCREDITATION, 'effective_until')?.encode(null)).toBeNull()
    expect(field(ACCREDITATION, 'validation_fees')?.encode('18446744073709551615')).toBe('18446744073709551615')
    expect(field(ACCREDITATION, 'onboarding_fees')?.encode('1000')).toBe('1000')
    expect(field(ACCREDITATION, 'issuance_fee_discount')?.encode('0.5')).toBe('0.500000000000000000')
    expect(field(ACCREDITATION, 'vua_reward_rate')?.encode(null)).toBeNull()
    expect(field(ACCREDITATION, 'modified')?.kind).toBe('item')
    expect(field(ACCREDITATION, 'adjusted')?.kind).toBe('item')
    expect(ACCREDITATION.hidden).toEqual(['adjusted'])
  })

  test('the joins and the participation are derived, never stored', () => {
    for (const n of [
      'vid',
      'corporation_id',
      'ecosystem_id',
      'validator_vs_id',
      'validator_corporation_id',
      'participation',
    ])
      expect(field(ACCREDITATION, n)?.kind).toBe('derived')
  })

  test('the stored and derived fields of M5a1 are those of the field registry', () => {
    const registry = loadFieldRegistry()
    for (const row of registry.get('Accreditation') ?? []) {
      if (row.owner !== 'M5a1' || row.field.includes('.') || MARKERS.includes(row.field)) continue
      expect({ field: row.field, kind: field(ACCREDITATION, row.field)?.kind }).toEqual({
        field: row.field,
        kind: row.kind,
      })
    }
  })

  test('no later-owned field is declared', () => {
    const later = [
      'accreditation_state',
      'renewal_pending',
      'active',
      'recognized',
      'excluded_above',
      'barred',
      'creation_path',
      'resolved_names',
      'issued',
      'verified',
      'children',
      'tu',
    ]
    for (const n of later) expect(field(ACCREDITATION, n)).toBeUndefined()
  })
})

describe('the ParticipationTrustDeposit entity', () => {
  test('its key is the participation and is reused after the deposit ends', () => {
    expect(PARTICIPATION_TRUST_DEPOSIT.key).toEqual({
      kind: 'composite',
      parts: ['vs_id', 'schema_id', 'role'],
      reusable: true,
    })
    expect(PARTICIPATION_TRUST_DEPOSIT.deletable).toBe(true)
    expect(PARTICIPATION_TRUST_DEPOSIT.seeded).toBe(true)
    expect(entityTableSql(PARTICIPATION_TRUST_DEPOSIT)[0]).toContain('CREATE TABLE "participation_trust_deposit_v"')
    expect(entityTableSql(PARTICIPATION_TRUST_DEPOSIT)).toHaveLength(6)
  })

  test('A1 it holds the five ledger columns beside the key and the entry list', () => {
    expect(names(PARTICIPATION_TRUST_DEPOSIT)).toEqual([
      'vs_id',
      'schema_id',
      'role',
      'tu',
      'fiat_cost',
      'unrepaid_slash',
      'unrepaid_fiat',
      'slash_count',
      'excluded',
      'accreditation_ids',
    ])
    expect(persistedFields(PARTICIPATION_TRUST_DEPOSIT)).toHaveLength(16)
  })

  test('P1 the row id, the identifier and the joins are derived', () => {
    for (const n of ['id', 'vid', 'corporation_id', 'ecosystem_id'])
      expect(field(PARTICIPATION_TRUST_DEPOSIT, n)?.kind).toBe('derived')
  })

  test('ledger values render with 18 digits, the slash count as a number, the entries as strings', () => {
    expect(field(PARTICIPATION_TRUST_DEPOSIT, 'tu')?.encode('0.000003501502002502')).toBe('0.000003501502002502')
    expect(field(PARTICIPATION_TRUST_DEPOSIT, 'tu')?.encode('0')).toBe('0.000000000000000000')
    expect(field(PARTICIPATION_TRUST_DEPOSIT, 'slash_count')?.encode(2)).toBe(2)
    expect(field(PARTICIPATION_TRUST_DEPOSIT, 'accreditation_ids')?.encode([4n, 5n])).toEqual(['4', '5'])
  })

  test('the stored and derived fields are those of the field registry, apart from the ledger columns M5a2 serves', () => {
    const registry = loadFieldRegistry()
    const ledger = ['tu', 'fiat_cost', 'unrepaid_slash', 'unrepaid_fiat', 'slash_count', 'excluded']
    for (const row of registry.get('ParticipationTrustDeposit') ?? []) {
      if (row.kind === 'item') continue
      const declared = field(PARTICIPATION_TRUST_DEPOSIT, row.field)
      if (row.owner === 'M5a1') {
        // the row id is the entry id, so it is derived although the registry calls it stored
        const expected = row.field === 'id' ? 'derived' : row.kind
        expect({ field: row.field, kind: declared?.kind }).toEqual({ field: row.field, kind: expected })
      } else if (ledger.includes(row.field)) {
        expect({ field: row.field, owner: row.owner, kind: declared?.kind }).toEqual({
          field: row.field,
          owner: 'M5a2',
          kind: 'stored',
        })
      } else {
        expect({ field: row.field, declared }).toEqual({ field: row.field, declared: undefined })
      }
    }
  })

  test('the key text is vs_id/schema_id/role', () => {
    expect(participationKey({ vsId: 7, schemaId: 3, role: 'HOLDER' })).toBe('7/3/HOLDER')
  })

  test('a new deposit has the zero ledger, no entries and no exclusion', () => {
    const fields = emptyDepositFields({ vsId: 7, schemaId: 3, role: 'HOLDER' })
    expect(fields).toMatchObject({ vs_id: 7, schema_id: 3, role: 'HOLDER', slash_count: 0, excluded: false })
    expect(fields.accreditation_ids).toEqual([])
    expect(isEmptyDeposit(fields)).toBe(true)
  })
})

describe('the entity keys of the history methods', () => {
  test('both types are served by a history method of their own', () => {
    expect((SERVED_TYPES as readonly string[]).includes(ACCREDITATION_TYPE)).toBe(false)
    expect((SERVED_TYPES as readonly string[]).includes(PARTICIPATION_TRUST_DEPOSIT.type)).toBe(false)
  })
})

const batchOf = (events: ChainEvent[]): Batch => ({
  origin: 'TX',
  txIndex: 0,
  txHash: 'AB',
  msgIndex: 0,
  msg: null,
  proposalId: null,
  signer: null,
  failed: false,
  ante: false,
  events,
})

let seq = 0
const ev = (type: string, module: string, attrs: Record<string, string>): ChainEvent => ({
  type,
  attrs,
  msgIndex: 0,
  mode: null,
  module,
  seq: seq++,
})

const P = { vs_id: '7', schema_id: '3', role: 'VERIFIER' }
const REF = { vsId: 7, schemaId: 3, role: 'VERIFIER' }

describe('the events that change a participation', () => {
  test('each name a participation by its attributes, the root by its schema alone', () => {
    expect(participationOfEvent(ev('start_onboarding', 'ac', { ...P, accreditation_id: '1' }))).toEqual(REF)
    expect(participationOfEvent(ev('create_root_accreditation', 'ac', { vs_id: '7', schema_id: '3' }))).toEqual({
      vsId: 7,
      schemaId: 3,
      role: 'ECOSYSTEM',
    })
    for (const [module, type] of [
      ['ac', 'self_create_accreditation'],
      ['ac', 'revoke_accreditation'],
      ['ac', 'expire_accreditation'],
      ['td', 'mint_trust_units'],
      ['ac', 'set_participation_exclusion'],
      ['ac', 'slash_participation_trust_deposit'],
      ['td', 'repay_slash'],
    ] as const) {
      expect(participationOfEvent(ev(type, module, P))).toEqual(REF)
    }
  })

  test('a withdrawal changes it only when the entry is deleted', () => {
    expect(participationOfEvent(ev('withdraw_onboarding_request', 'ac', { ...P, outcome: 'deleted' }))).toEqual(REF)
    expect(participationOfEvent(ev('withdraw_onboarding_request', 'ac', { ...P, outcome: 'validated' }))).toBeNull()
  })

  test('other events, the network form of repay_slash and an unskipped sweep change none', () => {
    expect(participationOfEvent(ev('renew_onboarding', 'ac', { accreditation_id: '1' }))).toBeNull()
    expect(participationOfEvent(ev('validate_onboarding', 'ac', { accreditation_id: '1' }))).toBeNull()
    expect(participationOfEvent(ev('expire_accreditation_skipped', 'ac', { accreditation_id: '1' }))).toBeNull()
    expect(participationOfEvent(ev('repay_slash', 'td', { corporation_id: '4' }))).toBeNull()
    expect(participationOfEvent(ev('start_onboarding', 'ac', { vs_id: '7', schema_id: '3', role: 'NOPE' }))).toBeNull()
    expect(participationOfEvent(ev('transfer', 'bank', P))).toBeNull()
  })

  test('the table lists exactly these keys', () => {
    expect(Object.keys(PARTICIPATION_EVENTS).sort()).toEqual([
      'ac/create_root_accreditation',
      'ac/expire_accreditation',
      'ac/revoke_accreditation',
      'ac/self_create_accreditation',
      'ac/set_participation_exclusion',
      'ac/slash_participation_trust_deposit',
      'ac/start_onboarding',
      'ac/withdraw_onboarding_request',
      'td/mint_trust_units',
      'td/repay_slash',
    ])
  })
})

describe('A13 the last event of a batch that changes a participation', () => {
  const revoke = (id: string, over: Record<string, string> = {}) =>
    ev('revoke_accreditation', 'ac', { accreditation_id: id, ...P, ...over })
  const slash = ev('slash_participation_trust_deposit', 'ac', P)

  test('in a slash cascade only the last revoke of the participation is the last', () => {
    const [r1, r2, r3] = [revoke('1'), revoke('2'), revoke('3')]
    const batch = batchOf([slash, r1, r2, r3])
    const at = (event: ChainEvent) => isLastChangingEvent({ batch, event }, REF)
    expect([slash, r1, r2, r3].map(at)).toEqual([false, false, false, true])
  })

  test('an event of another participation, or one that changes none, does not count', () => {
    const [a, b] = [revoke('1'), revoke('2', { role: 'HOLDER' })]
    const renew = ev('renew_onboarding', 'ac', { accreditation_id: '9' })
    const batch = batchOf([a, b, renew])
    expect(isLastChangingEvent({ batch, event: a }, REF)).toBe(true)
    expect(isLastChangingEvent({ batch, event: b }, { ...REF, role: 'HOLDER' })).toBe(true)
  })

  test('an end block batch holds the expiries of many participations', () => {
    const events = [revoke('1'), revoke('2', { vs_id: '8' }), revoke('3'), revoke('4', { vs_id: '8' })]
    const batch = batchOf(events)
    const refs = [REF, { ...REF, vsId: 8 }, REF, { ...REF, vsId: 8 }]
    expect(events.map((event, i) => isLastChangingEvent({ batch, event }, refs[i]))).toEqual([false, false, true, true])
  })

  test('the events of a batch are read once, not once per event', () => {
    let reads = 0
    const counted = (attrs: Record<string, string>): Record<string, string> =>
      new Proxy(attrs, {
        get(target, name) {
          if (name === 'vs_id') reads++
          return target[name as string]
        },
      })
    const events = Array.from({ length: 1000 }, (_, i) => {
      const e = ev('expire_accreditation', 'ac', { ...P, vs_id: String(i + 1), accreditation_id: String(i + 1) })
      return { ...e, attrs: counted(e.attrs) }
    })
    const batch = batchOf(events)
    const flags = events.map((event, i) => isLastChangingEvent({ batch, event }, { ...REF, vsId: i + 1 }))
    expect(flags.every(Boolean)).toBe(true)
    expect(reads).toBeLessThanOrEqual(2 * events.length)
  })

  test('a message hook runs after the events and is the last; a copy of the event is matched by its sequence', () => {
    const [a, b] = [revoke('1'), revoke('2')]
    const batch = batchOf([a, b])
    expect(isLastChangingEvent({ batch, event: null }, REF)).toBe(true)
    expect(isLastChangingEvent({ batch, event: { ...a, module: 'ac' } }, REF)).toBe(false)
    expect(isLastChangingEvent({ batch, event: { ...b } }, REF)).toBe(true)
  })

  test('the test returns the EMPTIED marker only at the last event, with the hash of the batch', () => {
    const [a, b] = [revoke('1'), revoke('2')]
    const batch = batchOf([a, b])
    const block = { height: 40, timeNs: T } as never
    const empty: Fields = emptyDepositFields(REF)
    expect(testEmptinessAfterBatch({ block, batch, event: a }, REF, empty)).toBeNull()
    expect(testEmptinessAfterBatch({ block, batch, event: b }, REF, empty)).toEqual({
      deleted: true,
      deleted_at: T,
      deleted_height: 40,
      end_reason: 'EMPTIED',
      deleted_tx_hash: 'AB',
    })
    expect(testEmptinessAfterBatch({ block, batch, event: b }, REF, { ...empty, tu: '0.5' })).toBeNull()
  })
})

describe('P7 the emptiness predicate', () => {
  const empty = emptyDepositFields(REF)

  test('empty means no entries, no units, no cost, no debt, no slash and no exclusion', () => {
    expect(isEmptyDeposit(empty)).toBe(true)
    expect(isEmptyDeposit({ ...empty, accreditation_ids: [3n] })).toBe(false)
    for (const patch of [
      { tu: '0.000000000000000001' },
      { fiat_cost: '0.1' },
      { unrepaid_slash: '2' },
      { slash_count: 1 },
      { excluded: true },
    ]) {
      expect(isEmptyDeposit({ ...empty, ...patch })).toBe(false)
    }
  })

  test('unrepaid_fiat is not part of it', () => {
    expect(isEmptyDeposit({ ...empty, unrepaid_fiat: '5' })).toBe(true)
  })

  test('zeros are read as decimals', () => {
    for (const zero of ['0', '0.000000000000000000', '-0', '00.0', '.0', 0, null, undefined])
      expect(isZeroDecimal(zero)).toBe(true)
    for (const other of ['0.000000000000000001', '1', '-0.5', '10']) expect(isZeroDecimal(other)).toBe(false)
  })

  test('a numeric zero from the database with any scale is empty', () => {
    expect(isEmptyDeposit({ ...empty, tu: '0.000000000000000000', fiat_cost: '0.000000000000000000' })).toBe(true)
  })
})

describe('rule 1 and 2 markers and the due test', () => {
  const entry = (over: Fields = {}): Fields => ({
    onboarding_state: 'VALIDATED',
    effective_until: T + 10n * SEC,
    deleted: false,
    ...over,
  })

  test('a VALIDATED entry is due from the second its end falls on', () => {
    expect(isDue(entry(), T + 9n * SEC + 999_999_999n)).toBe(false)
    expect(isDue(entry(), T + 10n * SEC)).toBe(true)
    expect(isDue(entry(), T + 11n * SEC)).toBe(true)
  })

  test('R18 a renewal is never due, nor an entry with no end, nor an ended one', () => {
    expect(isDue(entry({ onboarding_state: 'PENDING' }), T + 99n * SEC)).toBe(false)
    expect(isDue(entry({ effective_until: null }), T + 99n * SEC)).toBe(false)
    expect(isDue(entry({ deleted: true }), T + 99n * SEC)).toBe(false)
  })

  test('the marker of an end by time has no hash and the end as its time', () => {
    expect(expiredMarker(T + 10n * SEC, 55)).toEqual({
      deleted: true,
      deleted_at: T + 10n * SEC,
      deleted_height: 55,
      swept_height: null,
      end_reason: 'EXPIRED',
      deleted_tx_hash: null,
    })
  })

  test('A3 the marker of an end by a message carries the hash of its transaction', () => {
    expect(endMarker('REVOKED', { height: 9, deletedAtNs: T, txHash: 'FF' })).toMatchObject({
      end_reason: 'REVOKED',
      deleted_at: T,
      deleted_height: 9,
      deleted_tx_hash: 'FF',
      swept_height: null,
    })
  })

  test('R19 an entry due at genesis is seeded ended at the initial height; others are not', () => {
    expect(endedAtGenesis(entry(), T + 20n * SEC, 5)).toMatchObject({
      end_reason: 'EXPIRED',
      deleted_height: 5,
      deleted_at: T + 10n * SEC,
    })
    expect(endedAtGenesis(entry(), T + 5n * SEC, 5)).toBeNull()
    expect(endedAtGenesis(entry({ onboarding_state: 'PENDING' }), T + 20n * SEC, 5)).toBeNull()
  })
})

describe('the units of the modules', () => {
  test('the merge joins handlers and hooks, and names a double', () => {
    const a = async () => undefined
    const merged = mergeModuleUnits('ac', [
      { handlers: { 'ac/a': a }, msgHooks: { '/x.A': a } },
      { handlers: { 'ac/b': a } },
    ])
    expect(Object.keys(merged.handlers)).toEqual(['ac/a', 'ac/b'])
    expect(Object.keys(merged.msgHooks)).toEqual(['/x.A'])
    expect(() => mergeModuleUnits('ac', [{ handlers: { 'ac/a': a } }, { handlers: { 'ac/a': a } }])).toThrow(
      'ac: handler ac/a given twice'
    )
    expect(() =>
      mergeModuleUnits('td', [
        { handlers: {}, msgHooks: { '/x.A': a } },
        { handlers: {}, msgHooks: { '/x.A': a } },
      ])
    ).toThrow('td: msg hook /x.A given twice')
    const restart = async () => undefined
    expect(() =>
      mergeModuleUnits('ac', [
        { handlers: {}, onRestart: restart },
        { handlers: {}, onRestart: restart },
      ])
    ).toThrow('ac: more than one restart step')
  })

  test('the merge runs the seeders and the seed effects in unit order', async () => {
    const order: string[] = []
    const merged = mergeModuleUnits('ac', [
      {
        handlers: {},
        seed: () => {
          order.push('s1')
          return [{ entityType: 'X', key: '1', fields: {} }]
        },
        seedEffects: () => {
          order.push('e1')
        },
      },
      {
        handlers: {},
        seed: async () => {
          order.push('s2')
          return [{ entityType: 'X', key: '2', fields: {} }]
        },
        seedEffects: async () => {
          order.push('e2')
        },
      },
    ])
    const ctx = {} as never
    expect((await merged.seed({}, ctx)).map((r) => r.key)).toEqual(['1', '2'])
    await merged.seedEffects({}, ctx)
    expect(order).toEqual(['s1', 's2', 'e1', 'e2'])
  })

  test('the unit files hold what their units fill them with', () => {
    expect(Object.keys(accreditationUnit.handlers).sort()).toEqual([
      'ac/create_root_accreditation',
      'ac/expire_accreditation',
      'ac/expire_accreditation_skipped',
      'ac/renew_onboarding',
      'ac/revoke_accreditation',
      'ac/self_create_accreditation',
      'ac/set_accreditation_effective_until',
      'ac/start_onboarding',
      'ac/trigger_resolver',
      'ac/validate_onboarding',
      'ac/withdraw_onboarding_request',
    ])
    expect(Object.keys(participationAcUnit.handlers).sort()).toEqual([
      'ac/set_participation_exclusion',
      'ac/slash_participation_trust_deposit',
    ])
    expect(Object.keys(ledgerUnit.handlers).sort()).toEqual(['td/mint_trust_units', 'td/repay_slash'])
  })
})

describe('the ac and td modules', () => {
  test('ac registers the params and the accreditation entities, the expiry tick and its seed order', async () => {
    const registry = await loadRegistry()
    const ac = registry.modules.find((m) => m.name === 'ac')
    expect(ac?.entities.map((e) => e.type)).toEqual(['MODULE_PARAMS', 'ACCREDITATION'])
    expect(Object.keys(ac?.handlers ?? {})).toEqual(
      expect.arrayContaining([
        'ac/update_accreditation_module_parameters',
        'ac/start_onboarding',
        'ac/expire_accreditation',
        'ac/set_participation_exclusion',
        'ac/slash_participation_trust_deposit',
      ])
    )
    expect(ac?.ticks.map((t) => t.name)).toEqual(['ac_expiry', 'ac_shadow', 'ac_counters'])
    expect(ac?.ticks[0].expiry).toBe(true)
    expect(ac?.seedAfter).toEqual(['vs'])
  })

  test('td registers the params and the deposit entities', async () => {
    const registry = await loadRegistry()
    const td = registry.modules.find((m) => m.name === 'td')
    expect(td?.entities.map((e) => e.type)).toEqual([
      'MODULE_PARAMS',
      'PARTICIPATION_TRUST_DEPOSIT',
      'TRUST_DEPOSIT',
      'ECOSYSTEM_BAR',
      'EPOCH',
    ])
    expect(Object.keys(td?.handlers ?? {}).sort()).toEqual([
      'td/close_epoch',
      'td/mint_trust_units',
      'td/repay_slash',
      'td/set_corporation_exclusion',
      'td/slash_trust_deposit',
      'td/update_module_parameters',
    ])
    expect(td?.seedAfter).toEqual(['vs'])
  })

  test('the exchange events are handled and no longer skipped', async () => {
    const registry = await loadRegistry()
    for (const key of ['ac/credential_issuance', 'ac/credential_presentation'])
      expect(registry.skips.has(key)).toBe(false)
  })

  test('A8 the escrow movements of the bank are skipped on purpose', async () => {
    const registry = await loadRegistry()
    expect(IGNORED_EVENTS).toEqual(['bank/transfer', 'bank/coin_spent', 'bank/coin_received'])
    for (const key of IGNORED_EVENTS) {
      expect(registry.skips.has(key)).toBe(true)
      expect(registry.handlers.has(key)).toBe(false)
    }
    const raw = (type: string): ChainEvent => ev(type, '', {})
    expect(['transfer', 'coin_spent', 'coin_received'].map((t) => dispatchKey({ ...raw(t), module: null }))).toEqual(
      IGNORED_EVENTS
    )
  })

  test('the skipped sweep event has no module attribute and is routed to ac anyway', () => {
    const skipped: ChainEvent = { ...ev('expire_accreditation_skipped', '', { accreditation_id: '44' }), module: null }
    expect(moduleOfEvent(skipped)).toBe('ac')
    expect(dispatchKey(skipped)).toBe('ac/expire_accreditation_skipped')
    expect(moduleOfEvent({ ...skipped, module: 'ac' })).toBe('ac')
  })
})
