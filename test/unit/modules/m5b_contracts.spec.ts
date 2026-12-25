import { describe, expect, test } from '@jest/globals'
import type { SeedCtx, TickSource } from '../../../src/core/types'
import { MsgType } from '../../../src/gen/verana/de/v1/msg_type'
import { mergeModuleUnits } from '../../../src/modules/_unit'
import ac from '../../../src/modules/ac'
import {
  ACCREDITATION_STATES,
  ACTION_MSG_TYPES,
  COUNTER_ROLES,
  CREATION_PATHS,
  counterFields,
  derivedParts,
  ELIGIBILITY_REASONS,
  IDENTITY_FIELDS,
  mergeDerivedParts,
  REASON_CODES,
  roleMetric,
} from '../../../src/modules/ac/derived'
import { ACCREDITATION_END_REASONS } from '../../../src/modules/ac/roles'
import { SHADOW_STATES } from '../../../src/modules/ac/shadow'
import { PARTICIPATION_KEY_KIND } from '../../../src/modules/stats/participation_key'
import {
  accreditationFlipSource,
  PARTICIPATION_METRICS,
  participationMetricRefs,
} from '../../../src/modules/stats/walk'
import { STATE_CASES, type StateInputs, T } from '../../fixtures/m5b/state_cases'

const SEC = BigInt(1_000_000_000)

// The state table of the spec, as an oracle for the fixtures: first matching row, whole seconds
function oracle(i: StateInputs, at: bigint): string {
  const t = at - (at % SEC)
  if (i.deleted) return i.endReason as string
  if (i.effectiveFrom === null) return 'PENDING'
  if (i.effectiveUntil !== null && i.effectiveUntil <= t) return 'EXPIRED'
  if (i.barred) return 'BARRED'
  if (i.effectiveFrom > t) return 'FUTURE'
  return 'ACTIVE'
}

describe('the state contract of U1', () => {
  test('the states are the five live ones and the five end reasons', () => {
    expect([...ACCREDITATION_STATES]).toEqual([...SHADOW_STATES])
    expect(new Set(ACCREDITATION_STATES).size).toBe(9)
    for (const reason of ACCREDITATION_END_REASONS) expect(ACCREDITATION_STATES).toContain(reason)
    for (const state of ['PENDING', 'EXPIRED', 'BARRED', 'FUTURE', 'ACTIVE'])
      expect(ACCREDITATION_STATES).toContain(state)
  })

  test('the fixtures give the state the table gives, and cover every state', () => {
    for (const c of STATE_CASES)
      expect({ name: c.name, state: oracle(c.inputs, c.at) }).toEqual({ name: c.name, state: c.expected })
    const seen = new Set(STATE_CASES.map((c) => c.expected))
    for (const state of ACCREDITATION_STATES) expect(seen).toContain(state)
    expect(T % SEC).toBe(BigInt(0))
  })
})

describe('the counter contract of U2', () => {
  test('a family has the field and six per-role fields in the order of the spec; children has no ecosystem field', () => {
    expect(counterFields('accreditations')).toEqual([
      'accreditations',
      'accreditations_ecosystem',
      'accreditations_issuer_grantor',
      'accreditations_issuer',
      'accreditations_verifier_grantor',
      'accreditations_verifier',
      'accreditations_holder',
    ])
    expect(counterFields('participations')).toHaveLength(7)
    expect(counterFields('children')).toEqual([
      'children',
      'children_issuer_grantor',
      'children_issuer',
      'children_verifier_grantor',
      'children_verifier',
      'children_holder',
    ])
    expect(COUNTER_ROLES).toHaveLength(6)
  })

  test('the metric of a role is the field the walk writes', () => {
    for (const role of COUNTER_ROLES)
      expect(counterFields('accreditations')).toContain(roleMetric('accreditations', role))
  })
})

describe('the action types of U3', () => {
  test('the actions are MsgType names in numeric order', () => {
    const numbers = ACTION_MSG_TYPES.map((name) => (MsgType as unknown as Record<string, number>)[name])
    expect(numbers).toEqual([10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 28])
  })

  test('the reasons and the eligibility reasons are the codes of the spec tables, once each', () => {
    expect(REASON_CODES).toHaveLength(9)
    expect(new Set(REASON_CODES).size).toBe(9)
    expect(ELIGIBILITY_REASONS).toHaveLength(10)
    expect(new Set(ELIGIBILITY_REASONS).size).toBe(10)
    expect([...CREATION_PATHS]).toEqual(['ROOT', 'SELF_CREATED', 'ONBOARDING'])
    expect([...IDENTITY_FIELDS]).toHaveLength(5)
  })
})

describe('the derived parts', () => {
  test('seed effects and restart steps run in the order of the parts, ticks are joined', async () => {
    const order: string[] = []
    const tick = (name: string): TickSource => ({ name, nextDue: async () => null, run: async () => undefined })
    const merged = mergeDerivedParts([
      {
        seedEffects: () => void order.push('a-seed'),
        onRestart: () => void order.push('a-restart'),
        ticks: [tick('x')],
      },
      { seedEffects: () => void order.push('b-seed'), ticks: [tick('y')] },
      { onRestart: () => void order.push('c-restart') },
    ])
    await merged.seedEffects({}, {} as SeedCtx)
    await merged.onRestart({} as never, {} as never)
    expect(order).toEqual(['a-seed', 'b-seed', 'a-restart', 'c-restart'])
    expect(merged.ticks.map((t) => t.name)).toEqual(['x', 'y'])
  })

  test('a tick source given by two parts is an error', () => {
    const tick: TickSource = { name: 'same', nextDue: async () => null, run: async () => undefined }
    expect(() => mergeDerivedParts([{ ticks: [tick] }, { ticks: [tick] }])).toThrow(/tick source same given twice/)
  })

  test('the accreditation module registers the closure as its only restart step and the parts add no handler', () => {
    expect(derivedParts).toHaveLength(3)
    expect(typeof ac.onRestart).toBe('function')
    expect(typeof ac.seedEffects).toBe('function')
    expect(ac.ticks.map((t) => t.name)).toEqual(['ac_expiry', 'ac_shadow', 'ac_counters'])
    expect(() =>
      mergeModuleUnits('ac', [
        { handlers: {}, onRestart: () => undefined },
        { handlers: {}, onRestart: () => undefined },
      ])
    ).toThrow(/more than one restart step/)
  })
})

describe('the walk helper', () => {
  test('the six keys of a participation metric: the key, the schema, the ecosystem, the owner, the entry and global', () => {
    const scope = { ref: { vsId: 7, schemaId: 3, role: 'ISSUER' }, ecosystemId: 2, corporationId: 70 }
    expect(participationMetricRefs(scope, 41, PARTICIPATION_METRICS.tu)).toEqual([
      { kind: PARTICIPATION_KEY_KIND, id: 41, metric: 'tu' },
      { kind: 'CREDENTIAL_SCHEMA', id: 3, metric: 'tu' },
      { kind: 'ECOSYSTEM', id: 2, metric: 'tu' },
      { kind: 'CORPORATION', id: 70, metric: 'tu' },
      { kind: 'VERIFIABLE_SERVICE', id: 7, metric: 'tu' },
      { kind: 'GLOBAL', id: 0, metric: 'tu' },
    ])
  })

  test('the flip source has the ancestors and the five fixed scopes, each at the role and role-less metric', () => {
    const source = accreditationFlipSource({ sql: 'SELECT 1, 1', bindings: [] })
    expect(source.sql.split(' UNION ALL ')).toHaveLength(12)
    expect(source.sql).toContain('accreditation_ancestors')
    expect(source.sql).toContain(`'accreditations_' || lower(s.role)`)
    expect(roleMetric('accreditations', 'VERIFIER_GRANTOR')).toBe('accreditations_verifier_grantor')
  })
})
