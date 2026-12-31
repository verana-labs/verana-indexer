import { describe, expect, test } from '@jest/globals'
import { dispatchKey } from '../../../../src/core/apply/event_key'
import type { ChainEvent, Fields, SeedCtx } from '../../../../src/core/types'
import { accreditationUnit } from '../../../../src/modules/ac/accreditation'
import { expiredMarker } from '../../../../src/modules/ac/end'
import { seedAccreditations } from '../../../../src/modules/ac/seed'
import { coinAmount, messageTime, withoutSweep } from '../../../../src/modules/ac/values'

const SEC = 1_000_000_000n
const T = 1_800_000_000n * SEC

describe('the unit', () => {
  test('it owns the eleven accreditation events', () => {
    expect(Object.keys(accreditationUnit.handlers ?? {}).sort()).toEqual(
      [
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
      ].sort()
    )
  })

  test('the handler keys are the dispatch keys of the node events', () => {
    const event = { type: 'start_onboarding', module: 'ac', attrs: {}, msgIndex: 0, mode: null, seq: 0 } as ChainEvent
    expect(dispatchKey(event)).toBe('ac/start_onboarding')
  })
})

describe('the event values', () => {
  test('a coin attribute gives its amount, an absent one 0', () => {
    const at = (attrs: Record<string, string>) => ({ event: { attrs } }) as never
    expect(coinAmount(at({ fees: '1000uvna' }), 'fees')).toBe('1000')
    expect(coinAmount(at({}), 'fees')).toBe('0')
    expect(coinAmount(at({ fees: '' }), 'fees')).toBe('0')
    expect(() => coinAmount(at({ fees: 'uvna' }), 'fees')).toThrow(RangeError)
  })

  test('a message time is in whole seconds and unset is null', () => {
    expect(messageTime('2026-12-16T12:08:21.9Z')).toBe(1_797_422_901n * SEC)
    expect(messageTime(null)).toBeNull()
    expect(messageTime('0001-01-01T00:00:00Z')).toBeNull()
  })

  test('the sweep is left out of a message marker', () => {
    const marker = expiredMarker(T, 5)
    expect(marker.swept_height).toBeDefined()
    const { swept_height: _unused, ...rest } = marker
    expect(withoutSweep(marker)).toEqual(rest)
  })
})

const entry = (over: Record<string, unknown> = {}) => ({
  id: '4',
  schema_id: '2',
  role: 'ISSUER',
  vs_id: '9',
  created: '2026-12-01T00:00:00Z',
  effective_from: '2026-12-01T00:00:00Z',
  effective_until: '2099-01-01T00:00:00Z',
  validation_fees: '3',
  issuance_fees: '',
  verification_fees: '5',
  validator_accreditation_id: '0',
  onboarding_state: 'VALIDATED',
  onboarding_exp: null,
  onboarding_last_state_change: '2026-12-01T00:00:00Z',
  onboarding_fees: '0',
  onboarding_deposit: '0',
  onboarding_funding_account: '',
  onboarding_summary_digest: '',
  issuance_fee_discount: '0.5',
  verification_fee_discount: '0',
  vua_reward_rate: '',
  ...over,
})

const seed = (
  list: unknown[],
  held: Map<number, { fields: Fields }> = new Map(),
  initialHeight = 589,
  genesisTimeNs = T
) =>
  seedAccreditations({ ac: { accreditations: list } }, {
    trx: {},
    genesis: { initialHeight, genesisTimeNs },
    store: { getMany: async () => held },
  } as unknown as SeedCtx)

describe('genesis seeding of ac.accreditations', () => {
  test('every field is given as exported: names for roles and states, none for validator 0 and an empty rate', async () => {
    const [record] = await seed([entry()])
    expect(record.entityType).toBe('ACCREDITATION')
    expect(record.key).toBe('4')
    expect(record.fields).toMatchObject({
      id: 4,
      role: 'ISSUER',
      onboarding_state: 'VALIDATED',
      validator_accreditation_id: null,
      issuance_fees: '0',
      vua_reward_rate: null,
      issuance_fee_discount: '0.5',
    })
    expect(record.fields.deleted).toBeUndefined()
  })

  test('numeric roles and states and whole-second times are read', async () => {
    const [record] = await seed([
      entry({ role: 'ISSUER', onboarding_state: '2', created: '1797422901', onboarding_exp: '0' }),
    ])
    expect(record.fields).toMatchObject({
      onboarding_state: 'VALIDATED',
      created: 1_797_422_901n * SEC,
      onboarding_exp: null,
    })
  })

  test('an entry due at the genesis time is seeded ended at the initial height with the end as its deleted_at', async () => {
    const [record] = await seed(
      [entry({ effective_until: '2026-12-10T00:00:00Z' })],
      new Map(),
      589,
      1_797_800_000n * SEC
    )
    expect(record.fields).toMatchObject({
      deleted: true,
      end_reason: 'EXPIRED',
      deleted_height: 589,
      deleted_tx_hash: null,
    })
  })

  test('an entry the index holds ended keeps its own marker', async () => {
    const held = new Map([
      [
        4,
        {
          fields: {
            deleted: true,
            deleted_at: 7n,
            deleted_height: 12,
            swept_height: 13,
            end_reason: 'REVOKED',
            deleted_tx_hash: 'AA',
          },
        },
      ],
    ])
    const [record] = await seed([entry({ effective_until: '2026-12-10T00:00:00Z' })], held, 589, 1_797_800_000n * SEC)
    expect(record.fields).toMatchObject({
      deleted: true,
      end_reason: 'REVOKED',
      deleted_height: 12,
      swept_height: 13,
      deleted_tx_hash: 'AA',
    })
  })

  test('a due entry the index holds live and unchanged is left to its sweep, a changed one is seeded ended', async () => {
    const due = entry({ effective_until: '2026-12-10T00:00:00Z' })
    const [plain] = await seed([due], new Map(), 589, 1_790_000_000n * SEC)
    const held = new Map([[4, { fields: plain.fields }]])
    const [same] = await seed([due], held, 589, 1_797_800_000n * SEC)
    expect(same.fields.deleted).toBeUndefined()
    const [changed] = await seed([{ ...due, issuance_fees: '9' }], held, 589, 1_797_800_000n * SEC)
    expect(changed.fields.deleted).toBe(true)
  })

  test('an unknown onboarding state is refused', async () => {
    await expect(seed([entry({ onboarding_state: 'DONE' })])).rejects.toThrow('onboarding_state')
  })

  test('an empty export gives no record', async () => {
    expect(await seed([])).toEqual([])
  })
})
