import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { applyMigrations, openEmptyDb } from '../core/harness'

let t: Awaited<ReturnType<typeof openEmptyDb>>

beforeEach(async () => {
  t = await openEmptyDb()
})
afterEach(async () => {
  await t.close()
})

const indexDefs = async (table: string): Promise<Record<string, string>> => {
  const { rows } = await t.db.raw(
    'SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = current_schema() AND tablename = ?',
    [table]
  )
  return Object.fromEntries((rows as { indexname: string; indexdef: string }[]).map((r) => [r.indexname, r.indexdef]))
}

describe('M5a1 migrations', () => {
  test('the accreditation lists have their indexes, the live and due ones partial', async () => {
    await applyMigrations(t.db)
    const defs = await indexDefs('accreditation_v')
    for (const name of [
      'accreditation_v_vs_idx',
      'accreditation_v_schema_role_idx',
      'accreditation_v_created_idx',
      'accreditation_v_modified_idx',
      'accreditation_v_validator_idx',
      'accreditation_v_live_vs_idx',
      'accreditation_v_live_schema_idx',
      'accreditation_v_live_state_idx',
      'accreditation_v_live_validator_idx',
      'accreditation_v_live_window_idx',
      'accreditation_v_due_idx',
      'accreditation_v_deleted_idx',
    ])
      expect(Object.keys(defs)).toContain(name)
    for (const name of ['live_vs', 'live_schema', 'live_state', 'live_window', 'due'])
      expect(defs[`accreditation_v_${name}_idx`]).toContain('WHERE')
    expect(defs.accreditation_v_due_idx).toContain('effective_until, entry_id')
    expect(defs.accreditation_v_due_idx).toContain("'VALIDATED'")
  })

  test('the deposit lists have their indexes, the live ones partial', async () => {
    await applyMigrations(t.db)
    const defs = await indexDefs('participation_trust_deposit_v')
    for (const name of [
      'participation_trust_deposit_v_vs_idx',
      'participation_trust_deposit_v_schema_role_idx',
      'participation_trust_deposit_v_live_vs_idx',
      'participation_trust_deposit_v_live_schema_idx',
      'participation_trust_deposit_v_live_entryless_idx',
      'participation_trust_deposit_v_live_tu_idx',
      'participation_trust_deposit_v_live_barred_idx',
      'participation_trust_deposit_v_entries_idx',
    ])
      expect(Object.keys(defs)).toContain(name)
    for (const name of ['live_vs', 'live_schema', 'live_entryless', 'live_tu', 'live_barred'])
      expect(defs[`participation_trust_deposit_v_${name}_idx`]).toContain('WHERE')
    expect(defs.participation_trust_deposit_v_entries_idx).toContain('gin')
  })

  const accreditation = (over: Record<string, unknown> = {}) => ({
    entry_id: 1,
    valid_from: 5,
    id: 1,
    schema_id: 3,
    role: 'ISSUER',
    vs_id: 7,
    created: 1,
    validation_fees: '0',
    issuance_fees: '0',
    verification_fees: '0',
    onboarding_state: 'VALIDATED',
    onboarding_last_state_change: 1,
    onboarding_fees: '0',
    onboarding_deposit: '0',
    onboarding_funding_account: '',
    onboarding_summary_digest: '',
    issuance_fee_discount: '0',
    verification_fee_discount: '0',
    modified: 1,
    ...over,
  })

  test('an ended accreditation names one of the five reasons and the state is one of the four', async () => {
    await applyMigrations(t.db)
    for (const [i, reason] of ['REVOKED', 'SLASHED', 'EXPIRED', 'WITHDRAWN', 'GENESIS_REMOVED'].entries()) {
      await t
        .db('accreditation_v')
        .insert(accreditation({ entry_id: i + 1, deleted: true, deleted_at: 9, deleted_height: 9, end_reason: reason }))
    }
    await expect(
      t.db('accreditation_v').insert(accreditation({ entry_id: 9, deleted: true, end_reason: 'EMPTIED' }))
    ).rejects.toThrow(/end_reason/)
    await expect(
      t.db('accreditation_v').insert(accreditation({ entry_id: 10, onboarding_state: 'DONE' }))
    ).rejects.toThrow(/onboarding_state/)
  })

  test('a deposit is ended by EMPTIED or GENESIS_REMOVED only and has a known role', async () => {
    await applyMigrations(t.db)
    const row = (over: Record<string, unknown>) => ({
      entry_id: 1,
      valid_from: 5,
      vs_id: 7,
      schema_id: 3,
      role: 'HOLDER',
      tu: '0',
      fiat_cost: '0',
      unrepaid_slash: '0',
      unrepaid_fiat: '0',
      slash_count: 0,
      excluded: false,
      accreditation_ids: '{}',
      ...over,
    })
    await t.db('participation_trust_deposit_v').insert(row({ deleted: true, end_reason: 'EMPTIED' }))
    await t
      .db('participation_trust_deposit_v')
      .insert(row({ entry_id: 2, deleted: true, end_reason: 'GENESIS_REMOVED' }))
    await expect(
      t.db('participation_trust_deposit_v').insert(row({ entry_id: 3, deleted: true, end_reason: 'REVOKED' }))
    ).rejects.toThrow(/end_reason/)
    await expect(t.db('participation_trust_deposit_v').insert(row({ entry_id: 4, role: 'ROOT' }))).rejects.toThrow(
      /role/
    )
  })
})
