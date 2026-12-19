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

describe('M5b migrations', () => {
  test('the closure has the descendants and the depth indexes', async () => {
    await applyMigrations(t.db)
    const defs = await indexDefs('accreditation_ancestors')
    expect(Object.keys(defs).sort()).toEqual([
      'accreditation_ancestors_ancestor_idx',
      'accreditation_ancestors_depth_idx',
      'accreditation_ancestors_pkey',
    ])
    expect(defs.accreditation_ancestors_ancestor_idx).toContain('(ancestor_id, entry_id)')
    expect(defs.accreditation_ancestors_depth_idx).toContain('(entry_id, depth)')
  })

  test('the shadow has one partial index per head filter and a CHECK on the state', async () => {
    await applyMigrations(t.db)
    const defs = await indexDefs('accreditation_shadow')
    for (const name of ['state', 'active', 'recognized', 'excluded_above', 'barred', 'renewal', 'from', 'until'])
      expect(defs[`accreditation_shadow_live_${name}_idx`]).toMatch(/WHERE \(?live/)
    expect(defs.accreditation_shadow_counted_idx).toContain('WHERE counted')
    expect(defs.accreditation_shadow_key_idx).toContain('(vs_id, schema_id, role)')
    expect(defs.accreditation_shadow_key_idx).not.toContain('WHERE')
    expect(defs.accreditation_shadow_corporation_idx).not.toContain('WHERE')
    await expect(
      t.db.raw(
        `INSERT INTO accreditation_shadow (entry_id, vs_id, schema_id, role, ecosystem_id, corporation_id, shadow_state)
         VALUES (1, 1, 1, 'ISSUER', 1, 1, 'NOPE')`
      )
    ).rejects.toThrow(/accreditation_shadow_state_chk/)
  })

  test('the counter indexes serve the sync, the sort and the bounds', async () => {
    await applyMigrations(t.db)
    expect((await indexDefs('accreditation_shadow')).accreditation_shadow_counted_diff_idx).toContain(
      'WHERE (counted IS DISTINCT FROM shadow_active)'
    )
    expect((await indexDefs('entity_metric_current')).entity_metric_current_value_idx).toContain(
      '(kind, metric, value, id)'
    )
    expect((await indexDefs('entity_metric_changes')).entity_metric_changes_scan_idx).toContain(
      '(kind, metric, id, height DESC)'
    )
    expect((await indexDefs('trust_deposit_v')).trust_deposit_v_live_tu_idx).toMatch(/\(tu, entry_id\) WHERE/)
    expect((await indexDefs('accreditation_v')).accreditation_v_live_pending_validator_idx).toContain(
      "onboarding_state = 'PENDING'"
    )
  })

  test('the current metric key carries the value', async () => {
    await applyMigrations(t.db)
    const def = async () => (await indexDefs('entity_metric_current')).entity_metric_current_pkey
    expect(await def()).toContain('(kind, id, metric) INCLUDE (value)')
  })

  test('the participation key is unique per (vs_id, schema_id, role)', async () => {
    await applyMigrations(t.db)
    await t.db.raw(`INSERT INTO participation_metric_keys VALUES (1, 7, 3, 'ISSUER')`)
    await expect(t.db.raw(`INSERT INTO participation_metric_keys VALUES (2, 7, 3, 'ISSUER')`)).rejects.toThrow(/unique/)
  })
})
