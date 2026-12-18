import path from 'node:path'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import { listMigrationFiles, MIGRATION_NAME } from '../../../src/common/utils/migrations'
import { openEmptyDb } from '../core/harness'

const dir = path.join(process.cwd(), 'src', 'migrations')
const all = listMigrationFiles(dir, '.ts').map((f) => f.slice(0, -3))
const files = all.filter((f) => f.startsWith('m5b_'))
const before = all.filter((f) => f < 'm5b_')

let t: Awaited<ReturnType<typeof openEmptyDb>>

beforeEach(async () => {
  t = await openEmptyDb()
})
afterEach(async () => {
  await t.close()
})

const load = (name: string): Promise<{ up(k: Knex): Promise<void>; down(k: Knex): Promise<void> }> =>
  import(path.join(dir, name))

const upTo = async (names: string[]): Promise<void> => {
  for (const name of names) await (await load(name)).up(t.db)
}

const tables = async (): Promise<string[]> => {
  const { rows } = await t.db.raw(
    'SELECT tablename FROM pg_tables WHERE schemaname = current_schema() ORDER BY tablename'
  )
  return (rows as { tablename: string }[]).map((r) => r.tablename)
}

const shape = async (): Promise<{ columns: unknown[]; indexes: unknown[]; constraints: unknown[] }> => {
  const columns = await t.db.raw(
    `SELECT table_name, column_name, data_type, is_nullable FROM information_schema.columns
     WHERE table_schema = current_schema() ORDER BY 1, 2`
  )
  const indexes = await t.db.raw(
    'SELECT tablename, indexname, indexdef FROM pg_indexes WHERE schemaname = current_schema() ORDER BY 1, 2'
  )
  const constraints = await t.db.raw(
    `SELECT conrelid::regclass::text AS tbl, conname, pg_get_constraintdef(oid) AS def FROM pg_constraint
     WHERE connamespace = current_schema()::regnamespace ORDER BY 1, 2`
  )
  return { columns: columns.rows, indexes: indexes.rows, constraints: constraints.rows }
}

const indexDefs = async (table: string): Promise<Record<string, string>> => {
  const { rows } = await t.db.raw(
    'SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = current_schema() AND tablename = ?',
    [table]
  )
  return Object.fromEntries((rows as { indexname: string; indexdef: string }[]).map((r) => [r.indexname, r.indexdef]))
}

describe('M5b migrations', () => {
  test('the closure, the shadow, the participation key and the counter index migrations, with valid names', () => {
    expect(files).toEqual([
      'm5b_ac_001_closure',
      'm5b_ac_002_shadow',
      'm5b_stats_001_participation_keys',
      'm5b_u2_001_counters',
      'm5b_u2_002_metric_current_include',
    ])
    for (const name of files) expect(MIGRATION_NAME.test(name)).toBe(true)
  })

  test('up adds the three tables, down removes exactly them, and up again restores the shape', async () => {
    await upTo(before)
    const base = await tables()
    const baseShape = await shape()
    await upTo(files)
    const created = await tables()
    expect(created.filter((n) => !base.includes(n))).toEqual([
      'accreditation_ancestors',
      'accreditation_shadow',
      'participation_metric_keys',
    ])
    const upShape = await shape()
    for (const name of [...files].reverse()) await (await load(name)).down(t.db)
    expect(await tables()).toEqual(base)
    expect(await shape()).toEqual(baseShape)
    await upTo(files)
    expect(await shape()).toEqual(upShape)
  })

  test('the closure has the descendants and the depth indexes', async () => {
    await upTo([...before, ...files])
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
    await upTo([...before, ...files])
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

  test('the counter indexes serve the sync, the sort and the bounds, and down drops them', async () => {
    await upTo([...before, ...files])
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
    await (await load('m5b_u2_001_counters')).down(t.db)
    expect((await indexDefs('entity_metric_current')).entity_metric_current_value_idx).toBeUndefined()
    expect((await indexDefs('trust_deposit_v')).trust_deposit_v_live_tu_idx).toBeUndefined()
  })

  test('the current metric key carries the value, and down restores the plain key', async () => {
    await upTo([...before, ...files])
    const def = async () => (await indexDefs('entity_metric_current')).entity_metric_current_pkey
    expect(await def()).toContain('(kind, id, metric) INCLUDE (value)')
    await (await load('m5b_u2_002_metric_current_include')).down(t.db)
    expect(await def()).not.toContain('INCLUDE')
    expect(await def()).toContain('(kind, id, metric)')
  })

  test('the participation key is unique per (vs_id, schema_id, role)', async () => {
    await upTo([...before, ...files])
    await t.db.raw(`INSERT INTO participation_metric_keys VALUES (1, 7, 3, 'ISSUER')`)
    await expect(t.db.raw(`INSERT INTO participation_metric_keys VALUES (2, 7, 3, 'ISSUER')`)).rejects.toThrow(/unique/)
  })

  test('the closure migration fills the rows of entries a database already holds', async () => {
    await upTo(before)
    const row = (id: number, validator: number | null) => ({
      entry_id: id,
      valid_from: 1,
      valid_to: null,
      validator_accreditation_id: validator,
    })
    // a minimal accreditation_v: only the columns the walk reads are set, the rest take defaults where there are any
    const columns = await t.db.raw(
      `SELECT column_name, data_type, is_nullable FROM information_schema.columns
       WHERE table_schema = current_schema() AND table_name = 'accreditation_v'`
    )
    const required = (columns.rows as { column_name: string; data_type: string; is_nullable: string }[]).filter(
      (c) => c.is_nullable === 'NO' && !['entry_id', 'valid_from', 'deleted'].includes(c.column_name)
    )
    const fill = (id: number, validator: number | null) => {
      const out: Record<string, unknown> = row(id, validator)
      for (const c of required)
        if (!(c.column_name in out))
          out[c.column_name] = c.data_type === 'text' ? '' : c.data_type === 'boolean' ? false : 0
      return { ...out, onboarding_state: 'VALIDATED' }
    }
    await t.db('accreditation_v').insert([fill(1, null), fill(2, 1), fill(3, 2)])
    await (await load(files[0])).up(t.db)
    const rows = await t.db('accreditation_ancestors').orderBy(['entry_id', 'depth']).select()
    expect(rows.map((r: Record<string, unknown>) => [Number(r.entry_id), Number(r.ancestor_id), r.depth])).toEqual([
      [2, 1, 1],
      [3, 2, 1],
      [3, 1, 2],
    ])
  })
})
