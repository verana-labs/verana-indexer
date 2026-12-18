import path from 'node:path'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import { listMigrationFiles, MIGRATION_NAME } from '../../../src/common/utils/migrations'
import { STAT_METRIC_NAMES } from '../../../src/modules/stats/metrics'
import { openEmptyDb } from '../core/harness'

const dir = path.join(process.cwd(), 'src', 'migrations')
const all = listMigrationFiles(dir, '.ts').map((f) => f.slice(0, -3))
const files = all.filter((f) => f.startsWith('m7_'))
const before = all.filter((f) => f < 'm7_')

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

describe('M7 migrations', () => {
  test('the statistics rows migration, with a valid name', () => {
    expect(files).toEqual(['m7_stats_001_rows'])
    for (const name of files) expect(MIGRATION_NAME.test(name)).toBe(true)
  })

  test('up adds the table and the height index, down removes exactly them, and up again restores the shape', async () => {
    await upTo(before)
    const base = await tables()
    const baseShape = await shape()
    await upTo(files)
    expect((await tables()).filter((n) => !base.includes(n))).toEqual(['stats_row'])
    const upShape = await shape()
    for (const name of [...files].reverse()) await (await load(name)).down(t.db)
    expect(await tables()).toEqual(base)
    expect(await shape()).toEqual(baseShape)
    await upTo(files)
    expect(await shape()).toEqual(upShape)
  })

  test('the table has a cumulative and a delta column per metric, and the indexes of the reads', async () => {
    await upTo([...before, ...files])
    const { rows } = await t.db.raw(
      `SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'stats_row'`
    )
    const names = (rows as { column_name: string }[]).map((r) => r.column_name)
    for (const m of STAT_METRIC_NAMES) expect(names).toEqual(expect.arrayContaining([`c_${m}`, `d_${m}`]))
    expect(names).toHaveLength(8 + 2 * STAT_METRIC_NAMES.length)
    const { rows: idx } = await t.db.raw(
      `SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = current_schema() AND tablename IN ('stats_row', 'entity_metric_changes')`
    )
    const defs = Object.fromEntries(
      (idx as { indexname: string; indexdef: string }[]).map((r) => [r.indexname, r.indexdef])
    )
    expect(defs.stats_row_pkey).toContain('(id)')
    expect(defs.stats_row_natural_key).toContain('(granularity, entity_type, entity_id, bucket_ns)')
    expect(defs.stats_row_scan_idx).toContain('(entity_type, granularity, bucket_ns, entity_id)')
    expect(defs.entity_metric_changes_height_idx).toContain('(height)')
  })

  test('the natural key is unique and the checks refuse unknown granularities and scopes', async () => {
    await upTo([...before, ...files])
    const row = (over: Record<string, unknown>) => ({
      id: 1,
      granularity: 'HOUR',
      bucket_ns: 0,
      entity_type: 'GLOBAL',
      entity_id: 0,
      first_height: 1,
      last_change_height: 1,
      ...over,
    })
    await t.db('stats_row').insert(row({}))
    await expect(t.db('stats_row').insert(row({ id: 2 }))).rejects.toThrow(/stats_row_natural_key/)
    await expect(t.db('stats_row').insert(row({ id: 3, granularity: 'WEEK' }))).rejects.toThrow(/granularity_chk/)
    await expect(t.db('stats_row').insert(row({ id: 4, entity_type: 'PARTICIPATION_KEY' }))).rejects.toThrow(
      /entity_type_chk/
    )
    await expect(
      t.db('stats_row').insert(row({ id: 5, bucket_ns: 3600, first_height: 5, last_change_height: 4 }))
    ).rejects.toThrow(/heights_chk/)
  })
})
