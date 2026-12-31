import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { STAT_METRIC_NAMES } from '../../../src/modules/stats/metrics'
import { applyMigrations, openEmptyDb } from '../core/harness'

let t: Awaited<ReturnType<typeof openEmptyDb>>

beforeEach(async () => {
  t = await openEmptyDb()
})
afterEach(async () => {
  await t.close()
})

describe('M7 migrations', () => {
  test('the table has a cumulative and a delta column per metric, and the indexes of the reads', async () => {
    await applyMigrations(t.db)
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
    await applyMigrations(t.db)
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
