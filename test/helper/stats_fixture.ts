import type { Knex } from 'knex'
import type { MetricRef, Trx } from '../../src/core/types'
import { registerStatsBlockEnd } from '../../src/modules/stats/block_end'
import { STAT_METRIC_NAMES } from '../../src/modules/stats/metrics'
import type { TestDb } from '../db/core/harness'

export const SEC = BigInt(1_000_000_000)

// Seconds since 1970 of a UTC instant, as nanoseconds
export const ns = (iso: string, extra = 0): bigint => BigInt(Date.parse(iso)) * BigInt(1_000_000) + BigInt(extra)

export const ref = (kind: string, id: number, metric: string): MetricRef => ({ kind, id, metric })

// One block as the applier ends it: the handlers' deltas, then the flush with the block time
export async function block(
  t: TestDb,
  height: number,
  timeNs: bigint,
  fn: (trx: Trx) => void | Promise<void> = () => undefined
): Promise<void> {
  registerStatsBlockEnd()
  await t.db.transaction(async (trx) => {
    await fn(trx)
    await t.metrics.flush(trx, height, timeNs)
  })
}

export interface StatsRowText {
  id: string
  granularity: string
  bucket_ns: string
  entity_type: string
  entity_id: string
  key_id: string | null
  first_height: string
  last_change_height: string
  [column: string]: string | null
}

export const statsRows = async (db: Knex): Promise<StatsRowText[]> =>
  (
    await db.raw(
      `SELECT id::text, granularity, bucket_ns::text, entity_type, entity_id::text, key_id::text, first_height::text, last_change_height::text,
       ${STAT_METRIC_NAMES.flatMap((m) => [`c_${m}::text AS c_${m}`, `d_${m}::text AS d_${m}`]).join(', ')}
     FROM stats_row ORDER BY stats_row.id`
    )
  ).rows as StatsRowText[]

export const rowOf = async (
  db: Knex,
  granularity: string,
  entityType: string,
  entityId: number,
  bucketNs: bigint
): Promise<StatsRowText | undefined> =>
  (await statsRows(db)).find(
    (r) =>
      r.granularity === granularity &&
      r.entity_type === entityType &&
      r.entity_id === String(entityId) &&
      r.bucket_ns === bucketNs.toString()
  )

// Inserts a row of a version table with the given columns; every other NOT NULL column gets a neutral value
export async function insertVersion(
  db: Knex,
  table: string,
  entryId: number,
  from: number,
  values: Record<string, unknown>
): Promise<void> {
  const { rows } = await db.raw(
    `SELECT column_name, data_type, udt_name FROM information_schema.columns
     WHERE table_schema = current_schema() AND table_name = ? AND is_nullable = 'NO' AND column_default IS NULL`,
    [table]
  )
  const row: Record<string, unknown> = {}
  for (const c of rows as { column_name: string; data_type: string; udt_name: string }[]) {
    if (c.data_type === 'ARRAY') row[c.column_name] = []
    else if (c.data_type === 'boolean') row[c.column_name] = false
    else if (c.data_type === 'text') row[c.column_name] = ''
    else if (c.data_type === 'jsonb' || c.data_type === 'json') row[c.column_name] = '{}'
    else row[c.column_name] = 0
  }
  await db(table).insert({ ...row, ...values, entry_id: String(entryId), valid_from: String(from) })
}
