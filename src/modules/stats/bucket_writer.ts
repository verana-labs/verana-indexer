import type { MetricTouch } from '../../core/metrics/block_end'
import { pgArray } from '../../core/pg_array'
import type { Trx } from '../../core/types'
import { bucketStartNs } from './buckets'
import {
  cumulativeColumn,
  deltaColumn,
  GRANULARITIES,
  KEY_METRICS,
  SCOPE_KINDS,
  STAT_METRIC_NAMES,
  STATS_TABLE,
} from './metrics'
import { PARTICIPATION_KEY_KIND } from './participation_key'
import { latestBefore, lit } from './rows_sql'
import { ACCREDITATION_JOIN } from './touch'

const cols = (prefix: string, fn: (m: string) => string): string[] => STAT_METRIC_NAMES.map((m) => `${prefix}${fn(m)}`)
const list = (values: readonly string[]): string => values.map((v) => `'${v}'`).join(', ')
const rank = (alias: string, values: readonly string[]): string =>
  `CASE ${alias} ${values.map((v, i) => `WHEN '${v}' THEN ${i + 1}`).join(' ')} END`

export interface BucketWrite {
  updated: number
  inserted: number
}

// Writes the HOUR, DAY and MONTH bucket of the block time for every entity the block changed or touched: the value so far
// and the change since the previous existing bucket of the key. New rows get ids by granularity, entity type, id.
export async function writeBuckets(
  trx: Trx,
  height: number,
  timeNs: bigint,
  touches: MetricTouch[]
): Promise<BucketWrite> {
  const h = lit(height)
  const keyMetrics = list(KEY_METRICS)
  const joinKey = 'a.vs_id = k.vs_id AND a.schema_id = k.schema_id AND a.role = k.role'
  const currentOf = (m: string): string => {
    const key = KEY_METRICS.includes(m)
    const kind = key
      ? `CASE WHEN v.entity_type = 'ACCREDITATION' THEN 'PARTICIPATION_KEY' ELSE v.entity_type END`
      : 'v.entity_type'
    const id = key ? `CASE WHEN v.entity_type = 'ACCREDITATION' THEN v.key_id ELSE v.entity_id END` : 'v.entity_id'
    return `COALESCE((SELECT m.value FROM entity_metric_current m WHERE m.kind = ${kind} AND m.id = ${id} AND m.metric = '${m}'), 0) AS ${cumulativeColumn(m)}`
  }
  const buckets = GRANULARITIES.map((g, i) => `('${g}', ${lit(bucketStartNs(timeNs, g))}::int8, ${i + 1})`).join(', ')
  const sql = `
    WITH hit AS (
      SELECT DISTINCT kind, id FROM entity_metric_changes WHERE height = ${h} AND metric IN (${list(STAT_METRIC_NAMES)})
      UNION
      SELECT t.kind, t.id FROM unnest(?::text[], ?::int8[]) AS t(kind, id)
    ), touched AS (
      SELECT kind AS entity_type, id AS entity_id FROM hit WHERE kind IN (${list(SCOPE_KINDS)})
      UNION
      SELECT 'ACCREDITATION', a.entry_id
      FROM hit x
      JOIN participation_metric_keys k ON x.kind = '${PARTICIPATION_KEY_KIND}' AND k.id = x.id
      JOIN accreditation_v a ON ${joinKey} AND a.valid_to IS NULL
      UNION
      SELECT 'ACCREDITATION', a.entry_id
      FROM hit x
      JOIN accreditation_v a ON x.kind = '${ACCREDITATION_JOIN}' AND a.entry_id = x.id AND a.valid_to IS NULL
      JOIN participation_metric_keys k ON ${joinKey}
      WHERE EXISTS (
        SELECT 1 FROM entity_metric_current m
        WHERE m.kind = '${PARTICIPATION_KEY_KIND}' AND m.id = k.id AND m.metric IN (${keyMetrics}) AND m.value <> 0)
    ), keyed AS (
      SELECT t.entity_type, t.entity_id,
        CASE WHEN t.entity_type = 'ACCREDITATION' THEN (
          SELECT k.id FROM accreditation_v a JOIN participation_metric_keys k ON ${joinKey}
          WHERE a.entry_id = t.entity_id AND a.valid_to IS NULL) END AS key_id
      FROM touched t
    ), v AS (
      SELECT v.entity_type, v.entity_id, v.key_id, ${STAT_METRIC_NAMES.map(currentOf).join(', ')} FROM keyed v
    ), cand AS (
      SELECT b.granularity, b.bucket_ns, b.rank AS granularity_rank, v.*,
        ${STAT_METRIC_NAMES.map((m) => `p.${cumulativeColumn(m)} AS p_${m}`).join(', ')}
      FROM (VALUES ${buckets}) AS b(granularity, bucket_ns, rank)
      CROSS JOIN v
      LEFT JOIN LATERAL (${latestBefore('p', { granularity: 'b.granularity', entityType: 'v.entity_type', entityId: 'v.entity_id' }, 'b.bucket_ns', cols('p.', cumulativeColumn).join(', '))}) p ON true
    ), upd AS (
      UPDATE ${STATS_TABLE} r SET
        ${STAT_METRIC_NAMES.map((m) => `${cumulativeColumn(m)} = c.${cumulativeColumn(m)}, ${deltaColumn(m)} = c.${cumulativeColumn(m)} - COALESCE(c.p_${m}, 0)`).join(',\n        ')},
        last_change_height = ${h}, key_id = COALESCE(c.key_id, r.key_id)
      FROM cand c
      WHERE r.granularity = c.granularity AND r.entity_type = c.entity_type AND r.entity_id = c.entity_id
        AND r.bucket_ns = c.bucket_ns
      RETURNING 1
    ), ins AS (
      INSERT INTO ${STATS_TABLE} (id, granularity, bucket_ns, entity_type, entity_id, key_id, first_height, last_change_height,
        ${cols('', cumulativeColumn).join(', ')}, ${cols('', deltaColumn).join(', ')})
      SELECT (SELECT COALESCE(max(id), 0) FROM ${STATS_TABLE})
          + row_number() OVER (ORDER BY c.granularity_rank, ${rank('c.entity_type', SCOPE_KINDS)}, c.entity_id),
        c.granularity, c.bucket_ns, c.entity_type, c.entity_id, c.key_id, ${h}, ${h},
        ${cols('c.', cumulativeColumn).join(', ')},
        ${STAT_METRIC_NAMES.map((m) => `c.${cumulativeColumn(m)} - COALESCE(c.p_${m}, 0)`).join(', ')}
      FROM cand c
      WHERE NOT EXISTS (
        SELECT 1 FROM ${STATS_TABLE} r
        WHERE r.granularity = c.granularity AND r.entity_type = c.entity_type AND r.entity_id = c.entity_id
          AND r.bucket_ns = c.bucket_ns)
      RETURNING 1
    )
    SELECT (SELECT count(*) FROM upd)::int AS updated, (SELECT count(*) FROM ins)::int AS inserted`
  const result = await trx.raw(sql, [pgArray(touches.map((t) => t.kind)), pgArray(touches.map((t) => t.id))])
  const row = result.rows[0] as { updated: number; inserted: number }
  return { updated: Number(row.updated), inserted: Number(row.inserted) }
}
