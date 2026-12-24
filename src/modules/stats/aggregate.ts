import type { Db } from '../../core/types'
import type { TileRun } from './buckets'
import { cumulativeColumn, deltaColumn, type MetricValues, STAT_METRIC_NAMES, STATS_TABLE, zeroValues } from './metrics'
import { checkEntityType, latestBefore, lit, valueAtSql } from './rows_sql'

// Past every bucket start, and below the overflow of adding one
const NO_LIMIT = '4611686018427387903'

const INT8_MAX = 2n ** 63n - 1n

// A bound of the request may lie outside int8; no bucket start does, so the clamped run holds the same buckets. The
// lower end is -INT8_MAX because `-9223372036854775808::int8` reads as the negation of an out-of-range literal.
const int8Ns = (t: bigint): string => lit(t > INT8_MAX ? INT8_MAX : t < -INT8_MAX ? -INT8_MAX : t)

// For each id and run, the deltas of the buckets of the run summed as the difference of two cumulatives: the last bucket of
// the run as it stood after block `height`, minus the last bucket before the run. At most two bucket rows per id and run.
function totalsSql(
  entityType: string,
  ids: string,
  runs: TileRun[],
  height: number,
  metrics: readonly string[]
): string {
  const h = lit(height)
  const type = `'${checkEntityType(entityType)}'`
  const runRows = runs
    .map((r, i) => `(${i}, '${r.granularity}', ${int8Ns(r.fromNs)}::int8, ${int8Ns(r.untilNs)}::int8)`)
    .join(', ')
  const key = (alias: string) => ({ granularity: `${alias}.granularity`, entityType: type, entityId: 'i.entity_id' })
  const last = latestBefore(
    'l',
    key('rn'),
    `LEAST(rn.until_ns, (SELECT b.time_ns + 1 FROM blocks b WHERE b.height = ${h}), ${NO_LIMIT})`,
    'l.bucket_ns, l.entity_type, l.entity_id, l.key_id, l.last_change_height, ' +
      metrics.map((m) => `l.${cumulativeColumn(m)}`).join(', '),
    `l.first_height <= ${h}`
  )
  const before = latestBefore('p', key('rn'), 'rn.from_ns', metrics.map((m) => `p.${cumulativeColumn(m)}`).join(', '))
  const sums = metrics
    .map((m) => {
      const end = `CASE WHEN e.last_change_height <= ${h} THEN e.${cumulativeColumn(m)} ELSE ${valueAtSql('e', m, height)} END`
      return `sum(${end} - COALESCE(e.p_${m}, 0))::text AS ${deltaColumn(m)}`
    })
    .join(', ')
  return `
    SELECT e.entity_id::text AS entity_id, ${sums}
    FROM (
      SELECT i.entity_id, l.last_change_height, l.entity_type, l.key_id, ${metrics.map((m) => `l.${cumulativeColumn(m)}, p.${cumulativeColumn(m)} AS p_${m}`).join(', ')}
      FROM (${ids}) i
      CROSS JOIN (VALUES ${runRows}) AS rn(run, granularity, from_ns, until_ns)
      CROSS JOIN LATERAL (${last}) l
      LEFT JOIN LATERAL (${before}) p ON true
      WHERE l.bucket_ns >= rn.from_ns
    ) e
    GROUP BY e.entity_id`
}

export interface RangeQuery {
  entityType: string
  // 0 for the network
  entityIds: number[]
  runs: TileRun[]
  height: number
}

// The sum of the `delta` columns of the buckets of the runs, per entity, as the index held them after block `height`.
// The sum telescopes over the buckets that exist, so the rows read per entity stay bounded by the number of runs. An
// entity with no bucket in the runs has zeros (it is absent from the result).
export async function rangeTotals(db: Db, q: RangeQuery): Promise<Map<number, MetricValues>> {
  const out = new Map<number, MetricValues>()
  if (q.entityIds.length === 0 || q.runs.length === 0) return out
  const ids = `SELECT unnest(ARRAY[${q.entityIds.map((i) => lit(i)).join(', ')}]::int8[]) AS entity_id`
  const { rows } = await db.raw(totalsSql(q.entityType, ids, q.runs, q.height, STAT_METRIC_NAMES))
  for (const row of rows as Record<string, string>[]) {
    const values = zeroValues()
    for (const m of STAT_METRIC_NAMES) values[m] = BigInt(row[deltaColumn(m)])
    out.set(Number(row.entity_id), values)
  }
  return out
}

export interface MostActiveQuery {
  entityType: string
  runs: TileRun[]
  height: number
  limit: number
}

export interface MostActiveEntry {
  entityId: number
  issued: bigint
  verified: bigint
}

// The ids of an entity type that have a bucket of one of the granularities, by one index probe each
function idsWithBuckets(entityType: string, granularities: string[]): string {
  const type = `'${checkEntityType(entityType)}'`
  const walk = granularities.map(
    (g, n) => `w${n}(entity_id) AS (
      (SELECT s.entity_id FROM ${STATS_TABLE} s WHERE s.granularity = '${g}' AND s.entity_type = ${type} ORDER BY s.entity_id LIMIT 1)
      UNION ALL
      SELECT (SELECT s.entity_id FROM ${STATS_TABLE} s WHERE s.granularity = '${g}' AND s.entity_type = ${type} AND s.entity_id > w${n}.entity_id ORDER BY s.entity_id LIMIT 1)
      FROM w${n} WHERE w${n}.entity_id IS NOT NULL)`
  )
  return `${walk.join(', ')}`
}

// Entities ranked by `issued` plus `verified` over the buckets of the runs, largest first, equal sums by ascending id;
// entities with a sum of zero are left out. One statement, as of block `height`.
export async function mostActive(db: Db, q: MostActiveQuery): Promise<MostActiveEntry[]> {
  if (q.runs.length === 0) return []
  if (!Number.isSafeInteger(q.limit) || q.limit < 1) throw new Error('limit must be a positive integer')
  const granularities = [...new Set(q.runs.map((r) => r.granularity))]
  const ids = granularities.map((_, n) => `SELECT entity_id FROM w${n} WHERE entity_id IS NOT NULL`).join(' UNION ')
  const { rows } = await db.raw(
    `WITH RECURSIVE ${idsWithBuckets(q.entityType, granularities)}
     SELECT t.entity_id, t.d_issued AS issued, t.d_verified AS verified FROM (${totalsSql(q.entityType, ids, q.runs, q.height, ['issued', 'verified'])}) t
     WHERE t.d_issued::numeric + t.d_verified::numeric > 0
     ORDER BY t.d_issued::numeric + t.d_verified::numeric DESC, t.entity_id::int8 ASC
     LIMIT ${lit(q.limit)}`
  )
  return (rows as Record<string, string>[]).map((r) => ({
    entityId: Number(r.entity_id),
    issued: BigInt(r.issued),
    verified: BigInt(r.verified),
  }))
}
