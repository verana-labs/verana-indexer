import type { TileRun } from './buckets'
import {
  cumulativeColumn,
  deltaColumn,
  GRANULARITIES,
  KEY_METRICS,
  SCOPE_KINDS,
  STAT_METRIC_NAMES,
  STATS_TABLE,
} from './metrics'

// Only integers and names from fixed lists go into the text of these statements
export const lit = (n: bigint | number | string): string => {
  const text = BigInt(n).toString()
  if (!/^-?\d+$/.test(text)) throw new Error(`not an integer: ${String(n)}`)
  return text
}

const metricName = (m: string): string => {
  if (!STAT_METRIC_NAMES.includes(m)) throw new Error(`unknown metric ${m}`)
  return m
}

export function checkEntityType(type: string): string {
  if (!(SCOPE_KINDS as readonly string[]).includes(type)) throw new Error(`unknown entity type ${type}`)
  return type
}

// The value of a metric of the stats row `r` as of the end of block `height`, from the log. An accreditation reads the
// metrics of its participation through the key.
export function valueAtSql(r: string, metric: string, height: bigint | number): string {
  const key = KEY_METRICS.includes(metricName(metric))
  const kind = key
    ? `CASE WHEN ${r}.entity_type = 'ACCREDITATION' THEN 'PARTICIPATION_KEY' ELSE ${r}.entity_type END`
    : `${r}.entity_type`
  const id = key
    ? `CASE WHEN ${r}.entity_type = 'ACCREDITATION' THEN ${r}.key_id ELSE ${r}.entity_id END`
    : `${r}.entity_id`
  return `COALESCE((SELECT l.value FROM entity_metric_changes l WHERE l.kind = ${kind} AND l.id = ${id} AND l.metric = '${metric}' AND l.height <= ${lit(height)} ORDER BY l.height DESC LIMIT 1), 0)`
}

// The newest bucket of a key that starts before `bound` (and passes `extra`), as the one-row subquery of a lateral join.
// The key is matched by a range on the entity and a row comparison, so the sort carries the entity and only the natural
// key index can serve it; with equalities the planner may walk the scan index, which is slow when statistics are stale.
export function latestBefore(
  p: string,
  key: { granularity: string; entityType: string; entityId: string },
  bound: string,
  columns: string,
  extra = 'true'
): string {
  return `SELECT ${columns} FROM ${STATS_TABLE} ${p}
      WHERE ${p}.granularity = ${key.granularity} AND ${p}.entity_type = ${key.entityType} AND ${p}.entity_id >= ${key.entityId}
        AND (${p}.entity_id, ${p}.bucket_ns) < (${key.entityId}, ${bound}) AND ${extra}
      ORDER BY ${p}.entity_id DESC, ${p}.bucket_ns DESC LIMIT 1`
}

// Rows as the index held them after block `height`: a row whose first change is later does not exist. Stored values serve
// every row that does not change after `height`; the bucket that holds the block time shows its cumulatives from the log
// and its deltas against the previous bucket, which is final by then.
export function rowsAtHeightSql(
  height: bigint | number,
  metrics: readonly string[],
  where: string,
  columns: { cumulative: boolean; delta: boolean } = { cumulative: true, delta: true }
): string {
  const h = lit(height)
  const columnsOf = metrics.flatMap((m) => [
    ...(columns.cumulative ? [{ name: cumulativeColumn(m), live: valueAtSql('r', m, height) }] : []),
    ...(columns.delta
      ? [{ name: deltaColumn(m), live: `${valueAtSql('r', m, height)} - COALESCE(p.${cumulativeColumn(m)}, 0)` }]
      : []),
  ])
  const keep = 'r.id, r.granularity, r.bucket_ns, r.entity_type, r.entity_id, r.first_height, r.last_change_height'
  const prev = metrics.map((m) => `p.${cumulativeColumn(m)}`).join(', ')
  const before = latestBefore(
    'p',
    { granularity: 'r.granularity', entityType: 'r.entity_type', entityId: 'r.entity_id' },
    'r.bucket_ns',
    prev
  )
  return `SELECT ${keep}, ${columnsOf.map((c) => `r.${c.name}`).join(', ')}
    FROM ${STATS_TABLE} r WHERE r.first_height <= ${h} AND r.last_change_height <= ${h} AND (${where})
    UNION ALL
    SELECT ${keep}, ${columnsOf.map((c) => `${c.live} AS ${c.name}`).join(', ')}
    FROM ${STATS_TABLE} r LEFT JOIN LATERAL (${before}) p ON true
    WHERE r.first_height <= ${h} AND r.last_change_height > ${h} AND (${where})`
}

// The condition of rows whose bucket falls in one of the runs
export function runsCondition(runs: TileRun[]): string {
  if (runs.length === 0) return 'false'
  return runs
    .map((run) => {
      if (!(GRANULARITIES as readonly string[]).includes(run.granularity)) throw new Error('unknown granularity')
      return `(r.granularity = '${run.granularity}' AND r.bucket_ns >= ${lit(run.fromNs)} AND r.bucket_ns < ${lit(run.untilNs)})`
    })
    .join(' OR ')
}
