import type { Db } from '../../core/types'
import type { Granularity } from './metrics'
import {
  cumulativeColumn,
  deltaColumn,
  GRANULARITIES,
  type MetricValues,
  type ScopeKind,
  STAT_METRIC_NAMES,
  zeroValues,
} from './metrics'
import { checkEntityType, lit, rowsAtHeightSql } from './rows_sql'

export interface StatsRow {
  id: number
  granularity: Granularity
  bucketNs: bigint
  entityType: ScopeKind
  // 0 for the network
  entityId: number
  firstHeight: number
  lastChangeHeight: number
  cumulative: MetricValues
  delta: MetricValues
  // the values come from the log, not from the stored row
  recomputed: boolean
}

export type RowSelector =
  | { id: number }
  | { granularity: Granularity; bucketNs: bigint; entityType: string; entityId: number }

type Raw = Record<string, string>

function selectorSql(sel: RowSelector): string {
  if ('id' in sel) return `r.id = ${lit(sel.id)}`
  if (!(GRANULARITIES as readonly string[]).includes(sel.granularity)) throw new Error('unknown granularity')
  return `r.granularity = '${sel.granularity}' AND r.entity_type = '${checkEntityType(sel.entityType)}' AND r.entity_id = ${lit(sel.entityId)} AND r.bucket_ns = ${lit(sel.bucketNs)}`
}

export function statsRowOf(raw: Raw, height: number): StatsRow {
  const cumulative = zeroValues()
  const delta = zeroValues()
  for (const m of STAT_METRIC_NAMES) {
    cumulative[m] = BigInt(raw[cumulativeColumn(m)])
    delta[m] = BigInt(raw[deltaColumn(m)])
  }
  const lastChangeHeight = Number(raw.last_change_height)
  return {
    id: Number(raw.id),
    granularity: raw.granularity as Granularity,
    bucketNs: BigInt(raw.bucket_ns),
    entityType: raw.entity_type as ScopeKind,
    entityId: Number(raw.entity_id),
    firstHeight: Number(raw.first_height),
    lastChangeHeight,
    cumulative,
    delta,
    recomputed: lastChangeHeight > height,
  }
}

// A bucket as the index held it after block `height`: nothing when its first change is later; the stored values when its
// last change is at or before `height`; else the values at `height` taken from the metric log, with the deltas against the
// previous bucket. The row id is the same at every height.
export async function readStatsRow(db: Db, selector: RowSelector, height: number): Promise<StatsRow | null> {
  const sql = rowsAtHeightSql(height, STAT_METRIC_NAMES, selectorSql(selector))
  const { rows } = await db.raw(`SELECT * FROM (${sql}) x`)
  return rows.length === 0 ? null : statsRowOf(rows[0] as Raw, height)
}
