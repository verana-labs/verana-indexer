// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Expected responses of the statistics methods, built from the reference in _recording.ts
import {
  type BucketRow,
  bucketStart,
  entryFields,
  type Granularity,
  HOUR_NS,
  IDX,
  type Kind,
  kindOf,
  renderNs,
  type StatsOracle,
  statsEntry,
  tiling,
  type Vec,
  zero,
} from './_recording'

export const sumDeltas = (rows: BucketRow[]): Vec => {
  const out = zero()
  for (const r of rows)
    r.delta.forEach((x, i) => {
      out[i] += x
    })
  return out
}

export const totalFields = (vec: Vec): Record<string, number | string> => entryFields(vec, 'delta_')

export interface RangeExpect {
  // undefined: the text does not decide it for this range
  granularity: Granularity | null | undefined
  buckets: any[]
  total: Record<string, any>
}

// Get Stats Range for entities of one kind: buckets grouped by entity in the order given, then by timestamp;
// the granularity is explicit, else the v4 tiling
export function rangeExpect(
  o: StatsOracle,
  kind: Kind,
  ids: string[],
  g: Granularity | null,
  from: bigint,
  until: bigint,
  height: number
): RangeExpect {
  const buckets: any[] = []
  const total: Record<string, any> = {}
  const used = new Set<Granularity>()
  for (const id of ids) {
    const ek = kind === 'GLOBAL' ? 'GLOBAL' : `${kind}:${id}`
    const rows = o.rangeRows(ek, g, from, until, height)
    for (const r of rows) {
      buckets.push(statsEntry(ek, r.g, r.row))
      used.add(r.g)
    }
    total[kind === 'GLOBAL' ? 'global' : id] = totalFields(sumDeltas(rows.map((r) => r.row)))
  }
  let granularity: Granularity | null | undefined
  if (g !== null) granularity = g
  else {
    const tiles = new Set(tiling(from, until).map((t) => t.g))
    if (tiles.size === 1 && used.size > 0) granularity = [...tiles][0]
    else if (tiles.size > 1 && used.size > 1) granularity = null
  }
  return { granularity, buckets, total }
}

export interface Active {
  entity_id: string
  issued: number
  verified: number
  total: number
}

// List Most Active Entities: sums of delta_issued and delta_verified over the tiling rows, ranked by their sum
export function mostActive(
  o: StatsOracle,
  kind: Kind,
  from: bigint,
  until: bigint,
  height: number,
  limit: number
): Active[] {
  const out: Active[] = []
  for (const id of o.idsOf(kind)) {
    const ek = `${kind}:${id}`
    if (!o.exists(ek, height)) continue
    const rows = o.rangeRows(ek, null, from, until, height).map((r) => r.row)
    const d = sumDeltas(rows)
    const issued = Number(d[IDX.issued])
    const verified = Number(d[IDX.verified])
    if (issued + verified > 0) out.push({ entity_id: id, issued, verified, total: issued + verified })
  }
  out.sort((a, b) => b.total - a.total || Number(a.entity_id) - Number(b.entity_id))
  return out.slice(0, limit)
}

// The defaults of Most Active: the hour of the origin, the end of the hour of the response block
export const mostActiveFrom = (o: StatsOracle): bigint => bucketStart('HOUR', o.timeAt(o.initialHeight))
export const mostActiveUntil = (o: StatsOracle, height: number): bigint =>
  bucketStart('HOUR', o.timeAt(height)) + HOUR_NS

export const iso = renderNs
export { kindOf }
