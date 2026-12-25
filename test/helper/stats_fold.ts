import type { Knex } from 'knex'
import { bucketStartNs } from '../../src/modules/stats/buckets'
import { GRANULARITIES, KEY_METRICS, SCOPE_KINDS, STAT_METRIC_NAMES } from '../../src/modules/stats/metrics'

export interface FoldRow {
  granularity: string
  entityType: string
  entityId: number
  bucketNs: bigint
  firstHeight: number
  lastChangeHeight: number
  cumulative: Record<string, bigint>
  delta: Record<string, bigint>
}

const rankOf = (kind: string): number => SCOPE_KINDS.indexOf(kind as (typeof SCOPE_KINDS)[number])

// Rebuilds the statistics rows from the metric log and the block times alone, by plain loops: for each block with a log
// row, the entities it reached (the keys of its rows, and the entries of a participation key) and their values after the
// block, in the bucket of the block time. Rows that only a touch makes (a net-zero change) cannot be seen from the log and
// are not produced here.
export async function foldFromLog(db: Knex): Promise<FoldRow[]> {
  const log = (
    await db.raw(
      `SELECT kind, id::text, metric, height::text, value::text FROM entity_metric_changes
     WHERE metric = ANY(?) ORDER BY height, kind, id, metric`,
      [`{${STAT_METRIC_NAMES.join(',')}}`]
    )
  ).rows as { kind: string; id: string; metric: string; height: string; value: string }[]
  const times = new Map<number, bigint>(
    (
      (await db.raw('SELECT height::text, time_ns::text FROM blocks')).rows as { height: string; time_ns: string }[]
    ).map((r) => [Number(r.height), BigInt(r.time_ns)])
  )
  const keys = (await db.raw('SELECT id::text, vs_id::text, schema_id::text, role FROM participation_metric_keys'))
    .rows as {
    id: string
    vs_id: string
    schema_id: string
    role: string
  }[]
  const entries = (
    await db.raw(
      `SELECT h.entry_id::text, h.vs_id::text, h.schema_id::text, h.role,
       (SELECT min(v.valid_from) FROM accreditation_v v WHERE v.entry_id = h.entry_id)::text AS created
     FROM accreditation_v h WHERE h.valid_to IS NULL`
    )
  ).rows as { entry_id: string; vs_id: string; schema_id: string; role: string; created: string }[]
  const entriesOfKey = new Map<string, { id: number; created: number }[]>()
  const keyOfEntry = new Map<number, string>()
  for (const k of keys) {
    const list = entries.filter((e) => e.vs_id === k.vs_id && e.schema_id === k.schema_id && e.role === k.role)
    entriesOfKey.set(
      k.id,
      list.map((e) => ({ id: Number(e.entry_id), created: Number(e.created) }))
    )
    for (const e of list) keyOfEntry.set(Number(e.entry_id), k.id)
  }

  const state = new Map<string, bigint>()
  const currentOf = (kind: string, id: number, metric: string): bigint => {
    if (kind === 'ACCREDITATION' && KEY_METRICS.includes(metric)) {
      const key = keyOfEntry.get(id)
      return key === undefined ? BigInt(0) : (state.get(`PARTICIPATION_KEY/${key}/${metric}`) ?? BigInt(0))
    }
    return state.get(`${kind}/${id}/${metric}`) ?? BigInt(0)
  }
  const rows = new Map<string, FoldRow>()
  const previous = new Map<string, FoldRow[]>()
  let nextId = 0
  const order: FoldRow[] = []

  const byHeight = new Map<number, typeof log>()
  for (const r of log) {
    const list = byHeight.get(Number(r.height)) ?? []
    list.push(r)
    byHeight.set(Number(r.height), list)
  }
  for (const height of [...byHeight.keys()].sort((a, b) => a - b)) {
    const changed = byHeight.get(height) as typeof log
    for (const r of changed) state.set(`${r.kind}/${r.id}/${r.metric}`, BigInt(r.value))
    const reached = new Map<string, [string, number]>()
    for (const r of changed) {
      if (r.kind === 'PARTICIPATION_KEY') {
        if (!KEY_METRICS.includes(r.metric)) continue
        for (const e of entriesOfKey.get(r.id) ?? [])
          if (e.created <= height) reached.set(`ACCREDITATION/${e.id}`, ['ACCREDITATION', e.id])
      } else if ((SCOPE_KINDS as readonly string[]).includes(r.kind))
        reached.set(`${r.kind}/${r.id}`, [r.kind, Number(r.id)])
    }
    const time = times.get(height)
    if (time === undefined) throw new Error(`no block ${height}`)
    const todo = [...reached.values()]
    const fresh: FoldRow[] = []
    for (const g of GRANULARITIES) {
      const bucket = bucketStartNs(time, g)
      for (const [kind, id] of todo) {
        const key = `${g}/${kind}/${id}`
        const cumulative = Object.fromEntries(STAT_METRIC_NAMES.map((m) => [m, currentOf(kind, id, m)]))
        const held = rows.get(`${key}/${bucket}`)
        const earlier = previous
          .get(key)
          ?.filter((p) => p.bucketNs < bucket)
          .at(-1)
        const delta = Object.fromEntries(
          STAT_METRIC_NAMES.map((m) => [m, cumulative[m] - (earlier?.cumulative[m] ?? BigInt(0))])
        )
        if (held) {
          held.cumulative = cumulative
          held.delta = delta
          held.lastChangeHeight = height
        } else {
          const row: FoldRow = {
            granularity: g,
            entityType: kind,
            entityId: id,
            bucketNs: bucket,
            firstHeight: height,
            lastChangeHeight: height,
            cumulative,
            delta,
          }
          rows.set(`${key}/${bucket}`, row)
          previous.set(key, [...(previous.get(key) ?? []), row])
          fresh.push(row)
        }
      }
    }
    fresh.sort(
      (a, b) =>
        GRANULARITIES.indexOf(a.granularity as 'HOUR') - GRANULARITIES.indexOf(b.granularity as 'HOUR') ||
        rankOf(a.entityType) - rankOf(b.entityType) ||
        a.entityId - b.entityId
    )
    for (const row of fresh) {
      nextId++
      ;(row as FoldRow & { id: number }).id = nextId
      order.push(row)
    }
  }
  return order
}
