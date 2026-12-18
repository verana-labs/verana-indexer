import type { Db } from '../../core/types'

export type CounterKind = 'ECOSYSTEM' | 'CREDENTIAL_SCHEMA' | 'VERIFIABLE_SERVICE' | 'ACCREDITATION'
export type CounterName = 'issued' | 'verified'

export interface Counters {
  issued: number
  verified: number
}

const NAMES: CounterName[] = ['issued', 'verified']

// The counters of each id as of `height`, 0 when nothing was counted
export async function countersAt(
  db: Db,
  kind: CounterKind,
  ids: (string | number)[],
  height: number
): Promise<Map<string, Counters>> {
  const out = new Map<string, Counters>()
  const unique = [...new Set(ids.map(String))]
  for (const id of unique) out.set(id, { issued: 0, verified: 0 })
  if (unique.length === 0) return out
  const rows = (await db('entity_metric_changes')
    .where('kind', kind)
    .whereIn('id', unique)
    .whereIn('metric', NAMES)
    .where('height', '<=', String(height))
    .distinctOn(['id', 'metric'])
    .orderBy([{ column: 'id' }, { column: 'metric' }, { column: 'height', order: 'desc' }])
    .select('id', 'metric', db.raw('value::text AS value'))) as { id: string; metric: CounterName; value: string }[]
  for (const r of rows) {
    const c = out.get(String(r.id))
    if (c) c[r.metric] = Number(r.value)
  }
  return out
}

// Scalar subquery of one counter of the row whose id is `idColumn`, as of `height`
export function counterSql(kind: CounterKind, idColumn: string, metric: CounterName, height: number) {
  return {
    text: `COALESCE((SELECT c.value FROM entity_metric_changes c WHERE c.kind = ? AND c.id = ${idColumn} AND c.metric = ? AND c.height <= ?::int8 ORDER BY c.height DESC LIMIT 1), 0)`,
    bindings: [kind, metric, String(height)],
  }
}

// min_<name> keeps counters from the bound on, max_<name> those below it
export function whereCounters(
  q: { whereRaw: (sql: string, bindings: unknown[]) => unknown },
  kind: CounterKind,
  idColumn: string,
  height: number,
  params: Record<string, unknown>
): void {
  for (const metric of NAMES) {
    const min = params[`min_${metric}`]
    const max = params[`max_${metric}`]
    const sql = counterSql(kind, idColumn, metric, height)
    if (min !== undefined) q.whereRaw(`${sql.text} >= ?`, [...sql.bindings, String(min)])
    if (max !== undefined) q.whereRaw(`${sql.text} < ?`, [...sql.bindings, String(max)])
  }
}
