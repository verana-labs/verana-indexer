import type { Trx } from '../types'

// A relation of (kind text, id int8, metric text, delta numeric): rows may repeat a key, deltas are summed
export interface DeltaSource {
  sql: string
  bindings?: readonly unknown[]
}

// Applies a set of deltas in one statement: one delta per key, net-zero keys dropped, the log row of `height` and the
// current row written. Equals `add` for every row then `flush`; the two mix in one block. Returns the keys written.
export async function writeMetricDeltas(trx: Trx, height: number, source: DeltaSource): Promise<number> {
  const result = await trx.raw(
    `WITH d AS (
       SELECT s.kind, s.id, s.metric, sum(s.delta) AS delta
       FROM (${source.sql}) AS s(kind, id, metric, delta)
       GROUP BY s.kind, s.id, s.metric
       HAVING sum(s.delta) <> 0
     ), written AS (
       INSERT INTO entity_metric_changes (kind, id, metric, height, value)
       SELECT d.kind, d.id, d.metric, ?::int8,
         COALESCE((
           SELECT c.value FROM entity_metric_changes c
           WHERE c.kind = d.kind AND c.id = d.id AND c.metric = d.metric AND c.height <= ?::int8
           ORDER BY c.height DESC LIMIT 1
         ), 0) + d.delta
       FROM d
       ON CONFLICT (kind, id, metric, height) DO UPDATE SET value = EXCLUDED.value
       RETURNING kind, id, metric, value
     ), current_rows AS (
       INSERT INTO entity_metric_current (kind, id, metric, value)
       SELECT kind, id, metric, value FROM written
       ON CONFLICT (kind, id, metric) DO UPDATE SET value = EXCLUDED.value
       RETURNING 1
     )
     SELECT count(*)::int AS written FROM current_rows`,
    [...(source.bindings ?? []), String(height), String(height)]
  )
  return Number(result.rows[0].written)
}
