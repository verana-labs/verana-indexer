import { chunked, pgArray } from '../pg_array'
import type { MetricRef, Trx } from '../types'
import { type MetricTouch, recordSetWrite } from './block_end'

// A relation of (kind text, id int8, metric text, delta numeric): rows may repeat a key, deltas are summed
export interface DeltaSource {
  sql: string
  bindings?: readonly unknown[]
}

// Applies a set of deltas in one statement: one delta per key, net-zero keys dropped, the log row of `height` and the
// current row written. Equals `add` for every row then `flush`; the two mix in one block. Returns the keys written.
export async function writeMetricDeltas(trx: Trx, height: number, source: DeltaSource): Promise<number> {
  const result = await trx.raw(
    `WITH g AS (
       SELECT s.kind, s.id, s.metric, sum(s.delta) AS delta
       FROM (${source.sql}) AS s(kind, id, metric, delta)
       GROUP BY s.kind, s.id, s.metric
     ), d AS (
       SELECT kind, id, metric, delta FROM g WHERE delta <> 0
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
     SELECT (SELECT count(*) FROM current_rows)::int AS written,
       (SELECT COALESCE(json_agg(json_build_array(z.kind, z.id::text)), '[]'::json)
        FROM (SELECT DISTINCT kind, id FROM g WHERE delta = 0) z) AS zeros`,
    [...(source.bindings ?? []), String(height), String(height)]
  )
  const row = result.rows[0] as { written: number; zeros: [string, string][] }
  const written = Number(row.written)
  recordSetWrite(
    trx,
    height,
    written > 0,
    row.zeros.map(([kind, id]) => ({ kind, id }))
  )
  return written
}

export interface MetricDelta {
  ref: MetricRef
  delta: bigint | number
}

// Array form of the same path, for rows built in code. The rows are collapsed first, so a key that nets to zero over
// the whole input writes nothing, whatever the chunking; one statement per 5,000 keys.
export async function writeMetricRows(trx: Trx, height: number, rows: Iterable<MetricDelta>): Promise<number> {
  const sums = new Map<string, { ref: MetricRef; delta: bigint }>()
  for (const r of rows) {
    if (typeof r.delta === 'number' && !Number.isSafeInteger(r.delta))
      throw new RangeError(`not a safe integer: ${r.delta}`)
    const key = JSON.stringify([r.ref.kind, String(r.ref.id), r.ref.metric])
    const held = sums.get(key)
    if (held) held.delta += BigInt(r.delta)
    else sums.set(key, { ref: r.ref, delta: BigInt(r.delta) })
  }
  const all = [...sums.values()].filter((s) => s.delta !== BigInt(0))
  const zero: MetricTouch[] = [...sums.values()]
    .filter((s) => s.delta === BigInt(0))
    .map((s) => ({ kind: s.ref.kind, id: String(s.ref.id) }))
  if (zero.length > 0) recordSetWrite(trx, height, false, zero)
  let written = 0
  for (const part of chunked(all)) {
    written += await writeMetricDeltas(trx, height, {
      sql: 'SELECT * FROM unnest(?::text[], ?::int8[], ?::text[], ?::numeric[])',
      bindings: [
        pgArray(part.map((r) => r.ref.kind)),
        pgArray(part.map((r) => String(r.ref.id))),
        pgArray(part.map((r) => r.ref.metric)),
        pgArray(part.map((r) => r.delta.toString())),
      ],
    })
  }
  return written
}
