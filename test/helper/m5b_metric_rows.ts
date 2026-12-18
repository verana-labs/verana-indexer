import { writeMetricDeltas } from '../../src/core/metrics/metric_set'
import { chunked, pgArray } from '../../src/core/pg_array'
import type { MetricRef, Trx } from '../../src/core/types'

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
