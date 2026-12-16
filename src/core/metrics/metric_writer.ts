import type { Db, MetricRef, MetricWriter, Trx } from '../types'

const KEY_BATCH = 5000
const ZERO = BigInt(0)

interface Pending {
  ref: MetricRef
  delta: bigint
}

const keyOf = (ref: MetricRef): string => JSON.stringify([ref.kind, ref.id, ref.metric])

export class EntityMetricWriter implements MetricWriter {
  private pending = new Map<string, Pending>()

  reset(): void {
    this.pending.clear()
  }

  add(ref: MetricRef, delta: bigint | number): void {
    if (typeof delta === 'number' && !Number.isSafeInteger(delta)) throw new RangeError(`not a safe integer: ${delta}`)
    const key = keyOf(ref)
    const entry = this.pending.get(key)
    const d = BigInt(delta)
    if (entry) entry.delta += d
    else this.pending.set(key, { ref: { ...ref }, delta: d })
  }

  async flush(trx: Trx, height: number): Promise<void> {
    // a net-zero delta changes nothing and writes no row
    const all = [...this.pending.values()].filter((p) => p.delta !== BigInt(0))
    this.pending = new Map()
    for (let at = 0; at < all.length; at += KEY_BATCH) {
      const batch = all.slice(at, at + KEY_BATCH)
      await trx.raw(
        `WITH written AS (
           INSERT INTO entity_metric_changes (kind, id, metric, height, value)
           SELECT t.kind, t.id, t.metric, ?::int8,
             COALESCE((
               SELECT c.value FROM entity_metric_changes c
               WHERE c.kind = t.kind AND c.id = t.id AND c.metric = t.metric AND c.height <= ?::int8
               ORDER BY c.height DESC LIMIT 1
             ), 0) + t.delta
           FROM unnest(?::text[], ?::int8[], ?::text[], ?::numeric[]) AS t(kind, id, metric, delta)
           ON CONFLICT (kind, id, metric, height) DO UPDATE SET value = EXCLUDED.value
           RETURNING kind, id, metric, value
         )
         INSERT INTO entity_metric_current (kind, id, metric, value)
         SELECT kind, id, metric, value FROM written
         ON CONFLICT (kind, id, metric) DO UPDATE SET value = EXCLUDED.value`,
        [
          String(height),
          String(height),
          toPgArray(batch.map((p) => p.ref.kind)),
          toPgArray(batch.map((p) => String(p.ref.id))),
          toPgArray(batch.map((p) => p.ref.metric)),
          toPgArray(batch.map((p) => p.delta.toString())),
        ]
      )
    }
  }

  async read(db: Db, ref: MetricRef, height: number): Promise<bigint> {
    const row = await db('entity_metric_changes')
      .where({ kind: ref.kind, id: ref.id, metric: ref.metric })
      .where('height', '<=', height)
      .orderBy('height', 'desc')
      .first(db.raw('value::text AS value'))
    return row ? BigInt(row.value as string) : ZERO
  }
}

// Array literal with every element quoted, so any text round-trips
function toPgArray(values: string[]): string {
  return `{${values.map((v) => `"${v.replace(/\\/g, '\\\\').replace(/"/g, '\\"')}"`).join(',')}}`
}
