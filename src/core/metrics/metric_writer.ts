import { pgArray } from '../pg_array'
import type { Db, MetricRef, MetricWriter, Trx } from '../types'
import { blockEndSteps, type MetricTouch, takeSetWrites } from './block_end'

const KEY_BATCH = 5000
const ZERO = BigInt(0)

interface Pending {
  ref: MetricRef
  delta: bigint
}

const keyOf = (ref: MetricRef): string => JSON.stringify([ref.kind, ref.id, ref.metric])

export class EntityMetricWriter implements MetricWriter {
  private pending = new Map<string, Pending>()
  private touched = new Map<string, MetricTouch>()
  private flags = new Set<string>()

  reset(): void {
    this.pending.clear()
    this.touched.clear()
    this.flags.clear()
  }

  touch(ref: Pick<MetricRef, 'kind' | 'id'>): void {
    const touch = { kind: ref.kind, id: String(ref.id) }
    this.touched.set(`${touch.kind}/${touch.id}`, touch)
  }

  flag(name: string): void {
    this.flags.add(name)
  }

  add(ref: MetricRef, delta: bigint | number): void {
    if (typeof delta === 'number' && !Number.isSafeInteger(delta)) throw new RangeError(`not a safe integer: ${delta}`)
    const key = keyOf(ref)
    const entry = this.pending.get(key)
    const d = BigInt(delta)
    if (entry) entry.delta += d
    else this.pending.set(key, { ref: { ...ref }, delta: d })
  }

  // With the block time, the block-end steps run after the rows are written
  async flush(trx: Trx, height: number, timeNs?: bigint): Promise<void> {
    // a net-zero delta changes nothing and writes no row
    const all = [...this.pending.values()].filter((p) => p.delta !== BigInt(0))
    this.pending = new Map()
    await this.writeRows(trx, height, all)
    const touches = new Map(this.touched)
    const flags = this.flags
    this.touched = new Map()
    this.flags = new Set()
    const set = takeSetWrites(trx, height)
    if (timeNs === undefined) return
    const steps = blockEndSteps()
    if (steps.length === 0) return
    for (const t of set.touches) touches.set(`${t.kind}/${t.id}`, t)
    const end = {
      trx,
      height,
      timeNs,
      written: all.map((p) => p.ref),
      touches: [...touches.values()],
      wrote: all.length > 0 || set.wrote,
      flags,
    }
    for (const step of steps) await step(end)
  }

  private async writeRows(trx: Trx, height: number, all: Pending[]): Promise<void> {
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
          pgArray(batch.map((p) => p.ref.kind)),
          pgArray(batch.map((p) => String(p.ref.id))),
          pgArray(batch.map((p) => p.ref.metric)),
          pgArray(batch.map((p) => p.delta.toString())),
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
