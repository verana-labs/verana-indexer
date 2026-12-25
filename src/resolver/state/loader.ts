import type { Knex } from 'knex'

// Reads of one request made in the same turn of the event loop are answered by one statement
export class Loader<V> {
  private pending = new Map<string, { resolve: (v: V) => void; reject: (e: unknown) => void }[]>()
  private scheduled = false

  constructor(
    private readonly load: (keys: string[]) => Promise<Map<string, V>>,
    private readonly absent: (key: string) => V
  ) {}

  get(key: string): Promise<V> {
    return new Promise<V>((resolve, reject) => {
      const waiting = this.pending.get(key)
      if (waiting) waiting.push({ resolve, reject })
      else this.pending.set(key, [{ resolve, reject }])
      if (!this.scheduled) {
        this.scheduled = true
        setImmediate(() => void this.flush())
      }
    })
  }

  private async flush(): Promise<void> {
    const batch = this.pending
    this.pending = new Map()
    this.scheduled = false
    try {
      const found = await this.load([...batch.keys()])
      for (const [key, waiters] of batch) {
        const value = found.has(key) ? (found.get(key) as V) : this.absent(key)
        for (const w of waiters) w.resolve(value)
      }
    } catch (error) {
      for (const waiters of batch.values()) for (const w of waiters) w.reject(error)
    }
  }
}

// The point of the chain a reader answers for: the response block, its time, and whether it is the last block applied
export interface StatePoint {
  height: number
  timeNs: bigint
  // the block is the last processed one and no block is half applied: current versions are the view
  head: boolean
}

// The versions of an entity table in force at the block
export function inForce(query: Knex.QueryBuilder, point: StatePoint, alias?: string): Knex.QueryBuilder {
  const p = alias ? `${alias}.` : ''
  if (point.head) return query.whereNull(`${p}valid_to`)
  return query
    .where(`${p}valid_from`, '<=', String(point.height))
    .andWhere((b) => b.whereNull(`${p}valid_to`).orWhere(`${p}valid_to`, '>', String(point.height)))
}

// The same condition as SQL text over the named bindings `:height`
export const inForceSql = (alias: string, head: boolean): string =>
  head
    ? `${alias}.valid_to IS NULL`
    : `${alias}.valid_from <= CAST(:height AS int8) AND (${alias}.valid_to IS NULL OR ${alias}.valid_to > CAST(:height AS int8))`

export const ids = (keys: readonly string[]): string[] => [...new Set(keys)]
