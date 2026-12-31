import type { TickSource, Trx } from '../types'

// Next due time of every tick source, held in memory: the min tells whether a block needs any statement
export class TickSchedule {
  private readonly sources: TickSource[]
  private next = new Map<TickSource, bigint | null>()
  private loaded = false

  constructor(sources: TickSource[]) {
    // expiry sources first, registration order otherwise
    this.sources = [...sources.filter((s) => s.expiry), ...sources.filter((s) => !s.expiry)]
  }

  get size(): number {
    return this.sources.length
  }

  // forget the held times, e.g. after a rollback
  invalidate(): void {
    this.loaded = false
  }

  isLoaded(): boolean {
    return this.loaded
  }

  async reload(trx: Trx): Promise<void> {
    const next = new Map<TickSource, bigint | null>()
    for (const source of this.sources) next.set(source, await source.nextDue(trx))
    this.next = next
    this.loaded = true
  }

  min(): bigint | null {
    let min: bigint | null = null
    for (const due of this.next.values()) if (due !== null && (min === null || due < min)) min = due
    return min
  }

  // sources with work at or before the block time, expiry first
  dueAt(timeNs: bigint): TickSource[] {
    const min = this.min()
    if (min === null || min > timeNs) return []
    return this.sources.filter((s) => {
      const due = this.next.get(s) ?? null
      return due !== null && due <= timeNs
    })
  }
}
