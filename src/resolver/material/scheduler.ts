// A task that takes longer gives its slot to the next one and goes on
export const SLOT_MS = 250

// Tasks that run at once with or without a slot, per slot
export const OPEN_PER_SLOT = 8

// Tasks of one host that wait: each is made only when it starts
interface Batch {
  size: number
  next: number
  start: (index: number) => void
}

// Runs tasks under a global cap and a cap per host. A task that cannot start waits its turn: waves, never drops.
export class Scheduler {
  // the tasks that hold a slot, and all that run
  private active = 0
  private open = 0
  private readonly perHostActive = new Map<string, number>()
  // the waiting tasks of each host, in the order the hosts take their turn
  private readonly waiting = new Map<string, { batches: Batch[]; next: number }>()

  constructor(
    private readonly concurrency: number,
    private readonly perHost: number,
    private readonly slotMs: number = SLOT_MS
  ) {
    if (!Number.isInteger(concurrency) || concurrency < 1) throw new Error('concurrency must be a positive integer')
    if (!Number.isInteger(perHost) || perHost < 1) throw new Error('perHost must be a positive integer')
  }

  run<T>(host: string, task: () => Promise<T>): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      this.wait(host, 1, () => this.start(host, () => task().then(resolve, reject)))
      this.pump()
    })
  }

  // Runs the task of every item. An item that waits costs no promise, and none starts once a task has failed.
  each(items: readonly string[], hostOf: (item: string) => string, task: (item: string) => Promise<void>) {
    const byHost = new Map<string, string[]>()
    for (const item of items) {
      const host = hostOf(item)
      const own = byHost.get(host)
      if (own) own.push(item)
      else byHost.set(host, [item])
    }
    return new Promise<void>((resolve, reject) => {
      let left = items.length
      let failed = false
      if (left === 0) resolve()
      const done = () => {
        if (--left === 0) resolve()
      }
      const fail = (err: unknown) => {
        failed = true
        reject(err)
      }
      for (const [host, own] of byHost)
        this.wait(host, own.length, (i) => {
          if (!failed) this.start(host, () => task(own[i]).then(done, fail))
        })
      this.pump()
    })
  }

  private wait(host: string, size: number, start: (index: number) => void): void {
    const line = this.waiting.get(host) ?? { batches: [], next: 0 }
    this.waiting.set(host, line)
    line.batches.push({ size, next: 0, start })
  }

  private start(host: string, task: () => Promise<void>): void {
    this.active++
    this.open++
    this.perHostActive.set(host, (this.perHostActive.get(host) ?? 0) + 1)
    let held = true
    const release = () => {
      if (!held) return
      held = false
      this.active--
      const left = (this.perHostActive.get(host) ?? 1) - 1
      if (left > 0) this.perHostActive.set(host, left)
      else this.perHostActive.delete(host)
    }
    const timer = setTimeout(() => {
      release()
      this.pump()
    }, this.slotMs)
    task().finally(() => {
      clearTimeout(timer)
      this.open--
      release()
      this.pump()
    })
  }

  // The hosts take turns, one task each, until none fits both caps: a host set again is visited again
  private pump(): void {
    for (const [host, line] of this.waiting) {
      if (this.active >= this.concurrency || this.open >= this.concurrency * OPEN_PER_SLOT) return
      if ((this.perHostActive.get(host) ?? 0) >= this.perHost) continue
      const batch = line.batches[line.next]
      const index = batch.next++
      if (batch.next === batch.size) line.next++
      this.waiting.delete(host)
      if (line.next < line.batches.length) this.waiting.set(host, line)
      batch.start(index)
    }
  }
}
