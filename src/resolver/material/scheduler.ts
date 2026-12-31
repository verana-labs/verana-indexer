// A task that takes longer gives its slot to the next one and goes on
export const SLOT_MS = 250

// Tasks that run at once with or without a slot, per slot
export const OPEN_PER_SLOT = 8

// Runs tasks under a global cap and a cap per host. A task that cannot start waits its turn: waves, never drops.
export class Scheduler {
  // the tasks that hold a slot, and all that run
  private active = 0
  private open = 0
  private readonly perHostActive = new Map<string, number>()
  // the waiting tasks of each host, in the order the hosts take their turn
  private readonly waiting = new Map<string, { starts: (() => void)[]; next: number }>()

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
      const line = this.waiting.get(host) ?? { starts: [], next: 0 }
      this.waiting.set(host, line)
      line.starts.push(() => {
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
        task()
          .then(resolve, reject)
          .finally(() => {
            clearTimeout(timer)
            this.open--
            release()
            this.pump()
          })
      })
      this.pump()
    })
  }

  // The hosts take turns, one task each, until none fits both caps: a host set again is visited again
  private pump(): void {
    for (const [host, line] of this.waiting) {
      if (this.active >= this.concurrency || this.open >= this.concurrency * OPEN_PER_SLOT) return
      if ((this.perHostActive.get(host) ?? 0) >= this.perHost) continue
      const start = line.starts[line.next++]
      this.waiting.delete(host)
      if (line.next < line.starts.length) this.waiting.set(host, line)
      start()
    }
  }
}
