// Runs tasks under a global cap and a cap per host. A task that cannot start waits its turn: waves, never drops.
export class Scheduler {
  private active = 0
  private readonly perHostActive = new Map<string, number>()
  private readonly queue: { host: string; start: () => void }[] = []

  constructor(
    private readonly concurrency: number,
    private readonly perHost: number
  ) {
    if (!Number.isInteger(concurrency) || concurrency < 1) throw new Error('concurrency must be a positive integer')
    if (!Number.isInteger(perHost) || perHost < 1) throw new Error('perHost must be a positive integer')
  }

  run<T>(host: string, task: () => Promise<T>): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      this.queue.push({
        host,
        start: () => {
          this.active++
          this.perHostActive.set(host, (this.perHostActive.get(host) ?? 0) + 1)
          task()
            .then(resolve, reject)
            .finally(() => {
              this.active--
              this.perHostActive.set(host, (this.perHostActive.get(host) ?? 1) - 1)
              this.pump()
            })
        },
      })
      this.pump()
    })
  }

  // first in line that fits both caps starts, until none does
  private pump(): void {
    for (let i = 0; i < this.queue.length && this.active < this.concurrency; ) {
      const next = this.queue[i]
      if ((this.perHostActive.get(next.host) ?? 0) < this.perHost) {
        this.queue.splice(i, 1)
        next.start()
      } else i++
    }
  }
}
