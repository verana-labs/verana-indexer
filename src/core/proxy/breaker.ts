export interface BreakerOptions {
  threshold: number
  cooldownMs: number
  now: () => number
}

// closed -> open after `threshold` consecutive failures -> one probe after the cooldown
export class CircuitBreaker {
  private failures = 0
  private openedAt: number | null = null
  private probing = false

  constructor(private opts: BreakerOptions) {}

  // true when a call may go out; after the cooldown exactly one probe is let through
  allow(): boolean {
    if (this.openedAt === null) return true
    if (this.probing) return false
    if (this.opts.now() - this.openedAt < this.opts.cooldownMs) return false
    this.probing = true
    return true
  }

  success(): void {
    this.failures = 0
    this.openedAt = null
    this.probing = false
  }

  failure(): void {
    this.failures++
    if (this.probing || this.failures >= this.opts.threshold) {
      this.openedAt = this.opts.now()
      this.probing = false
    }
  }
}
