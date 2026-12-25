export interface Deadline {
  expired(): boolean
  remainingMs(): number
}

export function createDeadline(ms: number, now: () => number = Date.now): Deadline {
  const end = now() + ms
  return {
    expired: () => now() >= end,
    remainingMs: () => Math.max(0, end - now()),
  }
}
