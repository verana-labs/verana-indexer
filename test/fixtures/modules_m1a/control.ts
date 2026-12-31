// Shared state between a test and the fixture module handlers
export const control = {
  failAt: new Set<number>(),
  // fails once with a connection error
  transientAt: new Set<number>(),
  order: [] as string[],
  ticks: [] as { source: string; height: number; timeNs: bigint; afterNs: bigint }[],
  restarts: [] as { seq: number; chainId: string }[],
  reset(): void {
    this.failAt.clear()
    this.transientAt.clear()
    this.order.length = 0
    this.ticks.length = 0
    this.restarts.length = 0
  },
}
