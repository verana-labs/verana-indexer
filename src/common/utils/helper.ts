export function sleep(ms: number) {
  // eslint-disable-next-line no-promise-executor-return
  return new Promise((r) => setTimeout(r, ms))
}

export function toJsonbColumn(value: unknown): string | null {
  return value === null || value === undefined ? null : JSON.stringify(value)
}
