export const CHUNK = 5000

// Array literal with every element quoted, so any text round-trips
export const pgArray = (values: readonly (string | number | bigint)[]): string =>
  `{${values.map((v) => `"${String(v).replace(/\\/g, '\\\\').replace(/"/g, '\\"')}"`).join(',')}}`

export function chunked<T>(items: readonly T[], size = CHUNK): T[][] {
  const out: T[][] = []
  for (let at = 0; at < items.length; at += size) out.push(items.slice(at, at + size))
  return out
}
