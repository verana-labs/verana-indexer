export type Json = Record<string, unknown>

// Genesis and message values as the modules read them
export const list = (v: unknown): Json[] => (Array.isArray(v) ? (v as Json[]) : [])

export const text = (v: unknown): string => (v === null || v === undefined ? '' : String(v))

export const asNumber = (v: unknown): number | null => (v === null || v === undefined ? null : Number(v))

export const unique = (values: (number | null)[]): number[] =>
  [...new Set(values.filter((v): v is number => v !== null))].sort((a, b) => a - b)
