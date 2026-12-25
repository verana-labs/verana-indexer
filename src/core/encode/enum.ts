import type { FieldEncoder, Json } from '../types'

// Number to name through a table; a name passes through; null stays null
export function enumEncoder(names: Record<number, string> | readonly string[]): FieldEncoder {
  return (value) => {
    if (value === null || value === undefined) return null
    if (typeof value === 'string') return value
    const name = (names as Record<number, string>)[Number(value)]
    if (name === undefined) throw new RangeError(`unknown enum value: ${String(value)}`)
    return name
  }
}

export function encodeBool(value: unknown): boolean | null {
  if (value === null || value === undefined) return null
  if (typeof value !== 'boolean') throw new TypeError(`not a boolean: ${String(value)}`)
  return value
}

export const asJson = (value: unknown): Json => (value === undefined ? null : (value as Json))
