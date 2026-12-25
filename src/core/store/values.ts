import { cleanText, jsonText } from '../encode/sanitize'
import type { SqlType } from '../types'

const toInt8 = (v: unknown): string => {
  if (typeof v === 'number' && !Number.isSafeInteger(v)) throw new RangeError(`not a safe integer: ${v}`)
  return BigInt(v as bigint | number | string).toString()
}

const toNumeric = (v: unknown): string => {
  if (typeof v === 'bigint') return v.toString()
  if (typeof v === 'number' && !Number.isFinite(v)) throw new RangeError(`not a finite number: ${v}`)
  return String(v)
}

// Storage value of a field to a query binding; null and undefined are null
export function toDb(sql: SqlType, value: unknown): unknown {
  if (value === null || value === undefined) return null
  switch (sql) {
    case 'int8':
    case 'time':
      return toInt8(value)
    case 'int4':
      return Number(value)
    case 'numeric':
      return toNumeric(value)
    case 'bool':
      return Boolean(value)
    case 'jsonb':
      return jsonText(value)
    case 'int8[]':
      return (value as unknown[]).map(toInt8)
    case 'text[]':
      return (value as unknown[]).map((v) => cleanText(String(v)))
    default:
      return cleanText(String(value))
  }
}

// Row value to storage value: int8 and time as bigint, int4 as number, numeric as exact string
export function fromDb(sql: SqlType, value: unknown): unknown {
  if (value === null || value === undefined) return null
  switch (sql) {
    case 'int8':
    case 'time':
      return BigInt(value as string | number)
    case 'int4':
      return Number(value)
    case 'int8[]':
      return (value as (string | number)[]).map((v) => BigInt(v))
    default:
      return value
  }
}

// What a value looks like after a round trip through the column
export function normalize(sql: SqlType, value: unknown): unknown {
  const bound = toDb(sql, value)
  if (bound === null) return null
  return fromDb(sql, sql === 'jsonb' ? JSON.parse(bound as string) : bound)
}
