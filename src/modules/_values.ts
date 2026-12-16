import { parseTimeNs } from '../core/decode/time'
import { encodeTimeNs, fieldOf } from '../core/encode'
import { toNs } from '../core/types'

export type Json = Record<string, unknown>

export const NS_PER_SECOND = BigInt(1000000000)

// Rounded down, also before 1970
export const wholeSecondsNs = (ns: bigint): bigint => ns - (((ns % NS_PER_SECOND) + NS_PER_SECOND) % NS_PER_SECOND)

// The genesis writes an unset time as the year 1
export const unsetTime = (v: unknown): boolean =>
  v === null || v === undefined || v === '' || text(v).startsWith('0001-01-01')

// A time of an export: null when unset
export const timeOf = (v: unknown): bigint | null => (unsetTime(v) ? null : parseTimeNs(text(v)))

// A stored time column as nanoseconds
export const storedNs = (v: unknown): bigint | null => (v === null || v === undefined ? null : toNs(v as string))

// A stored time column or nanoseconds as RFC 3339 text in whole seconds
export const timeText = (v: unknown): string | null =>
  v === null || v === undefined ? null : encodeTimeNs(toNs(v as string), 'seconds')

// Genesis and message values as the modules read them
export const list = (v: unknown): Json[] => (Array.isArray(v) ? (v as Json[]) : [])

export const text = (v: unknown): string => (v === null || v === undefined ? '' : String(v))

export const asNumber = (v: unknown): number | null => (v === null || v === undefined ? null : Number(v))

export const unique = (values: (number | null)[]): number[] =>
  [...new Set(values.filter((v): v is number => v !== null))].sort((a, b) => a - b)

// Seconds of a duration: `"3600s"`, a bare number, a `{seconds}` object; none is 0. A fraction is refused unless it is
// `truncate`d, as the node does where it keeps whole seconds
export function durationSeconds(value: unknown, options: { truncate?: boolean } = {}): bigint {
  if (value === null || value === undefined || value === '') return BigInt(0)
  if (typeof value === 'bigint') return value
  if (typeof value === 'number') return BigInt(value)
  if (typeof value === 'string') {
    const m = /^(\d+)(?:\.(\d+))?s?$/.exec(value)
    if (!m || (!options.truncate && m[2] !== undefined && /[1-9]/.test(m[2])))
      throw new RangeError(`not a whole-second duration: ${value}`)
    return BigInt(m[1])
  }
  return BigInt(String(fieldOf(value, 'seconds') ?? 0))
}
