import { createHash } from 'node:crypto'
import canonicalize from 'canonicalize'

export type DigestAlgorithm = 'sha384' | 'sha512'

// RFC 8785 form of a JSON value; throws on input that is not I-JSON (a lone surrogate, a non-finite number)
export function jcs(value: unknown): string {
  const out = canonicalize(value)
  if (typeof out !== 'string') throw new TypeError('not canonicalizable')
  return out
}

export const sha256Hex = (data: string | Uint8Array): string => createHash('sha256').update(data).digest('hex')

// digestJCS of a credential as issued, proof and id included: JCS, UTF-8, hash, base64 with padding, no prefix
export function digestJcs(credential: unknown, algorithm: DigestAlgorithm): string {
  return createHash(algorithm).update(jcs(credential), 'utf8').digest('base64')
}

export const asArray = <T>(v: T | T[] | undefined | null): T[] =>
  v === undefined || v === null ? [] : Array.isArray(v) ? v : [v]

export const isObject = (v: unknown): v is Record<string, unknown> =>
  typeof v === 'object' && v !== null && !Array.isArray(v)

export const str = (v: unknown): string | null => (typeof v === 'string' ? v : null)

// XML Schema 1.1 `dateTimeStamp`, or the same form without its time offset
const DATE_TIME =
  /^(-?(?:[1-9]\d{3,}|0\d{3}))-(0[1-9]|1[0-2])-(0[1-9]|[12]\d|3[01])T(?:([01]\d|2[0-3]):([0-5]\d):([0-5]\d)(?:\.(\d+))?|(24):00:00(?:\.0+)?)(Z|[+-](?:(?:0\d|1[0-3]):[0-5]\d|14:00))?$/

// An instant at full precision: nanoseconds since the epoch, and whether digits after the 9th are not all zero
export interface Instant {
  ns: bigint
  rest: boolean
}

const isLeap = (year: bigint): boolean => year % 4n === 0n && (year % 100n !== 0n || year % 400n === 0n)

const daysIn = (year: bigint, month: number): number =>
  month === 2 ? (isLeap(year) ? 29 : 28) : [4, 6, 9, 11].includes(month) ? 30 : 31

// Days from 1970-01-01 to a proleptic Gregorian date, for any year
function daysFromCivil(year: bigint, month: number, day: number): bigint {
  const y = month <= 2 ? year - 1n : year
  const era = (y >= 0n ? y : y - 399n) / 400n
  const yoe = y - era * 400n
  const mp = BigInt((month + 9) % 12)
  const doy = (153n * mp + 2n) / 5n + BigInt(day) - 1n
  const doe = yoe * 365n + yoe / 4n - yoe / 100n + doy
  return era * 146097n + doe - 719468n
}

const NS_PER_SECOND = 1_000_000_000n

// The instant of an XML Schema 1.1 `dateTimeStamp`, or of the same form without an offset, read as UTC; null when it is
// not one. The instant is exact, whatever the year.
export function parseDateTimeStamp(text: unknown): Instant | null {
  if (typeof text !== 'string') return null
  const m = DATE_TIME.exec(text)
  if (!m) return null
  const year = BigInt(m[1])
  const month = Number(m[2])
  const day = Number(m[3])
  if (day > daysIn(year, month)) return null
  const endOfDay = m[8] === '24'
  const secondsOfDay = endOfDay ? 86400 : Number(m[4]) * 3600 + Number(m[5]) * 60 + Number(m[6])
  let offset = 0
  if (m[9] && m[9] !== 'Z')
    offset = (Number(m[9].slice(1, 3)) * 60 + Number(m[9].slice(4, 6))) * (m[9][0] === '-' ? -1 : 1)
  const seconds = daysFromCivil(year, month, day) * 86400n + BigInt(secondsOfDay) - BigInt(offset * 60)
  const digits = m[7] ?? ''
  return {
    ns: seconds * NS_PER_SECOND + BigInt(digits.slice(0, 9).padEnd(9, '0')),
    rest: /[1-9]/.test(digits.slice(9)),
  }
}

// `a` is after `b`, an instant at full precision against a whole nanosecond
export const instantAfter = (a: Instant, b: bigint): boolean => a.ns > b || (a.ns === b && a.rest)
