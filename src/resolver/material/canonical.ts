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

const RFC3339 = /^(\d{4})-(\d{2})-(\d{2})[Tt](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?([Zz]|[+-]\d{2}:\d{2})$/
const MIN_NS = -62167219200n * 1_000_000_000n
const MAX_NS = 253402300800n * 1_000_000_000n - 1n

// An instant at full precision: nanoseconds since the epoch, and whether digits after the 9th are not all zero
export interface Instant {
  ns: bigint
  rest: boolean
}

const daysIn = (year: number, month: number): number =>
  month === 2
    ? year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0)
      ? 29
      : 28
    : [4, 6, 9, 11].includes(month)
      ? 30
      : 31

// The instant of an RFC 3339 date-time with a time offset (a leap second counts as the next second); null when it is
// not one, or when it falls outside the years 0000 to 9999 in UTC
export function parseRfc3339(text: unknown): Instant | null {
  if (typeof text !== 'string') return null
  const m = RFC3339.exec(text)
  if (!m) return null
  const [year, month, day, hour, minute, second] = [m[1], m[2], m[3], m[4], m[5], m[6]].map(Number)
  if (month < 1 || month > 12 || day < 1 || day > daysIn(year, month)) return null
  if (hour > 23 || minute > 59 || second > 60) return null
  let offset = 0
  if (m[8] !== 'Z' && m[8] !== 'z') {
    const [oh, om] = [m[8].slice(1, 3), m[8].slice(4, 6)].map(Number)
    if (oh > 23 || om > 59) return null
    offset = (oh * 60 + om) * (m[8][0] === '-' ? -1 : 1)
  }
  const date = new Date(0)
  date.setUTCFullYear(year, month - 1, day)
  date.setUTCHours(hour, minute, second, 0)
  const seconds = BigInt(date.getTime() / 1000) - BigInt(offset * 60)
  const digits = m[7] ?? ''
  const ns = seconds * 1_000_000_000n + BigInt(digits.slice(0, 9).padEnd(9, '0'))
  if (ns < MIN_NS || ns > MAX_NS) return null
  return { ns, rest: /[1-9]/.test(digits.slice(9)) }
}

// Nanoseconds since the epoch of an RFC 3339 time (digits after the 9th cut); null when it is not one
export const rfc3339ToNs = (text: unknown): bigint | null => parseRfc3339(text)?.ns ?? null

// `a` is after `b`, an instant at full precision against a whole nanosecond
export const instantAfter = (a: Instant, b: bigint): boolean => a.ns > b || (a.ns === b && a.rest)
