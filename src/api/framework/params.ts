import { Buffer } from 'node:buffer'
import { fromBech32 } from '@cosmjs/encoding'
import { encodeDec18 } from '../../core/encode'
import { badRequest, quote } from './errors'

// A parser fails with a ParseError; the request layer adds the parameter name
export class ParseError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'ParseError'
  }
}

const fail = (message: string): never => {
  throw new ParseError(message)
}

// A parser reads the text of a query value; `fromJson` reads the value of a POST body, where a list is an array
export type Parser<T> = ((raw: string) => T) & { fromJson?: (value: unknown) => T }

export interface ParamDef<T = unknown> {
  name: string
  parse: Parser<T>
  required?: boolean
  default?: T
}

// The value of a body member: a string, number or boolean is read as its text, other shapes only by `fromJson`
export function parseJsonValue<T>(def: ParamDef<T>, value: unknown): T {
  if (def.parse.fromJson) return def.parse.fromJson(value)
  if (typeof value === 'string') return def.parse(value)
  if (typeof value === 'number' || typeof value === 'boolean') return def.parse(String(value))
  return fail('must be a string, a number or a boolean')
}

export const param = <T>(
  name: string,
  parse: Parser<T>,
  options: { required?: boolean; default?: T } = {}
): ParamDef<T> => ({ name, parse, ...options })

export const LIST_CAP = 64
export const MAX_QUERY_BYTES = 16 * 1024

const U64_MAX = BigInt('18446744073709551615')
const ID = /^[1-9][0-9]*$/

// Decimal id: no sign, no leading zero, at most 2^64-1
export const parseUint64: Parser<bigint> = (raw) => {
  if (!ID.test(raw)) return fail('must be a decimal integer without sign or leading zero')
  const value = BigInt(raw)
  if (value > U64_MAX) return fail('must not exceed 2^64-1')
  return value
}

// A height that may be zero
export const parseUint64OrZero: Parser<bigint> = (raw) => (raw === '0' ? BigInt(0) : parseUint64(raw))

export interface LimitRange {
  min: number
  max: number
  default: number
}

export const DEFAULT_LIMIT: LimitRange = { min: 1, max: 1024, default: 64 }

export const limitParser =
  (range: LimitRange): Parser<number> =>
  (raw) => {
    const message = `must be an integer from ${range.min} to ${range.max}`
    if (!/^(0|[1-9][0-9]{0,9})$/.test(raw)) return fail(message)
    const value = Number(raw)
    if (value < range.min || value > range.max) return fail(message)
    return value
  }

export const parseBoolean: Parser<boolean> = (raw) => {
  if (raw === 'true') return true
  if (raw === 'false') return false
  return fail('must be true or false')
}

// The names themselves; a numeric code is not a name
export const enumParser = <T extends string>(names: readonly T[]): Parser<T> => {
  const known = new Set<string>(names)
  return (raw) => {
    if (!known.has(raw)) return fail('is not a known value')
    return raw as T
  }
}

export const stringParser =
  (max = 256): Parser<string> =>
  (raw) => {
    if (raw.length === 0) return fail('must not be empty')
    if (raw.length > max) return fail(`must have at most ${max} characters`)
    if (/\p{Cc}/u.test(raw)) return fail('must not hold control characters')
    return raw
  }

// A transaction hash: 64 hex digits, any case
export const parseTxHash: Parser<string> = (raw) =>
  /^[0-9a-fA-F]{64}$/.test(raw) ? raw : fail('must be a transaction hash of 64 hex digits')

// Comma separated; empty text is the empty list, which is a filter that matches nothing. In a body, an array.
export function listParser<T>(element: Parser<T>, options: { max?: number } = {}): Parser<T[]> {
  const items = (parts: string[]): T[] => {
    if (options.max !== undefined && parts.length > options.max) return fail(`must have at most ${options.max} entries`)
    return parts.map((part, i) => {
      try {
        return element(part)
      } catch (error) {
        if (error instanceof ParseError) return fail(`entry ${i + 1} ${error.message}`)
        throw error
      }
    })
  }
  const parse: Parser<T[]> = (raw) => (raw === '' ? [] : items(raw.split(',')))
  parse.fromJson = (value) => {
    if (typeof value === 'string') return parse(value)
    if (!Array.isArray(value)) return fail('must be an array')
    return items(
      value.map((v, i) => {
        if (typeof v === 'string') return v
        if (typeof v === 'number' || typeof v === 'boolean') return String(v)
        return fail(`entry ${i + 1} must be a string`)
      })
    )
  }
  return parse
}

export interface Account {
  bytes: Uint8Array
  // lower case, as echoed
  text: string
}

// Bech32 account compared on its decoded bytes
export function accountParser(hrp = 'verana', lengths: readonly number[] = [20, 32]): Parser<Account> {
  return (raw) => {
    let decoded: { prefix: string; data: Uint8Array }
    try {
      decoded = fromBech32(raw)
    } catch {
      return fail(`must be a bech32 address with prefix "${hrp}"`)
    }
    if (decoded.prefix !== hrp) return fail(`must have the prefix "${hrp}"`)
    if (!lengths.includes(decoded.data.length)) return fail('has an unexpected length')
    // a valid bech32 string is all lower case or all upper case: the canonical text is its lower case
    return { bytes: decoded.data, text: raw.toLowerCase() }
  }
}

export const parseAccount = accountParser()

export interface Digest {
  bytes: Uint8Array
  // standard base64 with padding
  text: string
}

const BASE64 = /^[A-Za-z0-9+/]+={0,2}$/
const DIGEST_LENGTHS = [48, 64]

// Standard base64 of a 48 or 64 byte digest; the query layer has decoded the percent escapes
export const parseDigest: Parser<Digest> = (raw) => {
  if (!BASE64.test(raw) || raw.length % 4 !== 0) return fail('must be standard base64 with padding')
  const bytes = Buffer.from(raw, 'base64')
  if (bytes.toString('base64') !== raw) return fail('must be canonical base64')
  if (!DIGEST_LENGTHS.includes(bytes.length)) return fail('must decode to 48 or 64 bytes')
  return { bytes: new Uint8Array(bytes), text: raw }
}

const TIMESTAMP = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?Z$/
const NS_PER_SECOND = BigInt(1_000_000_000)

// RFC 3339 in UTC with `Z`, up to 9 fractional digits, as nanoseconds since the epoch
export const parseTimestamp: Parser<bigint> = (raw) => {
  const m = TIMESTAMP.exec(raw)
  if (!m) return fail('must be an RFC 3339 time in UTC ending in Z')
  const [year, month, day, hour, minute, second] = m.slice(1, 7).map(Number)
  const date = new Date(0)
  date.setUTCFullYear(year, month - 1, day)
  date.setUTCHours(hour, minute, second, 0)
  const valid =
    year >= 1 &&
    date.getUTCFullYear() === year &&
    date.getUTCMonth() === month - 1 &&
    date.getUTCDate() === day &&
    hour < 24 &&
    minute < 60 &&
    second < 60
  if (!valid) return fail('is not a valid time')
  const fraction = BigInt((m[7] ?? '').padEnd(9, '0') || '0')
  return BigInt(date.getTime() / 1000) * NS_PER_SECOND + fraction
}

export interface DecimalInput {
  // value times 10^18, for numeric comparison
  scaled: bigint
  // exactly 18 fractional digits
  text: string
}

const DECIMAL = /^[0-9]+(?:\.[0-9]{1,18})?$/

// 0 to 18 fractional digits, compared numerically
export const parseDecimal: Parser<DecimalInput> = (raw) => {
  if (!DECIMAL.test(raw)) return fail('must be a decimal number with at most 18 fractional digits')
  const text = encodeDec18(raw)
  return { scaled: BigInt(text.replace('.', '')), text }
}

// Percent escapes once, `+` as a space
export function decodeQueryComponent(text: string): string {
  try {
    return decodeURIComponent(text.replace(/\+/g, ' '))
  } catch {
    throw badRequest('malformed percent-encoding in the query string')
  }
}

// A repeated parameter is an error, not a last-wins
export function parseQuery(text: string): Map<string, string> {
  const out = new Map<string, string>()
  if (text === '') return out
  for (const pair of text.split('&')) {
    if (pair === '') continue
    const at = pair.indexOf('=')
    const key = decodeQueryComponent(at < 0 ? pair : pair.slice(0, at))
    const value = decodeQueryComponent(at < 0 ? '' : pair.slice(at + 1))
    if (out.has(key)) throw badRequest(`repeated parameter ${quote(key)}`)
    out.set(key, value)
  }
  return out
}
