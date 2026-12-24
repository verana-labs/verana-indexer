// Parameters of the change stream and list methods: camelCase names, lists comma separated in a query and arrays in a
// body, the patterns of the pinned schemas

import { createHash } from 'node:crypto'
import { cleanText } from '../../core/encode/sanitize'
import { CHANNELS, type Channel } from '../../resolver/stream'
import { type ParamDef, ParseError, type Parser } from '../framework/params'

export const MAX_DIDS = 10_000
export const MAX_ACCOUNTS = 10_000
export const MAX_SCHEMA_IDS = 100
export const MAX_GET_QUERY_BYTES = 8192

const fail = (message: string): never => {
  throw new ParseError(message)
}

const DID = /^[A-Za-z][A-Za-z0-9+.-]*:/
const ID = /^[0-9]+$/
const U64_MAX = BigInt('18446744073709551615')
const INT64_MAX = BigInt('9223372036854775807')
const ACCOUNT = /^[A-Za-z0-9]+1[A-Za-z0-9]+$/

export const isDid = (v: string): boolean => v.length <= 512 && DID.test(v)
export const isId = (v: string): boolean => ID.test(v) && BigInt(v) <= U64_MAX
// a well-formed id above the stored range matches no row: it is passed on as the top of the range
export const storedId = (v: string): string => (BigInt(v) > INT64_MAX ? INT64_MAX.toString() : v)
export const isStoredId = (v: string): boolean => ID.test(v) && BigInt(v) <= INT64_MAX
export const isAccount = (v: string): boolean => ACCOUNT.test(v)

const element = (check: (v: string) => boolean, what: string): Parser<string> => {
  const parse: Parser<string> = (raw) => (check(raw) ? raw : fail(`must be ${what}`))
  return parse
}

// A list: comma separated in a query (empty text is the empty list), an array of strings in a body; no repeated item
export function strictList(
  check: (v: string) => boolean,
  what: string,
  max: number,
  map: (v: string) => string = (v) => v
): Parser<string[]> {
  const el = element(check, what)
  const items = (parts: string[]): string[] => {
    if (parts.length > max) return fail(`must have at most ${max} entries`)
    const seen = new Set<string>()
    return parts.map((p, i) => {
      try {
        el(p)
      } catch (error) {
        if (error instanceof ParseError) return fail(`entry ${i + 1} ${error.message}`)
        throw error
      }
      if (seen.has(p)) return fail(`entry ${i + 1} is repeated`)
      seen.add(p)
      return map(p)
    })
  }
  const parse: Parser<string[]> = (raw) => (raw === '' ? [] : items(raw.split(',')))
  parse.fromJson = (value) => {
    if (!Array.isArray(value)) return fail('must be an array')
    return items(value.map((v) => (typeof v === 'string' ? v : fail('entries must be strings'))))
  }
  return parse
}

// a U+0000 cannot be stored, so no identifier holds it: the DID that has one matches nothing
export const didList = strictList(isDid, 'a DID', MAX_DIDS, cleanText)
export const accountList = strictList(isAccount, 'a bech32 account', MAX_ACCOUNTS)
export const schemaIdList = strictList(isId, 'a decimal id of at most 2^64-1', MAX_SCHEMA_IDS, storedId)

export const idParam: Parser<string> = (raw) =>
  isId(raw) ? storedId(raw) : fail('must be a decimal id of at most 2^64-1')
idParam.fromJson = (v) => (typeof v === 'string' ? idParam(v) : fail('must be a string'))

// A height in a body is a decimal string
export const heightParam: Parser<number> = (raw) => {
  if (!ID.test(raw)) return fail('must be a decimal height')
  const n = Number(raw)
  return Number.isSafeInteger(n) ? n : Number.MAX_SAFE_INTEGER
}
heightParam.fromJson = (v) => (typeof v === 'string' ? heightParam(v) : fail('must be a decimal string'))

export const boolParam: Parser<boolean> = (raw) =>
  raw === 'true' ? true : raw === 'false' ? false : fail('must be true or false')
boolParam.fromJson = (v) => (typeof v === 'boolean' ? v : fail('must be a boolean'))

export const limitParam = (min: number, max: number): Parser<number> => {
  const parse: Parser<number> = (raw) => {
    if (!/^(0|[1-9][0-9]{0,9})$/.test(raw)) return fail(`must be an integer from ${min} to ${max}`)
    const n = Number(raw)
    return n >= min && n <= max ? n : fail(`must be an integer from ${min} to ${max}`)
  }
  parse.fromJson = (v) => (typeof v === 'number' && Number.isInteger(v) ? parse(String(v)) : fail('must be an integer'))
  return parse
}

export const textParam: Parser<string> = (raw) =>
  raw.length > 0 && raw.length <= 4096 ? raw : fail('must not be empty')
textParam.fromJson = (v) => (typeof v === 'string' ? textParam(v) : fail('must be a string'))

const SRI = /^[a-z0-9]+-[A-Za-z0-9+/]*={0,2}$/

// A digest in SRI form: the algorithm and standard base64
export const digestParam: Parser<string> = (raw) => (SRI.test(textParam(raw)) ? raw : fail('must be an SRI digest'))
digestParam.fromJson = (v) => (typeof v === 'string' ? digestParam(v) : fail('must be a string'))

// A cursor from `nextCursor`
export const cursorParam: Parser<string> = (raw) =>
  raw.length === 0 ? fail('must not be empty') : raw.length > 4096 ? fail('must be at most 4096 characters') : raw
cursorParam.fromJson = (v) => (typeof v === 'string' ? cursorParam(v) : fail('must be a string'))

// A fixed-length stand-in for a text, however long it is
export const textDigest = (fingerprint: string): string => createHash('sha256').update(fingerprint).digest('base64url')

export function enumParam<T extends string>(names: readonly T[]): Parser<T> {
  const known = new Set<string>(names)
  const parse: Parser<T> = (raw) => (known.has(raw) ? (raw as T) : fail('is not a known value'))
  parse.fromJson = (v) => (typeof v === 'string' ? parse(v) : fail('must be a string'))
  return parse
}

export function nameList<T extends string>(names: readonly T[], max: number, min = 0): Parser<T[]> {
  const check = new Set<string>(names)
  const base = strictList((v) => check.has(v), 'a known name', max)
  const parse: Parser<T[]> = (raw) => {
    const out = base(raw) as T[]
    return out.length < min ? fail('must not be empty') : out
  }
  parse.fromJson = (v) => {
    const out = (base.fromJson as (v: unknown) => string[])(v) as T[]
    return out.length < min ? fail('must not be empty') : out
  }
  return parse
}

// A list of channels: never empty
export const channelList = nameList<Channel>(CHANNELS, CHANNELS.length, 1)
export const depositChannelList = nameList(['corporation', 'accreditations'] as const, 2)

export const p = <T>(name: string, parse: Parser<T>, required = false): ParamDef<T> =>
  required ? { name, parse, required } : { name, parse }
