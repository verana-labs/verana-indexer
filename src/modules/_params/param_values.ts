import { encodeDec18, encodeInt64, fieldOf } from '../../core/encode'

// `number` is a uint64 served as a JSON number, null when the genesis does not carry it
export type ParamType = 'dec' | 'uint64' | 'number' | 'uint32' | 'duration' | 'bool' | 'string' | 'max_gas'

export interface ParamDef {
  // proto field name, also the name in `keys` and in the response
  name: string
  type: ParamType
  // column name when the param name is longer than a Postgres identifier
  column?: string
}

// wire: a decoded message (LegacyDec as its scaled integer, durations as "<n>s", zero values omitted)
// json: genesis and node JSON (decimals with a point, durations as text)
export type ParamForm = 'wire' | 'json'

export interface MaxGasEntry {
  msg_type_url: string
  max_gas: string
}

const ZERO_DEC = '0.000000000000000000'
const DEC_DIGITS = 18
const UNIT_NS: Record<string, bigint> = {
  ns: BigInt(1),
  us: BigInt(1000),
  µs: BigInt(1000),
  ms: BigInt(1000000),
  s: BigInt(1000000000),
  m: BigInt(60) * BigInt(1000000000),
  h: BigInt(3600) * BigInt(1000000000),
}
const NS_PER_SECOND = BigInt(1000000000)

// A decoded message names its fields in camelCase; node JSON in snake_case
export const readField = fieldOf

// Scaled integer of a LegacyDec to the 18-digit decimal
export function scaledToDec18(scaled: string): string {
  const match = /^(-?)(\d+)$/.exec(scaled)
  if (!match) throw new RangeError(`not a scaled decimal: ${scaled}`)
  const digits = match[2].replace(/^0+(?=\d)/, '').padStart(DEC_DIGITS + 1, '0')
  const cut = digits.length - DEC_DIGITS
  return encodeDec18(`${match[1]}${digits.slice(0, cut)}.${digits.slice(cut)}`)
}

function decimal(raw: unknown, form: ParamForm): string {
  if (raw === undefined || raw === null || raw === '') return ZERO_DEC
  const text = String(raw)
  return form === 'wire' && !text.includes('.') ? scaledToDec18(text) : encodeDec18(text)
}

// Nanoseconds of "<n>s", with or without a fraction, or a Go duration ("1m", "1h30m")
export function durationNanos(raw: unknown): bigint {
  if (raw === undefined || raw === null || raw === '') return BigInt(0)
  const text = String(raw)
  if (/^\d+$/.test(text)) return BigInt(text) * NS_PER_SECOND
  const re = /(\d+)(?:\.(\d+))?(ns|us|µs|ms|s|m|h)/y
  let total = BigInt(0)
  let at = 0
  while (at < text.length) {
    re.lastIndex = at
    const m = re.exec(text)
    if (!m) throw new RangeError(`not a duration: ${text}`)
    const unit = UNIT_NS[m[3]]
    const frac = m[2] ? (BigInt(m[2]) * unit) / BigInt(`1${'0'.repeat(m[2].length)}`) : BigInt(0)
    total += BigInt(m[1]) * unit + frac
    at = re.lastIndex
  }
  return total
}

// Whole seconds of a duration; a fraction is cut off
export const durationSeconds = (raw: unknown): string => (durationNanos(raw) / NS_PER_SECOND).toString()

function maxGasList(raw: unknown): MaxGasEntry[] {
  if (raw === undefined || raw === null) return []
  if (!Array.isArray(raw)) throw new TypeError('max_gas_per_msg_type is not a list')
  return raw.map((entry) => ({
    msg_type_url: String(readField(entry, 'msg_type_url') ?? ''),
    max_gas: encodeInt64(String(readField(entry, 'max_gas') ?? 0)),
  }))
}

// The storage value, which is the response encoding; an absent value is the proto zero value
export function paramValue(type: ParamType, raw: unknown, form: ParamForm): unknown {
  switch (type) {
    case 'dec':
      return decimal(raw, form)
    case 'uint64':
      return encodeInt64(String(raw ?? 0))
    case 'number':
      if ((raw === undefined || raw === null) && form === 'json') return null
      return Number(encodeInt64(String(raw ?? 0)))
    case 'uint32':
      return Number(raw ?? 0)
    case 'duration':
      return `${durationSeconds(raw)}s`
    case 'bool':
      return raw === true
    case 'string':
      return raw === undefined || raw === null ? '' : String(raw)
    case 'max_gas':
      return maxGasList(raw)
  }
}

export const pendingRate = (raw: string | null | undefined): string | null =>
  raw === undefined || raw === null || raw === '' ? null : encodeDec18(raw)
