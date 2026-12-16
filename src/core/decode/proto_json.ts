import { Duration } from '../../gen/google/protobuf/duration'
import { Timestamp } from '../../gen/google/protobuf/timestamp'

const ZERO = BigInt(0)
const MIN_SECONDS = BigInt(-62135596800)
const MAX_SECONDS = BigInt(253402300799)

// fraction as the node renders it: 0, 3, 6 or 9 digits, trailing zero groups dropped
function fraction(nanos: number): string {
  if (nanos === 0) return ''
  const digits = String(nanos).padStart(9, '0')
  if (nanos % 1_000_000 === 0) return `.${digits.slice(0, 3)}`
  if (nanos % 1_000 === 0) return `.${digits.slice(0, 6)}`
  return `.${digits}`
}

// null when the value is outside the RFC 3339 range of years 0001-9999
export function renderTimestamp(seconds: bigint | string | number, nanos: number): string | null {
  const s = BigInt(seconds)
  if (s < MIN_SECONDS || s > MAX_SECONDS || !Number.isInteger(nanos) || nanos < 0 || nanos > 999_999_999) return null
  return `${new Date(Number(s) * 1000).toISOString().slice(0, 19)}${fraction(nanos)}Z`
}

// `3600s`, `1.500s`; null when seconds and nanos disagree in sign or nanos is out of range
export function renderDuration(seconds: bigint | string | number, nanos: number): string | null {
  const s = BigInt(seconds)
  if (!Number.isInteger(nanos) || Math.abs(nanos) > 999_999_999 || (s > ZERO && nanos < 0) || (s < ZERO && nanos > 0)) {
    return null
  }
  const negative = s < ZERO || nanos < 0
  const abs = s < ZERO ? -s : s
  return `${negative ? '-' : ''}${abs}${fraction(Math.abs(nanos))}s`
}

const stamps = new WeakSet<object>()
let installed = false

// Generated messages copy a decoded Timestamp into their JSON as {seconds, nanos}; remember the decoded
// ones so renderTimestamps can tell them from any other object. Duration renders as `<n>s`.
export function installProtoJson(): void {
  if (installed) return
  installed = true
  const decode = Timestamp.decode
  Timestamp.decode = (input, length) => {
    const t = decode.call(Timestamp, input, length)
    stamps.add(t)
    return t
  }
  const toJSON = Duration.toJSON
  Duration.toJSON = (d) => renderDuration(d.seconds, d.nanos) ?? toJSON.call(Duration, d)
}

// replaces every decoded Timestamp inside a message's JSON with its RFC 3339 string, in place
export function renderTimestamps<T>(json: T): T {
  const walk = (v: unknown): unknown => {
    if (typeof v !== 'object' || v === null) return v
    if (stamps.has(v)) {
      const t = v as Timestamp
      return renderTimestamp(t.seconds, t.nanos) ?? v
    }
    if (Array.isArray(v)) {
      for (let i = 0; i < v.length; i++) v[i] = walk(v[i])
    } else {
      const o = v as Record<string, unknown>
      for (const k of Object.keys(o)) o[k] = walk(o[k])
    }
    return v
  }
  return walk(json) as T
}
