// Node-style proto JSON of a decoded (ts-proto shaped) message: snake_case names, 64-bit values as decimal
// strings, bytes as base64, timestamps as RFC 3339, durations as `<seconds>s`
import { encodeBase64 } from './bytes'
import { encodeTimeNs } from './time'

const snake = (name: string): string => name.replace(/[A-Z]/g, (c) => `_${c.toLowerCase()}`)

const isLong = (v: object): v is { low: number; high: number; unsigned?: boolean } =>
  'low' in v && 'high' in v && Object.keys(v).length <= 3

function longToString(v: { low: number; high: number; unsigned?: boolean }): string {
  const low = BigInt(v.low >>> 0)
  const high = BigInt(v.unsigned ? v.high >>> 0 : v.high)
  return ((high << BigInt(32)) + low).toString()
}

function durationText(seconds: unknown, nanos: unknown): string {
  const s = BigInt(typeof seconds === 'object' && seconds ? longToString(seconds as never) : String(seconds ?? 0))
  const n = Number(nanos ?? 0)
  if (n === 0) return `${s}s`
  const frac = String(Math.abs(n)).padStart(9, '0').replace(/0+$/, '')
  return `${s}.${frac}s`
}

export function toProtoJson(value: unknown): unknown {
  if (value === null || value === undefined) return null
  switch (typeof value) {
    case 'bigint':
      return value.toString()
    case 'object':
      break
    default:
      return value
  }
  if (value instanceof Date) return encodeTimeNs(BigInt(value.getTime()) * BigInt(1000000), 'sub')
  if (value instanceof Uint8Array) return encodeBase64(value)
  if (Array.isArray(value)) return value.map(toProtoJson)
  if (isLong(value as object)) return longToString(value as never)
  const entries = Object.entries(value as Record<string, unknown>)
  const keys = entries.map(([k]) => k)
  if (keys.length > 0 && keys.length <= 2 && keys.every((k) => k === 'seconds' || k === 'nanos')) {
    const o = value as { seconds?: unknown; nanos?: unknown }
    return durationText(o.seconds, o.nanos)
  }
  const out: Record<string, unknown> = {}
  for (const [k, v] of entries) {
    if (v === undefined) continue
    out[snake(k)] = toProtoJson(v)
  }
  return out
}
