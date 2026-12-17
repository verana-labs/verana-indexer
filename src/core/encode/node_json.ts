// A decoded message as the node writes it in proto JSON (the SDK codec: original field names, every field with its
// default, 64-bit integers as strings, enums by name, an unset nullable message, Int or Dec as null, an unset gogoproto
// non-nullable message as an object of defaults, an Any as `@type` and the fields of its message)
import { MSG_SCHEMA, type SchemaField } from '../../gen/msg_schema'
import { toProtoJson } from './proto_json'

type Json = Record<string, unknown>

const ZERO_TIME = '0001-01-01T00:00:00Z'
const ZERO_DEC = '0.000000000000000000'
const ANY = 'google.protobuf.Any'
const TIMESTAMP = 'google.protobuf.Timestamp'
const DURATION = 'google.protobuf.Duration'

const camel = (name: string): string => name.replace(/_+([a-z0-9])/g, (_, c: string) => c.toUpperCase())
const isObject = (v: unknown): v is Json => typeof v === 'object' && v !== null && !Array.isArray(v)

function defaultOf(kind: string, ref: string, flags: string): unknown {
  switch (kind) {
    case 's':
    case 'y':
      return ''
    case 'b':
      return false
    case 'n':
      return 0
    case 'l':
      return '0'
    case 'I':
      return flags.includes('N') ? '0' : null
    case 'D':
      return flags.includes('N') ? ZERO_DEC : null
    case 'e':
      return ref
    case 'M':
      return {}
    default:
      if (flags.includes('t')) return flags.includes('N') ? ZERO_TIME : null
      if (flags.includes('d')) return flags.includes('N') ? '0s' : null
      return flags.includes('N') && ref !== ANY && ref !== TIMESTAMP && ref !== DURATION ? message(ref, {}) : null
  }
}

function single(kind: string, ref: string, v: unknown): unknown {
  switch (kind) {
    case 's':
    case 'y':
    case 'I':
    case 'D':
    case 'l':
      return typeof v === 'string' ? v : String(v)
    case 'n':
      return typeof v === 'number' ? v : Number(v)
    case 'b':
      return v === true
    case 'm':
      return ref === ANY ? any(v) : MSG_SCHEMA[ref] ? message(ref, v) : v
    default:
      return v
  }
}

function any(v: unknown): unknown {
  if (!isObject(v) || typeof v['@type'] !== 'string') return v
  const { '@type': url, ...rest } = v
  const name = url.slice(url.lastIndexOf('/') + 1)
  return MSG_SCHEMA[name] ? { '@type': url, ...message(name, rest) } : v
}

function field(f: SchemaField, obj: Json): [boolean, unknown] {
  const [proto, kind, ref, flags] = f
  const raw = obj[camel(proto)] ?? obj[proto]
  const set = raw !== undefined && raw !== null
  if (flags.includes('r')) {
    return [true, Array.isArray(raw) ? raw.map((x) => single(kind, ref, x)) : []]
  }
  if (kind === 'M') return [true, isObject(raw) ? raw : {}]
  const oneof = /o\w+$/.test(flags)
  if (oneof && !set) return [false, null]
  return [true, set ? single(kind, ref, raw) : defaultOf(kind, ref, flags)]
}

function message(name: string, value: unknown): Json {
  const obj = isObject(value) ? value : {}
  const out: Json = {}
  for (const f of MSG_SCHEMA[name]) {
    const [emit, rendered] = field(f, obj)
    if (emit) out[f[0]] = rendered
  }
  return out
}

// `typeUrl` of the message, `value` its decoded JSON; a type the schema lacks keeps the plain rendering
export function renderNodeJson(typeUrl: string, value: unknown): unknown {
  const name = typeUrl.startsWith('/') ? typeUrl.slice(1) : typeUrl
  return MSG_SCHEMA[name] ? message(name, value) : toProtoJson(value)
}
