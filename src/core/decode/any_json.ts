import { Buffer } from 'node:buffer'
import { Any as CosmjsAny } from 'cosmjs-types/google/protobuf/any'
import { Any as GenAny } from '../../gen/google/protobuf/any'
import { Duration } from '../../gen/google/protobuf/duration'
import { Timestamp } from '../../gen/google/protobuf/timestamp'
import { renderDuration, renderTimestamp } from './proto_json'

const MAX_DEPTH = 8

// JSON of the message a type URL names, or undefined when the type is not registered
export type AnyResolver = (name: string, bytes: Uint8Array) => unknown

// A JSON-mapped well-known type renders as `{"@type", "value": <its JSON form>}`
const WELL_KNOWN: Record<string, (bytes: Uint8Array) => unknown> = {
  'google.protobuf.Duration': (b) => {
    const d = Duration.decode(b)
    return renderDuration(d.seconds, d.nanos)
  },
  'google.protobuf.Timestamp': (b) => {
    const t = Timestamp.decode(b)
    return renderTimestamp(t.seconds, t.nanos)
  },
}

let resolver: AnyResolver = () => undefined
let depth = 0

const nameOf = (typeUrl: string): string => typeUrl.slice(typeUrl.lastIndexOf('/') + 1)

const base64 = (any: { typeUrl: string; value: Uint8Array }) => ({
  '@type': any.typeUrl,
  value: Buffer.from(any.value).toString('base64'),
})

// proto3 JSON of an Any: `{"@type": url, ...fields}`; an unregistered type keeps `{"@type": url, "value": base64}`
export function anyToJson(any: { typeUrl: string; value: Uint8Array }): unknown {
  if (depth >= MAX_DEPTH) return base64(any)
  const name = nameOf(any.typeUrl)
  depth++
  try {
    const wkt = WELL_KNOWN[name]
    if (wkt) {
      const value = wkt(any.value)
      return value === null || value === undefined ? base64(any) : { '@type': any.typeUrl, value }
    }
    const json = resolver(name, any.value)
    if (json === undefined || json === null || typeof json !== 'object') return base64(any)
    return { '@type': any.typeUrl, ...(json as Record<string, unknown>) }
  } finally {
    depth--
  }
}

// Every generated message renders an Any field through `Any.toJSON`: replace it in the two generated copies
export function installAnyJson(resolve: AnyResolver): void {
  resolver = resolve
  GenAny.toJSON = (message) => anyToJson(message)
  CosmjsAny.toJSON = (message) => anyToJson(message)
}
