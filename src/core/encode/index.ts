import type { FieldEncoder } from '../types'
import { encodeBool, enumEncoder } from './enum'
import { encodeCoins, encodeDec18, encodeDuration, encodeInt64 } from './numbers'
import { encodeTimeNs, type TimePrecision } from './time'

export { encodeBase64, encodeHashHex } from './bytes'
export { canonicalJson } from './canonical'
export { asJson, encodeBool, enumEncoder } from './enum'
export {
  emptyToNull,
  eventCoin,
  eventCoins,
  feeAllowanceTotal,
  NATIVE_DENOM,
  nativeCoin,
  nullableId,
} from './event_values'
export { camel, fieldOf } from './fields'
export { renderNodeJson } from './node_json'
export { DEC18_SCALE, encodeCoins, encodeDec18, encodeDuration, encodeInt64 } from './numbers'
export { toProtoJson } from './proto_json'
export { cleanDeep, cleanRow, cleanText, jsonText } from './sanitize'
export { encodeTimeNs, type TimePrecision } from './time'

const nullable =
  (fn: (value: never) => unknown): FieldEncoder =>
  (value) =>
    (value === null || value === undefined ? null : fn(value as never)) as ReturnType<FieldEncoder>

// Ready-made FieldEncoders: storage value to response JSON, null stays null
export const encoders = {
  time: (precision: TimePrecision): FieldEncoder => nullable((v) => encodeTimeNs(BigInt(v), precision)),
  duration: nullable(encodeDuration),
  int64: nullable(encodeInt64),
  // uint32 and int32 are JSON numbers
  int32: nullable((v) => Number(v)),
  dec18: nullable(encodeDec18),
  coins: nullable(encodeCoins),
  bool: nullable(encodeBool),
  text: nullable((v) => String(v)),
  json: nullable((v) => v),
  enum: (names: Record<number, string> | readonly string[]): FieldEncoder => enumEncoder(names),
}
