import { attrOf } from '../core/batch/msg_fields'
import { parseTimeNs } from '../core/decode/time'
import { nullableId } from '../core/encode'
import type { ChainEvent, DecodedMsg } from '../core/types'

export function required(event: ChainEvent, name: string): string {
  const value = attrOf(event, name)
  if (value === null || value === '') throw new Error(`${event.type}: no ${name} attribute`)
  return value
}

export const requiredId = (event: ChainEvent, name: string): number => {
  const n = Number(required(event, name))
  if (!Number.isSafeInteger(n) || n <= 0) throw new RangeError(`${event.type}: ${name} is not an id`)
  return n
}

// An id attribute the node omits when it is 0
export const optionalId = (text: string | undefined): number | null => {
  const id = nullableId(text)
  return id === null ? null : Number(id)
}

export const requiredTime = (event: ChainEvent, name: string): bigint => parseTimeNs(required(event, name))

// The decoded message, else the proto JSON the event carries in `msg`
export function messageOf(batchMsg: DecodedMsg | null, event: ChainEvent): DecodedMsg {
  if (batchMsg) return batchMsg
  const text = event.attrs.msg
  if (text === undefined) throw new Error(`${event.type}: the message is not available`)
  return { typeUrl: '', value: JSON.parse(text), inner: null }
}
