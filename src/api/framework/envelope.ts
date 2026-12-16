import { encodeInt64 } from '../../core/encode'
import type { View } from './height'
import type { Body, Route } from './route'

// The body of a response: `block_height` first, then what the handler returned
export function finalizeBody(route: Route, body: unknown, view: View): Body {
  if (body === null || typeof body !== 'object' || Array.isArray(body)) {
    throw new TypeError(`route ${route.path}: the handler must return an object`)
  }
  if (!route.echoBlockHeight) return body as Body
  if ('block_height' in body) throw new TypeError(`route ${route.path}: the handler set block_height`)
  return { block_height: encodeInt64(view.height), ...body }
}

// JSON with the U1 encoders: a bigint is a decimal string; lossy numbers and dates are refused
export function serialize(value: unknown): string {
  return JSON.stringify(value, function (this: Record<string, unknown>, key: string, v: unknown) {
    if (typeof v === 'bigint') return encodeInt64(v)
    if (typeof v === 'number' && !Number.isSafeInteger(v) && (!Number.isFinite(v) || Number.isInteger(v))) {
      throw new TypeError(`number at "${key}" is not a safe value`)
    }
    if (this[key] instanceof Date) throw new TypeError(`date at "${key}" must be encoded by the handler`)
    return v
  })
}
