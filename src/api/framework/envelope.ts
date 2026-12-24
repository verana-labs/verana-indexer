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

const unsafe = (v: number): boolean => !Number.isSafeInteger(v) && (!Number.isFinite(v) || Number.isInteger(v))

// JSON published by others and served as it was: its numbers follow plain JSON rules
const published = new WeakSet<object>()
const released = new WeakSet<object>()

export function verbatim<T>(value: T): T {
  if (value !== null && typeof value === 'object') published.add(value)
  return value
}

function release(value: object): void {
  if (released.has(value)) return
  released.add(value)
  for (const child of Object.values(value)) if (child !== null && typeof child === 'object') release(child)
}

const unsafeNumber = (key: string | number): TypeError => new TypeError(`number at "${key}" is not a safe value`)
const dateAt = (key: string | number): TypeError => new TypeError(`date at "${key}" must be encoded by the handler`)

// Checks the value and turns bigints into strings in place; false for what only the replacer path handles
function prepare(holder: Record<string, unknown> | unknown[], key: string | number): boolean {
  const v = (holder as Record<string | number, unknown>)[key]
  switch (typeof v) {
    case 'bigint':
      if (Object.isFrozen(holder)) return false
      ;(holder as Record<string | number, unknown>)[key] = encodeInt64(v)
      return true
    case 'number':
      if (unsafe(v)) throw unsafeNumber(key)
      return true
    case 'object':
      break
    default:
      return true
  }
  if (v === null) return true
  if (published.has(v)) return true
  if (v instanceof Date) throw dateAt(key)
  if (Object.isFrozen(v) || typeof (v as { toJSON?: unknown }).toJSON === 'function') return false
  if (Array.isArray(v)) {
    for (let i = 0; i < v.length; i++) if (!prepare(v, i)) return false
    return true
  }
  const o = v as Record<string, unknown>
  for (const k in o) if (!prepare(o, k)) return false
  return true
}

// JSON with the U1 encoders: a bigint is a decimal string; lossy numbers and dates are refused. The common body is
// prepared in one walk and stringified natively; a body with frozen parts goes through a replacer.
export function serialize(value: unknown): string {
  if (value !== null && typeof value === 'object' && !Array.isArray(value) && !(value instanceof Date)) {
    if (prepare({ '': value }, '')) return JSON.stringify(value)
  }
  return JSON.stringify(value, function (this: Record<string, unknown>, key: string, v: unknown) {
    if (typeof v === 'bigint') return encodeInt64(v)
    if (typeof v === 'object' && v !== null && published.has(v)) release(v)
    if (typeof v === 'number' && unsafe(v) && !released.has(this)) throw unsafeNumber(key)
    if (this[key] instanceof Date) throw dateAt(key)
    return v
  })
}
