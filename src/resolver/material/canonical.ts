import { createHash } from 'node:crypto'
import canonicalize from 'canonicalize'

export type DigestAlgorithm = 'sha384' | 'sha512'

// RFC 8785 form of a JSON value; throws on input that is not I-JSON (a lone surrogate, a non-finite number)
export function jcs(value: unknown): string {
  const out = canonicalize(value)
  if (typeof out !== 'string') throw new TypeError('not canonicalizable')
  return out
}

export const sha256Hex = (data: string | Uint8Array): string => createHash('sha256').update(data).digest('hex')

// digestJCS of a credential as issued, proof and id included: JCS, UTF-8, hash, base64 with padding, no prefix
export function digestJcs(credential: unknown, algorithm: DigestAlgorithm): string {
  return createHash(algorithm).update(jcs(credential), 'utf8').digest('base64')
}

export const asArray = <T>(v: T | T[] | undefined | null): T[] =>
  v === undefined || v === null ? [] : Array.isArray(v) ? v : [v]

export const isObject = (v: unknown): v is Record<string, unknown> =>
  typeof v === 'object' && v !== null && !Array.isArray(v)

export const str = (v: unknown): string | null => (typeof v === 'string' ? v : null)

const RFC3339 = /^(\d{4})-(\d{2})-(\d{2})[Tt](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?([Zz]|[+-]\d{2}:\d{2})$/

// Nanoseconds since the epoch of an RFC 3339 time; null when it is not one
export function rfc3339ToNs(text: unknown): bigint | null {
  if (typeof text !== 'string') return null
  const m = RFC3339.exec(text)
  if (!m) return null
  const ms = Date.parse(`${m[1]}-${m[2]}-${m[3]}T${m[4]}:${m[5]}:${m[6]}${m[8].toUpperCase()}`)
  if (Number.isNaN(ms)) return null
  const fraction = (m[7] ?? '').padEnd(9, '0').slice(0, 9)
  return BigInt(ms) * 1_000_000n + BigInt(fraction)
}
