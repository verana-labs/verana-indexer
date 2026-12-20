import { encodeTimeNs } from '../../core/encode/time'
import type { Ns } from './types'

export const isoOf = (ns: Ns): string => encodeTimeNs(ns, 'sub')
export const isoOrNull = (ns: Ns | null): string | null => (ns === null ? null : isoOf(ns))

// Decimal ids compare as numbers
export function compareIds(a: string, b: string): number {
  const x = BigInt(a)
  const y = BigInt(b)
  return x < y ? -1 : x > y ? 1 : 0
}

export function earliest(values: (Ns | null)[]): Ns | null {
  let out: Ns | null = null
  for (const v of values) if (v !== null && (out === null || v < out)) out = v
  return out
}

export function latest(values: Ns[]): Ns | null {
  let out: Ns | null = null
  for (const v of values) if (out === null || v > out) out = v
  return out
}

export { isDid } from '../material/did_web'

// Keeps the first of each key, in order
export function distinctBy<T>(items: T[], key: (item: T) => string): T[] {
  const seen = new Set<string>()
  const out: T[] = []
  for (const item of items) {
    const k = key(item)
    if (seen.has(k)) continue
    seen.add(k)
    out.push(item)
  }
  return out
}

export const pairKey = (p: { did: string; vsId: string }): string => `${p.vsId}\u0000${p.did}`
