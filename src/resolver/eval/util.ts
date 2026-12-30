import { encodeTimeNs } from '../../core/encode/time'
import { parseDateTimeStamp } from '../material/canonical'
import type { Ns, PresentationRow, ProofKey, ProofOutcome } from './types'

export const isoOf = (ns: Ns): string => encodeTimeNs(ns, 'sub')
export const isoOrNull = (ns: Ns | null): string | null => (ns === null ? null : isoOf(ns))

// 0001-01-01T00:00:00Z and 9999-12-31T23:59:59.999999999Z
const FIRST_NS = BigInt(-62135596800) * BigInt(1000000000)
const LAST_NS = BigInt(253402300800) * BigInt(1000000000) - BigInt(1)

// A date of a credential as it is returned and enters `expiresAtTime`: outside the years 0001 to 9999 it is cut
export const clampNs = (ns: Ns): Ns => (ns < FIRST_NS ? FIRST_NS : ns > LAST_NS ? LAST_NS : ns)
export const clampOrNull = (ns: Ns | null): Ns | null => (ns === null ? null : clampNs(ns))
export const isoClampedOrNull = (ns: Ns | null): string | null => (ns === null ? null : isoOf(clampNs(ns)))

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

export { isDid, methodListed } from '../material/did_web'

// The verification methods a verified proof set used; the columns stand for a set stored without its list
export function usedKeys(p: ProofOutcome): ProofKey[] {
  if (p.keys && p.keys.length > 0) return p.keys
  if (p.verificationMethod === null || p.digestSri === null) return []
  return [{ verificationMethod: p.verificationMethod, digestSri: p.digestSri, expires: null, revoked: null }]
}

// The end of a proof set: the earliest `expires` or `revoked` of its keys
export const keysEnd = (keys: ProofKey[]): Ns | null =>
  earliest(keys.flatMap((k) => [k.expires, k.revoked]).map((d) => parseDateTimeStamp(d)?.ns ?? null))

export const endedAt = (end: Ns | null, at: Ns): boolean => end !== null && at >= end

// `signatureValid` of a presentation at T: no longer signed from the end of a key of one of its proofs
export const signedAt = (p: PresentationRow, at: Ns): boolean =>
  p.signatureValid === true && !endedAt(keysEnd(p.proofKeys ?? []), at)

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
