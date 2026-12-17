const NS_PER_SECOND = BigInt(1000000000)
const NS_PER_MS = BigInt(1000000)
const NS_PER_US = BigInt(1000)
const ZERO = BigInt(0)

export type TimePrecision = 'seconds' | 'sub'

// RFC 3339 UTC. 'seconds' drops the sub-second part; 'sub' keeps 3, 6 or 9 digits, trailing zero groups dropped
export function encodeTimeNs(ns: bigint, precision: TimePrecision): string {
  let seconds = ns / NS_PER_SECOND
  let frac = ns % NS_PER_SECOND
  if (frac < ZERO) {
    frac += NS_PER_SECOND
    seconds -= BigInt(1)
  }
  const date = new Date(Number(seconds) * 1000)
  const iso = Number.isFinite(date.getTime()) ? date.toISOString() : ''
  if (!/^\d{4}-/.test(iso)) throw new RangeError(`time out of the 0000..9999 range: ${ns}`)
  const base = iso.slice(0, 19)
  if (precision === 'seconds' || frac === ZERO) return `${base}Z`
  const digits = frac.toString().padStart(9, '0')
  if (frac % NS_PER_MS === ZERO) return `${base}.${digits.slice(0, 3)}Z`
  if (frac % NS_PER_US === ZERO) return `${base}.${digits.slice(0, 6)}Z`
  return `${base}.${digits}Z`
}
