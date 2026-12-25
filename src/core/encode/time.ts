const NS_PER_SECOND = BigInt(1000000000)
const NS_PER_MS = BigInt(1000000)
const NS_PER_US = BigInt(1000)
const ZERO = BigInt(0)
// 0000-01-01T00:00:00Z and 9999-12-31T23:59:59Z
const MIN_SECONDS = BigInt(-62167219200)
const MAX_SECONDS = BigInt(253402300799)
const BASES = new Map<number, string>()
const MAX_BASES = 4096

// `YYYY-MM-DDTHH:MM:SS` of a second in range; the times of a page repeat, so they are remembered
function baseOf(seconds: number): string {
  let base = BASES.get(seconds)
  if (base === undefined) {
    if (BASES.size >= MAX_BASES) BASES.clear()
    base = new Date(seconds * 1000).toISOString().slice(0, 19)
    BASES.set(seconds, base)
  }
  return base
}

export type TimePrecision = 'seconds' | 'sub'

// RFC 3339 UTC. 'seconds' drops the sub-second part; 'sub' keeps 3, 6 or 9 digits, trailing zero groups dropped
export function encodeTimeNs(ns: bigint, precision: TimePrecision): string {
  let seconds = ns / NS_PER_SECOND
  let frac = ns % NS_PER_SECOND
  if (frac < ZERO) {
    frac += NS_PER_SECOND
    seconds -= BigInt(1)
  }
  if (seconds < MIN_SECONDS || seconds > MAX_SECONDS) throw new RangeError(`time out of the 0000..9999 range: ${ns}`)
  const base = baseOf(Number(seconds))
  if (precision === 'seconds' || frac === ZERO) return `${base}Z`
  const digits = frac.toString().padStart(9, '0')
  if (frac % NS_PER_MS === ZERO) return `${base}.${digits.slice(0, 3)}Z`
  if (frac % NS_PER_US === ZERO) return `${base}.${digits.slice(0, 6)}Z`
  return `${base}.${digits}Z`
}
