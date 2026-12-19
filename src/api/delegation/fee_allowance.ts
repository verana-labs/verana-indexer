import { parseTimeNs } from '../../core/decode/time'

export type Obj = Record<string, unknown>
export interface Coin {
  denom: string
  amount: bigint
}

const BASIC = '/cosmos.feegrant.v1beta1.BasicAllowance'
const PERIODIC = '/cosmos.feegrant.v1beta1.PeriodicAllowance'
const ALLOWED = '/cosmos.feegrant.v1beta1.AllowedMsgAllowance'

export const isObj = (v: unknown): v is Obj => typeof v === 'object' && v !== null && !Array.isArray(v)

export const coinsOf = (v: unknown): Coin[] =>
  Array.isArray(v)
    ? v.filter(isObj).map((c) => ({ denom: String(c.denom), amount: BigInt(String(c.amount ?? '0')) }))
    : []

// An RFC 3339 time of the node's proto JSON; absent and the year 1 are no time
export function timeOf(v: unknown): bigint | null {
  if (typeof v !== 'string' || v === '' || v.startsWith('0001-01-01')) return null
  try {
    return parseTimeNs(v)
  } catch {
    return null
  }
}

const out = (coins: Coin[]): { denom: string; amount: string }[] =>
  coins.map((c) => ({ denom: c.denom, amount: c.amount.toString() }))

export function amountOf(coins: Coin[], denom: string): bigint | null {
  return coins.find((c) => c.denom === denom)?.amount ?? null
}

// An allowance expires at `expiration`; no time is no expiry
export const expired = (expiration: bigint | null, t: bigint): boolean => expiration !== null && expiration < t

// What the allowance of a Grant can still pay in fees at `t`; null when it sets no limit, is expired or unknown
export function availableFeeSpend(grant: unknown, t: bigint, depth = 0): { denom: string; amount: string }[] | null {
  const allowance = isObj(grant) ? grant.allowance : null
  if (!isObj(allowance) || depth > 8) return null
  switch (allowance['@type']) {
    case ALLOWED:
      return availableFeeSpend({ allowance: allowance.allowance }, t, depth + 1)
    case BASIC: {
      const limit = coinsOf(allowance.spend_limit)
      if (limit.length === 0) return null
      const expiration = timeOf(allowance.expiration)
      if (expired(expiration, t)) return null
      return out(limit)
    }
    case PERIODIC: {
      const basic = isObj(allowance.basic) ? allowance.basic : {}
      const limit = coinsOf(basic.spend_limit)
      const expiration = timeOf(basic.expiration)
      if (expired(expiration, t)) return null
      const periodLimit = coinsOf(allowance.period_spend_limit)
      const reset = timeOf(allowance.period_reset)
      let value: Coin[]
      if (reset !== null && reset <= t) {
        const covers = periodLimit.every((p) => (amountOf(limit, p.denom) ?? -1n) >= p.amount)
        value = limit.length > 0 && !covers ? limit : periodLimit
      } else value = coinsOf(allowance.period_can_spend)
      if (limit.length > 0) {
        value = value
          .filter((c) => amountOf(limit, c.denom) !== null)
          .map((c) => {
            const cap = amountOf(limit, c.denom) as bigint
            return { denom: c.denom, amount: c.amount < cap ? c.amount : cap }
          })
      }
      return out(value)
    }
    default:
      return null
  }
}
