import type { Coin } from '../types'
import { encodeCoins, encodeInt64 } from './numbers'

export const NATIVE_DENOM = 'uvna'

const COIN = /^(\d+)([a-zA-Z][a-zA-Z0-9/:._-]*)$/

// `100uvna`: one Coin, a zero amount kept
export function eventCoin(text: string): Coin {
  const m = COIN.exec(text)
  if (!m) throw new RangeError(`not a coin: "${text}"`)
  return { denom: m[2], amount: encodeInt64(m[1]) }
}

// `100uvna,5uusdc`: sorted by denom, zero entries dropped; an empty string is []
export function eventCoins(text: string): Coin[] {
  return text === '' ? [] : encodeCoins(text.split(',').map(eventCoin))
}

// A bare integer in the native denom (creation_fee, amount, repay_amount, council_payout, ...): a single coin, zero kept
export function nativeCoin(text: string, denom: string = NATIVE_DENOM): Coin {
  if (!/^\d+$/.test(text)) throw new RangeError(`not a bare integer: "${text}"`)
  return { denom, amount: encodeInt64(text) }
}

// A creation fee attribute; null when the event has none
export const optionalNativeCoin = (text: string | undefined): Coin | null =>
  text === undefined ? null : nativeCoin(text)

// `fee_allowance_total`: the literal 0 is an empty list, else a coins string
export function feeAllowanceTotal(text: string): Coin[] {
  return text === '0' ? [] : eventCoins(text)
}

// An attribute the node omits or leaves empty is null
export const emptyToNull = (v: unknown): string | null => (typeof v === 'string' && v !== '' ? v : null)

// An id the node renders as 0 when the VPR leaves it null
export function nullableId(text: string | number | bigint | null | undefined): string | null {
  if (text === null || text === undefined || text === '') return null
  const id = encodeInt64(text)
  if (id.startsWith('-')) throw new RangeError(`negative id: ${id}`)
  return id === '0' ? null : id
}
