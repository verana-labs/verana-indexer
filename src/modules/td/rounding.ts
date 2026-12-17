import { DEC18_SCALE } from '../../core/encode'
import { decimalOf, scaledOf } from './decimal'

// Values the indexer computes itself are cut to 18 fractional digits with big integers, as the node does: down
// (toward zero) everywhere, and up only for `repay_amount`, an integer count of base units. `encodeDec18` throws on a
// longer fraction and never rounds, so nothing here goes through it before the cut.

const ONE = BigInt(1)
const ZERO = BigInt(0)

const pow10 = (digits: number): bigint => BigInt(10) ** BigInt(digits)

function divide(numerator: bigint, denominator: bigint): bigint {
  if (denominator === ZERO) throw new RangeError('division by zero')
  return numerator / denominator
}

// a x b, cut down to 18 digits (LegacyDec.MulTruncate)
export const mulTruncate = (a: unknown, b: unknown): string => decimalOf(divide(scaledOf(a) * scaledOf(b), DEC18_SCALE))

// `fiat_value` of a number of units at a peg
export const fiatValue = (tu: unknown, peg: unknown): string => mulTruncate(tu, peg)

// The peg after one decline: peg x (1 - rate), cut down
export const declinePeg = (peg: unknown, rate: unknown): string =>
  decimalOf(divide(scaledOf(peg) * (DEC18_SCALE - scaledOf(rate)), DEC18_SCALE))

// `network_gas_price` at a rate entry: price x rate / 10^scale, one multiplication and one cut
export const gasPriceNative = (price: unknown, rate: bigint | string | number, scale: number): string =>
  decimalOf(divide(scaledOf(price) * BigInt(rate), pow10(scale)))

// P, the price of one base unit in minor fiat units: 10^scale / rate, cut down to 18 digits; null for a zero rate
export function repayPrice(rate: bigint | string | number, scale: number): string | null {
  const r = BigInt(rate)
  return r <= ZERO ? null : decimalOf(divide(pow10(scale) * DEC18_SCALE, r))
}

// debt_fiat / P in base units, rounded up (the node divides the 18-digit integers and adds one for a remainder);
// null for a price that is not positive
export function repayUnits(debtFiat: unknown, price: unknown): bigint | null {
  const p = scaledOf(price)
  if (p <= ZERO) return null
  const debt = scaledOf(debtFiat)
  const quotient = divide(debt, p)
  return quotient * p === debt ? quotient : quotient + ONE
}
