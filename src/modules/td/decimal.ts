import { DEC18_SCALE, encodeDec18 } from '../../core/encode'

// A decimal with at most 18 fractional digits as an integer of 10^-18 units
export function scaledOf(value: unknown): bigint {
  const text = encodeDec18(value === null || value === undefined || value === '' ? '0' : String(value))
  const negative = text.startsWith('-')
  const [whole, fraction] = text.replace('-', '').split('.')
  const scaled = BigInt(whole) * DEC18_SCALE + BigInt(fraction)
  return negative ? -scaled : scaled
}

// Exactly 18 fractional digits, from the integer in decimal digits
export function decimalOfText(scaled: string): string {
  const negative = scaled.startsWith('-')
  const digits = (negative ? scaled.slice(1) : scaled).padStart(19, '0')
  const text = `${digits.slice(0, -18)}.${digits.slice(-18)}`
  return negative ? `-${text}` : text
}

export const decimalOf = (scaled: bigint): string => decimalOfText(scaled.toString())

export const addDecimal = (a: unknown, b: unknown): string => decimalOf(scaledOf(a) + scaledOf(b))

export const subDecimal = (a: unknown, b: unknown): string => decimalOf(scaledOf(a) - scaledOf(b))
