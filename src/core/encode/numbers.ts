import type { Coin } from '../types'

const ZERO = BigInt(0)

const CANONICAL_INT = /^(?:0|-?[1-9]\d*)$/
const CANONICAL_DEC18 = /^(?:0|[1-9]\d*)\.\d{18}$/

// Decimal string of an int64 or uint64 value
export function encodeInt64(v: bigint | number | string): string {
  if (typeof v === 'string' && CANONICAL_INT.test(v)) return v
  if (typeof v === 'number' && !Number.isSafeInteger(v)) throw new RangeError(`not a safe integer: ${v}`)
  if (typeof v === 'string' && !/^-?\d+$/.test(v)) throw new RangeError(`not an integer: ${v}`)
  return BigInt(v).toString()
}

// Whole seconds as `<n>s`
export function encodeDuration(seconds: bigint | number | string): string {
  const text = encodeInt64(seconds)
  if (text.startsWith('-')) throw new RangeError(`negative duration: ${text}`)
  return `${text}s`
}

// One unit of a decimal with 18 fractional digits
export const DEC18_SCALE = BigInt('1000000000000000000')

// Exactly 18 fractional digits; a longer fraction must end in zeros, nothing is rounded
export function encodeDec18(v: string | bigint | number): string {
  if (typeof v === 'string' && CANONICAL_DEC18.test(v)) return v
  let text = String(v)
  if (typeof v === 'number' && !/^-?\d+(\.\d+)?$/.test(text)) throw new RangeError(`not a plain decimal: ${text}`)
  const match = /^(-?)(\d+)(?:\.(\d*))?$/.exec(text)
  if (!match) throw new RangeError(`not a decimal: ${text}`)
  const [, sign, whole, fraction = ''] = match
  if (fraction.length > 18 && /[1-9]/.test(fraction.slice(18)))
    throw new RangeError(`more than 18 fractional digits: ${text}`)
  const intPart = whole.replace(/^0+(?=\d)/, '')
  const fracPart = fraction.slice(0, 18).padEnd(18, '0')
  const zero = BigInt(intPart) === ZERO && !/[1-9]/.test(fracPart)
  text = `${zero ? '' : sign}${intPart}.${fracPart}`
  return text
}

// Sorted by denom, zero amounts dropped, amounts as plain decimal strings
export function encodeCoins(coins: Coin[]): Coin[] {
  return coins
    .map((c) => ({ denom: c.denom, amount: encodeInt64(c.amount) }))
    .filter((c) => c.amount !== '0')
    .sort((a, b) => (a.denom < b.denom ? -1 : a.denom > b.denom ? 1 : 0))
}
