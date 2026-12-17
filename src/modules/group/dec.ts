// Decimal arithmetic of x/group (apd): exact sums, differences and products keep the smaller exponent, a quotient is
// rounded half up to 34 significant digits, and the text has no exponent.
export interface Dec {
  // signed integer coefficient
  coef: bigint
  // power of ten, at most 0 for the values of the chain
  exp: number
}

const ZERO = BigInt(0)
const ONE = BigInt(1)
const TEN = BigInt(10)
const QUOTIENT_DIGITS = 34

const pow10 = (n: number): bigint => TEN ** BigInt(n)

export const decZero = (): Dec => ({ coef: ZERO, exp: 0 })

const FORMAT = /^([+-]?)(\d+)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/

// Throws on text that is not a finite decimal
export function parseDec(text: string): Dec {
  const m = FORMAT.exec(text.trim())
  if (!m) throw new RangeError(`not a decimal: "${text}"`)
  const [, sign, whole, fraction = '', exponent = '0'] = m
  const coef = BigInt(`${whole}${fraction}`) * (sign === '-' ? -ONE : ONE)
  return { coef, exp: Number(exponent) - fraction.length }
}

export function decText(d: Dec): string {
  const negative = d.coef < ZERO
  let digits = (negative ? -d.coef : d.coef).toString()
  let body: string
  if (d.exp >= 0) body = d.coef === ZERO ? digits : digits + '0'.repeat(d.exp)
  else {
    const scale = -d.exp
    digits = digits.padStart(scale + 1, '0')
    body = `${digits.slice(0, digits.length - scale)}.${digits.slice(digits.length - scale)}`
  }
  return negative ? `-${body}` : body
}

function align(a: Dec, b: Dec): [bigint, bigint, number] {
  const exp = Math.min(a.exp, b.exp)
  return [a.coef * pow10(a.exp - exp), b.coef * pow10(b.exp - exp), exp]
}

export function decAdd(a: Dec, b: Dec): Dec {
  const [x, y, exp] = align(a, b)
  return { coef: x + y, exp }
}

export function decSub(a: Dec, b: Dec): Dec {
  const [x, y, exp] = align(a, b)
  return { coef: x - y, exp }
}

export const decMul = (a: Dec, b: Dec): Dec => ({ coef: a.coef * b.coef, exp: a.exp + b.exp })

export function decCmp(a: Dec, b: Dec): -1 | 0 | 1 {
  const [x, y] = align(a, b)
  return x < y ? -1 : x > y ? 1 : 0
}

export const decIsZero = (d: Dec): boolean => d.coef === ZERO
export const decIsNegative = (d: Dec): boolean => d.coef < ZERO
export const decMin = (a: Dec, b: Dec): Dec => (decCmp(a, b) < 0 ? a : b)

const digitsOf = (n: bigint): number => (n === ZERO ? 1 : n.toString().length)

// x / y to 34 significant digits, rounded half up; y must not be zero
export function decQuo(x: Dec, y: Dec): Dec {
  if (y.coef === ZERO) throw new RangeError('division by zero')
  if (x.coef === ZERO) return { coef: ZERO, exp: x.exp - y.exp }
  const negative = x.coef < ZERO !== y.coef < ZERO
  const a = x.coef < ZERO ? -x.coef : x.coef
  const b = y.coef < ZERO ? -y.coef : y.coef
  // scale the numerator so that the integer quotient has at least 35 digits, then round to 34
  let shift = QUOTIENT_DIGITS + 1 + digitsOf(b) - digitsOf(a)
  if (shift < 0) shift = 0
  let q = (a * pow10(shift)) / b
  let exp = x.exp - y.exp - shift
  const extra = digitsOf(q) - QUOTIENT_DIGITS
  if (extra > 0) {
    const unit = pow10(extra)
    const rem = q % unit
    q = q / unit
    if (rem * BigInt(2) >= unit) q += ONE
    exp += extra
  }
  return { coef: negative ? -q : q, exp }
}
