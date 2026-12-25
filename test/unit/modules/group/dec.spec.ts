import { describe, expect, test } from '@jest/globals'
import {
  decAdd,
  decCmp,
  decIsNegative,
  decIsZero,
  decMin,
  decMul,
  decQuo,
  decSub,
  decText,
  decZero,
  parseDec,
} from '../../../../src/modules/group/dec'

const d = parseDec
const t = (x: ReturnType<typeof d>) => decText(x)

describe('decimals of x/group (G16, G19)', () => {
  test('text round trip keeps the written exponent', () => {
    for (const text of ['0', '1', '3', '0.5', '1.0', '0.6666', '12.340', '-2.5']) expect(t(d(text))).toBe(text)
  })

  test('sums and differences keep the smaller exponent, as apd does', () => {
    expect(t(decAdd(d('1'), d('0.5')))).toBe('1.5')
    expect(t(decAdd(d('1.0'), d('2')))).toBe('3.0')
    expect(t(decSub(d('3'), d('0.5')))).toBe('2.5')
    expect(t(decSub(d('2.50'), d('2.5')))).toBe('0.00')
  })

  test('G19 a product keeps the sum of the exponents', () => {
    expect(t(decMul(d('0.5'), d('2')))).toBe('1.0')
    expect(t(decMul(d('0.6666'), d('2')))).toBe('1.3332')
    expect(t(decMul(d('0.6666'), d('3')))).toBe('1.9998')
  })

  test('comparison and minimum ignore the exponent', () => {
    expect(decCmp(d('1.0'), d('1'))).toBe(0)
    expect(decCmp(d('0.9'), d('1'))).toBe(-1)
    expect(decCmp(d('10'), d('9.99'))).toBe(1)
    expect(t(decMin(d('2'), d('3')))).toBe('2')
    expect(decIsZero(d('0.00'))).toBe(true)
    expect(decIsNegative(d('-0.1'))).toBe(true)
    expect(decIsZero(decZero())).toBe(true)
  })

  test('a quotient is rounded half up to 34 significant digits', () => {
    expect(t(decQuo(d('1'), d('3')))).toBe(`0.${'3'.repeat(34)}`)
    expect(t(decQuo(d('2'), d('3')))).toBe(`0.${'6'.repeat(33)}7`)
    expect(t(decQuo(d('1'), d('2')))).toMatch(/^0\.5/)
    expect(decCmp(decQuo(d('1'), d('2')), d('0.5'))).toBe(0)
    expect(decCmp(decQuo(d('2'), d('3')), d('0.6666'))).toBe(1)
  })

  test('the test of x/group on a percentage uses the rounded quotient', () => {
    // 1/3 rounded to 34 digits is below 0.3333333333333333333333333333333334 and above 0.3333333333333333333333333333333333
    const third = decQuo(d('1'), d('3'))
    expect(decCmp(third, d(`0.${'3'.repeat(34)}`))).toBe(0)
    expect(decCmp(third, d(`0.${'3'.repeat(33)}4`))).toBe(-1)
  })

  test('text that is not a decimal is refused', () => {
    expect(() => d('abc')).toThrow(RangeError)
    expect(() => d('')).toThrow(RangeError)
    expect(() => decQuo(d('1'), d('0'))).toThrow(RangeError)
  })

  test('exponents in the text are accepted and rendered without one', () => {
    expect(t(d('1e2'))).toBe('100')
    expect(t(d('25e-1'))).toBe('2.5')
  })
})
