import { describe, expect, test } from '@jest/globals'
import {
  emptyToNull,
  eventCoin,
  eventCoins,
  feeAllowanceTotal,
  NATIVE_DENOM,
  nativeCoin,
  nullableId,
} from '../../../../src/core/encode'

describe('event attribute forms (R64, L838-848)', () => {
  test('the native denom is uvna', () => {
    expect(NATIVE_DENOM).toBe('uvna')
  })

  test('a bare integer is a native Coin with no leading zero', () => {
    expect(nativeCoin('0042')).toEqual({ denom: 'uvna', amount: '42' })
    expect(nativeCoin('000')).toEqual({ denom: 'uvna', amount: '0' })
  })

  test.each(['', '-1', '1.5', '1e3', ' 1', '1uvna', '0x10', '+5'])('a bare integer refuses %p', (text) => {
    expect(() => nativeCoin(text)).toThrow(RangeError)
  })

  test.each([
    '',
    'uvna',
    '5',
    '5 uvna',
    '5-uvna',
    '-5uvna',
    '5.5uvna',
    '5uvna,',
    '1_uvna',
  ])('a single coin refuses %p', (text) => {
    expect(() => eventCoin(text)).toThrow(RangeError)
  })

  test('a coins string refuses an element that is not a coin', () => {
    expect(() => eventCoins('5uvna,')).toThrow(RangeError)
    expect(() => eventCoins('5uvna,bad')).toThrow(RangeError)
  })

  test('a coins string is sorted by denom and drops zeros; a list of zeros is empty', () => {
    expect(eventCoins('3uvna,2ibc/AB,1uatom')).toEqual([
      { denom: 'ibc/AB', amount: '2' },
      { denom: 'uatom', amount: '1' },
      { denom: 'uvna', amount: '3' },
    ])
    expect(eventCoins('0uvna,0uusdc')).toEqual([])
  })

  test('the amount of a coin above 2^64 stays whole', () => {
    expect(eventCoin('340282366920938463463374607431768211456uvna').amount).toBe(
      '340282366920938463463374607431768211456'
    )
  })

  test('fee_allowance_total: only the literal 0 is empty by itself', () => {
    expect(feeAllowanceTotal('0')).toEqual([])
    expect(feeAllowanceTotal('1350000uvna')).toEqual([{ denom: 'uvna', amount: '1350000' }])
    expect(feeAllowanceTotal('')).toEqual([])
    expect(() => feeAllowanceTotal('x')).toThrow(RangeError)
  })

  test('a node 0 id is null; an omitted id is null; the others are decimal strings', () => {
    expect(nullableId('0')).toBeNull()
    expect(nullableId(0)).toBeNull()
    expect(nullableId(undefined)).toBeNull()
    expect(nullableId(null)).toBeNull()
    expect(nullableId('1')).toBe('1')
    expect(nullableId(9007199254740993n)).toBe('9007199254740993')
  })

  test.each(['x', '-1', '1.5', '0x1'])('an id refuses %p', (text) => {
    expect(() => nullableId(text)).toThrow(RangeError)
  })

  test('a negative id is refused', () => {
    expect(() => nullableId(-3)).toThrow()
  })
})

describe('emptyToNull', () => {
  test('an omitted or empty attribute is null, any text is kept', () => {
    expect(emptyToNull(undefined)).toBeNull()
    expect(emptyToNull('')).toBeNull()
    expect(emptyToNull(null)).toBeNull()
    expect(emptyToNull('B488E30F-b009')).toBe('B488E30F-b009')
  })
})
