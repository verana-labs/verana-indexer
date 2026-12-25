import { describe, expect, test } from '@jest/globals'
import { computePrice } from '../../../src/common/utils/xr_price'

describe('computePrice', () => {
  test('divides the scaled product by 10^rate_scale', () => {
    expect(computePrice('1000000', '2500000', 6)).toBe('2500000')
    expect(computePrice('3', '5', 1)).toBe('1')
  })

  test('truncates toward zero instead of rounding', () => {
    expect(computePrice('1', '19', 1)).toBe('1')
    expect(computePrice('1', '9', 1)).toBe('0')
  })

  test('stays exact past 2^53', () => {
    expect(computePrice('9007199254740993', '1', 0)).toBe('9007199254740993')
    expect(computePrice('250000000000000000123', '2', 0)).toBe('500000000000000000246')
  })

  test('returns 0 for a zero amount', () => {
    expect(computePrice('0', '12345', 4)).toBe('0')
  })
})
