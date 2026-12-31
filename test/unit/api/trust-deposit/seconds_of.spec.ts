import { describe, expect, test } from '@jest/globals'
import { secondsOf } from '../../../../src/api/trust-deposit/epochs'

describe('epoch length text', () => {
  test.each([
    ['60s', BigInt(60)],
    ['60', BigInt(60)],
    ['1.5s', BigInt(1)],
    ['3600.000000000s', BigInt(3600)],
  ])('%s is whole seconds', (raw, seconds) => {
    expect(secondsOf(raw)).toBe(seconds)
  })

  test('garbage is refused', () => {
    expect(() => secondsOf('soon')).toThrow(RangeError)
  })
})
