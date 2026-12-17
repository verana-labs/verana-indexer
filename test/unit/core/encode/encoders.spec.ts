import { describe, expect, test } from '@jest/globals'
import {
  encodeBase64,
  encodeBool,
  encodeCoins,
  encodeDec18,
  encodeDuration,
  encodeInt64,
  encoders,
  encodeTimeNs,
  enumEncoder,
  toProtoJson,
} from '../../../../src/core/encode'

const SEC = 1000000000n

describe('datetime (L33-51, R186)', () => {
  test('seconds precision renders whole seconds and drops the sub-second part', () => {
    expect(encodeTimeNs(1764597200n * SEC + 123456789n, 'seconds')).toBe('2025-12-01T13:53:20Z')
  })

  test.each([
    [0n, '2025-12-01T13:53:20Z'],
    [500000000n, '2025-12-01T13:53:20.500Z'],
    [123000000n, '2025-12-01T13:53:20.123Z'],
    [123450000n, '2025-12-01T13:53:20.123450Z'],
    [120000000n, '2025-12-01T13:53:20.120Z'],
    [123456000n, '2025-12-01T13:53:20.123456Z'],
    [123456789n, '2025-12-01T13:53:20.123456789Z'],
    [1n, '2025-12-01T13:53:20.000000001Z'],
    [1000n, '2025-12-01T13:53:20.000001Z'],
    [1000000n, '2025-12-01T13:53:20.001Z'],
  ])('sub precision keeps 0, 3, 6 or 9 digits (fraction %p)', (frac, expected) => {
    expect(encodeTimeNs(1764597200n * SEC + frac, 'sub')).toBe(expected)
  })

  test('every rendering matches the normative response pattern', () => {
    const pattern = /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{3}|\.[0-9]{6}|\.[0-9]{9})?Z$/
    for (const frac of [0n, 7n, 7000n, 7000000n, 999999999n]) {
      expect(encodeTimeNs(1764597200n * SEC + frac, 'sub')).toMatch(pattern)
    }
  })

  test('the epoch and year 9999 render', () => {
    expect(encodeTimeNs(0n, 'seconds')).toBe('1970-01-01T00:00:00Z')
    expect(encodeTimeNs(253402300799n * SEC, 'seconds')).toBe('9999-12-31T23:59:59Z')
  })

  test('a time past year 9999 is refused', () => {
    expect(() => encodeTimeNs(253402300800n * SEC, 'seconds')).toThrow(RangeError)
  })

  test('the time encoder passes null through', () => {
    expect(encoders.time('seconds')(null)).toBeNull()
    expect(encoders.time('seconds')('1764597200000000000')).toBe('2025-12-01T13:53:20Z')
  })
})

describe('duration (L59-65, R187)', () => {
  test.each([
    [86400, '86400s'],
    [86400n, '86400s'],
    ['7776000', '7776000s'],
    [0, '0s'],
  ])('%p renders %p', (input, expected) => {
    expect(encodeDuration(input as never)).toBe(expected)
    expect(encodeDuration(input as never)).toMatch(/^[0-9]+s$/)
  })

  test('negative and fractional values are refused', () => {
    expect(() => encodeDuration(-1)).toThrow()
    expect(() => encodeDuration(1.5)).toThrow()
    expect(() => encodeDuration('1.5')).toThrow()
  })
})

describe('integers (L77-83, R188)', () => {
  test('int64 renders as a decimal string without leading zeros', () => {
    expect(encodeInt64(4861)).toBe('4861')
    expect(encodeInt64('0004861')).toBe('4861')
    expect(encodeInt64(9223372036854775807n)).toBe('9223372036854775807')
    expect(encodeInt64('9223372036854775807')).toBe('9223372036854775807')
  })

  test('non integers are refused', () => {
    expect(() => encodeInt64('1.5')).toThrow()
    expect(() => encodeInt64(Number.MAX_SAFE_INTEGER + 2)).toThrow()
    expect(() => encodeInt64('abc')).toThrow()
  })
})

describe('decimals (L90-100, R189)', () => {
  test.each([
    ['0.05', '0.050000000000000000'],
    ['1', '1.000000000000000000'],
    ['12.5', '12.500000000000000000'],
    ['0', '0.000000000000000000'],
    ['00.5', '0.500000000000000000'],
    ['0.050000000000000000', '0.050000000000000000'],
    ['0.0500000000000000000000', '0.050000000000000000'],
    ['-0.25', '-0.250000000000000000'],
    ['-0.0', '0.000000000000000000'],
    ['1.', '1.000000000000000000'],
  ])('%p renders %p', (input, expected) => {
    expect(encodeDec18(input)).toBe(expected)
    expect(encodeDec18(input)).toMatch(/^-?[0-9]+\.[0-9]{18}$/)
  })

  test('a fraction that needs rounding is refused', () => {
    expect(() => encodeDec18('0.0000000000000000001')).toThrow(RangeError)
  })

  test('garbage is refused', () => {
    expect(() => encodeDec18('1e3')).toThrow()
    expect(() => encodeDec18('abc')).toThrow()
    expect(() => encodeDec18('')).toThrow()
  })
})

describe('coins (L834-852, R190)', () => {
  test('sorted by denom, zero amounts dropped', () => {
    expect(
      encodeCoins([
        { denom: 'uvna', amount: '5000000' },
        { denom: 'ibc/AB', amount: '0' },
        { denom: 'atom', amount: '007' },
      ])
    ).toEqual([
      { denom: 'atom', amount: '7' },
      { denom: 'uvna', amount: '5000000' },
    ])
  })

  test('an empty list stays empty', () => {
    expect(encodeCoins([])).toEqual([])
  })
})

describe('bytes, enums, bools, proto JSON', () => {
  test('base64 with padding', () => {
    expect(encodeBase64(new Uint8Array([1, 2, 3, 4]))).toBe('AQIDBA==')
    expect(encodeBase64(new Uint8Array(0))).toBe('')
  })

  test('a subarray encodes only its own bytes', () => {
    const whole = new Uint8Array([9, 1, 2, 3, 4, 9])
    expect(encodeBase64(whole.subarray(1, 5))).toBe('AQIDBA==')
  })

  test('enum names pass through and numbers map', () => {
    const e = enumEncoder({ 1: 'ISSUER', 2: 'VERIFIER' })
    expect(e(2)).toBe('VERIFIER')
    expect(e('ISSUER')).toBe('ISSUER')
    expect(e(null)).toBeNull()
    expect(() => e(9)).toThrow()
  })

  test('bool is strict', () => {
    expect(encodeBool(false)).toBe(false)
    expect(encodeBool(null)).toBeNull()
    expect(() => encodeBool('true')).toThrow()
  })

  test('proto JSON uses snake case, decimal strings, base64, RFC 3339 and duration strings', () => {
    const json = toProtoJson({
      corporationId: BigInt(7),
      vsId: { low: 7, high: 0, unsigned: true },
      digest: new Uint8Array([1, 2, 3, 4]),
      expiration: new Date('2026-12-01T13:53:20.500Z'),
      period: { seconds: BigInt(86400), nanos: 0 },
      spendLimit: [{ denom: 'uvna', amount: '5' }],
      empty: undefined,
    })
    expect(json).toEqual({
      corporation_id: '7',
      vs_id: '7',
      digest: 'AQIDBA==',
      expiration: '2026-12-01T13:53:20.500Z',
      period: '86400s',
      spend_limit: [{ denom: 'uvna', amount: '5' }],
    })
  })
})
