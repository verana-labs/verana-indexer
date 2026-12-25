import { renderDuration, renderTimestamp } from '../../../../src/core/decode/proto_json'

describe('renderTimestamp (L41-51: 0, 3, 6 or 9 fractional digits, trailing zero groups dropped)', () => {
  it.each([
    ['1767225600', 0, '2026-01-01T00:00:00Z'],
    ['1767225600', 120_000_000, '2026-01-01T00:00:00.120Z'],
    ['1767225600', 1_000_000, '2026-01-01T00:00:00.001Z'],
    ['1767225600', 123_456_000, '2026-01-01T00:00:00.123456Z'],
    ['1767225600', 120_000, '2026-01-01T00:00:00.000120Z'],
    ['1767225600', 1, '2026-01-01T00:00:00.000000001Z'],
    ['1767225600', 123_456_789, '2026-01-01T00:00:00.123456789Z'],
    ['1767225600', 1_500, '2026-01-01T00:00:00.000001500Z'],
    ['1767225600', 999_999_999, '2026-01-01T00:00:00.999999999Z'],
    ['0', 0, '1970-01-01T00:00:00Z'],
    ['-62135596800', 0, '0001-01-01T00:00:00Z'],
    ['253402300799', 999_999_999, '9999-12-31T23:59:59.999999999Z'],
  ])('%s s %i ns renders %s', (seconds, nanos, expected) => {
    expect(renderTimestamp(seconds, nanos)).toBe(expected)
  })

  it('accepts bigint and number seconds', () => {
    expect(renderTimestamp(BigInt(1767225600), 5_000_000)).toBe('2026-01-01T00:00:00.005Z')
    expect(renderTimestamp(1767225600, 0)).toBe('2026-01-01T00:00:00Z')
  })

  it('gives null outside the years 0001-9999 and for nanos out of range', () => {
    expect(renderTimestamp('-62135596801', 0)).toBeNull()
    expect(renderTimestamp('253402300800', 0)).toBeNull()
    expect(renderTimestamp('0', -1)).toBeNull()
    expect(renderTimestamp('0', 1_000_000_000)).toBeNull()
  })

  it('matches the normative response pattern', () => {
    const re = /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{3}|\.[0-9]{6}|\.[0-9]{9})?Z$/
    for (const nanos of [0, 1, 10, 1_000, 10_000, 1_000_000, 100_000_000, 999_999_999]) {
      expect(renderTimestamp('1800000000', nanos)).toMatch(re)
    }
  })
})

describe('renderDuration', () => {
  it.each([
    ['3600', 0, '3600s'],
    ['0', 0, '0s'],
    ['3600', 500_000_000, '3600.500s'],
    ['0', 1_000, '0.000001s'],
    ['0', -1_500_000, '-0.001500s'],
    ['-5', 0, '-5s'],
    ['-5', -250_000_000, '-5.250s'],
    ['315576000000', 999_999_999, '315576000000.999999999s'],
  ])('%s s %i ns renders %s', (seconds, nanos, expected) => {
    expect(renderDuration(seconds, nanos)).toBe(expected)
  })

  it('gives null for mixed signs and out-of-range nanos', () => {
    expect(renderDuration('1', -1)).toBeNull()
    expect(renderDuration('-1', 1)).toBeNull()
    expect(renderDuration('0', 1_000_000_000)).toBeNull()
  })
})
