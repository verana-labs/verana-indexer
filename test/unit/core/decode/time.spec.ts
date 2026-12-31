import { parseTimeNs } from '../../../../src/core/decode/time'

const BILLION = BigInt(1000000000)

describe('parseTimeNs', () => {
  it('parses 0 fractional digits', () => {
    expect(parseTimeNs('1970-01-01T00:00:01Z')).toBe(BILLION)
  })

  it('parses 3 fractional digits', () => {
    expect(parseTimeNs('1970-01-01T00:00:01.5Z')).toBe(BigInt(1500000000))
    expect(parseTimeNs('1970-01-01T00:00:01.123Z')).toBe(BigInt(1123000000))
  })

  it('parses 6 fractional digits', () => {
    expect(parseTimeNs('2026-12-15T19:30:36.907034Z')).toBe(parseTimeNs('2026-12-15T19:30:36Z') + BigInt(907034000))
  })

  it('parses 9 fractional digits without rounding', () => {
    expect(parseTimeNs('2026-12-15T19:30:23.798889044Z')).toBe(parseTimeNs('2026-12-15T19:30:23Z') + BigInt(798889044))
  })

  it('keeps leading zeros of the fraction', () => {
    expect(parseTimeNs('1970-01-01T00:00:00.000000007Z')).toBe(BigInt(7))
    expect(parseTimeNs('1970-01-01T00:00:00.05Z')).toBe(BigInt(50000000))
  })

  it('matches Date for a second boundary and the next second', () => {
    const a = parseTimeNs('2026-12-31T23:59:59.999999999Z')
    const b = parseTimeNs('2027-01-01T00:00:00Z')
    expect(b - a).toBe(BigInt(1))
    expect(b).toBe(BigInt(Date.UTC(2027, 0, 1)) * BigInt(1000000))
  })

  it('handles leap days and rejects a missing one', () => {
    expect(parseTimeNs('2024-03-01T00:00:00Z') - parseTimeNs('2024-02-29T00:00:00Z')).toBe(BigInt(86400) * BILLION)
    expect(parseTimeNs('2023-03-01T00:00:00Z') - parseTimeNs('2023-02-28T00:00:00Z')).toBe(BigInt(86400) * BILLION)
    expect(() => parseTimeNs('2023-02-29T00:00:00Z')).toThrow()
    expect(() => parseTimeNs('1900-02-29T00:00:00Z')).toThrow()
    expect(parseTimeNs('2000-02-29T00:00:00Z')).toBe(BigInt(Date.UTC(2000, 1, 29)) * BigInt(1000000))
  })

  it('handles times before 1970 and the Go zero time', () => {
    expect(parseTimeNs('1969-12-31T23:59:59Z')).toBe(-BILLION)
    expect(parseTimeNs('0001-01-01T00:00:00Z')).toBe(BigInt(-62135596800) * BILLION)
  })

  it('accepts a zero offset and rejects other offsets', () => {
    expect(parseTimeNs('1970-01-01T00:00:01+00:00')).toBe(BILLION)
    expect(() => parseTimeNs('1970-01-01T01:00:01+01:00')).toThrow()
    expect(() => parseTimeNs('1970-01-01T00:00:01-05:00')).toThrow()
    expect(() => parseTimeNs('1970-01-01T00:00:01')).toThrow()
  })

  it('rejects more than 9 digits, a leap second and out of range fields', () => {
    expect(() => parseTimeNs('1970-01-01T00:00:01.1234567891Z')).toThrow()
    expect(() => parseTimeNs('1970-01-01T00:00:60Z')).toThrow()
    expect(() => parseTimeNs('1970-13-01T00:00:00Z')).toThrow()
    expect(() => parseTimeNs('1970-01-01T24:00:00Z')).toThrow()
    expect(() => parseTimeNs('1970-01-01 00:00:00Z')).toThrow()
  })
})
