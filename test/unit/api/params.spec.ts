import { Buffer } from 'node:buffer'
import { toBech32 } from '@cosmjs/encoding'
import { describe, expect, test } from '@jest/globals'
import { ApiError } from '../../../src/api/framework/errors'
import {
  accountParser,
  enumParser,
  limitParser,
  listParser,
  ParseError,
  parseAccount,
  parseBoolean,
  parseDecimal,
  parseDigest,
  parseQuery,
  parseTimestamp,
  parseTxHash,
  parseUint64,
  parseUint64OrZero,
  stringParser,
} from '../../../src/api/framework/params'

const fails = (fn: () => unknown) => expect(fn).toThrow(ParseError)

describe('uint64 ids', () => {
  test('L83 accepts decimal ids up to 2^64-1', () => {
    expect(parseUint64('1')).toBe(BigInt(1))
    expect(parseUint64('18446744073709551615')).toBe(BigInt('18446744073709551615'))
  })

  test.each([
    '0',
    '01',
    '+1',
    '-1',
    '1.0',
    ' 1',
    '1 ',
    '',
    'abc',
    '0x10',
    '18446744073709551616',
    '1e3',
  ])('rejects %p', (raw) => {
    fails(() => parseUint64(raw))
  })

  test('a height may be zero', () => {
    expect(parseUint64OrZero('0')).toBe(BigInt(0))
    fails(() => parseUint64OrZero('00'))
    fails(() => parseUint64OrZero('-0'))
  })
})

describe('limit', () => {
  const limit = limitParser({ min: 1, max: 1024, default: 64 })

  test('L386 accepts the range, rejects outside it and non-integers', () => {
    expect(limit('1')).toBe(1)
    expect(limit('1024')).toBe(1024)
    for (const raw of ['0', '1025', '-1', '1.5', '', '01', '1e2', 'x', '99999999999']) fails(() => limit(raw))
  })

  test('a method may state its own range', () => {
    const own = limitParser({ min: 1, max: 10, default: 5 })
    expect(own('10')).toBe(10)
    fails(() => own('11'))
  })
})

describe('boolean and enum', () => {
  test('B18 only true and false', () => {
    expect(parseBoolean('true')).toBe(true)
    expect(parseBoolean('false')).toBe(false)
    for (const raw of ['TRUE', 'True', '1', '0', 'yes', '', ' true']) fails(() => parseBoolean(raw))
  })

  test('E17 an enum takes the names, never a numeric code', () => {
    const role = enumParser(['ISSUER', 'VERIFIER', 'HOLDER'])
    expect(role('ISSUER')).toBe('ISSUER')
    for (const raw of ['issuer', '1', 'ISSUER ', '', 'ROLE_ISSUER']) fails(() => role(raw))
  })
})

describe('strings', () => {
  test('are exact and bounded', () => {
    const s = stringParser(8)
    expect(s('Ab-1')).toBe('Ab-1')
    fails(() => s(''))
    fails(() => s('123456789'))
    fails(() => s('a\nb'))
  })
})

describe('lists', () => {
  const ids = listParser(parseUint64, { max: 64 })

  test('B18 comma separated', () => {
    expect(ids('1,2,3')).toEqual([BigInt(1), BigInt(2), BigInt(3)])
    expect(ids('7')).toEqual([BigInt(7)])
  })

  test('B42 an empty list is a given filter, not an error', () => {
    expect(ids('')).toEqual([])
  })

  test('an empty or malformed element fails', () => {
    for (const raw of ['1,,2', '1,', ',1', '1,x', '1, 2', ',']) fails(() => ids(raw))
  })

  test('the cap of 64 counts entries', () => {
    expect(ids(Array.from({ length: 64 }, (_, i) => String(i + 1)).join(','))).toHaveLength(64)
    fails(() => ids(Array.from({ length: 65 }, (_, i) => String(i + 1)).join(',')))
  })

  test('no cap unless asked', () => {
    expect(listParser(parseUint64)(Array.from({ length: 200 }, (_, i) => String(i + 1)).join(','))).toHaveLength(200)
  })
})

describe('accounts', () => {
  const bytes = Uint8Array.from({ length: 20 }, (_, i) => i + 1)
  const address = toBech32('verana', bytes)

  test('B19 compared on decoded bytes, echoed in lower case', () => {
    const parsed = parseAccount(address)
    expect(Array.from(parsed.bytes)).toEqual(Array.from(bytes))
    expect(parsed.text).toBe(address)
    const upper = parseAccount(address.toUpperCase())
    expect(upper.text).toBe(address)
    expect(Array.from(upper.bytes)).toEqual(Array.from(bytes))
  })

  test('rejects mixed case, a wrong prefix, a bad checksum and a bad length', () => {
    const mixed = address.slice(0, 10).toUpperCase() + address.slice(10)
    fails(() => parseAccount(mixed))
    fails(() => parseAccount(toBech32('cosmos', bytes)))
    fails(() => parseAccount(`${address.slice(0, -1)}${address.endsWith('q') ? 'p' : 'q'}`))
    fails(() =>
      parseAccount(
        toBech32(
          'verana',
          Uint8Array.from({ length: 5 }, () => 1)
        )
      )
    )
    fails(() => parseAccount(''))
    fails(() => parseAccount('verana1'))
  })

  test('E15 a validator operator prefix is its own parser', () => {
    const valoper = accountParser('veranavaloper')
    const text = toBech32('veranavaloper', bytes)
    expect(valoper(text).text).toBe(text)
    fails(() => valoper(address))
  })
})

describe('digests', () => {
  const sha384 = Buffer.alloc(48, 7).toString('base64')
  const sha512 = Buffer.alloc(64, 9).toString('base64')

  test('E13 standard base64 with padding of 48 or 64 bytes', () => {
    expect(sha384).toHaveLength(64)
    expect(sha512).toHaveLength(88)
    expect(parseDigest(sha384).bytes).toHaveLength(48)
    expect(parseDigest(sha512).bytes).toHaveLength(64)
    expect(parseDigest(sha512).text).toBe(sha512)
  })

  test('rejects other lengths, url-safe, unpadded, non-canonical and non-base64', () => {
    fails(() => parseDigest(Buffer.alloc(32, 1).toString('base64')))
    fails(() => parseDigest(Buffer.alloc(49, 1).toString('base64')))
    const plus = Buffer.alloc(48, 0xfb).toString('base64')
    expect(plus).toContain('+')
    parseDigest(plus)
    fails(() => parseDigest(plus.replace(/\+/g, '-').replace(/\//g, '_')))
    expect(sha512).toMatch(/==$/)
    fails(() => parseDigest(sha512.replace(/=+$/, '')))
    fails(() => parseDigest(`${sha384.slice(0, -2)}x=`))
    fails(() => parseDigest(`${sha384.slice(0, 20)}!${sha384.slice(21)}`))
    fails(() => parseDigest(''))
  })

  test('a percent-encoded digest in a query string is decoded once by the query layer', () => {
    const encoded = encodeURIComponent(Buffer.alloc(48, 0xfb).toString('base64'))
    expect(encoded).toContain('%2B')
    expect(parseDigest(parseQuery(`entity_key=${encoded}`).get('entity_key') as string).bytes).toHaveLength(48)
    // an unencoded + is a space, so it fails
    fails(() =>
      parseDigest(parseQuery(`entity_key=${Buffer.alloc(48, 0xfb).toString('base64')}`).get('entity_key') as string)
    )
  })
})

describe('timestamps', () => {
  test('E4 RFC 3339 in UTC with Z, any fraction up to 9 digits, full precision', () => {
    expect(parseTimestamp('1970-01-01T00:00:00Z')).toBe(BigInt(0))
    expect(parseTimestamp('1970-01-01T00:00:01Z')).toBe(BigInt(1_000_000_000))
    expect(parseTimestamp('1970-01-01T00:00:01.5Z')).toBe(BigInt(1_500_000_000))
    expect(parseTimestamp('2026-12-01T16:40:00.123456789Z')).toBe(
      parseTimestamp('2026-12-01T16:40:00Z') + BigInt(123456789)
    )
    expect(parseTimestamp('2026-12-01T16:40:00.000000001Z') > parseTimestamp('2026-12-01T16:40:00Z')).toBe(true)
    expect(parseTimestamp('2024-02-29T00:00:00Z')).toBeGreaterThan(BigInt(0))
  })

  test.each([
    '2026-12-01T16:40:00+00:00',
    '2026-12-01T16:40:00+01:00',
    '2026-12-01T16:40:00',
    '2026-12-01',
    '2026-12-01t16:40:00z',
    '2026-12-01 16:40:00Z',
    '2026-02-30T00:00:00Z',
    '2025-02-29T00:00:00Z',
    '2026-13-01T00:00:00Z',
    '2026-12-01T24:00:00Z',
    '2026-12-01T00:60:00Z',
    '2026-12-01T00:00:60Z',
    '2026-12-01T00:00:00.Z',
    '2026-12-01T00:00:00.1234567891Z',
    '0000-01-01T00:00:00Z',
    '',
  ])('rejects %p', (raw) => {
    fails(() => parseTimestamp(raw))
  })
})

describe('decimals', () => {
  test('E11 0 to 18 fractional digits, compared numerically', () => {
    expect(parseDecimal('1').scaled).toBe(parseDecimal('1.000000000000000000').scaled)
    expect(parseDecimal('1.5').scaled).toBe(BigInt('1500000000000000000'))
    expect(parseDecimal('0.000000000000000001').scaled).toBe(BigInt(1))
    expect(parseDecimal('2.5').scaled > parseDecimal('2.49').scaled).toBe(true)
    expect(parseDecimal('12.5').text).toBe('12.500000000000000000')
    expect(parseDecimal('007').text).toBe('7.000000000000000000')
  })

  test.each([
    '',
    '.5',
    '5.',
    '-1',
    '+1',
    '1.0000000000000000001',
    '1e3',
    '1,5',
    'a',
    '1.2.3',
    ' 1',
  ])('rejects %p', (raw) => {
    fails(() => parseDecimal(raw))
  })
})

describe('transaction hashes', () => {
  test('64 hex digits in any case', () => {
    expect(parseTxHash('A'.repeat(64))).toBe('A'.repeat(64))
    expect(parseTxHash('0a'.repeat(32))).toBe('0a'.repeat(32))
  })

  test.each(['', 'ABC', 'A'.repeat(63), 'A'.repeat(65), 'G'.repeat(64), ` ${'A'.repeat(64)}`])('rejects %p', (raw) => {
    fails(() => parseTxHash(raw))
  })
})

describe('query strings', () => {
  test('B21 percent escapes once and a plus is a space', () => {
    const q = parseQuery('sort=%2Bid&a=b+c&empty=&flag')
    expect(q.get('sort')).toBe('+id')
    expect(q.get('a')).toBe('b c')
    expect(q.get('empty')).toBe('')
    expect(q.get('flag')).toBe('')
  })

  test('a repeated parameter is a 400', () => {
    expect(() => parseQuery('a=1&a=2')).toThrow(ApiError)
    expect(() => parseQuery('a=1&b=2&a=3')).toThrow(/repeated/)
  })

  test('a malformed escape is a 400', () => {
    expect(() => parseQuery('a=%zz')).toThrow(ApiError)
    expect(() => parseQuery('a=%E0%A4%A')).toThrow(ApiError)
  })

  test('stray ampersands are ignored', () => {
    expect([...parseQuery('&a=1&&b=2&').keys()]).toEqual(['a', 'b'])
  })
})
