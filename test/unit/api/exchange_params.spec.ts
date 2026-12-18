import { describe, expect, test } from '@jest/globals'
import { parseBase64, parseExchangeId, parseTxHash } from '../../../src/api/exchange/records'
import { ParseError } from '../../../src/api/framework'

describe('exchange record parameters', () => {
  test('a transaction hash is 64 hex characters in any case and is read in upper case', () => {
    expect(parseTxHash('ab'.repeat(32))).toBe('AB'.repeat(32))
    for (const bad of ['', 'ab', 'zz'.repeat(32), 'ab'.repeat(33)]) expect(() => parseTxHash(bad)).toThrow(ParseError)
  })

  test('a digest is canonical padded base64 of any length', () => {
    expect(parseBase64('AAAA')).toBe('AAAA')
    expect(parseBase64('QQ==')).toBe('QQ==')
    for (const bad of ['', 'QQ', 'QR==', 'AAA', 'AA-A', 'AAAA=']) expect(() => parseBase64(bad)).toThrow(ParseError)
  })

  test('an exchange id is any short printable text', () => {
    expect(parseExchangeId('B488E30F-b009-4797-9e43-63b42b8a8e84')).toBe('B488E30F-b009-4797-9e43-63b42b8a8e84')
    for (const bad of ['', 'a\nb', 'x'.repeat(257)]) expect(() => parseExchangeId(bad)).toThrow(ParseError)
  })
})
