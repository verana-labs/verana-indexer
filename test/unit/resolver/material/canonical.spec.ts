import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import { describe, expect, test } from '@jest/globals'
import {
  asArray,
  digestJcs,
  instantAfter,
  jcs,
  parseDateTimeStamp,
  sha256Hex,
} from '../../../../src/resolver/material/canonical'
import { digestOf, jcsOracle } from '../../../helper/resolver/signer'

// RFC 8785 Appendix B: IEEE 754 bits and the serialization, null for the values that must be refused
const NUMBERS: [string, string | null][] = [
  ['0000000000000000', '0'],
  ['8000000000000000', '0'],
  ['0000000000000001', '5e-324'],
  ['8000000000000001', '-5e-324'],
  ['7fefffffffffffff', '1.7976931348623157e+308'],
  ['ffefffffffffffff', '-1.7976931348623157e+308'],
  ['4340000000000000', '9007199254740992'],
  ['c340000000000000', '-9007199254740992'],
  ['4430000000000000', '295147905179352830000'],
  ['7fffffffffffffff', null],
  ['7ff0000000000000', null],
  ['44b52d02c7e14af5', '9.999999999999997e+22'],
  ['44b52d02c7e14af6', '1e+23'],
  ['44b52d02c7e14af7', '1.0000000000000001e+23'],
  ['444b1ae4d6e2ef4e', '999999999999999700000'],
  ['444b1ae4d6e2ef4f', '999999999999999900000'],
  ['444b1ae4d6e2ef50', '1e+21'],
  ['3eb0c6f7a0b5ed8c', '9.999999999999997e-7'],
  ['3eb0c6f7a0b5ed8d', '0.000001'],
  ['41b3de4355555553', '333333333.3333332'],
  ['41b3de4355555554', '333333333.33333325'],
  ['41b3de4355555555', '333333333.3333333'],
  ['41b3de4355555556', '333333333.3333334'],
  ['41b3de4355555557', '333333333.33333343'],
  ['becbf647612f3696', '-0.0000033333333333333333'],
  ['43143ff3c1cb0959', '1424953923781206.2'],
]

const asDouble = (hex: string): number => {
  const view = new DataView(new ArrayBuffer(8))
  view.setBigUint64(0, BigInt(`0x${hex}`))
  return view.getFloat64(0)
}

// RFC 8785 section 3.2.2 sample and the bytes section 3.2.4 gives for it
const SAMPLE =
  '{"numbers":[333333333.33333329,1E30,4.50,2e-3,0.000000000000000000000000001],"string":"\\u20ac$\\u000F\\u000aA\'\\u0042\\u0022\\u005c\\\\\\"\\/","literals":[null,true,false]}'
const SAMPLE_HEX =
  '7b226c69746572616c73223a5b6e756c6c2c747275652c66616c73655d2c226e756d62657273223a5b3333333333333333332e333333333333332c31652b33302c342e352c302e3030322c31652d32375d2c22737472696e67223a22e282ac245c75303030665c6e4127425c225c5c5c5c5c222f227d'

describe('RFC 8785', () => {
  test.each(NUMBERS)('Appendix B %s', (bits, expected) => {
    const n = asDouble(bits)
    if (expected === null) expect(() => jcs(n)).toThrow()
    else expect(jcs(n)).toBe(expected)
  })

  test('3.2.3 sorts keys by UTF-16 code units', () => {
    const input = JSON.parse(
      '{"\\u20ac":"Euro Sign","\\r":"Carriage Return","\\ufb33":"Hebrew Letter Dalet With Dagesh","1":"One","\\ud83d\\ude00":"Emoji: Grinning Face","\\u0080":"Control","\\u00f6":"Latin Small Letter O With Diaeresis"}'
    )
    const values = [...jcs(input).matchAll(/:("(?:[^"\\]|\\.)*")/g)].map((m) => JSON.parse(m[1]))
    expect(values).toEqual([
      'Carriage Return',
      'One',
      'Control',
      'Latin Small Letter O With Diaeresis',
      'Euro Sign',
      'Emoji: Grinning Face',
      'Hebrew Letter Dalet With Dagesh',
    ])
  })

  test('3.2.4 bytes of the 3.2.2 sample', () => {
    expect(Buffer.from(jcs(JSON.parse(SAMPLE)), 'utf8').toString('hex')).toBe(SAMPLE_HEX)
  })

  test('rejects what is not I-JSON', () => {
    expect(() => jcs('\ud800')).toThrow()
    expect(() => jcs({ a: '\udc00x' })).toThrow()
    expect(() => jcs(Object.fromEntries([['\ud800', 1]]))).toThrow()
    expect(() => jcs(Number.NaN)).toThrow()
    expect(() => jcs(undefined)).toThrow()
  })

  test('is not a sort of keys: nested, escapes and unicode', () => {
    const value = { b: [{ z: 1, a: '\u000f\n"é' }, null, true], a: { y: 0.1, x: 100, w: 1e21 } }
    expect(jcs(value)).toBe(jcsOracle(value))
    expect(jcs(value)).toBe('{"a":{"w":1e+21,"x":100,"y":0.1},"b":[{"a":"\\u000f\\n\\"é","z":1},null,true]}')
    // plain key sorting by JSON.stringify keeps 1e+21 as the same text but not the escapes of other implementations
    expect(jcs({ s: '\u007f ' })).toBe('{"s":"\u007f "}')
  })
})

describe('digestJCS', () => {
  const credential = {
    '@context': ['https://www.w3.org/ns/credentials/v2'],
    id: 'urn:uuid:1',
    type: ['VerifiableCredential', 'VerifiableTrustCredential'],
    issuer: 'did:web:a.example',
    credentialSubject: { id: 'did:web:a.example', name: 'é' },
    proof: { type: 'DataIntegrityProof', proofValue: 'zabc', cryptosuite: 'eddsa-jcs-2022' },
  }

  test('JCS of the credential as issued, id and proof included, base64 with padding and no prefix', () => {
    for (const alg of ['sha384', 'sha512'] as const) {
      const expected = createHash(alg).update(jcsOracle(credential), 'utf8').digest('base64')
      expect(digestJcs(credential, alg)).toBe(expected)
      expect(digestOf(credential, alg)).toBe(expected)
    }
    expect(digestJcs(credential, 'sha384')).toMatch(/^[A-Za-z0-9+/]{64}$/)
    expect(digestJcs(credential, 'sha512')).toMatch(/^[A-Za-z0-9+/]{86}==$/)
  })

  test('the proof and the id are part of it', () => {
    const { proof: _p, ...bare } = credential
    expect(digestJcs(bare, 'sha384')).not.toBe(digestJcs(credential, 'sha384'))
    expect(digestJcs({ ...credential, id: 'urn:uuid:2' }, 'sha384')).not.toBe(digestJcs(credential, 'sha384'))
  })

  test('key order does not change it', () => {
    const reordered = Object.fromEntries(Object.entries(credential).reverse())
    expect(Object.keys(reordered)[0]).toBe('proof')
    expect(digestJcs(reordered, 'sha512')).toBe(digestJcs(credential, 'sha512'))
  })
})

describe('helpers', () => {
  const S = 1_000_000_000n
  const ns = (text: string): bigint | undefined => parseDateTimeStamp(text)?.ns

  test('parseDateTimeStamp reads full precision and keeps the sub-nanosecond rest', () => {
    expect(parseDateTimeStamp('2026-12-01T00:00:00Z')).toEqual({ ns: 1796083200n * S, rest: false })
    expect(parseDateTimeStamp('2026-12-01T00:00:00.123456789Z')).toEqual({ ns: 1796083200123456789n, rest: false })
    expect(parseDateTimeStamp('2026-12-01T00:00:00.1234567891Z')).toEqual({ ns: 1796083200123456789n, rest: true })
    expect(parseDateTimeStamp('2026-12-01T00:00:00.1234567890Z')).toEqual({ ns: 1796083200123456789n, rest: false })
    expect(ns('2026-12-01T02:00:00+02:00')).toBe(1796083200n * S)
    expect(ns('2026-11-30T20:30:00-03:30')).toBe(1796083200n * S)
  })

  test('the same form without an offset is read as UTC', () => {
    expect(ns('2026-12-01T00:00:00')).toBe(1796083200n * S)
    expect(ns('2026-12-01T00:00:00.5')).toBe(1796083200500000000n)
  })

  // XML Schema 1.1 dateTimeStamp: uppercase T and Z, seconds 00 to 59, hours 00 to 23 or 24:00:00, offsets up to 14:00
  test('forms outside the XML Schema 1.1 lexical form are not dates', () => {
    for (const bad of [
      '2026-12-01t00:00:00Z',
      '2026-12-01T00:00:00z',
      '2026-12-01T00:00:60Z',
      '2026-12-01T00:60:00Z',
      '2026-12-01T25:00:00Z',
      '2026-12-01T24:00:01Z',
      '2026-12-01T24:00:00.5Z',
      '2026-12-01T00:00:00+14:01',
      '2026-12-01T00:00:00+15:00',
      '2026-12-01T00:00:00+23:59',
      '2026-12-01T00:00:00+0100',
      '2026-12-01T00:00:00+01:60',
      '2026-12-01T00:00:00.Z',
      '2026-12-01 00:00:00Z',
      '2026-12-01',
      '2026-13-01T00:00:00Z',
      '2026-00-01T00:00:00Z',
      '2026-12-00T00:00:00Z',
      '2026-12-32T00:00:00Z',
      '2026-02-29T00:00:00Z',
      '2026-04-31T00:00:00Z',
      '026-12-01T00:00:00Z',
      '02026-12-01T00:00:00Z',
      '+2026-12-01T00:00:00Z',
      'yesterday',
      '',
    ])
      expect([bad, parseDateTimeStamp(bad)]).toEqual([bad, null])
    expect(parseDateTimeStamp(5)).toBeNull()
    expect(parseDateTimeStamp(null)).toBeNull()
  })

  test('the calendar is proleptic Gregorian', () => {
    expect(ns('2028-02-29T00:00:00Z')).toBe(1835395200n * S)
    expect(ns('2000-02-29T00:00:00Z')).toBe(951782400n * S)
    expect(parseDateTimeStamp('1900-02-29T00:00:00Z')).toBeNull()
    expect(ns('0000-02-29T00:00:00Z')).toBe((-62167219200n + 59n * 86400n) * S)
  })

  test('24:00:00 is the end of the day, the start of the next', () => {
    expect(ns('2026-12-01T24:00:00Z')).toBe(1796169600n * S)
    expect(ns('2026-12-01T24:00:00.000Z')).toBe(1796169600n * S)
    expect(ns('2026-12-31T24:00:00Z')).toBe(ns('2027-01-01T00:00:00Z'))
  })

  test('offsets reach 14:00 and 13:59', () => {
    expect(ns('2026-12-01T14:00:00+14:00')).toBe(1796083200n * S)
    expect(ns('2026-11-30T10:00:00-14:00')).toBe(1796083200n * S + 0n)
    expect(ns('2026-12-01T13:59:00+13:59')).toBe(1796083200n * S)
  })

  test('years outside 0001 to 9999 are dates, at full precision', () => {
    expect(ns('0000-01-01T00:00:00Z')).toBe(-62167219200n * S)
    expect(ns('-0001-01-01T00:00:00Z')).toBe(-62198755200n * S)
    expect(ns('-0004-01-01T00:00:00Z')).toBe(-62293449600n * S)
    expect(ns('9999-12-31T23:59:59Z')).toBe((253402300800n - 1n) * S)
    expect(ns('10000-01-01T00:00:00Z')).toBe(253402300800n * S)
    expect(ns('12026-01-01T00:00:00Z')).toBe(317336745600n * S)
  })

  test('instantAfter: an instant with a rest is after the whole nanosecond it starts with', () => {
    expect(instantAfter({ ns: 5n, rest: true }, 5n)).toBe(true)
    expect(instantAfter({ ns: 5n, rest: false }, 5n)).toBe(false)
    expect(instantAfter({ ns: 6n, rest: false }, 5n)).toBe(true)
    expect(instantAfter({ ns: 4n, rest: true }, 5n)).toBe(false)
  })

  test('sha256Hex and asArray', () => {
    expect(sha256Hex('abc')).toBe('ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad')
    expect(asArray(undefined)).toEqual([])
    expect(asArray(null)).toEqual([])
    expect(asArray('a')).toEqual(['a'])
    expect(asArray(['a'])).toEqual(['a'])
  })
})
