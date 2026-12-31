import { describe, expect, test } from '@jest/globals'
import { serialize, verbatim } from '../../../../src/api/framework/envelope'
import { encodeDec18, encodeInt64, encodeTimeNs } from '../../../../src/core/encode'
import { fastArrayParser } from '../../../../src/core/pg_array_parsers'

describe('encoder fast paths', () => {
  test('integers in canonical form pass unchanged, others are normalised', () => {
    expect(encodeInt64('0')).toBe('0')
    expect(encodeInt64('-12')).toBe('-12')
    expect(encodeInt64('-0')).toBe('0')
    expect(encodeInt64('007')).toBe('7')
    expect(encodeInt64('-007')).toBe('-7')
  })

  test('decimals with 18 digits pass unchanged, others are normalised', () => {
    expect(encodeDec18('12.000000000000000001')).toBe('12.000000000000000001')
    expect(encodeDec18('0.000000000000000000')).toBe('0.000000000000000000')
    expect(encodeDec18('-0.000000000000000000')).toBe('0.000000000000000000')
    expect(encodeDec18('007.5')).toBe('7.500000000000000000')
    expect(encodeDec18('3')).toBe('3.000000000000000000')
  })

  test('times repeat from the cache and keep the range bounds', () => {
    const ns = BigInt('1767225600123456789')
    expect(encodeTimeNs(ns, 'seconds')).toBe('2026-01-01T00:00:00Z')
    expect(encodeTimeNs(ns, 'seconds')).toBe('2026-01-01T00:00:00Z')
    expect(encodeTimeNs(ns, 'sub')).toBe('2026-01-01T00:00:00.123456789Z')
    expect(encodeTimeNs(BigInt(-1), 'seconds')).toBe('1969-12-31T23:59:59Z')
    expect(encodeTimeNs(BigInt('253402300799000000000'), 'seconds')).toBe('9999-12-31T23:59:59Z')
    expect(() => encodeTimeNs(BigInt('253402300800000000000'), 'seconds')).toThrow(RangeError)
    expect(() => encodeTimeNs(BigInt('-62167219201000000000'), 'seconds')).toThrow(RangeError)
  })
})

describe('serialize', () => {
  test('a body with bigints and nesting is written once and stays intact when serialized twice', () => {
    const body = { a: BigInt(5), b: [BigInt(6), { c: BigInt(7) }], d: null, e: 'x' }
    expect(serialize(body)).toBe('{"a":"5","b":["6",{"c":"7"}],"d":null,"e":"x"}')
    expect(serialize(body)).toBe('{"a":"5","b":["6",{"c":"7"}],"d":null,"e":"x"}')
  })

  test('frozen parts and toJSON take the replacer path', () => {
    expect(serialize({ a: Object.freeze({ b: BigInt(1) }) })).toBe('{"a":{"b":"1"}}')
    expect(serialize(Object.freeze({ a: BigInt(2) }))).toBe('{"a":"2"}')
    expect(serialize({ a: { toJSON: () => ({ b: BigInt(3) }) } })).toBe('{"a":{"b":"3"}}')
  })

  test('verbatim JSON is written with plain number rules on both paths and the guard stays on for the rest', () => {
    const third = () => verbatim(JSON.parse('{"n":12345678901234567890,"m":[1e30,1.5],"s":{"t":-1e300}}'))
    const text = '{"n":12345678901234567000,"m":[1e+30,1.5],"s":{"t":-1e+300}}'
    expect(serialize({ a: third(), b: BigInt(1) })).toBe(`{"a":${text},"b":"1"}`)
    expect(serialize({ a: third(), b: Object.freeze({ c: BigInt(2) }) })).toBe(`{"a":${text},"b":{"c":"2"}}`)
    expect(() => serialize({ a: third(), b: 2 ** 60 })).toThrow('number at "b" is not a safe value')
    expect(() => serialize({ a: third(), b: Object.freeze({ c: 2 ** 60 }) })).toThrow(
      'number at "c" is not a safe value'
    )
  })

  test('lossy numbers and dates are refused with the key', () => {
    expect(() => serialize({ x: { y: 2 ** 60 } })).toThrow('number at "y" is not a safe value')
    expect(() => serialize({ x: [new Date(0)] })).toThrow('date at "0" must be encoded by the handler')
  })
})

describe('array parser', () => {
  const stock = (v: string): unknown => ['stock', v]
  const parse = fastArrayParser(stock)

  test('flat arrays split on commas', () => {
    expect(parse('{}')).toEqual([])
    expect(parse('{a}')).toEqual(['a'])
    expect(parse('{1,22,333}')).toEqual(['1', '22', '333'])
  })

  test('quotes, escapes, nulls, nesting and odd input go to the stock parser', () => {
    for (const v of ['{"a b",c}', '{a\\,b}', '{NULL,1}', '{{1,2},{3,4}}', '', 'x', '{a'])
      expect(parse(v)).toEqual(['stock', v])
  })
})
