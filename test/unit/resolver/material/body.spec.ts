import { describe, expect, test } from '@jest/globals'
import { MAX_BODY_DEPTH, parseBody } from '../../../../src/resolver/material/body'

const bytes = (text: string) => new TextEncoder().encode(text)
const nested = (levels: number) => '['.repeat(levels) + ']'.repeat(levels)
const deepest = (value: unknown): number => {
  let n = 0
  for (let v = value; Array.isArray(v); v = v[0]) n++
  return n
}

describe('the JSON value of a fetched body', () => {
  test('an ordinary document is read, as bytes or as text', () => {
    const text =
      '{"a":"caf\\u00e9 \\ud83d\\ude00 \\n \\" \\\\ ✓","big":1.7976931348623157e308,"n":[0,-1.5,1e21,null,true]}'
    expect(parseBody(bytes(text))).toEqual(JSON.parse(text))
    expect(parseBody(text)).toEqual(JSON.parse(text))
    expect(parseBody('{"a":"\\ud83d\\ude00"}')).toEqual({ a: '😀' })
  })

  test('a body that is no JSON or no UTF-8 is none', () => {
    expect(parseBody('<html>')).toBeUndefined()
    expect(parseBody(new Uint8Array([0x7b, 0xff, 0x7d]))).toBeUndefined()
    expect(parseBody('')).toBeUndefined()
  })

  test.each([
    ['a NUL in a value', '{"a":"x\\u0000y"}'],
    ['a NUL in a member name', '{"a\\u0000":1}'],
    ['a NUL deep in an array', '{"a":[[{"b":["\\u0000"]}]]}'],
    ['a high surrogate alone in a value', '{"a":"\\ud800"}'],
    ['a low surrogate alone in a value', '{"a":"\\udc00"}'],
    ['a high surrogate before a character that is not a low one', '{"a":"\\ud800a"}'],
    ['a low surrogate before a high one', '{"a":"\\udc00\\ud800"}'],
    ['a surrogate alone in a member name', '{"\\ud800":1}'],
    ['a number no double holds', '1e999'],
    ['a negative number no double holds', '[-1e999]'],
    ['a number no double holds in an object in an array', '{"a":[{"b":1e999}]}'],
  ])('%s', (_name, text) => {
    expect(parseBody(text)).toBeUndefined()
    expect(parseBody(bytes(text))).toBeUndefined()
  })

  test('nesting up to the limit is read and one level more is none', () => {
    expect(deepest(parseBody(nested(MAX_BODY_DEPTH)))).toBe(MAX_BODY_DEPTH)
    expect(parseBody(nested(MAX_BODY_DEPTH + 1))).toBeUndefined()
    const object = (levels: number) => `${'{"a":'.repeat(levels - 1)}{}${'}'.repeat(levels - 1)}`
    expect(parseBody(object(MAX_BODY_DEPTH))).toBeDefined()
    expect(parseBody(object(MAX_BODY_DEPTH + 1))).toBeUndefined()
  })

  test('a body nested past what JSON.parse and JSON.stringify can hold is none and throws nothing', () => {
    for (const levels of [10_000, 100_000, 2_000_000]) {
      expect(parseBody(nested(levels))).toBeUndefined()
      expect(parseBody(`{"a":${nested(levels)}}`)).toBeUndefined()
    }
  })

  test('a wide document is checked without recursion', () => {
    const wide = `[${Array.from({ length: 100_000 }, (_, i) => `{"k${i}":[${i}]}`).join(',')}]`
    expect(parseBody(wide)).toHaveLength(100_000)
  })
})
