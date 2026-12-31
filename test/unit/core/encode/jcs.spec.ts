import { describe, expect, test } from '@jest/globals'
import { JsonError, jcs, numberToJson, type ParseOptions, parseJson } from '../../../../src/core/encode/jcs'

const canonicalizeJson = (text: string, options: ParseOptions = {}): string => jcs(parseJson(text, options))

const refuses = (text: string, pattern: RegExp): void => {
  expect(() => canonicalizeJson(text)).toThrow(JsonError)
  expect(() => canonicalizeJson(text)).toThrow(pattern)
}

describe('JCS with the node number rules', () => {
  test('keys are sorted by UTF-16 code units and whitespace is dropped', () => {
    expect(canonicalizeJson('{ "b": 1,\n\t"a": [ 2, { "z": null, "y": true } ] }')).toBe(
      '{"a":[2,{"y":true,"z":null}],"b":1}'
    )
    // U+1F600 is the units D83D DE00, which sort before U+FF5E
    expect(canonicalizeJson('{"～":1,"\u{1f600}":2,"a":3,"ǆ":4,"Z":5}')).toBe(
      '{"Z":5,"a":3,"ǆ":4,"\u{1f600}":2,"～":1}'
    )
  })

  test('number forms of RFC 8785: 1.0, 1e2, 1E+2, -0, exponents', () => {
    expect(canonicalizeJson('[1.0,1e2,1E+2,1e-7,0.1,0.30000000000000004,100000000000000000000,1e21,-0,5e-324]')).toBe(
      '[1,100,100,1e-7,0.1,0.30000000000000004,100000000000000000000,1e+21,0,5e-324]'
    )
    expect(canonicalizeJson('[4.0e0,123e-2,0.000001,0.0000001,1.7976931348623157e308,-0.0]')).toBe(
      '[4,1.23,0.000001,1e-7,1.7976931348623157e+308,0]'
    )
    expect(numberToJson(-0)).toBe('0')
    expect(numberToJson(1e21)).toBe('1e+21')
  })

  test('large integers that float64 holds exactly are kept, the others are refused as the node refuses them', () => {
    expect(
      canonicalizeJson('[9007199254740992,1.8446744073709552e19,1e22,10000000000000000000000,-9007199254740992]')
    ).toBe('[9007199254740992,18446744073709552000,1e+22,1e+22,-9007199254740992]')
    refuses('[9007199254740993]', /number 9007199254740993 would be stored as 9007199254740992/)
    refuses('[18446744073709551616]', /would be stored as 18446744073709552000/)
    refuses('[123456789012345678]', /would be stored as 123456789012345680/)
    refuses('[1e999]', /out of the float64 range/)
    refuses('[0.1000000000000000055511151231257827]', /would be stored as 0.1/)
    expect(canonicalizeJson('[0.1,0.10,1.0e-1]')).toBe('[0.1,0.1,0.1]')
  })

  test('strings: minimal escapes, unicode raw, solidus and astral pairs decoded', () => {
    const text = '"\\" \\\\ \\/ \\b \\f \\n \\r \\t \\u0001 \\u001f <&> \\u007f \\u2028 \\u00e9 \\ud83d\\ude00 é"'
    expect(canonicalizeJson(text)).toBe('"\\" \\\\ / \\b \\f \\n \\r \\t \\u0001 \\u001f <&> \u007f   é \u{1f600} é"')
  })

  test('refused forms: duplicate key, depth, trailing data, unpaired surrogate, noncharacter, syntax', () => {
    refuses('{"a":1,"a":2}', /duplicate key "a"/)
    refuses('{"a":1} {}', /data after the top-level value/)
    refuses('"\\ud800"', /unpaired surrogate/)
    refuses('"\\udc00"', /unpaired surrogate/)
    refuses('"\\ud800\\u0041"', /unpaired surrogate/)
    refuses('"\\ufffe"', /noncharacter U\+FFFE/)
    refuses('"﷐"', /noncharacter U\+FDD0/)
    refuses('"\\u{1ffff}"', /invalid \\u escape/)
    refuses('"\u{1ffff}"', /noncharacter U\+1FFFF/)
    refuses('{"a":}', /invalid JSON format/)
    refuses('[1,]', /invalid JSON format/)
    refuses('[01]', /invalid JSON format/)
    refuses('{"a" 1}', /expected :/)
    refuses('"a\nb"', /control character/)
    refuses('"\\x"', /invalid escape/)
    refuses('', /unexpected end/)
    refuses('[1', /expected , or \]/)
    refuses('+1', /invalid JSON format/)
  })

  test('the depth bound is 64 levels of containers', () => {
    const nested = (n: number): string => `${'['.repeat(n)}${']'.repeat(n)}`
    expect(canonicalizeJson(nested(64))).toBe(nested(64))
    refuses(nested(65), /nests deeper than 64 levels/)
    expect(canonicalizeJson(nested(65), { maxDepth: 70 })).toBe(nested(65))
  })

  test('a key named __proto__ is an ordinary key', () => {
    expect(canonicalizeJson('{"__proto__":{"x":1},"a":2}')).toBe('{"__proto__":{"x":1},"a":2}')
    expect(parseJson('{"__proto__":1}')).toBeInstanceOf(Map)
  })

  test('a scalar top level is allowed by the generic form', () => {
    expect(jcs(parseJson(' 1.50 '))).toBe('1.5')
    expect(canonicalizeJson('"x"')).toBe('"x"')
    expect(canonicalizeJson('null')).toBe('null')
  })
})
