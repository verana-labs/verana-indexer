import { LinearRegExp, OutsideSubset, toRe2Source } from '../../../../src/resolver/eval/linear_regexp'

const linear = (pattern: string, input: string): boolean => new LinearRegExp(pattern, 'u').test(input)
const native = (pattern: string, input: string): boolean => new RegExp(pattern, 'u').test(input)

// strings every pattern is tried on: ASCII, white space and line terminators, non-ASCII letters, astral code points,
// lone surrogates
const SAMPLES = [
  '',
  'a',
  'ab',
  'abc',
  'aaa',
  'aaaa',
  'abab',
  'ABC',
  'a1',
  '123',
  '12a',
  'a_b-c',
  'foo bar',
  'a foo b',
  'afoob',
  ' ',
  '  ',
  '\t',
  '\n',
  'a\n',
  '\na',
  'a\nb',
  'a\r\nb',
  '\r',
  'a b',
  'a b',
  '\u0085',
  ' ',
  '﻿',
  '　',
  '​',
  'é',
  'aé',
  'Éa',
  'α',
  'αβγ',
  'abc αβγ',
  'Привет',
  '漢字',
  '١٢٣',
  'a.b',
  'a+b',
  '$1',
  '^a',
  '[x]',
  '(a)',
  '\\',
  '/',
  '\u{1f600}',
  'a\u{1f600}b',
  '\u{1f600}\u{1f601}',
  '\u{10000}',
  '\u{10ffff}',
  '\ud800',
  'a\ud800b',
  '\udc00',
  '\ud83d',
  '\0',
  '\b',
  '\v\f',
  'x'.repeat(40),
  'ab'.repeat(20),
  'a'.repeat(30),
  'a'.repeat(1001),
  'a'.repeat(2500),
]

// Patterns the spec allows: ECMA-262 `u`, no backreference, no lookaround
const ALLOWED = [
  '',
  'a',
  'abc',
  '^a',
  'a$',
  '^$',
  '^abc$',
  'b',
  'a|b',
  '^(a|b|ab)$',
  '^(?:ab)+$',
  '^(ab)+$',
  '^(?<x>ab)+$',
  '(?:a|b)c',
  '^a.c$',
  '.',
  '^.$',
  '^..$',
  '^.+$',
  '^.*$',
  '\\.',
  '^a\\.b$',
  '\\\\',
  '\\/',
  '\\$',
  '\\^',
  '\\(a\\)',
  '\\[x\\]',
  '\\+',
  '^\\d$',
  '^\\d+$',
  '^\\D+$',
  '^\\w+$',
  '^\\W+$',
  '^\\s+$',
  '^\\S+$',
  '^\\s$',
  '^\\S$',
  '\\s',
  '\\S',
  '\\d',
  '\\w',
  '\\W',
  '^[\\s\\d]+$',
  '^[\\S]+$',
  '^[^\\S]+$',
  '^[\\w-]+$',
  '^[\\w.]+$',
  '^[\\D]+$',
  '^[\\W\\d]+$',
  '^[a-c]+$',
  '^[^a-c]+$',
  '[a-c]',
  '[^a-c]',
  '[abc]',
  '[^abc]',
  '[-a]',
  '[a-]',
  '[\\-a]',
  '[\\]]',
  '[\\^]',
  '[a\\-z]',
  '[.]',
  '[$]',
  '[*+?]',
  '[\\b]',
  '^[\\b]$',
  '[]',
  '^[]$',
  '[^]',
  '^[^]$',
  '^[^]+$',
  '^[\\u0000-\\uffff]$',
  '^[\\u{0}-\\u{10ffff}]$',
  '^[\\u{1f600}-\\u{1f64f}]$',
  '^[^\\u{1f600}]$',
  '\\bfoo\\b',
  '\\Bo\\B',
  '\\b',
  '^\\b',
  'a\\b',
  '\\ba',
  '^a{2}$',
  '^a{2,}$',
  '^a{2,3}$',
  '^a{0,2}$',
  '^a{0}$',
  '^a{0,}$',
  '^a*$',
  '^a+$',
  '^a?$',
  '^a*?b$',
  '^a+?$',
  '^a??$',
  '^a{2,3}?$',
  '^(ab){2}$',
  '^(ab){2,}$',
  '^(?:ab){0,2}$',
  '^(a|b){3}$',
  '^(a*)*$',
  '^(a|ab)*$',
  '^(a?)*$',
  '^(?:)*$',
  '^()$',
  '^(|a)$',
  '^(a|)$',
  'a||b',
  '^(?:a|b)c{2}$',
  '^ab{2}$',
  '\\x41',
  '^\\x41\\x42$',
  '\\u0041',
  '\\u{41}',
  '^\\u{1F600}$',
  '^\\u{10FFFF}$',
  '\\uD83D\\uDE00',
  '^\\uD83D\\uDE00$',
  '^.$',
  '^\\cJ$',
  '^\\cA$',
  '\\n',
  '\\r',
  '\\t',
  '\\v',
  '\\f',
  '\\0',
  '^\\0$',
  '^\\t\\n\\v\\f\\r$',
  '\\u2028',
  '^\\u00e9$',
  '^[\\u00e0-\\u00ff]+$',
  '\\p{L}',
  '^\\p{L}+$',
  '^\\p{Letter}+$',
  '^\\p{Lu}\\p{Ll}$',
  '^\\p{Lu}\\P{Lu}$',
  '^\\P{L}+$',
  '^\\p{N}+$',
  '^\\p{Nd}+$',
  '^\\p{P}+$',
  '^\\p{S}+$',
  '^\\p{Z}+$',
  '^\\p{Zs}+$',
  '^\\p{C}+$',
  '^\\p{Cc}+$',
  '^\\p{Cs}$',
  '^\\p{M}+$',
  '^[\\p{L}\\d]+$',
  '^[\\p{L}\\p{N}_]+$',
  '^[^\\p{L}]+$',
  '^[\\P{L}]+$',
  '^[^\\P{L}]+$',
  '^\\p{Alphabetic}+$',
  '^\\p{Any}$',
  '^\\p{ASCII}+$',
  '^\\p{Assigned}$',
  '^\\p{White_Space}+$',
  '^\\p{Emoji}$',
  '^\\p{Emoji_Presentation}$',
  '^\\p{Uppercase}+$',
  '^\\p{Lowercase}+$',
  '^\\p{Script=Greek}+$',
  '^\\p{sc=Greek}+$',
  '^\\p{Script=Latin}+$',
  '^\\p{Script=Han}+$',
  '^\\p{Script=Cyrillic}+$',
  '^\\p{Script_Extensions=Greek}+$',
  '^\\p{scx=Latin}+$',
  '^\\p{General_Category=Nd}+$',
  '^\\p{gc=Lu}+$',
  '^\\p{Hex_Digit}+$',
  '^\\p{ID_Start}\\p{ID_Continue}*$',
  '^\\p{Extended_Pictographic}$',
  '^(?:\\p{L}+ ?)+$',
  '^\\p{L}+( \\w+)*\\b$',
  '^[A-Z][a-z]+$',
  '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$',
  '^https?://[^\\s/$.?#].[^\\s]*$',
  '^\\d{3}-\\d{2}-\\d{4}$',
  '^(\\d{1,3}\\.){3}\\d{1,3}$',
  '^[0-9a-f]{8}-[0-9a-f]{4}$',
  '^did:[a-z0-9]+:[a-zA-Z0-9._:%-]+$',
  '^\\S+@\\S+$',
  '^(?:\\S+ )*\\S+$',
  '^\\s*\\S+\\s*$',
  '^[^\\s]+$',
  '^[\\s\\S]*$',
  '^[\\d\\D]$',
  '^(a|b)*c$',
  '(a)(b)',
  '(?:(a)|b)+',
  '^(?:a{2}){2}$',
  '^(?:a{50}){50}$',
  '^(?:a{500}){2}$',
  '^a{1000}$',
  '^a{1001}$',
  '^a{2000,2500}$',
  '^a{1001,}$',
  '^(?:a{1000}){2}$',
  '^(?:a|b){0,1001}$',
  '^x{40}$',
  '^(?:ab){20}$',
]

// Patterns whose syntax the spec leaves out
const FORBIDDEN = [
  '^(a)\\1$',
  '^(?<x>a)\\k<x>$',
  '(a)\\1',
  '(?:(a)|b)\\1',
  '^(?=x)x$',
  '^(?!y)x$',
  '(?<=a)b',
  '(?<!a)b',
  'a(?=b)',
  'a(?!b)',
  '(?:a(?=b))*',
  '^((?=a)a)+$',
  '[a](?<=a)',
]

// Text that is no ECMA-262 `u` pattern
const SYNTAX_ERRORS = [
  '^(a',
  'a)',
  '*a',
  'a**',
  '[a',
  'a{2,1}',
  '\\',
  '^\\a$',
  '\\p{Nope}',
  '\\u{110000}',
  '(?<n>a)(?<n>b)',
  '\\k<x>',
  'a{,2}',
]

describe('toRe2Source refuses only what the spec leaves out', () => {
  it.each(FORBIDDEN)('forbidden: %s', (pattern) => {
    expect(() => toRe2Source(pattern)).toThrow(OutsideSubset)
  })

  it.each(SYNTAX_ERRORS)('not an ECMA-262 u pattern: %s', (pattern) => {
    expect(() => new RegExp(pattern, 'u')).toThrow()
    expect(() => toRe2Source(pattern)).toThrow()
  })

  it.each(ALLOWED)('allowed: %s', (pattern) => {
    expect(() => new RegExp(pattern, 'u')).not.toThrow()
    expect(() => new LinearRegExp(pattern, 'u')).not.toThrow()
  })
})

describe('the linear engine answers as JavaScript does', () => {
  const rows = ALLOWED.flatMap((pattern) => SAMPLES.map((input): [string, string] => [pattern, input]))

  it(`${rows.length} pattern and input pairs`, () => {
    const differ: string[] = []
    for (const [pattern, input] of rows) {
      const want = native(pattern, input)
      const got = linear(pattern, input)
      if (want !== got)
        differ.push(`${pattern} on ${JSON.stringify(input.slice(0, 20))}: JavaScript ${want}, engine ${got}`)
    }
    expect(differ).toEqual([])
  })

  it('\\B has no position inside a surrogate pair (V8 finds one)', () => {
    expect(linear('\\B', 'a\u{1f600}b')).toBe(false)
    expect(linear('\\B', 'ab')).toBe(true)
  })

  it('a pattern that is searched, not anchored, as JavaScript does', () => {
    expect(linear('b', 'abc')).toBe(true)
    expect(linear('^b', 'abc')).toBe(false)
    expect(linear('c$', 'abc')).toBe(true)
    expect(linear('c$', 'abc\n')).toBe(false)
  })
})

// a seeded generator of small patterns over a fixed grammar
function generated(count: number): string[] {
  let seed = 20260101
  const next = (n: number): number => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    return seed % n
  }
  const atoms = [
    'a',
    'b',
    'c',
    '.',
    '\\d',
    '\\w',
    '\\s',
    '\\S',
    '\\W',
    '[ab]',
    '[^a]',
    '[a-c]',
    '\\p{L}',
    '\\b',
    'é',
    '\\u{1f600}',
    '[\\s\\d]',
  ]
  const quant = ['', '', '', '*', '+', '?', '{2}', '{1,2}', '{0,2}', '*?', '+?', '??', '{2,}']
  const atom = (depth: number): string => {
    if (depth > 0 && next(4) === 0) return `(${alt(depth - 1)})`
    if (depth > 0 && next(6) === 0) return `(?:${alt(depth - 1)})`
    return atoms[next(atoms.length)] as string
  }
  const seq = (depth: number): string => {
    let s = ''
    for (let i = 0, n = 1 + next(3); i < n; i++) {
      const a = atom(depth)
      s += a === '\\b' ? a : a + (quant[next(quant.length)] as string)
    }
    return s
  }
  const alt = (depth: number): string => {
    const parts = [seq(depth)]
    while (next(3) === 0) parts.push(seq(depth))
    return parts.join('|')
  }
  const out: string[] = []
  for (let i = 0; i < count; i++) {
    const body = alt(2)
    const p = (next(3) === 0 ? '^' : '') + body + (next(3) === 0 ? '$' : '')
    try {
      new RegExp(p, 'u')
      out.push(p)
    } catch {}
  }
  return out
}

describe('generated patterns answer as JavaScript does', () => {
  const patterns = generated(400)
  // short inputs: JavaScript backtracks, a generated pattern can be exponential in it
  const inputs = SAMPLES.filter((s) => s.length <= 8)
  it(`${patterns.length} patterns on ${inputs.length} inputs`, () => {
    const differ: string[] = []
    for (const pattern of patterns) {
      const engine = new LinearRegExp(pattern, 'u')
      for (const input of inputs) {
        const want = native(pattern, input)
        if (want !== engine.test(input)) differ.push(`${pattern} on ${JSON.stringify(input)}: JavaScript ${want}`)
      }
    }
    expect(differ).toEqual([])
  })
})

describe('time is linear in the input', () => {
  it('^(a+)+$ on 100,000 characters answers in under 100 ms', () => {
    const hostile = `${'a'.repeat(100_000)}!`
    const engine = new LinearRegExp('^(a+)+$', 'u')
    const t0 = performance.now()
    expect(engine.test(hostile)).toBe(false)
    expect(engine.test('a'.repeat(100_000))).toBe(true)
    expect(performance.now() - t0).toBeLessThan(100)
  })

  it.each([
    '^(a|aa)+$',
    '^(a*)*$',
    '^(a|a?)+$',
    '^(.*a){12}$',
    '^(?:\\w+\\s?)*$',
  ])('%s on a hostile input', (pattern) => {
    const hostile = `${'a'.repeat(20_000)}!`
    const engine = new LinearRegExp(pattern, 'u')
    const t0 = performance.now()
    engine.test(hostile)
    expect(performance.now() - t0).toBeLessThan(500)
  })
})
