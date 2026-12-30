// The limit of [TR-3] for regular expressions (L5834; VT L2810-2816). Expected answers come from the listed constructs
// and from ECMA-262 itself (JavaScript's own `u` RegExp), never from the engine under test.
import { LinearRegExp, OutsideLimit, withinLimit } from '../../../../src/resolver/eval/linear_regexp'

const linear = (pattern: string, input: string): boolean => new LinearRegExp(pattern).test(input)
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

// Patterns that hold only the listed constructs
const ALLOWED = [
  '',
  'a',
  'abc',
  '^a',
  'a$',
  '^$',
  '^abc$',
  'a|b',
  '^(a|b|ab)$',
  '^(?:ab)+$',
  '^(ab)+$',
  '(?:a|b)c',
  '^a.c$',
  '.',
  '^.+$',
  '\\.',
  '\\\\',
  '\\/',
  '\\$',
  '\\^',
  '\\(a\\)',
  '\\[x\\]',
  '\\{x\\}',
  '\\|',
  '\\+',
  '\\*',
  '\\?',
  '^\\d+$',
  '^\\D+$',
  '^\\w+$',
  '^\\W+$',
  '^\\s+$',
  '^\\S+$',
  '^[\\s\\d]+$',
  '^[\\S]+$',
  '^[^\\S]+$',
  '^[\\D]+$',
  '^[\\W\\d]+$',
  '^[a-c]+$',
  '^[^a-c]+$',
  '[abc]',
  '[-a]',
  '[a-]',
  '[\\-a]',
  '[a\\-z]',
  '[\\]]',
  '[\\^]',
  '[.]',
  '[$]',
  '[*+?]',
  '[]',
  '^[]$',
  '[^]',
  '^[^]$',
  '^[\\u0000-\\uffff]$',
  '^[\\u{0}-\\u{10ffff}]$',
  '^[\\u{1f600}-\\u{1f64f}]$',
  '^[^\\u{1f600}]$',
  '^[\\x41-\\x5a]+$',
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
  '^a{2,}?$',
  '^(ab){2}$',
  '^(ab){2,}$',
  '^(?:ab){0,2}$',
  '^(a*)*$',
  '^(a|ab)*$',
  '^(a?)*$',
  '^(?:)*$',
  '^()$',
  '^(|a)$',
  'a||b',
  '\\x41',
  '^\\x41\\x42$',
  '\\u0041',
  '\\u{41}',
  '^\\u{1F600}$',
  '^\\u{10FFFF}$',
  '\\uD83D\\uDE00',
  '^\\uD83D\\uDE00$',
  '\\n',
  '\\r',
  '\\t',
  '\\v',
  '\\f',
  '^\\t\\n\\v\\f\\r$',
  '\\u2028',
  '^\\u00e9$',
  '^[A-Z][a-z]+$',
  '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$',
  '^https?://[^\\s/$.?#].[^\\s]*$',
  '^\\d{3}-\\d{2}-\\d{4}$',
  '^(\\d{1,3}\\.){3}\\d{1,3}$',
  '^did:[a-z0-9]+:[a-zA-Z0-9._:%-]+$',
  '^(?:\\S+ )*\\S+$',
  '^\\s*\\S+\\s*$',
  '^[\\s\\S]*$',
  '^(a|b)*c$',
  '(a)(b)',
  '^(?:a{2}){2}$',
  '^(?:a{500}){2}$',
  '^a{1000}$',
  '^(?:a{10}){100}$',
  '^(?:a{2}){500}$',
  '^(?:a{1000}){1}$',
  '^(?:(?:a{10}){10}){10}$',
  '^(?:a{1000}|b{1000}){1}$',
  '^a{1000}b{1000}$',
  '^(?:a{1000})(?:b{1000})$',
  '^(?:a|b){0,1000}$',
]

// Outside the limit of [TR-3]: the constructs it names, and what it does not list
const OUTSIDE: [string, string][] = [
  ['a backreference', '^(a)\\1$'],
  ['a named backreference', '^(?<x>a)\\k<x>$'],
  ['a positive lookahead', '^(?=x)x$'],
  ['a negative lookahead', '^(?!y)x$'],
  ['a lookbehind', '(?<=a)b'],
  ['a negative lookbehind', '(?<!a)b'],
  ['a lookahead deep inside a group', '^(?:a|(?:b(?=c)))$'],
  ['a Unicode property', '\\p{L}'],
  ['a negated Unicode property', '^\\P{L}+$'],
  ['a property with a value', '^\\p{Script=Greek}+$'],
  ['a property in a class', '^[\\p{L}\\d]+$'],
  ['a named group', '(?<n>a)'],
  ['an inline modifier', '(?i:a)b'],
  ['a modifier that removes', '(?-i:a)'],
  ['a word boundary', '\\bfoo\\b'],
  ['a non-word boundary', '\\Boo\\B'],
  ['a word boundary under ^', '^\\b'],
  ['a backspace in a class', '^[\\b]$'],
  ['a null escape', '\\0'],
  ['a control escape', '^\\cJ$'],
  ['an escaped hyphen outside a class', '\\-'],
  ['a range with a class escape', '[\\w-.]'],
  ['a repetition with no lower count', 'a{,5}'],
  ['a count above 1000', '^a{1001}$'],
  ['a lower count above 1000', '^a{1001,}$'],
  ['a range of counts above 1000', '^a{2,2000}$'],
  ['nested counts above 1000', '^(?:a{50}){50}$'],
  ['nested counts that reach 1,001', '^(?:a{7}){143}$'],
  ['three nested counts above 1000', '^(?:(?:a{11}){11}){11}$'],
  ['a count of a count with an upper range', '^(?:a{1,50}){1,50}$'],
  ['a lower count that multiplies', '^(?:a{2,}){501}$'],
  ['a count that encloses a larger one in a class repeat', '^(?:[ab]{1000}){2}$'],
  ['a count over a star group', '^(?:(?:a{1000}){1000})*$'],
  ['a count above 1000 inside a count of zero', '^(?:a{5000}){0}$'],
  ['nested counts above 1000 inside a count of zero', '^(?:(?:a{100}){100}){0}$'],
  ['nested counts above 1000 around a count of zero', '^(?:(?:a{0}){1000}){1000}$'],
  ['a count too large for a number', `a{1${'0'.repeat(400)}}`],
  ['a count too large for a number inside a count of zero', `(?:a{1${'0'.repeat(400)}}){0}b{100000}`],
  ['a syntax error', '^(a'],
  ['a lone quantifier', '*a'],
  ['an identity escape the u flag refuses', '^\\a$'],
  ['a closing brace alone', 'a}'],
  ['a closing bracket alone', 'a]'],
  ['a code point above U+10FFFF', '\\u{110000}'],
  ['an upper count below the lower', 'a{2,1}'],
]

describe('withinLimit: the constructs of [TR-3]', () => {
  it.each(ALLOWED)('within: %s', (pattern) => {
    expect(() => new RegExp(pattern, 'u')).not.toThrow()
    expect(withinLimit(pattern)).toBe(true)
    expect(() => new LinearRegExp(pattern)).not.toThrow()
  })

  it.each(OUTSIDE)('outside, %s: %s', (_what, pattern) => {
    expect(withinLimit(pattern)).toBe(false)
    expect(() => new LinearRegExp(pattern)).toThrow(OutsideLimit)
  })

  it.each([
    ['a counted repetition, 1,000 times 1', '^(?:a{1000}){1}$'],
    ['two counts that multiply to 1,000', '^(?:a{20}){50}$'],
    ['`*`, `+` and `?` are not counted', '^(?:(?:a{1000})*)*$'],
    ['siblings do not multiply', '^a{1000}b{1000}$'],
    ['a count under a star, a single one', '^(?:a{1000})+$'],
    ['{0,m} counts m', '^(?:a{0,10}){100}$'],
    ['{n,} counts n', '^(?:a{10,}){100}$'],
    ['the star, the plus and the question mark of a group, nested in a count', '^(?:a*){1000}$'],
    ['and the plus', '^(?:a+){1000}$'],
  ])('%s is within the limit', (_what, pattern) => {
    expect(withinLimit(pattern)).toBe(true)
  })

  it('`{n,m}` counts m and `{n,}` counts n', () => {
    expect(withinLimit('^(?:a{1,10}){100}$')).toBe(true)
    expect(withinLimit('^(?:a{1,10}){101}$')).toBe(false)
    expect(withinLimit('^(?:a{11,}){90}$')).toBe(true)
    expect(withinLimit('^(?:a{11,}){91}$')).toBe(false)
  })

  it('the escapes the limit lists are within it, others are not', () => {
    for (const c of '^$\\.*+?()[]{}|/') expect(withinLimit(`\\${c}`)).toBe(true)
    for (const c of ['a', 'd', 'e', 'z', '0', '1', ':', '@', '!', ' ', '_'])
      expect(withinLimit(`\\${c}`)).toBe(c === 'd')
    expect(withinLimit('[\\-]')).toBe(true)
  })

  it('a pattern is not refused for lack of an engine feature: a repetition of an empty match builds', () => {
    expect(withinLimit('^(?:(?:a{0}){10}){100}$')).toBe(true)
    expect(linear('^(?:(?:a{0}){10}){100}$', '')).toBe(true)
    expect(linear('^(?:(?:a{10}){100}){0}x$', 'x')).toBe(true)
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

  it('a pattern that is searched, not anchored, as JavaScript does', () => {
    expect(linear('b', 'abc')).toBe(true)
    expect(linear('^b', 'abc')).toBe(false)
    expect(linear('c$', 'abc')).toBe(true)
    expect(linear('c$', 'abc\n')).toBe(false)
  })

  it('`.` leaves out the four line terminators and takes a code point', () => {
    for (const lt of ['\n', '\r', ' ', ' ']) expect(linear('^.$', lt)).toBe(false)
    expect(linear('^.$', '\u{1f600}')).toBe(true)
    expect(linear('^.$', '\u0085')).toBe(true)
  })

  it('\\s is ECMA-262 white space with the Space_Separator of Unicode 16.0.0 (L5834)', () => {
    const zs = [0x20, 0xa0, 0x1680, ...Array.from({ length: 11 }, (_, i) => 0x2000 + i), 0x202f, 0x205f, 0x3000]
    for (const c of [...zs, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x2028, 0x2029, 0xfeff])
      expect(linear('^\\s$', String.fromCodePoint(c))).toBe(true)
    for (const c of [0x85, 0x180e, 0x200b, 0x2060, 0x0e, 0x1f, 0x21])
      expect(linear('^\\s$', String.fromCodePoint(c))).toBe(false)
    expect(linear('^\\S$', '\u0085')).toBe(true)
  })

  it('\\d and \\w are ASCII', () => {
    expect(linear('^\\d$', '٣')).toBe(false)
    expect(linear('^\\w$', 'é')).toBe(false)
    expect(linear('^\\w$', '_')).toBe(true)
  })
})

// a seeded generator of small patterns over the listed constructs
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
    for (let i = 0, n = 1 + next(3); i < n; i++) s += atom(depth) + (quant[next(quant.length)] as string)
    return s
  }
  const alt = (depth: number): string => {
    const parts = [seq(depth)]
    while (next(3) === 0) parts.push(seq(depth))
    return parts.join('|')
  }
  const out: string[] = []
  for (let i = 0; i < count; i++) {
    const p = (next(3) === 0 ? '^' : '') + alt(2) + (next(3) === 0 ? '$' : '')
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
      const engine = new LinearRegExp(pattern)
      for (const input of inputs) {
        const want = native(pattern, input)
        if (want !== engine.test(input)) differ.push(`${pattern} on ${JSON.stringify(input)}: JavaScript ${want}`)
      }
    }
    expect(differ).toEqual([])
  })
})

describe('time is linear in the input, and the engine sets no limit of its own (L5834)', () => {
  it('^(a+)+$ on 100,000 characters answers in under 100 ms', () => {
    const hostile = `${'a'.repeat(100_000)}!`
    const engine = new LinearRegExp('^(a+)+$')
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
    const engine = new LinearRegExp(pattern)
    const t0 = performance.now()
    engine.test(hostile)
    expect(performance.now() - t0).toBeLessThan(500)
  })

  it('a large pattern within the limit builds and finishes on a long input', () => {
    const engine = new LinearRegExp('^(?:a{1000}){1}x$')
    expect(engine.test(`${'a'.repeat(1000)}x`)).toBe(true)
    expect(engine.test('a'.repeat(200_000))).toBe(false)
  })

  it('a pattern of many counted classes within the limit builds and finishes on 200,000 characters', () => {
    const pattern = `^(?:${'[^a]{1000}[\\w]{1000}\\s{1000}\\S{1000}.{1000}'}){1}$`
    const engine = new LinearRegExp(pattern)
    expect(engine.test('a'.repeat(200_000))).toBe(false)
  })

  it('groups nested thousands of levels deep', () => {
    const engine = new LinearRegExp(`^${'(?:'.repeat(4000)}a${')?'.repeat(4000)}$`)
    expect(engine.test('a')).toBe(true)
    expect(engine.test('')).toBe(true)
    expect(engine.test('b')).toBe(false)
  })

  it('no error is raised for the size of a pattern or of an input', () => {
    const engine = new LinearRegExp('^(?:(?:[a-z]|\\d){1000}x?){1}$')
    expect(() => engine.test('a'.repeat(2_000_000))).not.toThrow()
  })

  it('a match that a full call stack cuts short leaves nothing to the next one', () => {
    const engines = Array.from({ length: 400 }, () => new LinearRegExp('ab'))
    // the second character is new to each, and read deeper than the first
    for (const engine of engines) engine.test('a')
    let cut = 0
    const down = (): number => {
      let under = 0
      try {
        under = down() + 1
      } catch {}
      try {
        engines[under]?.test('ab')
      } catch {
        cut++
      }
      return under
    }
    down()
    expect(cut).toBeGreaterThan(0)
    expect(engines.filter((engine) => engine.test('b'))).toHaveLength(0)
  })

  it('what a pattern keeps is in proportion to its length, however many characters it tells apart', () => {
    const characters = String.fromCharCode(...Array.from({ length: 1300 }, (_, i) => 0x100 + 2 * i))
    const engine = new LinearRegExp(`[${characters}]${'a*'.repeat(2500)}\\u0001`)
    const text = String.fromCharCode(...Array.from({ length: 2600 }, (_, i) => 0x100 + i))
    const before = process.memoryUsage().arrayBuffers
    expect(engine.test(text)).toBe(false)
    expect(engine.test(`${text}\u0001`)).toBe(false)
    expect(engine.test(`${text}\u0100aa\u0001`)).toBe(true)
    expect(process.memoryUsage().arrayBuffers - before).toBeLessThan(4 * 1024 * 1024)
  })
})
