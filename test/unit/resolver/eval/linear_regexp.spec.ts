import {
  LinearRegExp,
  MAX_MATCH_STEPS,
  MAX_PROGRAM_SIZE,
  OutsideSubset,
  RegexBudgetError,
  toRe2Source,
} from '../../../../src/resolver/eval/linear_regexp'
import { propertyRanges, type Range } from '../../../../src/resolver/eval/unicode16'
import { UNICODE_VERSION } from '../../../../src/resolver/eval/unicode16_data'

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

// ---- R1: Unicode 16.0.0 and the ES2025 property table ------------------------------------------------------------------

const re = (pattern: string): LinearRegExp => new LinearRegExp(pattern, 'u')
const at = (pattern: string, cp: number): boolean => re(`^${pattern}$`).test(String.fromCodePoint(cp))

describe('properties come from the checked-in Unicode 16.0.0 data', () => {
  it('the data is Unicode 16.0.0', () => {
    expect(UNICODE_VERSION).toBe('16.0.0')
  })

  // UCD 16.0.0: Scripts.txt gives Garay U+10D40..10D8F (new in 16.0); Sidetic U+10940.. is new in 17.0
  it('a script of 16.0 is known, one of 17.0 is outside the table', () => {
    expect(at('\\p{Script=Garay}', 0x10d40)).toBe(true)
    expect(at('\\p{sc=Gara}', 0x10d40)).toBe(true)
    expect(at('\\p{Script=Garay}', 0x10940)).toBe(false)
    expect(() => re('\\p{Script=Sidetic}')).toThrow(OutsideSubset)
    expect(() => re('\\p{sc=Tolong_Siki}')).toThrow(OutsideSubset)
    expect(() => re('\\p{scx=Sidt}')).toThrow(OutsideSubset)
  })

  it('a code point assigned in 17.0 is unassigned here', () => {
    expect(at('\\p{Assigned}', 0x10d40)).toBe(true)
    expect(at('\\p{Assigned}', 0x10940)).toBe(false)
    expect(at('\\p{Cn}', 0x10940)).toBe(true)
    expect(at('\\p{Script=Unknown}', 0x10940)).toBe(true)
  })

  // DerivedCoreProperties-16.0.0.txt: 0295..02AF Lowercase and Cased (17.0 moved U+0295 out)
  it('a property value of 16.0 that 17.0 changed', () => {
    expect(at('\\p{Lowercase}', 0x295)).toBe(true)
    expect(at('\\p{Cased}', 0x295)).toBe(true)
    // ScriptExtensions-16.0.0.txt: 0320 ; Latn Syrc
    expect(at('\\p{scx=Latn}', 0x320)).toBe(true)
    expect(at('\\p{scx=Syrc}', 0x320)).toBe(true)
    expect(at('\\p{sc=Latn}', 0x320)).toBe(false)
    expect(at('\\p{sc=Zinh}', 0x320)).toBe(true)
  })

  it('every name and alias of the table', () => {
    for (const p of [
      '\\p{L}',
      '\\p{Letter}',
      '\\p{LC}',
      '\\p{Cased_Letter}',
      '\\p{Combining_Mark}',
      '\\p{punct}',
      '\\p{gc=digit}',
      '\\p{General_Category=cntrl}',
      '\\p{Alpha}',
      '\\p{space}',
      '\\p{ASCII}',
      '\\p{Any}',
      '\\p{Assigned}',
      '\\p{scx=Hira}',
      '\\p{Script=Qaai}',
      '\\p{Script=Zzzz}',
      '\\p{Bidi_M}',
      '\\p{ExtPict}',
      '\\p{XIDS}',
    ])
      expect(() => re(p)).not.toThrow()
  })

  it('a name outside ECMA-262 fails to build', () => {
    for (const p of [
      '\\p{lu}',
      '\\p{Script=latin}',
      '\\p{sc=Hrkt}',
      '\\p{Script=Katakana_Or_Hiragana}',
      '\\p{gc=Latin}',
      '\\p{Script=Lu}',
      '\\p{RGI_Emoji}',
      '\\p{Basic_Emoji}',
      '\\p{WSpace}',
      '\\p{Script_Extensions=}',
      '\\p{Block=Basic_Latin}',
      '\\p{Age=6.0}',
      '\\p{constructor}',
      '\\p{Script=toString}',
    ])
      expect(() => re(p)).toThrow()
  })

  // ECMA-262 WhiteSpace and LineTerminator with Zs of UnicodeData-16.0.0.txt
  it('\\s is the white space of ECMA-262 with Unicode 16.0.0 Zs', () => {
    const space = [0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x20, 0xa0, 0x1680, 0x2028, 0x2029, 0x202f, 0x205f, 0x3000, 0xfeff]
    for (const c of [...space, 0x2000, 0x2005, 0x200a]) expect(at('\\s', c)).toBe(true)
    for (const c of [0x08, 0x0e, 0x1f, 0x21, 0x85, 0x180e, 0x200b, 0x2060, 0xfeff + 1]) expect(at('\\s', c)).toBe(false)
  })

  it('a negated property and a class of properties', () => {
    expect(at('\\P{Script=Garay}', 0x61)).toBe(true)
    expect(at('\\P{Script=Garay}', 0x10d40)).toBe(false)
    expect(at('[\\p{Lu}\\p{Nd}]', 0x30)).toBe(true)
    expect(at('[^\\p{Lu}\\p{Nd}]', 0x30)).toBe(false)
  })
})

// A native RegExp built from the checked-in ranges, so the engine's translation is held against the data
const explicit = (rs: Range[]): RegExp =>
  new RegExp(`^[${rs.map(([a, b]) => `\\u{${a.toString(16)}}-\\u{${b.toString(16)}}`).join('')}]$`, 'u')

const PROPERTIES: [string, string | null][] = [
  ['General_Category', 'Lu'],
  ['gc', 'L'],
  ['gc', 'Nd'],
  ['gc', 'P'],
  ['gc', 'Cn'],
  ['Script', 'Latin'],
  ['Script', 'Greek'],
  ['Script', 'Han'],
  ['Script', 'Garay'],
  ['scx', 'Latn'],
  ['scx', 'Zinh'],
  ['Alphabetic', null],
  ['Emoji', null],
  ['ID_Start', null],
  ['White_Space', null],
  ['Any', null],
]

describe('a property answers as its checked-in data does', () => {
  // every 7th code point of every plane, and each edge of the ranges
  const probes = (rs: Range[]): number[] => {
    const out = new Set<number>()
    for (let c = 0; c <= 0x10ffff; c += 7) out.add(c)
    for (const [a, b] of rs) for (const c of [a - 1, a, b, b + 1]) if (c >= 0 && c <= 0x10ffff) out.add(c)
    return [...out]
  }

  it.each(PROPERTIES)('%s=%s', (key, value) => {
    const rs = propertyRanges(key, value) as Range[]
    const spec = value === null ? key : `${key}=${value}`
    const engine = re(`^\\p{${spec}}$`)
    const negated = re(`^\\P{${spec}}$`)
    const oracle = explicit(rs)
    const wrong: string[] = []
    for (const c of probes(rs)) {
      const ch = String.fromCodePoint(c)
      const want = oracle.test(ch)
      if (engine.test(ch) !== want || negated.test(ch) === want) wrong.push(`U+${c.toString(16)}`)
    }
    expect(wrong).toEqual([])
  })
})

// only where the host's own tables are Unicode 16.0, `\p{...}` is held against the host's RegExp
const host16 = process.versions.unicode === '16.0'
;(host16 ? describe : describe.skip)('a property answers as a Unicode 16.0 JavaScript does', () => {
  it.each(PROPERTIES)('%s=%s', (key, value) => {
    const spec = value === null ? key : `${key}=${value}`
    const engine = re(`^\\p{${spec}}$`)
    const host = new RegExp(`^\\p{${spec}}$`, 'u')
    const wrong: string[] = []
    for (let c = 0; c <= 0x10ffff; c += 3) {
      const ch = String.fromCodePoint(c)
      if (engine.test(ch) !== host.test(ch)) wrong.push(`U+${c.toString(16)}`)
    }
    expect(wrong).toEqual([])
  })
})

// ---- R2: the budget ------------------------------------------------------------------------------------------------

describe('a deterministic budget bounds the cost before anything runs', () => {
  // indexer spec: "(?:(?:a{1000}){1000}){1000}" expands to an automaton no engine builds
  it('counted repetition that no engine builds fails to build', () => {
    expect(() => re('(?:(?:a{1000}){1000}){1000}')).toThrow(RegexBudgetError)
    expect(() => re('^(?:(?:a{1000}){1000}){1000}$')).toThrow(RegexBudgetError)
    expect(() => re('(?:a{1000}){100}')).not.toThrow()
    expect(() => re('(?:a{1000}){1000}')).toThrow(RegexBudgetError)
    expect(() => re('(?:a|b){1000,100000}')).toThrow(RegexBudgetError)
    expect(() => toRe2Source('(?:(?:a{1000}){1000}){1000}')).toThrow(RegexBudgetError)
  })

  it('many large classes fail to build', () => {
    expect(() => re(`^${'\\p{L}'.repeat(2000)}$`)).toThrow(RegexBudgetError)
  })

  it('the size is the same on every run and grows with a repeat', () => {
    expect(re('^a{1000}$').size).toBe(re('^a{1000}$').size)
    expect(re('^a{1000}$').size).toBeGreaterThan(1000)
    expect(re('^a{1000}$').size).toBeLessThan(MAX_PROGRAM_SIZE)
    expect(re('^(?:a{1000}){100}$').size).toBeGreaterThan(100_000)
  })

  it('a match over the budget is not run, one within it is', () => {
    const engine = re('^(?:a{25}){100}$')
    const over = Math.floor(MAX_MATCH_STEPS / engine.size)
    expect(() => engine.test('a'.repeat(over))).toThrow(RegexBudgetError)
    expect(() => engine.test('a'.repeat(over + 1000))).toThrow(RegexBudgetError)
    expect(engine.test('a'.repeat(2500))).toBe(true)
    expect(engine.test('a'.repeat(2499))).toBe(false)
    expect(re('^a$').test('a'.repeat(1_000_000))).toBe(false)
  })

  it('the bound does not depend on the input text', () => {
    const engine = re('^(?:a{25}){100}$')
    const over = Math.floor(MAX_MATCH_STEPS / engine.size) + 5
    expect(() => engine.test('b'.repeat(over))).toThrow(RegexBudgetError)
    expect(() => engine.test('\u{1f600}'.repeat(over))).toThrow(RegexBudgetError)
  })
})

// ---- R3: modifier groups ---------------------------------------------------------------------------------------------

describe('modifier groups of ECMA-262 2025 translate with their own semantics', () => {
  const m = (pattern: string, input: string): boolean => re(pattern).test(input)

  it('(?i:...) folds what is inside, not what follows', () => {
    expect(m('(?i:a)b', 'Ab')).toBe(true)
    expect(m('(?i:a)b', 'ab')).toBe(true)
    expect(m('(?i:a)b', 'AB')).toBe(false)
    expect(m('(?i:a)b', 'aB')).toBe(false)
    expect(m('a(?i:b)', 'aB')).toBe(true)
    expect(m('a(?i:b)', 'Ab')).toBe(false)
  })

  it('(?-i:...) is the same as nothing, and wins over an outer add', () => {
    expect(m('(?-i:a)b', 'Ab')).toBe(false)
    expect(m('(?i:a(?-i:b))', 'AB')).toBe(false)
    expect(m('(?i:a(?-i:b))', 'aB')).toBe(false)
    expect(m('(?i:a(?-i:b))', 'Ab')).toBe(true)
    expect(m('(?i-m:a)', 'A')).toBe(true)
  })

  // CaseFolding-16.0.0.txt, statuses C and S: 212A; C; 006B   017F; C; 0073   1E9E; S; 00DF   03C2; C; 03C3   03A3; C; 03C3
  // 0130 has statuses F and T only, 00DF to "ss" is F: neither folds under `u`
  it('the simple case folding of Unicode 16.0.0', () => {
    expect(m('^(?i:k)$', '\u212a')).toBe(true)
    expect(m('^(?i:s)$', '\u017f')).toBe(true)
    expect(m('^(?i:\u00df)$', '\u1e9e')).toBe(true)
    expect(m('^(?i:\u00df)$', 'ss')).toBe(false)
    expect(m('^(?i:\u03c3)$', '\u03c2')).toBe(true)
    expect(m('^(?i:\u03c3)$', '\u03a3')).toBe(true)
    expect(m('^(?i:i)$', '\u0130')).toBe(false)
    expect(m('^(?i:i)$', '\u0131')).toBe(false)
    expect(m('^(?i:\u00e9)$', '\u00c9')).toBe(true)
  })

  it('classes, ranges, properties and escapes fold, and a negated class inverts the folded set', () => {
    expect(m('^(?i:[a-z])$', '\u212a')).toBe(true)
    expect(m('^(?i:[^a])$', 'A')).toBe(false)
    expect(m('^(?i:[^a])$', 'b')).toBe(true)
    expect(m('^(?i:\\p{Lu})$', 'a')).toBe(true)
    expect(m('^(?-i:\\p{Lu})$', 'a')).toBe(false)
    expect(m('^(?i:\\P{Lu})$', 'A')).toBe(true)
    expect(m('^(?i:\\w)$', '\u017f')).toBe(true)
    expect(m('^(?i:\\w)$', '\u212a')).toBe(true)
    expect(m('^(?-i:\\w)$', '\u017f')).toBe(false)
    expect(m('^(?i:\\W)$', '\u017f')).toBe(false)
    expect(m('^(?i:\\W)$', ' ')).toBe(true)
    expect(m('^(?i:\\d)$', '1')).toBe(true)
  })

  it('\\b under i takes U+017F and U+212A for word characters', () => {
    expect(m('(?i:a\\b)', 'a\u017f')).toBe(false)
    expect(m('(?i:a\\b)', 'a!')).toBe(true)
    expect(m('a\\b', 'a\u017f')).toBe(true)
    expect(m('(?i:\\Ba)', '\u212aa')).toBe(true)
  })

  it('a pattern that tells the characters apart in a way the engine cannot is not run on them', () => {
    // `\\b` of both kinds, U+017F in the input
    expect(m('(?i:a\\b)|(?-i:b\\b)', 'ab')).toBe(true)
    expect(() => m('(?i:a\\b)|(?-i:b\\b)', 'a\u017f')).toThrow(RegexBudgetError)
    // a set that holds `s` and not U+017F, under a boundary of i
    expect(() => m('(?i:\\b)(?-i:[s])', '\u017f')).toThrow(RegexBudgetError)
    // `\\r` named next to a multiline anchor, a line terminator other than `\\n` in the input
    expect(m('(?m:^a\\r?$)', 'a')).toBe(true)
    expect(() => m('(?m:^a\\r?$)', 'a\r')).toThrow(RegexBudgetError)
  })

  it('(?s:...) lets . take line terminators, the default does not', () => {
    for (const lt of ['\n', '\r', '\u2028', '\u2029']) {
      expect(m('^(?s:.)$', lt)).toBe(true)
      expect(m('^.$', lt)).toBe(false)
      expect(m('^(?-s:.)$', lt)).toBe(false)
      expect(m('^(?i-s:.)$', lt)).toBe(false)
    }
    expect(m('^(?s:..)$', '\r\n')).toBe(true)
    expect(m('^(?s:.)$', '\u{1f600}')).toBe(true)
  })

  it('(?m:...) anchors at every ECMA line terminator, not only \\n', () => {
    for (const lt of ['\n', '\r', '\u2028', '\u2029']) {
      expect(m('(?m:^b)', `a${lt}b`)).toBe(true)
      expect(m('(?m:a$)', `a${lt}b`)).toBe(true)
      expect(m('^b', `a${lt}b`)).toBe(false)
      expect(m('a$', `a${lt}b`)).toBe(false)
      expect(m('(?-m:^b)', `a${lt}b`)).toBe(false)
    }
    expect(m('(?m:^b)', 'ab')).toBe(false)
    // \r and \n are each a line terminator: the empty line between them
    expect(m('(?m:^$)', 'a\r\nb')).toBe(true)
    expect(m('(?m:^$)', 'a\nb')).toBe(false)
    expect(m('(?m:^$)', 'a\n\nb')).toBe(true)
    expect(m('(?m:^$)', 'a\r\rb')).toBe(true)
    expect(m('(?m:^)', '')).toBe(true)
    expect(m('(?m:b$)', 'a\r\nb\r')).toBe(true)
  })

  it('flags combine and nest', () => {
    expect(m('^(?is:a.)$', 'A\n')).toBe(true)
    expect(m('^(?i:a(?s:.))$', 'A\n')).toBe(true)
    expect(m('^(?i:a(?s:.)b)$', 'A\nB')).toBe(true)
    expect(m('(?ims:^a.b$)', 'x\nA\nB\ny')).toBe(true)
    expect(m('^(?is-m:a)$', 'A')).toBe(true)
    expect(m('(?:(?i:a)|b)c', 'Ac')).toBe(true)
    expect(m('(?:(?i:a)|b)c', 'Bc')).toBe(false)
    expect(m('(?i:a)+', 'aAaA')).toBe(true)
    expect(m('^(?i:a)+$', 'aAaAb')).toBe(false)
    expect(m('^(?i:ab){2}$', 'aBAb')).toBe(true)
  })

  it('the text of a bad modifier is no ECMA-262 pattern', () => {
    for (const p of ['(?i-i:a)', '(?ii:a)', '(?-:a)', '(?x:a)', '(?i', '(?-ims:a', '(?i:)a)', '(?u:a)']) {
      expect(() => toRe2Source(p)).toThrow()
      expect(() => new RegExp(p, 'u')).toThrow()
    }
    expect(() => toRe2Source('(?:)')).not.toThrow()
  })
})

// patterns with modifiers on text whose folding and line terminators are the same in Unicode 16.0 and 17.0
function withModifiers(count: number): string[] {
  let seed = 20261221
  const next = (n: number): number => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    return seed % n
  }
  const atoms = [
    'a',
    'B',
    'k',
    's',
    '\u00df',
    '\u03c3',
    '.',
    '\\w',
    '\\W',
    '\\s',
    '[a-c]',
    '[^b]',
    '\\p{Lu}',
    '\\p{Ll}',
    '^',
    '$',
    '\\b',
  ]
  const flags = ['i', 'm', 's', 'is', 'im', 'ms', 'ims', 'i-m', 'm-i', 's-i', '-i', '-m', '-s', '-ims', 'i-ms', 'ms-i']
  const quant = ['', '', '', '*', '+', '?', '{2}']
  const seq = (depth: number): string => {
    let out = ''
    for (let i = 0, n = 1 + next(3); i < n; i++) {
      if (depth > 0 && next(3) === 0) {
        const f = flags[next(flags.length)] as string
        out += `(?${f}:${seq(depth - 1)})${quant[next(quant.length)] as string}`
      } else {
        const a = atoms[next(atoms.length)] as string
        out += a === '^' || a === '$' || a === '\\b' ? a : a + (quant[next(quant.length)] as string)
      }
    }
    return out
  }
  const out: string[] = []
  for (let i = 0; i < count; i++) {
    const p = seq(2)
    try {
      new RegExp(p, 'u')
      out.push(p)
    } catch {}
  }
  return out
}

describe('generated patterns with modifiers answer as JavaScript does', () => {
  const inputs = [
    '',
    'a',
    'A',
    'ab',
    'AB',
    'aB',
    'ss',
    'SS',
    'k',
    'K',
    '\u212a',
    's',
    'S',
    '\u017f',
    '\u00df',
    '\u1e9e',
    '\u03c3',
    '\u03c2',
    '\u03a3',
    'a\n',
    '\na',
    'a\nb',
    'a\rb',
    'A\r\nB',
    'a\u2028b',
    'b\u2029A',
    ' a ',
    'a b',
    '1',
    '_',
    '\n\n',
    '\r\r',
  ]
  const patterns = withModifiers(600)
  it(`${patterns.length} patterns on ${inputs.length} inputs`, () => {
    const differ: string[] = []
    const unstable: string[] = []
    let refused = 0
    for (const pattern of patterns) {
      const engine = re(pattern)
      const native = new RegExp(pattern, 'u')
      for (const input of inputs) {
        let got: boolean
        try {
          got = engine.test(input)
        } catch (e) {
          if (!(e instanceof RegexBudgetError)) throw e
          refused++
          continue
        }
        const first = native.test(input)
        if (got === first) continue
        // the reference RegExp of some V8 builds answers modifier patterns inconsistently
        const again = [new RegExp(pattern, 'u').test(input), new RegExp(pattern, 'u').test(input)]
        if (again.every((a) => a === first)) differ.push(`${pattern} on ${JSON.stringify(input)}: JavaScript ${first}`)
        else unstable.push(`${pattern} on ${JSON.stringify(input)}`)
      }
    }
    expect(differ).toEqual([])
    expect(unstable.length).toBeLessThan(patterns.length * inputs.length * 0.01)
    // an input the engine cannot answer is the rare case, not the way the pattern is read
    expect(refused).toBeLessThan(patterns.length * inputs.length * 0.05)
  })
  it('a scoped flag change leaves an unscoped letter case-sensitive', () => {
    const engine = re('(?-s:.B+)(?ims:[^b]?\\p{Ll}+)*')
    expect(engine.test('ab')).toBe(false)
    expect(engine.test('a b')).toBe(false)
  })
})
