import {
  clearConformanceCache,
  conformanceStats,
  conforms,
  draftOf,
  toRe2Source,
} from '../../../../src/resolver/eval/conformance'

const D2020 = 'https://json-schema.org/draft/2020-12/schema'
const schema = (extra: Record<string, unknown>, uri: string = D2020): string =>
  JSON.stringify({ $schema: uri, type: 'object', ...extra })
const ok = (s: string, doc: unknown): boolean => conforms(s, doc).ok

beforeEach(clearConformanceCache)

describe('conforms', () => {
  it('validates a document against the schema text', () => {
    const text = schema({ required: ['a'], properties: { a: { type: 'integer' } } })
    expect(conforms(text, { a: 1 })).toEqual({ ok: true })
    expect(conforms(text, { a: 'x' })).toEqual({ ok: false })
    expect(conforms(text, {})).toEqual({ ok: false })
  })

  it('takes the parsed schema as well as its text', () => {
    expect(ok(JSON.parse(schema({ required: ['a'] })) as unknown as string, { a: 1 })).toBe(true)
  })

  it('does not enforce unevaluatedProperties it was not given', () => {
    expect(ok(schema({ properties: { a: {} } }), { a: 1, extra: 2 })).toBe(true)
  })

  it('compiles once per schema and draft and serves the next call from the cache', () => {
    const text = schema({ required: ['a'] })
    conforms(text, { a: 1 })
    conforms(text, { b: 1 })
    conforms(text, { a: 2 })
    expect(conformanceStats).toEqual({ compiled: 1, hits: 2 })
  })

  it('keeps a validator per schema text', () => {
    expect(ok(schema({ required: ['a'] }), { a: 1 })).toBe(true)
    expect(ok(schema({ required: ['b'] }), { a: 1 })).toBe(false)
    expect(conformanceStats.compiled).toBe(2)
  })

  it('caches a schema that does not compile too', () => {
    const text = schema({ type: 7 })
    conforms(text, {})
    conforms(text, {})
    expect(conformanceStats).toEqual({ compiled: 1, hits: 1 })
  })
})

describe('the draft comes from $schema', () => {
  const spellings: Array<[string, string]> = [
    ['draft-04', 'http://json-schema.org/draft-04/schema#'],
    ['draft-04', 'http://json-schema.org/draft-04/schema'],
    ['draft-04', 'https://json-schema.org/draft-04/schema#'],
    ['draft-04', 'https://json-schema.org/draft-04/schema'],
    ['draft-06', 'http://json-schema.org/draft-06/schema#'],
    ['draft-06', 'https://json-schema.org/draft-06/schema'],
    ['draft-07', 'http://json-schema.org/draft-07/schema#'],
    ['draft-07', 'https://json-schema.org/draft-07/schema'],
    ['2019-09', 'https://json-schema.org/draft/2019-09/schema'],
    ['2019-09', 'http://json-schema.org/draft/2019-09/schema#'],
    ['2020-12', 'https://json-schema.org/draft/2020-12/schema'],
    ['2020-12', 'http://json-schema.org/draft/2020-12/schema#'],
  ]
  it.each(spellings)('%s as %s', (draft, uri) => {
    expect(draftOf({ $schema: uri })).toBe(draft)
    expect(ok(schema({ required: ['a'], properties: { a: { type: 'integer' } } }, uri), { a: 1 })).toBe(true)
    expect(ok(schema({ required: ['a'], properties: { a: { type: 'integer' } } }, uri), { a: 'x' })).toBe(false)
  })

  it('a $schema that is absent or names no supported draft names no draft: the check fails', () => {
    expect(draftOf({})).toBeNull()
    expect(draftOf({ $schema: 'https://json-schema.org/draft/2021-01/schema' })).toBeNull()
    expect(draftOf({ $schema: 'https://example.test/draft-07/schema' })).toBeNull()
    expect(draftOf({ $schema: 'http://json-schema.org/draft-03/schema#' })).toBeNull()
    expect(ok(JSON.stringify({ type: 'object' }), {})).toBe(false)
    expect(ok(schema({}, 'https://json-schema.org/draft/2021-01/schema'), {})).toBe(false)
    expect(ok(JSON.stringify({ $schema: 7 }), {})).toBe(false)
  })

  it('draft-04 reads exclusiveMinimum as a boolean, later drafts as a number', () => {
    const d4 = (min: unknown) =>
      schema({ properties: { n: { minimum: 5, exclusiveMinimum: min } } }, 'http://json-schema.org/draft-04/schema#')
    expect(ok(d4(true), { n: 5 })).toBe(false)
    expect(ok(d4(true), { n: 6 })).toBe(true)
    expect(ok(d4(false), { n: 5 })).toBe(true)
    const d7 = schema({ properties: { n: { exclusiveMinimum: 5 } } }, 'http://json-schema.org/draft-07/schema#')
    expect(ok(d7, { n: 5 })).toBe(false)
    expect(ok(d7, { n: 6 })).toBe(true)
  })

  it('draft-06 has no if/then/else, draft-07 has', () => {
    const body = { if: { required: ['a'] }, then: { required: ['b'] } }
    expect(ok(schema(body, 'http://json-schema.org/draft-06/schema#'), { a: 1 })).toBe(true)
    expect(ok(schema(body, 'http://json-schema.org/draft-07/schema#'), { a: 1 })).toBe(false)
    expect(ok(schema(body, 'http://json-schema.org/draft-07/schema#'), { a: 1, b: 1 })).toBe(true)
  })

  it('only 2019-09 and 2020-12 know their own keywords', () => {
    const dep = { dependentRequired: { a: ['b'] } }
    expect(ok(schema(dep, 'https://json-schema.org/draft/2019-09/schema'), { a: 1 })).toBe(false)
    expect(ok(schema(dep, 'https://json-schema.org/draft/2020-12/schema'), { a: 1, b: 1 })).toBe(true)
    const prefix = { prefixItems: [{ type: 'integer' }] }
    const arr = (uri: string) => JSON.stringify({ $schema: uri, ...prefix })
    expect(ok(arr('https://json-schema.org/draft/2020-12/schema'), ['x'])).toBe(false)
    expect(ok(arr('https://json-schema.org/draft/2019-09/schema'), ['x'])).toBe(true)
  })

  it('a schema invalid under its own draft does not compile', () => {
    expect(ok(schema({ exclusiveMinimum: true }, 'http://json-schema.org/draft-07/schema#'), {})).toBe(false)
    expect(ok(schema({ required: [] }, 'http://json-schema.org/draft-04/schema#'), {})).toBe(false)
  })
})

describe('format is an annotation', () => {
  it.each([
    'http://json-schema.org/draft-07/schema#',
    D2020,
    'http://json-schema.org/draft-04/schema#',
  ])('under %s', (uri) => {
    const text = schema({ properties: { u: { type: 'string', format: 'uri' }, e: { format: 'email' } } }, uri)
    expect(ok(text, { u: 'not a uri', e: 'nope' })).toBe(true)
  })

  it('an unknown format does not fail the schema', () => {
    expect(ok(schema({ properties: { a: { type: 'string', format: 'made-up' } } }), { a: 'x' })).toBe(true)
  })
})

describe('nothing is fetched: $ref outside the schema fails', () => {
  it('an absolute and a relative $ref', () => {
    expect(ok(schema({ $ref: 'https://x.test/other.json' }), {})).toBe(false)
    expect(ok(schema({ properties: { a: { $ref: 'other.json' } } }), {})).toBe(false)
  })

  it('wherever it appears', () => {
    expect(ok(schema({ allOf: [{ anyOf: [{ not: { items: { $ref: 'https://x.test/o' } } }] }] }), {})).toBe(false)
    expect(ok(schema({ $defs: { u: { $ref: 'https://x.test/o' } }, properties: { a: { type: 'string' } } }), {})).toBe(
      false
    )
    expect(ok(schema({ const: { $ref: 'https://x.test/o' } }), { $ref: 'https://x.test/o' })).toBe(false)
  })

  it('a reference to a meta-schema is outside too', () => {
    expect(ok(schema({ properties: { a: { $ref: 'http://json-schema.org/draft-07/schema#' } } }), {})).toBe(false)
  })

  it('a $ref inside the schema resolves', () => {
    const text = schema({ $defs: { n: { type: 'integer' } }, properties: { a: { $ref: '#/$defs/n' } } })
    expect(ok(text, { a: 1 })).toBe(true)
    expect(ok(text, { a: 'x' })).toBe(false)
    const d7 = schema(
      { definitions: { n: { type: 'integer' } }, properties: { a: { $ref: '#/definitions/n' } } },
      'http://json-schema.org/draft-07/schema#'
    )
    expect(ok(d7, { a: 1 })).toBe(true)
    expect(ok(d7, { a: 'x' })).toBe(false)
  })

  it('a property named $ref is not a reference', () => {
    expect(ok(schema({ properties: { $ref: { type: 'string' } } }), { $ref: 'x' })).toBe(true)
  })

  it('a reference inside that points nowhere fails to compile', () => {
    expect(ok(schema({ properties: { a: { $ref: '#/$defs/missing' } } }), {})).toBe(false)
  })
})

describe('a schema that does not compile accepts nothing', () => {
  it('not JSON, not an object, bad keyword values', () => {
    expect(ok('not json', {})).toBe(false)
    expect(ok('[]', {})).toBe(false)
    expect(ok('null', {})).toBe(false)
    expect(ok(schema({ type: 7 }), {})).toBe(false)
    expect(ok(JSON.stringify({ $schema: 'https://json-schema.org/draft-07/schema#' }), {})).toBe(true)
  })
})

describe('patterns run on a linear-time engine', () => {
  const prop = (pattern: string, uri?: string) =>
    schema({ properties: { a: { type: 'string', pattern } } }, uri ?? D2020)
  const matches = (pattern: string, value: string) => ok(prop(pattern), { a: value })

  it('a catastrophic pattern on a long input finishes fast', () => {
    const hostile = `${'a'.repeat(5000)}!`
    const t0 = performance.now()
    expect(matches('^(a+)+$', hostile)).toBe(false)
    expect(matches('^(a+)+$', 'aaaa')).toBe(true)
    expect(matches('^(a|aa)+$', hostile)).toBe(false)
    expect(performance.now() - t0).toBeLessThan(100)
  })

  it('patternProperties keys too, in every draft', () => {
    const uris = [
      'http://json-schema.org/draft-04/schema#',
      'http://json-schema.org/draft-06/schema#',
      'http://json-schema.org/draft-07/schema#',
      'https://json-schema.org/draft/2019-09/schema',
      D2020,
    ]
    for (const uri of uris) {
      const text = schema({ patternProperties: { '^(a|aa)+$': { type: 'integer' } } }, uri)
      const t0 = performance.now()
      expect(ok(text, { [`${'a'.repeat(5000)}!`]: 'x' })).toBe(true)
      expect(ok(text, { aaa: 'x' })).toBe(false)
      expect(performance.now() - t0).toBeLessThan(100)
    }
  })

  it('a pattern is unanchored unless it anchors itself', () => {
    expect(matches('b', 'abc')).toBe(true)
    expect(matches('^b', 'abc')).toBe(false)
    expect(matches('c$', 'abc')).toBe(true)
    expect(matches('^$', '')).toBe(true)
    expect(matches('', 'anything')).toBe(true)
  })

  describe('inside the subset', () => {
    const cases: Array<[string, string, boolean]> = [
      ['^a.c$', 'abc', true],
      ['^a.c$', 'a\nc', false],
      ['^a.c$', 'a\rc', false],
      ['^a.c$', 'a c', false],
      ['^a.c$', 'a c', false],
      ['^a.c$', 'a\u0085c', true],
      ['^a.c$', 'a\u{1f600}c', true],
      ['^\\d+$', '123', true],
      ['^\\d+$', '١٢٣', false],
      ['^\\D+$', 'abc', true],
      ['^\\w+$', 'ab_9', true],
      ['^\\w+$', 'é', false],
      ['^\\W+$', 'é-', true],
      ['^\\s+$', ' \t\n  ﻿ ', true],
      ['^\\s+$', '\u0085', false],
      ['^\\S+$', 'ab', true],
      ['^\\S+$', 'a b', false],
      ['^\\S$', ' ', false],
      ['^[\\s\\d]+$', '1 2', true],
      ['^[\\S]+$', 'ab', true],
      ['^[^\\S]+$', ' \n', true],
      ['^[a-c]+$', 'abca', true],
      ['^[^a-c]+$', 'xyz\n', true],
      ['^[^a-c]+$', 'xay', false],
      ['^[\\w-]+$', 'a-b', true],
      ['^[\\b]$', '\b', true],
      ['^[]$', '', false],
      ['^[^]$', '\n', true],
      ['^\\p{L}+$', 'aé', true],
      ['^\\p{L}+$', 'a1', false],
      ['^\\p{Letter}+$', 'aé', true],
      ['^\\p{Lu}\\P{Lu}$', 'Ab', true],
      ['^\\p{Alphabetic}+$', 'aé', true],
      ['^\\p{Alphabetic}+$', 'a1', false],
      ['^\\p{Emoji}$', '\u{1f600}', true],
      ['^\\p{Script=Greek}+$', 'αβγ', true],
      ['^\\p{sc=Greek}+$', 'abc', false],
      ['^\\p{General_Category=Nd}+$', '12', true],
      ['^[\\p{L}\\d]+$', 'a1é', true],
      ['\\bfoo\\b', 'a foo b', true],
      ['\\bfoo\\b', 'afoob', false],
      ['\\Boo\\B', 'foob', true],
      ['^(ab)+$', 'abab', true],
      ['^(?:ab)+$', 'aba', false],
      ['^(?<x>ab)+$', 'abab', true],
      ['^(a|b|cd)$', 'cd', true],
      ['^a{2,3}$', 'aaa', true],
      ['^a{2,3}$', 'aaaa', false],
      ['^a{2}$', 'aa', true],
      ['^a{2,}$', 'aaaaa', true],
      ['^a*?b$', 'aab', true],
      ['^a+?$', 'aa', true],
      ['^a??$', '', true],
      ['^\\x41\\u0042\\u{43}\\cJ$', 'ABC\n', true],
      ['^\\0$', '\0', true],
      ['^\\.\\*\\/$', '.*/', true],
      ['^\\u{1F600}$', '\u{1f600}', true],
      ['^[\\u{1F600}-\\u{1F64F}]$', '\u{1f610}', true],
      ['^\\t\\n\\v\\f\\r$', '\t\n\v\f\r', true],
    ]
    it.each(cases)('%s on %j is %s', (pattern, value, expected) => {
      expect(matches(pattern, value)).toBe(expected)
    })

    it('a quantified group repeats the whole group, an alternation inside a quantifier keeps its scope', () => {
      expect(matches('^(?:a|b)c{2}$', 'acc')).toBe(true)
      expect(matches('^ab{2}$', 'abab')).toBe(false)
      expect(matches('^(ab){2}$', 'abab')).toBe(true)
    })
  })

  describe('outside the subset the check fails', () => {
    it.each([
      ['a backreference', '^(a)\\1$', 'aa'],
      ['a named backreference', '^(?<x>a)\\k<x>$', 'aa'],
      ['a positive lookahead', '^(?=x)x$', 'x'],
      ['a negative lookahead', '^(?!y)x$', 'x'],
      ['a lookbehind', '(?<=a)b', 'ab'],
      ['a negative lookbehind', '(?<!a)b', 'cb'],
      ['a syntax error', '^(a', 'a'],
      ['a lone quantifier', '*a', 'a'],
      ['an unknown property', '^\\p{Nope}$', 'a'],
      ['script extensions', '^\\p{Script_Extensions=Greek}$', 'α'],
      ['a count RE2 refuses', '^a{1001}$', 'a'],
      ['a lone surrogate', '^\\uD800$', 'a'],
      ['an identity escape the u flag refuses', '^\\a$', 'a'],
    ])('%s', (_name, pattern, value) => {
      expect(matches(pattern, value)).toBe(false)
    })

    it('in patternProperties keys as well', () => {
      const text = schema({ patternProperties: { '^(a)\\1$': { type: 'integer' } } })
      expect(ok(text, {})).toBe(false)
    })

    it('a failing pattern fails the schema even when the document would not meet it', () => {
      const text = schema({ properties: { never: { type: 'string', pattern: '(?=x)x' } } })
      expect(ok(text, {})).toBe(false)
    })
  })

  describe('toRe2Source', () => {
    it('throws for what the subset leaves out', () => {
      expect(() => toRe2Source('(a)\\1')).toThrow()
      expect(() => toRe2Source('(?=a)')).toThrow()
      expect(() => toRe2Source('(?<=a)')).toThrow()
    })

    it('keeps ECMA meaning of dot and space', () => {
      expect(toRe2Source('.')).toContain('\\x{2028}')
      expect(toRe2Source('\\s')).toContain('\\x{feff}')
    })
  })
})
