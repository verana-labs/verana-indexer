import {
  clearConformanceCache,
  conformanceStats,
  conforms,
  declares2020,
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

  it('compiles once per schema and serves the next call from the cache', () => {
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

describe('JSON Schema 2020-12 only: exactly its $schema (L5823)', () => {
  it('the exact $schema validates', () => {
    expect(declares2020({ $schema: D2020 })).toBe(true)
    expect(ok(schema({ required: ['a'], properties: { a: { type: 'integer' } } }), { a: 1 })).toBe(true)
    expect(ok(schema({ required: ['a'], properties: { a: { type: 'integer' } } }), { a: 'x' })).toBe(false)
  })

  const others = [
    'http://json-schema.org/draft/2020-12/schema',
    'https://json-schema.org/draft/2020-12/schema#',
    'http://json-schema.org/draft/2020-12/schema#',
    ' https://json-schema.org/draft/2020-12/schema',
    'http://json-schema.org/draft-04/schema#',
    'http://json-schema.org/draft-04/schema',
    'http://json-schema.org/draft-06/schema#',
    'https://json-schema.org/draft-06/schema',
    'http://json-schema.org/draft-07/schema#',
    'https://json-schema.org/draft-07/schema',
    'https://json-schema.org/draft/2019-09/schema',
    'http://json-schema.org/draft/2019-09/schema#',
    'https://json-schema.org/draft/2021-01/schema',
    'https://example.test/draft/2020-12/schema',
    'https://json-schema.org/draft/2020-12/schema/',
    'https://json-schema.org/draft/2020-12/schema##',
    'HTTPS://json-schema.org/draft/2020-12/schema',
  ]
  it.each(others)('%s validates no credential', (uri) => {
    expect(declares2020({ $schema: uri })).toBe(false)
    // a schema every document meets under any draft still validates nothing
    expect(ok(schema({}, uri), {})).toBe(false)
    expect(ok(schema({ required: ['a'] }, uri), { a: 1 })).toBe(false)
  })

  it('an absent or non-string $schema names no draft: the check fails', () => {
    expect(declares2020({})).toBe(false)
    expect(declares2020(null)).toBe(false)
    expect(declares2020([])).toBe(false)
    expect(ok(JSON.stringify({ type: 'object' }), {})).toBe(false)
    expect(ok(JSON.stringify({}), {})).toBe(false)
    expect(ok(JSON.stringify({ $schema: 7 }), {})).toBe(false)
    expect(ok(JSON.stringify({ $schema: null }), {})).toBe(false)
  })

  it('a schema of another draft is not compiled and not cached', () => {
    conforms(schema({}, 'http://json-schema.org/draft-07/schema#'), {})
    expect(conformanceStats).toEqual({ compiled: 0, hits: 0 })
  })

  it('2020-12 keywords apply', () => {
    expect(ok(schema({ dependentRequired: { a: ['b'] } }), { a: 1 })).toBe(false)
    expect(ok(schema({ dependentRequired: { a: ['b'] } }), { a: 1, b: 1 })).toBe(true)
    const arr = JSON.stringify({ $schema: D2020, prefixItems: [{ type: 'integer' }] })
    expect(ok(arr, ['x'])).toBe(false)
    expect(ok(arr, [1])).toBe(true)
    expect(ok(schema({ if: { required: ['a'] }, then: { required: ['b'] } }), { a: 1 })).toBe(false)
  })

  it('a schema invalid under 2020-12 does not compile', () => {
    expect(ok(schema({ exclusiveMinimum: true }), {})).toBe(false)
    expect(ok(schema({ required: 'a' }), {})).toBe(false)
  })
})

describe('format is an annotation', () => {
  it('a bad uri or email still conforms', () => {
    const text = schema({ properties: { u: { type: 'string', format: 'uri' }, e: { format: 'email' } } })
    expect(ok(text, { u: 'not a uri', e: 'nope' })).toBe(true)
  })

  it('an unknown format does not fail the schema', () => {
    expect(ok(schema({ properties: { a: { type: 'string', format: 'made-up' } } }), { a: 'x' })).toBe(true)
  })
})

describe('nothing is fetched: a reference outside the schema fails (L5824)', () => {
  it('an absolute and a relative $ref', () => {
    expect(ok(schema({ $ref: 'https://x.test/other.json' }), {})).toBe(false)
    expect(ok(schema({ properties: { a: { $ref: 'other.json' } } }), {})).toBe(false)
  })

  it('wherever it appears', () => {
    expect(ok(schema({ allOf: [{ anyOf: [{ not: { items: { $ref: 'https://x.test/o' } } }] }] }), {})).toBe(false)
    expect(ok(schema({ $defs: { u: { $ref: 'https://x.test/o' } }, properties: { a: { type: 'string' } } }), {})).toBe(
      false
    )
  })

  it('a reference to a meta-schema is outside too', () => {
    expect(ok(schema({ properties: { a: { $ref: 'https://json-schema.org/draft/2020-12/schema' } } }), {})).toBe(false)
  })

  it('a $ref inside the schema resolves', () => {
    const text = schema({ $defs: { n: { type: 'integer' } }, properties: { a: { $ref: '#/$defs/n' } } })
    expect(ok(text, { a: 1 })).toBe(true)
    expect(ok(text, { a: 'x' })).toBe(false)
  })

  it('a property named $ref is not a reference', () => {
    expect(ok(schema({ properties: { $ref: { type: 'string' } } }), { $ref: 'x' })).toBe(true)
  })

  it('a reference that points to nothing fails, `#/definitions/a` included', () => {
    expect(ok(schema({ properties: { a: { $ref: '#/$defs/missing' } } }), {})).toBe(false)
    expect(ok(schema({ definitions: { a: { type: 'object' } }, $ref: '#/definitions/a' }), {})).toBe(false)
  })
})

describe('numbers and keywords of the limit', () => {
  it('dependencies asserts nothing (L5832)', () => {
    expect(ok(schema({ dependencies: { a: ['b'] } }), { a: 1 })).toBe(true)
  })

  it('a non-integer multipleOf fails, an integer one tests the double (L5821, L5826)', () => {
    expect(ok(schema({ multipleOf: 0.5 }), 1)).toBe(false)
    expect(ok(JSON.stringify({ $schema: D2020, multipleOf: 1 }), 1e21)).toBe(true)
    expect(ok(JSON.stringify({ $schema: D2020, multipleOf: 7 }), 21)).toBe(true)
    expect(ok(JSON.stringify({ $schema: D2020, multipleOf: 7 }), 22)).toBe(false)
  })
})

describe('a schema that does not compile accepts nothing', () => {
  it('not JSON, not an object, bad keyword values', () => {
    expect(ok('not json', {})).toBe(false)
    expect(ok('[]', {})).toBe(false)
    expect(ok('null', {})).toBe(false)
    expect(ok(schema({ type: 7 }), {})).toBe(false)
    expect(ok(JSON.stringify({ $schema: D2020 }), {})).toBe(true)
  })
})

describe('patterns run on a linear-time engine', () => {
  const prop = (pattern: string) => schema({ properties: { a: { type: 'string', pattern } } })
  const matches = (pattern: string, value: string) => ok(prop(pattern), { a: value })

  it('a catastrophic pattern on a long input finishes fast', () => {
    const hostile = `${'a'.repeat(5000)}!`
    const t0 = performance.now()
    expect(matches('^(a+)+$', hostile)).toBe(false)
    expect(matches('^(a+)+$', 'aaaa')).toBe(true)
    expect(matches('^(a|aa)+$', hostile)).toBe(false)
    expect(performance.now() - t0).toBeLessThan(100)
  })

  it('patternProperties keys too', () => {
    const text = schema({ patternProperties: { '^(a|aa)+$': { type: 'integer' } } })
    const t0 = performance.now()
    expect(ok(text, { [`${'a'.repeat(5000)}!`]: 'x' })).toBe(true)
    expect(ok(text, { aaa: 'x' })).toBe(false)
    expect(performance.now() - t0).toBeLessThan(100)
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
      ['^[]$', '', false],
      ['^[^]$', '\n', true],
      ['^(ab)+$', 'abab', true],
      ['^(?:ab)+$', 'aba', false],
      ['^(a|b|cd)$', 'cd', true],
      ['^a{2,3}$', 'aaa', true],
      ['^a{2,3}$', 'aaaa', false],
      ['^a{2}$', 'aa', true],
      ['^a{2,}$', 'aaaaa', true],
      ['^a*?b$', 'aab', true],
      ['^a+?$', 'aa', true],
      ['^a??$', '', true],
      ['^\\x41\\u0042\\u{43}$', 'ABC', true],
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

  describe('outside the limit of [TR-3]: the schema validates nothing (L5834)', () => {
    it.each([
      ['a backreference', '^(a)\\1$', 'aa'],
      ['a named backreference', '^(?<x>a)\\k<x>$', 'aa'],
      ['a positive lookahead', '^(?=x)x$', 'x'],
      ['a negative lookahead', '^(?!y)x$', 'x'],
      ['a lookbehind', '(?<=a)b', 'ab'],
      ['a negative lookbehind', '(?<!a)b', 'cb'],
      ['a lookahead deep inside a group', '^(?:a|(?:b(?=c)))$', 'a'],
      ['a Unicode property', '^\\p{L}+$', 'a'],
      ['a named group', '^(?<x>ab)+$', 'abab'],
      ['an inline modifier', '(?i:a)b', 'ab'],
      ['a word boundary', '\\bfoo\\b', 'a foo b'],
      ['a non-word boundary', '\\Boo\\B', 'foob'],
      ['a backspace class', '^[\\b]$', '\b'],
      ['a null escape', '^\\0$', '\0'],
      ['an escaped hyphen outside a class', '^\\-$', '-'],
      ['a range with a class escape', '^[\\w-.]$', 'a'],
      ['a repetition without a lower count', '^a{,5}$', 'a'],
      ['a syntax error', '^(a', 'a'],
      ['a lone quantifier', '*a', 'a'],
      ['an identity escape the u flag refuses', '^\\a$', 'a'],
      ['a count above 1000', '^a{1001}$', 'a'.repeat(1001)],
      ['nested counts above 1000', '^(?:a{50}){50}$', 'a'.repeat(2500)],
    ])('%s fails', (_name, pattern, value) => {
      expect(matches(pattern, value)).toBe(false)
      // the schema fails whatever the credential is
      expect(ok(schema({ properties: { never: { type: 'string', pattern } } }), {})).toBe(false)
    })

    it.each([
      ['a non-capturing group', '^(?:ab)+$', 'abab'],
      ['\\S', '^\\S+$', 'ab'],
      ['a lone surrogate escape', '^\\uD800$', '\ud800'],
      ['a count of 1000', '^a{1000}$', 'a'.repeat(1000)],
      ['counts that multiply to 1000', '^(?:a{20}){50}$', 'a'.repeat(1000)],
      ['a lazy quantifier', '^a+?$', 'aa'],
      ['an escaped solidus', '^\\/$', '/'],
    ])('%s is within the limit', (_name, pattern, value) => {
      expect(matches(pattern, value)).toBe(true)
    })

    it('in patternProperties keys as well', () => {
      const text = schema({ patternProperties: { '^(a)\\1$': { type: 'integer' } } })
      expect(ok(text, {})).toBe(false)
    })

    it('inside const too, whether or not validation reaches it', () => {
      expect(ok(schema({ const: { pattern: '(?=x)x' } }), { pattern: '(?=x)x' })).toBe(false)
    })
  })
})

describe('a pattern within the limit always builds and finishes (L5834)', () => {
  it('a pattern of 1,000 repetitions on 200,000 characters gives its answer', () => {
    const text = schema({ properties: { a: { type: 'string', pattern: '^(?:a{1000}){1}x$' } } })
    expect(ok(text, { a: `${'a'.repeat(1000)}x` })).toBe(true)
    expect(ok(text, { a: 'a'.repeat(200_000) })).toBe(false)
  })

  it('a pattern of four counted sets within the limit builds', () => {
    const text = schema({
      properties: { a: { type: 'string', pattern: '^(?:[^a]{1000}\\w{1000}\\s{1000}.{1000}){1}$' } },
    })
    expect(conforms(text, {}).ok).toBe(true)
  })
})
