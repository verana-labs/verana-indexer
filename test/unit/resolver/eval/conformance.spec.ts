import Ajv2020 from 'ajv/dist/2020'
import { clearConformanceCache, conformanceStats, conforms } from '../../../../src/resolver/eval/conformance'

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

  it('keeps a bounded number of validators, and a bounded size of schemas', () => {
    const compiledAgain = (others: number, padding: number): boolean => {
      clearConformanceCache()
      const text = schema({ required: ['a'] })
      conforms(text, {})
      for (let i = 0; i < others; i++) conforms(schema({ title: `${i}${' '.repeat(padding)}` }), {})
      conforms(text, {})
      return conformanceStats.compiled === others + 2
    }
    expect(compiledAgain(100, 0)).toBe(false)
    expect(compiledAgain(600, 0)).toBe(true)
    expect(compiledAgain(100, 8000)).toBe(true)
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
    expect(ok(JSON.stringify({ $schema: D2020 }), {})).toBe(true)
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
    // a schema every document meets under any draft still validates nothing
    expect(ok(schema({}, uri), {})).toBe(false)
    expect(ok(schema({ required: ['a'] }, uri), { a: 1 })).toBe(false)
  })

  it('an absent or non-string $schema names no draft: the check fails', () => {
    expect(ok('null', {})).toBe(false)
    expect(ok('[]', {})).toBe(false)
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

  describe('a $dynamicRef leads to its one anchor, as a $ref does', () => {
    const int = { $defs: { 'a/b c%': { $dynamicAnchor: 'n', type: 'integer' } } }

    it.each(['#n', '#/$defs/a~1b%20c%25'])('%s', ($dynamicRef) => {
      const text = schema({ ...int, properties: { a: { $dynamicRef } } })
      expect(ok(text, { a: 1 })).toBe(true)
      expect(ok(text, { a: 'x' })).toBe(false)
    })

    it('to the root', () => {
      const text = schema({ $dynamicAnchor: 'node', required: ['v'], properties: { next: { $dynamicRef: '#node' } } })
      expect(ok(text, { v: 1, next: { v: 2, next: { v: 3 } } })).toBe(true)
      expect(ok(text, { v: 1, next: { v: 2, next: {} } })).toBe(false)
    })

    it('beside a $ref and an allOf: each applies', () => {
      const text = schema({
        $defs: { n: { $dynamicAnchor: 'n', type: 'integer' }, low: { maximum: 9 } },
        properties: { a: { $ref: '#/$defs/low', $dynamicRef: '#n', allOf: [{ minimum: 1 }] } },
      })
      expect(ok(text, { a: 5 })).toBe(true)
      for (const a of [0, 10, 5.5]) expect(ok(text, { a })).toBe(false)
    })

    it.each(['$anchor', '$dynamicAnchor'])('a $ref to the %s of the root', (anchor) => {
      const text = schema({ [anchor]: 'node', required: ['v'], properties: { next: { $ref: '#node' } } })
      expect(ok(text, { v: 1, next: { v: 2 } })).toBe(true)
      expect(ok(text, { v: 1, next: {} })).toBe(false)
    })

    it('a $ref to the name of a $dynamicAnchor', () => {
      const text = schema({ ...int, properties: { a: { $ref: '#n' } } })
      expect(ok(text, { a: 1 })).toBe(true)
      expect(ok(text, { a: 'x' })).toBe(false)
    })

    it('what it evaluates is evaluated', () => {
      const text = schema({
        $defs: { base: { $dynamicAnchor: 'base', properties: { a: true } } },
        $dynamicRef: '#base',
        unevaluatedProperties: false,
      })
      expect(ok(text, { a: 1 })).toBe(true)
      expect(ok(text, { b: 1 })).toBe(false)
    })

    it('a $dynamicRef that is no string, and one to nothing, validate nothing', () => {
      expect(ok(schema({ properties: { a: { $dynamicRef: 5 } } }), {})).toBe(false)
      expect(ok(schema({ properties: { a: { $dynamicRef: '#none' } } }), {})).toBe(false)
    })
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
  it('a schema with a dependencies member validates no credential (L5862)', () => {
    expect(ok(schema({ dependencies: { a: ['b'] } }), { a: 1 })).toBe(false)
  })

  it('a non-integer multipleOf fails, an integer one tests the double (L5821, L5826)', () => {
    expect(ok(schema({ multipleOf: 0.5 }), 1)).toBe(false)
    expect(ok(JSON.stringify({ $schema: D2020, multipleOf: 1 }), 1e21)).toBe(true)
    expect(ok(JSON.stringify({ $schema: D2020, multipleOf: 7 }), 21)).toBe(true)
    expect(ok(JSON.stringify({ $schema: D2020, multipleOf: 7 }), 22)).toBe(false)
  })
})

describe('a keyword that 2020-12 does not define asserts nothing', () => {
  const plain = (members: Record<string, unknown>): string => JSON.stringify({ $schema: D2020, ...members })

  it('nullable does not admit null beside a type', () => {
    expect(ok(plain({ properties: { a: { type: 'string', nullable: true } } }), { a: null })).toBe(false)
    expect(ok(plain({ properties: { a: { type: 'string', nullable: true } } }), { a: 'x' })).toBe(true)
  })

  it('nullable without a type, or false beside a null type, changes no verdict', () => {
    expect(ok(plain({ properties: { a: { nullable: true } } }), { a: 'x' })).toBe(true)
    expect(ok(plain({ properties: { a: { nullable: 'yes' } } }), { a: 'x' })).toBe(true)
    expect(ok(plain({ properties: { a: { type: ['string', 'null'], nullable: false } } }), { a: null })).toBe(true)
  })

  it('id, at the root or below it, is a member that asserts nothing', () => {
    expect(ok(plain({ id: 'https://example.com/s' }), { a: 1 })).toBe(true)
    expect(ok(plain({ properties: { a: { id: 'x', type: 'integer' } } }), { a: 1 })).toBe(true)
    expect(ok(plain({ properties: { a: { id: 'x', type: 'integer' } } }), { a: 'x' })).toBe(false)
    expect(ok(plain({ allOf: [{ id: 'x' }], $defs: { n: { id: 1 } } }), { a: 1 })).toBe(true)
  })

  it('$async does not make the validator asynchronous', () => {
    expect(ok(plain({ $async: true }), { a: 1 })).toBe(true)
    expect(ok(plain({ properties: { a: { $async: true, type: 'integer' } } }), { a: 1 })).toBe(true)
    expect(ok(plain({ properties: { a: { $async: true, type: 'integer' } } }), { a: 'x' })).toBe(false)
    expect(ok(plain({ $async: false }), { a: 1 })).toBe(true)
  })

  it('a property of that name is still a property, and data keeps its members', () => {
    const named = plain({
      properties: { nullable: { type: 'boolean' }, id: { type: 'integer' }, $async: { type: 'string' } },
      required: ['nullable', 'id', '$async'],
    })
    expect(ok(named, { nullable: true, id: 1, $async: 'x' })).toBe(true)
    expect(ok(named, { nullable: null, id: 1, $async: 'x' })).toBe(false)
    expect(ok(named, { nullable: true, id: 'x', $async: 'x' })).toBe(false)
    const data = { nullable: true, id: 'x', $async: true }
    expect(ok(plain({ const: data }), data)).toBe(true)
    expect(ok(plain({ const: data }), { id: 'x', $async: true })).toBe(false)
    expect(ok(plain({ enum: [data] }), data)).toBe(true)
    expect(ok(plain({ default: data, properties: { a: { default: data } } }), {})).toBe(true)
    expect(
      ok(plain({ examples: [data], properties: { a: { const: { nullable: true } } } }), { a: { nullable: true } })
    ).toBe(true)
    expect(ok(plain({ properties: { a: { const: { nullable: true } } } }), { a: { nullable: false } })).toBe(false)
  })

  it('a dependentSchemas or patternProperties name is not a keyword either', () => {
    expect(ok(plain({ patternProperties: { '^id$': { type: 'integer' } } }), { id: 'x' })).toBe(false)
    expect(ok(plain({ dependentSchemas: { nullable: { required: ['b'] } } }), { nullable: 1 })).toBe(false)
    expect(ok(plain({ dependentSchemas: { nullable: { required: ['b'] } } }), { nullable: 1, b: 1 })).toBe(true)
  })

  it('the schema the caller passed is not changed', () => {
    const given = { $schema: D2020, properties: { a: { type: 'string', nullable: true } } }
    const before = JSON.stringify(given)
    conforms(given, { a: 'x' })
    expect(JSON.stringify(given)).toBe(before)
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

describe('uniqueItems', () => {
  const unique = (extra: Record<string, unknown> = {}): string =>
    schema({ properties: { a: { type: 'array', uniqueItems: true, ...extra } } })
  const items = (a: unknown[]): unknown => ({ a })

  it('items are equal when JSON Schema says so: key order is free, 1 and 1.0 are one number, arrays are ordered', () => {
    expect(ok(unique(), JSON.parse('{"a":[{"x":1,"y":[1,2]},{"y":[1,2],"x":1.0}]}'))).toBe(false)
    expect(ok(unique(), JSON.parse('{"a":[[1,2],[2,1]]}'))).toBe(true)
    expect(ok(unique(), JSON.parse('{"a":[1,1.0]}'))).toBe(false)
    expect(ok(unique(), JSON.parse('{"a":[0,-0]}'))).toBe(false)
    expect(ok(unique(), JSON.parse('{"a":[1,"1",true,null,"true","null"]}'))).toBe(true)
    expect(ok(unique(), JSON.parse('{"a":[{},[],"",0,false,null]}'))).toBe(true)
    expect(ok(unique(), items([]))).toBe(true)
    expect(ok(unique(), items([{}, {}]))).toBe(false)
  })

  it('a member named like a method of Object does not change the answer', () => {
    const doc = (...a: string[]) => JSON.parse(`{"a":[${a.join(',')}]}`)
    expect(ok(unique(), doc('{"toString":1}', '{"toString":1}'))).toBe(false)
    expect(ok(unique(), doc('{"valueOf":1}', '{"valueOf":2}'))).toBe(true)
    expect(ok(unique(), doc('{"__proto__":1}', '{"__proto__":1}'))).toBe(false)
    expect(ok(unique(), doc('{"__proto__":1}', '{"__proto__":2}'))).toBe(true)
    expect(ok(unique({ items: { type: 'string' } }), doc('"__proto__"', '"__proto__"'))).toBe(false)
    expect(ok(unique({ items: { type: 'string' } }), doc('"constructor"', '"constructor"'))).toBe(false)
  })

  it('an array of 10,000 items is read in linear time', () => {
    const doc = { a: Array.from({ length: 10_000 }, (_, i) => [i]) }
    const start = performance.now()
    expect(ok(unique(), doc)).toBe(true)
    expect(performance.now() - start).toBeLessThan(1000)
    doc.a.push([7])
    expect(ok(unique(), doc)).toBe(false)
  })

  // the validator of the library, as a second opinion
  describe('against the library', () => {
    const builtin = (text: string) => new Ajv2020({ strict: false, validateFormats: false }).compile(JSON.parse(text))
    let state = 12345
    const random = (n: number): number => {
      state = (Math.imul(state, 1664525) + 1013904223) >>> 0
      return state % n
    }
    const pick = <T>(list: readonly T[]): T => list[random(list.length)]
    const shuffled = <T>(list: T[]): T[] => {
      const out = [...list]
      for (let i = out.length - 1; i > 0; i--) {
        const j = random(i + 1)
        ;[out[i], out[j]] = [out[j], out[i]]
      }
      return out
    }

    // a tree of JSON as text: its members in any order, its numbers in any notation
    type Tree = null | boolean | { n: string[] } | string | Tree[] | { o: [string, Tree][] }
    const NUMBERS = [
      ['0', '-0', '0.0', '0e5'],
      ['1', '1.0', '1e0', '10e-1', '0.1e1'],
      ['2', '2.00'],
      ['-1', '-1.0'],
      ['0.5', '5e-1', '0.50'],
      ['1e21', '1E21', '10e20'],
    ]
    const KEYS = ['a', 'b', 'c', 'k1', '']
    const STRINGS = ['x', 'y', '1', '', 'true', 'null', 'é']
    function tree(depth: number): Tree {
      const kind = random(depth > 2 ? 4 : 7)
      if (kind === 0) return null
      if (kind === 1) return random(2) === 0
      if (kind === 2) return { n: pick(NUMBERS) }
      if (kind === 3) return pick(STRINGS)
      if (kind <= 5) return Array.from({ length: random(4) }, () => tree(depth + 1))
      const members = new Map<string, Tree>()
      for (let i = random(4); i > 0; i--) members.set(pick(KEYS), tree(depth + 1))
      return { o: [...members] }
    }
    function render(t: Tree): string {
      if (t === null || typeof t === 'boolean') return JSON.stringify(t)
      if (typeof t === 'string') return JSON.stringify(t)
      if (Array.isArray(t)) return `[${t.map(render).join(',')}]`
      if ('n' in t) return pick(t.n)
      return `{${shuffled(t.o)
        .map(([k, v]) => `${JSON.stringify(k)}:${render(v)}`)
        .join(',')}}`
    }

    const SCHEMAS = [
      unique(),
      unique({ items: { type: 'number' } }),
      unique({ items: { type: 'string' } }),
      unique({ items: { type: ['number', 'string'] } }),
      unique({ items: { type: ['boolean', 'null'] } }),
      unique({ items: { type: 'object' } }),
      schema({ properties: { a: { type: 'array', uniqueItems: false } } }),
    ]

    it.each(SCHEMAS)('arrays of generated items give the same answer: %s', (text) => {
      const reference = builtin(text)
      let seen = 0
      let repeated = 0
      for (let round = 0; round < 1500; round++) {
        const pool = Array.from({ length: 1 + random(6) }, () => tree(0))
        const picked = Array.from({ length: random(9) }, () => pick(pool))
        const doc = JSON.parse(`{"a":[${picked.map(render).join(',')}]}`)
        const expected = reference(doc) === true
        expect({ round, doc: JSON.stringify(doc), ok: ok(text, doc) }).toEqual({
          round,
          doc: JSON.stringify(doc),
          ok: expected,
        })
        seen++
        if (!expected) repeated++
      }
      expect(seen).toBe(1500)
      if (text.includes('"uniqueItems":true')) expect(repeated).toBeGreaterThan(50)
    })
  })
})

describe('a member is one the object holds itself', () => {
  it.each(['constructor', 'toString', '__proto__'])('required: %s', (name) => {
    const text = schema({ required: [name] })
    expect(ok(text, {})).toBe(false)
    expect(ok(text, JSON.parse(`{"${name}": 1}`))).toBe(true)
  })

  it('required and dependentRequired: the empty name', () => {
    expect(ok(schema({ required: [''] }), {})).toBe(false)
    expect(ok(schema({ required: [''] }), { '': 1 })).toBe(true)
    const text = schema({ dependentRequired: { a: [''], '': ['b'] } })
    expect(ok(text, { a: 1 })).toBe(false)
    expect(ok(text, { a: 1, '': 1 })).toBe(false)
    expect(ok(text, { a: 1, '': 1, b: 1 })).toBe(true)
    expect(ok(text, { b: 1 })).toBe(true)
  })

  it('dependentRequired: an inherited name is not a member', () => {
    expect(ok(schema({ dependentRequired: { constructor: ['a'] } }), {})).toBe(true)
    expect(ok(schema({ dependentRequired: { a: ['constructor'] } }), { a: 1 })).toBe(false)
  })

  it('properties: __proto__, at the root and below a name that a pointer escapes', () => {
    const typed = schema({ properties: JSON.parse('{"__proto__": {"type": "string"}}') })
    expect(ok(typed, JSON.parse('{"__proto__": 5}'))).toBe(false)
    expect(ok(typed, JSON.parse('{"__proto__": "a"}'))).toBe(true)
    const closed = schema({
      properties: JSON.parse('{"__proto__": {"type": "string"}}'),
      patternProperties: { '^__proto__$': { minLength: 2 } },
      additionalProperties: false,
    })
    expect(ok(closed, JSON.parse('{"__proto__": "ab"}'))).toBe(true)
    expect(ok(closed, JSON.parse('{"__proto__": "a"}'))).toBe(false)
    expect(ok(closed, { a: 1 })).toBe(false)
    const nested = schema({
      properties: { 'a%20/~b': { properties: JSON.parse('{"__proto__": {"type": "string"}}') } },
    })
    expect(ok(nested, JSON.parse('{"a%20/~b": {"__proto__": 5}}'))).toBe(false)
    expect(ok(nested, JSON.parse('{"a%20/~b": {"__proto__": "a"}}'))).toBe(true)
  })

  it('unevaluatedProperties: an inherited name is evaluated only when a keyword evaluated it', () => {
    const text = schema({
      $defs: { o: { anyOf: [{ properties: { a: true }, required: ['a'] }, { properties: { toString: true } }] } },
      $ref: '#/$defs/o',
      unevaluatedProperties: false,
    })
    expect(ok(text, { a: 1 })).toBe(true)
    expect(ok(text, { a: 1, constructor: 1 })).toBe(false)
    expect(ok(text, { toString: 1 })).toBe(true)
    const typed = schema({ allOf: [{ properties: { a: true } }], unevaluatedProperties: { type: 'string' } })
    expect(ok(typed, { a: 1, constructor: 1 })).toBe(false)
    expect(ok(typed, { a: 1, constructor: 'x' })).toBe(true)
  })
})

describe('keywords that meet in one schema', () => {
  const any = (extra: Record<string, unknown>): string => JSON.stringify({ $schema: D2020, ...extra })

  it('required applies to an empty object beside propertyNames', () => {
    const text = schema({ required: ['a'], propertyNames: { pattern: '^[a-z]+$' } })
    expect(ok(text, {})).toBe(false)
    expect(ok(text, { a: 1 })).toBe(true)
    expect(ok(text, { a: 1, B: 1 })).toBe(false)
  })

  it('contains on an empty array: minContains 0 alone admits it', () => {
    expect(ok(any({ contains: true }), [])).toBe(false)
    expect(ok(any({ contains: true, minContains: 0 }), [])).toBe(true)
    expect(ok(any({ items: { contains: { type: 'integer' } } }), [[1], []])).toBe(false)
    expect(ok(any({ contains: { const: 1 }, maxContains: 1 }), [1, 2, 1])).toBe(false)
  })

  it('if selects then or else, and without them asserts nothing', () => {
    const text = any({
      if: { required: ['a'] },
      then: { patternProperties: { '^b': false } },
      else: { maxProperties: 1 },
    })
    expect(ok(text, { a: 1, b: 1 })).toBe(false)
    expect(ok(text, { a: 1, c: 1 })).toBe(true)
    expect(ok(text, { c: 1, d: 1 })).toBe(false)
    expect(ok(any({ if: false }), 1)).toBe(true)
    expect(ok(any({ then: false, else: false }), 1)).toBe(true)
  })

  it('if alone evaluates the members it reads', () => {
    const text = any({ if: { properties: { a: true } }, unevaluatedProperties: false })
    expect(ok(text, { a: 1 })).toBe(true)
    expect(ok(text, { a: 1, b: 1 })).toBe(false)
  })

  it('unevaluatedItems reads the items that prefixItems, contains and a reference evaluated', () => {
    const text = any({
      $defs: { first: { prefixItems: [true] } },
      $ref: '#/$defs/first',
      contains: { type: 'string' },
      minContains: 0,
      unevaluatedItems: { type: 'null' },
    })
    expect(ok(text, [1, 'x', null])).toBe(true)
    expect(ok(text, [1, 2])).toBe(false)
    expect(ok(any({ allOf: [{ items: true }], unevaluatedItems: false }), [1])).toBe(true)
    expect(ok(any({ not: { not: { items: true } }, unevaluatedItems: false }), [1])).toBe(false)
  })

  it('a branch that fails evaluates nothing', () => {
    const text = any({
      anyOf: [{ properties: { a: { type: 'string' } }, required: ['a'] }, { properties: { b: true } }],
      unevaluatedProperties: false,
    })
    expect(ok(text, { a: 1, b: 1 })).toBe(false)
    expect(ok(text, { a: 'x', b: 1 })).toBe(true)
  })

  it('const and enum compare whole values', () => {
    const text = any({ enum: [{ constructor: 1, a: [0, { b: null }] }, 2, 'x'] })
    expect(ok(text, JSON.parse('{"a":[-0,{"b":null}],"constructor":1.0}'))).toBe(true)
    expect(ok(text, { a: [0, { b: null }] })).toBe(false)
    expect(ok(text, '2')).toBe(false)
    expect(ok(any({ const: JSON.parse('{"__proto__":{}}') }), {})).toBe(false)
    expect(ok(any({ const: [1, 2] }), { 0: 1, 1: 2 })).toBe(false)
  })
})

describe('the work grows with the schema and the credential, not with the paths between them', () => {
  const fast = (text: string, doc: unknown, limit = 5000): boolean => {
    const start = process.cpuUsage()
    const answer = ok(text, doc)
    expect(process.cpuUsage(start).user / 1000).toBeLessThan(limit)
    return answer
  }
  const doubling = (levels: number, step: (next: object) => object): string => {
    const $defs: Record<string, unknown> = { [`d${levels}`]: { type: 'integer' } }
    for (let i = 0; i < levels; i++) $defs[`d${i}`] = step({ $ref: `#/$defs/d${i + 1}` })
    return JSON.stringify({ $schema: D2020, $defs, $ref: '#/$defs/d0' })
  }

  it('each level refers twice to the next, on one value', () => {
    const text = doubling(60, (next) => ({ allOf: [next, next] }))
    expect(fast(text, 1)).toBe(true)
    expect(fast(text, 'x')).toBe(false)
  })

  it('each level refers twice to the next, one item deeper', () => {
    const nested = (leaf: unknown): unknown => Array.from({ length: 60 }).reduce((value) => [value], leaf)
    const text = doubling(60, (next) => ({ allOf: [{ items: next }, { items: next }] }))
    expect(fast(text, nested(1))).toBe(true)
    expect(fast(text, nested('x'))).toBe(false)
  })

  it('100 references over 50,000 items', () => {
    const $defs = Object.fromEntries(Array.from({ length: 100 }, (_, i) => [`d${i}`, { type: 'integer' }]))
    const allOf = Object.keys($defs).map((name) => ({ $ref: `#/$defs/${name}` }))
    const text = JSON.stringify({ $schema: D2020, $defs, items: { allOf } })
    const items: unknown[] = Array.from({ length: 50_000 }, (_, i) => i)
    expect(fast(text, items)).toBe(true)
    expect(fast(text, [...items, 'x'])).toBe(false)
  })

  it('uniqueItems at each level of a nested value', () => {
    let value: unknown = ['x'.repeat(500_000), 'y']
    for (let i = 0; i < 300; i++) value = [value, i]
    const text = JSON.stringify({ $schema: D2020, uniqueItems: true, prefixItems: [{ $ref: '#' }] })
    expect(fast(text, value)).toBe(true)
  })

  it('unevaluatedItems at 100 references over 100,000 items', () => {
    const $defs = Object.fromEntries(Array.from({ length: 100 }, (_, i) => [`d${i}`, { unevaluatedItems: true }]))
    const allOf = Object.keys($defs).map((name) => ({ $ref: `#/$defs/${name}` }))
    const items = Array.from({ length: 100_000 }, () => [1])
    // 7 s on a CI runner
    expect(fast(JSON.stringify({ $schema: D2020, $defs, items: { allOf } }), items, 20_000)).toBe(true)
  })

  it('numbers chosen to meet in one place of a hash table', () => {
    const items = Array.from({ length: 50_000 }, (_, i) => i * 2 ** 20)
    expect(fast(JSON.stringify({ $schema: D2020, uniqueItems: true }), items)).toBe(true)
    expect(fast(JSON.stringify({ $schema: D2020, uniqueItems: true }), [...items, 0])).toBe(false)
  })

  it('an enum of 2,000 objects against an object of 50,000 members', () => {
    const doc = Object.fromEntries(Array.from({ length: 50_000 }, (_, i) => [`m${i}`, 1]))
    const text = JSON.stringify({ $schema: D2020, enum: Array.from({ length: 2000 }, () => ({})) })
    expect(fast(text, doc)).toBe(false)
    expect(fast(text, {})).toBe(true)
  })

  it('a pattern of sixteen counted sets on 100,000 characters', () => {
    const text = JSON.stringify({ $schema: D2020, pattern: `${'[ab]{1000}'.repeat(16)}[c]` })
    expect(fast(text, 'ab'.repeat(50_000))).toBe(false)
    expect(fast(text, `${'ab'.repeat(50_000)}c`)).toBe(true)
  })
})

describe('nesting never decides the answer', () => {
  const nested = (levels: number, leaf: unknown, step: (inner: unknown) => unknown): unknown =>
    Array.from({ length: levels }).reduce(step, leaf)

  it.each([
    ['not', 1000, (inner: unknown) => ({ not: inner })],
    ['allOf', 650, (inner: unknown) => ({ allOf: [inner] })],
    ['if', 1000, (inner: unknown) => ({ if: inner })],
    ['properties', 370, (inner: unknown) => ({ properties: { a: inner } })],
  ] as const)('a schema of %s, %i levels deep', (_keyword, levels, step) => {
    const text = JSON.stringify({ $schema: D2020, ...(nested(levels, {}, step) as object) })
    expect(text.length).toBeLessThan(8192)
    expect(ok(text, 1)).toBe(true)
  })

  it.each([
    [50, 128],
    [600, 128],
    [1, 20_000],
  ])('%i nested subschemas at each of %i levels of the value', (perLevel, levels) => {
    const each = nested(perLevel, { items: { $ref: '#/$defs/x' }, type: ['array', 'integer'] }, (s) => ({ allOf: [s] }))
    const text = JSON.stringify({ $schema: D2020, $defs: { x: each }, $ref: '#/$defs/x' })
    expect(
      ok(
        text,
        nested(levels, 1, (v) => [v])
      )
    ).toBe(true)
    expect(
      ok(
        text,
        nested(levels, 'x', (v) => [v])
      )
    ).toBe(false)
  })

  // each definition is `perLink` nested `if` around a reference to the next one, and the last reads the member c again
  // (written as text: JSON.stringify runs out of stack at 4000 levels on Node 22)
  const chain = (links: number, perLink: number): string => {
    const again = '"properties":{"c":{"$ref":"#/$defs/d0"}}'
    const defs = Array.from({ length: links }, (_, i) => {
      const inner = i + 1 < links ? `"$ref":"#/$defs/d${i + 1}"` : again
      return `"d${i}":{${'"if":{'.repeat(perLink)}${inner}${'}'.repeat(perLink)}}`
    })
    return `{"$schema":"${D2020}","unevaluatedProperties":true,${again},"$defs":{${defs.join(',')}}}`
  }

  it.each([
    [27, 58],
    [150, 58],
    [2000, 1],
    [2, 4000],
  ])('%i references in a row, each inside %i subschemas', (links, perLink) => {
    const text = chain(links, perLink)
    for (const levels of [1, 2, 3, 1000])
      expect(
        ok(
          text,
          nested(levels, {}, (c) => ({ c }))
        )
      ).toBe(true)
  })

  it('a deep value costs no more for the definitions that nothing applies', () => {
    const count = 250
    const $defs = Object.fromEntries(
      Array.from({ length: count }, (_, i) => [i, i + 1 < count ? { $ref: `#/$defs/${i + 1}` } : { type: 'null' }])
    )
    const text = JSON.stringify({ $schema: D2020, items: { $ref: '#' }, $defs })
    expect(text.length).toBeLessThan(8192)
    const deep = nested(20_000, Array(500_000).fill(0), (v) => [v])
    const start = process.cpuUsage()
    expect(ok(text, deep)).toBe(true)
    expect(process.cpuUsage(start).user / 1000).toBeLessThan(3000)
  })

  it('the references of a row are read in any order of the definitions', () => {
    const link = (i: number) => (i < 3000 ? { allOf: [{ $ref: `#/$defs/d${i + 1}` }] } : { enum: [1, 2, 'a'] })
    const names = Array.from({ length: 3001 }, (_, i) => i)
    for (const order of [names, [...names].reverse()]) {
      const $defs = Object.fromEntries(order.map((i) => [`d${i}`, link(i)]))
      const text = (keyword: string) => JSON.stringify({ $schema: D2020, $defs, [keyword]: { $ref: '#/$defs/d0' } })
      expect(
        [
          [1, 2],
          [1, 'x'],
        ].map((v) => ok(text('items'), v))
      ).toEqual([true, false])
      expect([{ a: 1 }, { b: 1 }].map((v) => ok(text('propertyNames'), v))).toEqual([true, false])
    }
  })

  // written as text, which JSON.stringify cannot do at this depth
  it.each([
    ['not', '{"not":', '}'],
    ['allOf', '{"allOf":[', ']}'],
    ['if', '{"if":', '}'],
    ['properties', '{"properties":{"a":', '}}'],
    ['$defs', '{"$defs":{"a":', '}}'],
  ])('a schema of %s, 9,000 levels deep', (keyword, open, close) => {
    const deep = (type: string) =>
      `{"$schema":"${D2020}","allOf":[${open.repeat(9000)}{"type":"${type}"}${close.repeat(9000)}]}`
    const value = keyword === 'properties' ? nested(9000, 1, (a) => ({ a })) : 1
    expect(ok(deep('integer'), value)).toBe(true)
    expect(ok(deep('string'), value)).toBe(keyword === 'if' || keyword === '$defs')
    expect(ok(deep('nothing'), value)).toBe(false)
  })

  it('a call that a full call stack cuts short decides nothing for the next one', () => {
    const text = JSON.stringify({ $schema: D2020, ...(nested(500, {}, (inner) => ({ allOf: [inner] })) as object) })
    let left = 100
    const down = (): void => {
      try {
        down()
      } catch {}
      if (left-- > 0) conforms(text, 1)
    }
    down()
    expect(conforms(text, 1)).toEqual({ ok: true })
  })

  const self = { $ref: '#' }
  const inArray = (v: unknown): unknown => [v]
  const inObject = (a: unknown): unknown => ({ a })

  it.each([
    ['items', inArray, { items: self }],
    ['prefixItems', inArray, { prefixItems: [self] }],
    ['contains', inArray, { contains: self }],
    ['unevaluatedItems', inArray, { unevaluatedItems: self }],
    ['properties', inObject, { properties: { a: self } }],
    ['patternProperties', inObject, { patternProperties: { '^a$': self } }],
    ['additionalProperties', inObject, { additionalProperties: self }],
    ['unevaluatedProperties', inObject, { unevaluatedProperties: self }],
    ['dependentSchemas', inObject, { dependentSchemas: { a: { properties: { a: self } } } }],
  ] as const)('a value 20,000 levels deep through %s', (_keyword, wrap, keywords) => {
    const text = JSON.stringify({ $schema: D2020, type: ['array', 'object', 'integer'], ...keywords })
    expect(ok(text, nested(20_000, 1, wrap))).toBe(true)
    expect(ok(text, nested(20_000, 'x', wrap))).toBe(false)
  })

  it('the names of a value 20,000 levels deep', () => {
    const text = JSON.stringify({
      $schema: D2020,
      additionalProperties: self,
      propertyNames: { $ref: '#/$defs/name' },
      $defs: { name: { pattern: '^a$' } },
    })
    expect(ok(text, nested(20_000, { a: 1 }, inObject))).toBe(true)
    expect(ok(text, nested(20_000, { b: 1 }, inObject))).toBe(false)
  })

  it.each([
    [3, 20_000],
    [3, 20_001],
    [3000, 20_001],
  ])('%i definitions that take turns, %i levels deep', (count, levels) => {
    const next = (i: number) => ({ $ref: `#/$defs/d${(i + 1) % count}` })
    const $defs = Object.fromEntries(
      Array.from({ length: count }, (_, i) => [
        `d${i}`,
        { type: ['array', 'integer'], minimum: i, maximum: i, items: next(i) },
      ])
    )
    const text = JSON.stringify({ $schema: D2020, $ref: '#/$defs/d0', $defs })
    const leaf = levels % count
    expect([leaf - 1, leaf, leaf + 1].map((n) => ok(text, nested(levels, n, inArray)))).toEqual([false, true, false])
  })

  it('what is evaluated of a value says nothing of the value beside it', () => {
    const text = JSON.stringify({
      $schema: D2020,
      allOf: [
        { items: { $ref: '#/$defs/three' } },
        { items: { $ref: '#/$defs/some' } },
        { items: { $ref: '#/$defs/some', unevaluatedItems: false } },
      ],
      $defs: {
        three: { prefixItems: [true, true, true] },
        some: { if: { maxItems: 2 }, then: { $ref: '#/$defs/three' }, else: { prefixItems: [true] } },
      },
    })
    expect(ok(text, [[1], [4, 5]])).toBe(true)
    expect(
      ok(text, [
        [1, 2, 3],
        [4, 5],
      ])
    ).toBe(false)
    expect(
      ok(text, [
        [4, 5],
        [1, 2, 3],
      ])
    ).toBe(false)
  })

  it('what references evaluated, at each level', () => {
    const x = { allOf: [{ prefixItems: [{ $ref: '#/$defs/x' }] }], unevaluatedItems: false }
    const text = JSON.stringify({ $schema: D2020, $defs: { x }, $ref: '#/$defs/x' })
    const wrap = (v: unknown) => [v]
    expect(ok(text, nested(10_000, 1, wrap))).toBe(true)
    expect(ok(text, nested(10_000, [1, 2], wrap))).toBe(false)
  })
})
