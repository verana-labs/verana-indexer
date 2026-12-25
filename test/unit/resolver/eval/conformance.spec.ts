import Ajv2020 from 'ajv/dist/2020'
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

  it('a value with no JSON form is compared pairwise', () => {
    expect(ok(unique(), items([undefined, undefined]))).toBe(false)
    expect(ok(unique(), items([undefined, null, undefined]))).toBe(false)
    expect(ok(unique(), items([undefined, 1, [undefined]]))).toBe(true)
    expect(ok(unique(), items([Number.NaN, Number.NaN]))).toBe(false)
  })

  // the validator of the library, as it is without this file's keyword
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

describe('the result of a check is kept per schema and credential', () => {
  const text = schema({ required: ['a'] })

  it('a second call with the same schema and credential identity reads neither the schema nor the credential', () => {
    expect(conforms(text, { a: 1 }, 'c1')).toEqual({ ok: true })
    const after = { ...conformanceStats }
    expect(conforms(text, { a: 1 }, 'c1')).toEqual({ ok: true })
    expect(conformanceStats).toEqual(after)
  })

  it('each identity and each schema has its own result', () => {
    expect(conforms(text, { a: 1 }, 'c1')).toEqual({ ok: true })
    expect(conforms(text, { b: 1 }, 'c2')).toEqual({ ok: false })
    expect(conforms(text, { a: 1 }, 'c1')).toEqual({ ok: true })
    expect(conforms(schema({ required: ['b'] }), { a: 1 }, 'c1')).toEqual({ ok: false })
  })

  it('the result is the one of a call without an identity', () => {
    const cases: [string, unknown][] = [
      [text, { a: 1 }],
      [text, {}],
      ['not json', {}],
      [schema({ type: 7 }), {}],
      [schema({ uniqueItems: true }), [1, 1]],
    ]
    cases.forEach(([schemaText, doc], i) => {
      const bare = conforms(schemaText, doc)
      expect(conforms(schemaText, doc, `id${i}`)).toEqual(bare)
      expect(conforms(schemaText, doc, `id${i}`)).toEqual(bare)
    })
  })

  it('keeps a bounded number of results', () => {
    conforms(text, { a: 1 }, 'first')
    for (let i = 0; i < 10_000; i++) conforms(text, { a: 1 }, `other${i}`)
    const before = conformanceStats.hits
    conforms(text, { a: 1 }, 'first')
    expect(conformanceStats.hits).toBe(before + 1)
  })
})
