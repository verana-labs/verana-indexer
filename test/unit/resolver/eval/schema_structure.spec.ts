// IDX-VT-EVAL-3, check 3 (L5823-5834): what makes a `json_schema` validate no credential beyond its `$schema`; each
// case is read on the JSON document
import { clearConformanceCache, conforms } from '../../../../src/resolver/eval/conformance'
import { brokenRule } from '../../../../src/resolver/eval/schema_structure'

const D2020 = 'https://json-schema.org/draft/2020-12/schema'
const doc = (extra: Record<string, unknown>) => ({ $schema: D2020, type: 'object', ...extra })
const fails = (schema: Record<string, unknown>, instance: unknown = {}): boolean =>
  !conforms(JSON.stringify(schema), instance).ok
const passes = (schema: Record<string, unknown>, instance: unknown = {}): boolean =>
  conforms(JSON.stringify(schema), instance).ok
// no rule of the structure is broken, whatever an instance would say
const clean = (schema: Record<string, unknown>): boolean => brokenRule(schema) === null
const ROOT = 'vpr:verana:vna-test-1:cs:7'

beforeEach(clearConformanceCache)

describe('a $schema or an $id below the root (L5827)', () => {
  it('a $schema fails in any subschema, used or not', () => {
    expect(fails(doc({ properties: { a: { $schema: D2020, type: 'string' } } }))).toBe(true)
    expect(fails(doc({ $defs: { unused: { $schema: D2020 } } }))).toBe(true)
    expect(fails(doc({ allOf: [{ $schema: D2020 }] }))).toBe(true)
    expect(fails(doc({ items: { $schema: 'https://json-schema.org/draft-07/schema#' } }))).toBe(true)
  })

  it('an $id fails in any subschema, a relative one and an absolute one', () => {
    expect(fails(doc({ properties: { a: { $id: 'a.json' } } }))).toBe(true)
    expect(fails(doc({ $defs: { a: { $id: 'https://x.test/a' } } }))).toBe(true)
    expect(fails(doc({ $defs: { a: { $id: '' } } }))).toBe(true)
    expect(fails(doc({ $id: ROOT, $defs: { a: { $id: ROOT } } }))).toBe(true)
  })

  it('the $id of the root, the one the chain set, does not', () => {
    expect(passes(doc({ $id: ROOT, properties: { a: { type: 'string' } } }))).toBe(true)
  })

  it('fails under any member name and inside const, enum, default and examples', () => {
    expect(fails(doc({ const: { $schema: 'x' } }))).toBe(true)
    expect(fails(doc({ enum: [{ $id: 'x' }, 1] }))).toBe(true)
    expect(fails(doc({ default: { a: [{ $schema: D2020 }] } }))).toBe(true)
    expect(fails(doc({ examples: [{ $id: 'x' }] }))).toBe(true)
    expect(fails(doc({ 'x-ext': { deep: { deeper: { $id: 'a.json' } } } }))).toBe(true)
  })

  it('a property named $schema or $id, whose value is a schema, is not concerned', () => {
    expect(passes(doc({ properties: { $schema: { type: 'string' }, $id: { type: 'string' } } }))).toBe(true)
    expect(passes(doc({ properties: { $schema: { type: 'string' } } }), { $schema: 'x' })).toBe(true)
  })
})

describe('a reference outside the schema (L5824)', () => {
  it('a $ref, $dynamicRef or $recursiveRef that does not start with # fails', () => {
    expect(fails(doc({ $ref: 'https://x.test/other.json' }))).toBe(true)
    expect(fails(doc({ properties: { a: { $ref: 'other.json' } } }))).toBe(true)
    expect(fails(doc({ $defs: { u: { $ref: 'https://json-schema.org/draft/2020-12/schema' } } }))).toBe(true)
    expect(fails(doc({ $id: ROOT, properties: { a: { $ref: 'vpr:verana:vna-test-1:cs:8' } } }))).toBe(true)
    expect(fails(doc({ properties: { a: { $dynamicRef: 'https://x.test/other#node' } } }))).toBe(true)
    expect(fails(doc({ properties: { a: { $recursiveRef: 'other.json' } } }))).toBe(true)
  })

  it('a reference to an embedded $id resource by its URI is outside', () => {
    expect(fails(doc({ $defs: { a: { $id: 'http://x.test/y' } }, $ref: 'http://x.test/y' }))).toBe(true)
    expect(
      fails(doc({ $id: ROOT, $defs: { item: { $id: 'item.json' } }, properties: { a: { $ref: 'item.json' } } }))
    ).toBe(true)
  })

  it('also inside const, enum, default and examples', () => {
    expect(fails(doc({ const: { $ref: 'https://x.test/o' } }))).toBe(true)
    expect(fails(doc({ enum: [{ $ref: 'other.json' }] }))).toBe(true)
    expect(fails(doc({ default: { $dynamicRef: 'x' } }))).toBe(true)
    expect(fails(doc({ examples: [{ $recursiveRef: 'https://x.test/o' }] }))).toBe(true)
  })

  it('a property named $ref, whose value is a schema, is not a reference', () => {
    expect(passes(doc({ properties: { $ref: { type: 'string' }, $dynamicRef: { type: 'string' } } }))).toBe(true)
  })
})

describe('a reference that points to nothing (L5825)', () => {
  it('the root, a subschema by a JSON Pointer, an anchor and a dynamic anchor resolve', () => {
    expect(passes(doc({ properties: { a: { $ref: '#' } } }))).toBe(true)
    expect(passes(doc({ $defs: { n: { type: 'integer' } }, properties: { a: { $ref: '#/$defs/n' } } }), { a: 1 })).toBe(
      true
    )
    expect(
      passes(doc({ $defs: { n: { type: 'integer' } }, properties: { a: { $ref: '#/$defs/n' } } }), { a: 'x' })
    ).toBe(false)
    expect(
      passes(doc({ $defs: { n: { $anchor: 'num', type: 'integer' } }, properties: { a: { $ref: '#num' } } }), { a: 1 })
    ).toBe(true)
    expect(
      passes(
        doc({ properties: { a: { oneOf: [{ type: 'null' }, { $ref: '#/properties/b' }] }, b: { type: 'string' } } })
      )
    ).toBe(true)
    expect(
      passes(
        doc({ $defs: { t: { $dynamicAnchor: 'node', type: 'string' } }, properties: { a: { $dynamicRef: '#node' } } })
      )
    ).toBe(true)
    expect(
      passes(doc({ $id: ROOT, $defs: { n: { type: 'integer' } }, properties: { a: { $ref: '#/$defs/n' } } }))
    ).toBe(true)
  })

  it('a subschema that is a boolean is a target', () => {
    expect(passes(doc({ $defs: { yes: true }, properties: { a: { $ref: '#/$defs/yes' } } }))).toBe(true)
  })

  it.each([
    '#/nope',
    '#/x-ext',
    '#/definitions/a',
    '#/properties',
    '#/properties/missing',
    '#/$defs/missing',
    '#missing',
    '#/properties/a%zz',
    '#/',
  ])('%s fails', (ref) => {
    expect(
      fails(
        doc({ 'x-ext': { type: 'object' }, definitions: { a: { type: 'object' } }, properties: { a: { $ref: ref } } })
      )
    ).toBe(true)
  })

  it('a $ref into definitions fails although the schema there is a schema', () => {
    const schema = doc({ definitions: { a: { type: 'object' } }, $ref: '#/definitions/a' })
    expect(fails(schema)).toBe(true)
    expect(brokenRule(schema)).toBe('reference to nothing')
  })

  it('#a fails when the only $anchor a is under x-defs, under definitions or inside a const value', () => {
    expect(fails(doc({ 'x-defs': { $anchor: 'a' }, properties: { p: { $ref: '#a' } } }))).toBe(true)
    expect(fails(doc({ definitions: { x: { $anchor: 'a' } }, properties: { p: { $ref: '#a' } } }))).toBe(true)
    expect(fails(doc({ const: { $anchor: 'a' }, properties: { p: { $ref: '#a' } } }))).toBe(true)
    expect(fails(doc({ const: { $dynamicAnchor: 'a' }, properties: { p: { $dynamicRef: '#a' } } }))).toBe(true)
  })

  it('a reference inside const, enum, default and examples is read as well', () => {
    expect(fails(doc({ const: { $ref: '#/nope' } }))).toBe(true)
    expect(fails(doc({ examples: [{ $dynamicRef: '#missing' }] }))).toBe(true)
  })

  it('$dynamicRef is read the same way', () => {
    expect(fails(doc({ properties: { a: { $dynamicRef: '#nothing' } } }))).toBe(true)
  })

  it('a pointer into a data value is no subschema', () => {
    expect(fails(doc({ const: { a: { type: 'string' } }, properties: { p: { $ref: '#/const/a' } } }))).toBe(true)
    expect(fails(doc({ properties: { p: { $ref: '#/required/0' } }, required: ['x'] }))).toBe(true)
    expect(fails(doc({ properties: { p: { $ref: '#/properties/p/type' } } }))).toBe(true)
  })
})

describe('members of earlier drafts (L5862)', () => {
  it('definitions holds no subschema: a reference into it points to nothing', () => {
    expect(
      fails(doc({ definitions: { n: { type: 'integer' } }, properties: { a: { $ref: '#/definitions/n' } } }))
    ).toBe(true)
  })

  it('an anchor under definitions is no target', () => {
    expect(fails(doc({ definitions: { n: { $anchor: 'k' } }, properties: { a: { $ref: '#k' } } }))).toBe(true)
  })

  it.each([
    'definitions',
    'dependencies',
    '$recursiveAnchor',
    '$recursiveRef',
  ])('a member %s of the root or of a subschema fails, whatever its value (L5862)', (name) => {
    for (const value of [{}, true, null, '#', 1, []]) {
      expect(fails(doc({ [name]: value }))).toBe(true)
      expect(fails(doc({ properties: { a: { [name]: value } } }))).toBe(true)
      expect(fails(doc({ $defs: { d: { allOf: [{ [name]: value }] } } }))).toBe(true)
    }
  })

  it.each([
    'definitions',
    'dependencies',
    '$recursiveAnchor',
    '$recursiveRef',
  ])('a property named %s, or the member inside a data value, is not concerned (L5868)', (name) => {
    expect(clean(doc({ properties: { [name]: { type: 'string' } } }))).toBe(true)
    expect(clean(doc({ const: { [name]: {} } }))).toBe(true)
    expect(clean(doc({ 'x-ext': { [name]: {} } }))).toBe(true)
  })

  it('a $recursiveRef string outside the schema fails at any depth (L5868)', () => {
    expect(fails(doc({ const: { $recursiveRef: 'https://x.test/s' } }))).toBe(true)
  })

  it('dependentRequired and dependentSchemas still apply', () => {
    expect(passes(doc({ dependentRequired: { a: ['b'] } }), { a: 1 })).toBe(false)
    expect(passes(doc({ dependentSchemas: { a: { required: ['b'] } } }), { a: 1 })).toBe(false)
    expect(passes(doc({ dependentSchemas: { a: { required: ['b'] } } }), { a: 1, b: 1 })).toBe(true)
  })
})

describe('a multipleOf that is not an integer (L5826)', () => {
  it.each([0.5, 0.1, 1.5, 1e-7, 2.000001])('%s fails', (n) => {
    expect(fails(doc({ multipleOf: n }), 1)).toBe(true)
    expect(fails(doc({ properties: { a: { multipleOf: n } } }))).toBe(true)
  })

  it('wherever it appears, in a subschema nothing uses and inside const, enum, default and examples', () => {
    expect(fails(doc({ $defs: { unused: { multipleOf: 0.5 } } }))).toBe(true)
    expect(fails(doc({ const: { multipleOf: 0.5 } }))).toBe(true)
    expect(fails(doc({ enum: [{ multipleOf: 1.5 }] }))).toBe(true)
    expect(fails(doc({ default: { x: { multipleOf: 0.25 } } }))).toBe(true)
    expect(fails(doc({ examples: [{ multipleOf: 0.1 }] }))).toBe(true)
  })

  it('an integer does not, a property named multipleOf with a schema value does not', () => {
    expect(passes({ $schema: D2020, multipleOf: 3 }, 9)).toBe(true)
    expect(passes(doc({ properties: { multipleOf: { type: 'number' } } }), { multipleOf: 0.5 })).toBe(true)
    expect(clean(doc({ const: { multipleOf: 'x' } }))).toBe(true)
  })

  it('an integer divisor is tested on IEEE doubles (L5821)', () => {
    expect(passes({ $schema: D2020, multipleOf: 1 }, 1e21)).toBe(true)
    expect(passes({ $schema: D2020, multipleOf: 3 }, 9)).toBe(true)
    expect(passes({ $schema: D2020, multipleOf: 3 }, 10)).toBe(false)
    expect(passes({ $schema: D2020, multipleOf: 2 }, 2 ** 60)).toBe(true)
    expect(passes({ $schema: D2020, multipleOf: 10 }, 12.5)).toBe(false)
    expect(passes({ $schema: D2020, multipleOf: 10 }, -30)).toBe(true)
  })
})

describe('one anchor name given to two subschemas (L5828)', () => {
  it('two $anchor of one name fail, in any place', () => {
    expect(fails(doc({ $defs: { a: { $anchor: 'n' }, b: { $anchor: 'n' } } }))).toBe(true)
    expect(fails(doc({ properties: { a: { $anchor: 'n' } }, $defs: { b: { $anchor: 'n' } } }))).toBe(true)
  })

  it('two $dynamicAnchor of one name, and one of each, fail', () => {
    expect(fails(doc({ $defs: { a: { $dynamicAnchor: 'n' }, b: { $dynamicAnchor: 'n' } } }))).toBe(true)
    expect(fails(doc({ $defs: { a: { $anchor: 'n' }, b: { $dynamicAnchor: 'n' } } }))).toBe(true)
  })

  it('an anchor inside a data value counts for a name given twice', () => {
    expect(fails(doc({ properties: { a: { $anchor: 'n' } }, const: { $anchor: 'n' } }))).toBe(true)
    expect(fails(doc({ $defs: { a: { $anchor: 'n' } }, examples: [{ $dynamicAnchor: 'n' }] }))).toBe(true)
    expect(fails(doc({ 'x-defs': { $anchor: 'n' }, $defs: { a: { $anchor: 'n' } } }))).toBe(true)
  })

  it('distinct names pass, so does a name used once', () => {
    expect(passes(doc({ $defs: { a: { $anchor: 'n' }, b: { $anchor: 'm' } } }))).toBe(true)
    expect(passes(doc({ $defs: { a: { $anchor: 'n' } } }))).toBe(true)
  })
})

describe('a structural loop (L5829)', () => {
  it('through $ref', () => {
    expect(fails(doc({ $ref: '#' }))).toBe(true)
    expect(fails(doc({ $defs: { a: { $ref: '#/$defs/a' } } }))).toBe(true)
    expect(fails(doc({ $defs: { a: { $ref: '#/$defs/b' }, b: { $ref: '#/$defs/a' } } }))).toBe(true)
    expect(fails(doc({ $defs: { a: { $anchor: 'a', allOf: [{ $ref: '#a' }] } } }))).toBe(true)
  })

  it.each(['allOf', 'anyOf', 'oneOf'])('through %s', (keyword) => {
    expect(fails(doc({ [keyword]: [{ $ref: '#' }] }))).toBe(true)
    expect(fails(doc({ $defs: { a: { [keyword]: [{ type: 'string' }, { $ref: '#/$defs/a' }] } } }))).toBe(true)
  })

  it.each(['not', 'if', 'then', 'else'])('through %s', (keyword) => {
    expect(fails(doc({ [keyword]: { $ref: '#' } }))).toBe(true)
  })

  it('through dependentSchemas', () => {
    expect(fails(doc({ dependentSchemas: { a: { $ref: '#' } } }))).toBe(true)
  })

  it('through a $dynamicRef to its own target and to every $dynamicAnchor of its name', () => {
    expect(fails(doc({ $dynamicAnchor: 'node', allOf: [{ $dynamicRef: '#node' }] }))).toBe(true)
    expect(
      fails(
        doc({
          $defs: {
            a: { $dynamicAnchor: 'x', type: 'string' },
            b: { $dynamicAnchor: 'x', allOf: [{ $dynamicRef: '#x' }] },
          },
          properties: { p: { $ref: '#/$defs/a' } },
        })
      )
    ).toBe(true)
  })

  it('a recursion under properties, items, prefixItems, additionalProperties or propertyNames is not a loop', () => {
    expect(passes(doc({ properties: { child: { $ref: '#' } } }))).toBe(true)
    expect(
      passes(
        doc({ $defs: { tree: { properties: { kids: { items: { $ref: '#/$defs/tree' } } } } }, $ref: '#/$defs/tree' })
      )
    ).toBe(true)
    expect(passes(doc({ items: { $ref: '#' } }))).toBe(true)
    expect(passes(doc({ prefixItems: [{ $ref: '#' }] }))).toBe(true)
    expect(passes(doc({ additionalProperties: { $ref: '#' } }))).toBe(true)
    expect(passes(doc({ propertyNames: { $ref: '#' } }))).toBe(true)
    expect(passes(doc({ patternProperties: { '^x': { $ref: '#' } } }))).toBe(true)
  })

  it('two paths to one subschema are not a loop', () => {
    expect(
      passes(
        doc({
          $defs: {
            base: { type: 'object' },
            left: { allOf: [{ $ref: '#/$defs/base' }] },
            right: { allOf: [{ $ref: '#/$defs/base' }] },
          },
          allOf: [{ $ref: '#/$defs/left' }, { $ref: '#/$defs/right' }],
        })
      )
    ).toBe(true)
  })

  it('a loop is searched among the subschemas only: one inside a data value is none', () => {
    expect(passes(doc({ default: { $ref: '#' }, examples: [{ allOf: [{ $ref: '#' }] }] }), {})).toBe(true)
  })

  it('counts in a subschema that nothing uses', () => {
    expect(fails(doc({ $defs: { unused: { $ref: '#/$defs/unused' } } }))).toBe(true)
  })
})

describe('a pattern outside the limit, wherever it appears (L5834)', () => {
  it('in a subschema nothing uses, and as a key of patternProperties', () => {
    expect(fails(doc({ $defs: { unused: { pattern: '(a)\\1' } } }))).toBe(true)
    expect(fails(doc({ $defs: { unused: { patternProperties: { '(?=a)': {} } } } }))).toBe(true)
    expect(fails(doc({ patternProperties: { '^\\p{L}+$': { type: 'string' } } }))).toBe(true)
  })

  it('inside const, enum, default and examples too, at any depth', () => {
    expect(fails(doc({ const: { pattern: '(a)\\1' } }))).toBe(true)
    expect(fails(doc({ enum: [{ x: { pattern: '\\bfoo' } }] }))).toBe(true)
    expect(fails(doc({ default: { patternProperties: { '(?<n>a)': 1 } } }))).toBe(true)
    expect(fails(doc({ examples: [{ pattern: '[' }] }))).toBe(true)
    expect(fails(doc({ 'x-ext': { deep: { patternProperties: { '^a{1001}$': {} } } } }))).toBe(true)
  })

  it('a pattern within the limit passes, a property named pattern with a schema value does not count', () => {
    expect(passes(doc({ properties: { a: { type: 'string', pattern: '^a{1000}$' } } }), { a: 'a'.repeat(1000) })).toBe(
      true
    )
    expect(passes(doc({ properties: { pattern: { type: 'string' } } }), { pattern: '(' })).toBe(true)
    expect(clean(doc({ const: { pattern: 7 } }))).toBe(true)
  })
})

describe('what is not a rule', () => {
  it('a plain schema, with a chain $id, passes', () => {
    expect(
      passes(doc({ $id: ROOT, title: 't', description: 'd', properties: { a: { type: 'string', pattern: '^a' } } }))
    ).toBe(true)
  })

  it('the first broken rule is named', () => {
    expect(brokenRule(doc({ properties: { a: { $schema: D2020 } } }))).toBe('nested $schema or $id')
    expect(brokenRule(doc({ $ref: 'x.json' }))).toBe('reference outside the schema')
    expect(brokenRule(doc({ multipleOf: 0.5 }))).toBe('non-integer multipleOf')
    expect(brokenRule(doc({ pattern: '\\p{L}' }))).toBe('pattern outside the limit')
  })

  it('no object, no schema', () => {
    expect(brokenRule(true)).not.toBeNull()
    expect(brokenRule([])).not.toBeNull()
  })
})
