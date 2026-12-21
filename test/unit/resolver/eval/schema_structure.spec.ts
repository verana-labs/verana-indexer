// IDX-VT-EVAL-3, check 3 (L5817): what makes a `json_schema` validate no credential beyond its `$schema`
import { clearConformanceCache, conforms } from '../../../../src/resolver/eval/conformance'
import { brokenRule } from '../../../../src/resolver/eval/schema_structure'

const D2020 = 'https://json-schema.org/draft/2020-12/schema'
const doc = (extra: Record<string, unknown>) => ({ $schema: D2020, type: 'object', ...extra })
const fails = (schema: Record<string, unknown>): boolean => !conforms(JSON.stringify(schema), {}).ok
const passes = (schema: Record<string, unknown>): boolean => conforms(JSON.stringify(schema), {}).ok
// no rule of the structure is broken, whatever an instance would say
const clean = (schema: Record<string, unknown>): boolean => brokenRule(schema) === null
const ROOT = 'vpr:verana:vna-test-1:cs:7'

beforeEach(clearConformanceCache)

describe('a $schema below the root', () => {
  it('fails in any subschema, used or not', () => {
    expect(fails(doc({ properties: { a: { $schema: D2020, type: 'string' } } }))).toBe(true)
    expect(fails(doc({ $defs: { unused: { $schema: D2020 } } }))).toBe(true)
    expect(fails(doc({ allOf: [{ $schema: D2020 }] }))).toBe(true)
    expect(fails(doc({ items: { $schema: 'https://json-schema.org/draft-07/schema#' } }))).toBe(true)
    expect(brokenRule(doc({ if: { $schema: D2020 } }))).toBe('nested $schema')
  })

  it('is not a keyword as a property name, nor inside const, enum, default or examples', () => {
    expect(passes(doc({ properties: { $schema: { type: 'string' } } }))).toBe(true)
    expect(clean(doc({ const: { $schema: D2020 } }))).toBe(true)
    expect(clean(doc({ enum: [{ $schema: D2020 }, 1] }))).toBe(true)
    expect(clean(doc({ default: { $schema: D2020 } }))).toBe(true)
    expect(clean(doc({ examples: [{ $schema: D2020 }] }))).toBe(true)
    expect(clean(doc({ properties: { a: { default: { $schema: 1 } } } }))).toBe(true)
  })
})

describe('a reference that does not resolve inside the schema', () => {
  it('$ref to a pointer, an anchor, the root and an embedded resource resolves', () => {
    expect(passes(doc({ $defs: { n: { type: 'integer' } }, properties: { a: { $ref: '#/$defs/n' } } }))).toBe(true)
    expect(
      passes(doc({ $defs: { n: { $anchor: 'num', type: 'integer' } }, properties: { a: { $ref: '#num' } } }))
    ).toBe(true)
    expect(
      passes(
        doc({ properties: { a: { oneOf: [{ type: 'null' }, { $ref: '#/properties/b' }] }, b: { type: 'string' } } })
      )
    ).toBe(true)
    expect(
      passes(doc({ $defs: { item: { $id: 'item.json', type: 'integer' } }, properties: { a: { $ref: 'item.json' } } }))
    ).toBe(true)
    expect(
      passes(
        doc({
          $id: ROOT,
          $defs: { item: { $id: 'item.json', $defs: { n: { type: 'integer' } } } },
          properties: {
            a: { $ref: 'item.json#/$defs/n' },
            b: { $ref: `${ROOT}#/$defs/item` },
            c: { $ref: 'vpr:item.json' },
          },
        })
      )
    ).toBe(true)
  })

  it('a reference to an embedded resource by its relative $id resolves against the base of the resource', () => {
    expect(
      passes(
        doc({
          $id: 'https://x.test/root/schema.json',
          $defs: { a: { $id: 'sub/a.json', properties: { b: { $ref: 'b.json' } } }, b: { $id: 'sub/b.json' } },
          properties: { z: { $ref: 'sub/a.json' } },
        })
      )
    ).toBe(true)
    // b.json from sub/a.json is sub/b.json; from the root it would be root/b.json, which is not there
    expect(
      passes(
        doc({
          $id: 'https://x.test/root/schema.json',
          properties: { z: { $ref: 'sub/b.json' } },
          $defs: { b: { $id: 'b.json' } },
        })
      )
    ).toBe(false)
  })

  it('names nothing inside: fails', () => {
    expect(fails(doc({ $ref: 'https://x.test/other.json' }))).toBe(true)
    expect(fails(doc({ properties: { a: { $ref: 'other.json' } } }))).toBe(true)
    expect(fails(doc({ properties: { a: { $ref: '#/$defs/missing' } } }))).toBe(true)
    expect(fails(doc({ properties: { a: { $ref: '#missing' } } }))).toBe(true)
    expect(fails(doc({ $defs: { u: { $ref: 'https://json-schema.org/draft/2020-12/schema' } } }))).toBe(true)
    expect(fails(doc({ $id: ROOT, properties: { a: { $ref: 'vpr:verana:vna-test-1:cs:8' } } }))).toBe(true)
    expect(fails(doc({ properties: { a: { $ref: '#/properties/a%zz' } } }))).toBe(true)
  })

  it('$dynamicRef is read the same way', () => {
    expect(fails(doc({ properties: { a: { $dynamicRef: '#nothing' } } }))).toBe(true)
    expect(fails(doc({ properties: { a: { $dynamicRef: 'https://x.test/other#node' } } }))).toBe(true)
    expect(
      passes(
        doc({ $defs: { t: { $dynamicAnchor: 'node', type: 'string' } }, properties: { a: { $dynamicRef: '#node' } } })
      )
    ).toBe(true)
  })

  it('is not read inside const, enum, default or examples, nor as a property name', () => {
    expect(clean(doc({ const: { $ref: 'https://x.test/o' } }))).toBe(true)
    expect(clean(doc({ enum: [{ $ref: 'other.json' }] }))).toBe(true)
    expect(clean(doc({ default: { $dynamicRef: '#x' } }))).toBe(true)
    expect(clean(doc({ examples: [{ $ref: 'https://x.test/o' }] }))).toBe(true)
    expect(passes(doc({ properties: { $ref: { type: 'string' }, $dynamicRef: { type: 'string' } } }))).toBe(true)
  })
})

describe('a shared $id or $anchor', () => {
  it('two subschemas with the same $id, after resolution, fail', () => {
    expect(fails(doc({ $defs: { a: { $id: 'x.json' }, b: { $id: 'x.json' } } }))).toBe(true)
    expect(
      fails(
        doc({ $id: 'https://x.test/r/s.json', $defs: { a: { $id: 'x.json' }, b: { $id: 'https://x.test/r/x.json' } } })
      )
    ).toBe(true)
    expect(fails(doc({ $id: 'https://x.test/r/s.json', $defs: { a: { $id: 'x.json#' }, b: { $id: 'x.json' } } }))).toBe(
      true
    )
  })

  it('the $id of the root counts', () => {
    expect(fails(doc({ $id: ROOT, $defs: { a: { $id: ROOT } } }))).toBe(true)
    expect(fails(doc({ $id: 'https://x.test/r/s.json', $defs: { a: { $id: 's.json' } } }))).toBe(true)
  })

  it('distinct $ids pass', () => {
    expect(passes(doc({ $defs: { a: { $id: 'a.json' }, b: { $id: 'b.json' } } }))).toBe(true)
  })

  it('two $anchors of one name under one base fail; under two resources they pass', () => {
    expect(fails(doc({ $defs: { a: { $anchor: 'n' }, b: { $anchor: 'n' } } }))).toBe(true)
    expect(
      passes(
        doc({
          $defs: {
            a: { $anchor: 'n' },
            b: { $id: 'b.json', $anchor: 'n' },
            c: { $id: 'c.json', $defs: { d: { $anchor: 'n' } } },
          },
        })
      )
    ).toBe(true)
    expect(passes(doc({ $defs: { a: { $anchor: 'n' }, b: { $anchor: 'm' } } }))).toBe(true)
  })

  it('is not read inside const, enum, default or examples', () => {
    expect(
      clean(doc({ $defs: { a: { $id: 'x.json' } }, const: { $id: 'x.json' }, examples: [{ $id: 'x.json' }] }))
    ).toBe(true)
  })
})

describe('an $id that is not a URI-reference', () => {
  it.each(['%zz', 'a b', 'é', '%', 'a%2'])('%j fails', (id) => {
    expect(fails(doc({ $defs: { a: { $id: id } } }))).toBe(true)
  })

  it('a non-string $id fails', () => {
    expect(fails(doc({ $defs: { a: { $id: 5 } } }))).toBe(true)
  })

  it.each(['a.json', 'https://x.test/a', 'urn:uuid:1', '/abs/path', ''])('%j passes', (id) => {
    expect(passes(doc({ $defs: { a: { $id: id } } }))).toBe(true)
  })
})

describe('a structural loop', () => {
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

  it('is not read inside const, enum, default or examples', () => {
    expect(clean(doc({ default: { $ref: '#' }, examples: [{ allOf: [{ $ref: '#' }] }] }))).toBe(true)
  })

  it('counts in a subschema that nothing uses', () => {
    expect(fails(doc({ $defs: { unused: { $ref: '#/$defs/unused' } } }))).toBe(true)
  })
})

describe('a pattern the indexer cannot build, wherever it appears', () => {
  it('in a subschema nothing uses', () => {
    expect(fails(doc({ $defs: { unused: { pattern: '(a)\\1' } } }))).toBe(true)
    expect(fails(doc({ $defs: { unused: { patternProperties: { '(?=a)': {} } } } }))).toBe(true)
  })

  it('but not inside const, enum, default or examples', () => {
    expect(
      clean(doc({ const: { pattern: '(a)\\1' }, default: { pattern: '(?=a)' }, examples: [{ pattern: '[' }] }))
    ).toBe(true)
  })
})

describe('what is not a rule', () => {
  it('a plain schema, with a chain $id, passes', () => {
    expect(
      passes(doc({ $id: ROOT, title: 't', description: 'd', properties: { a: { type: 'string', pattern: '^a' } } }))
    ).toBe(true)
  })

  it('no object, no schema', () => {
    expect(brokenRule(true)).not.toBeNull()
    expect(brokenRule([])).not.toBeNull()
  })
})
