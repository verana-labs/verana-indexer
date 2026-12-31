import { readFileSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { JsonError } from '../../../../src/core/encode/jcs'
import {
  ECS_DIGESTS,
  ECS_KINDS,
  ecsKindOf,
  genesisJsonSchema,
  jsonSchemaDigestSri,
  schemaRef,
  titleAndDescription,
} from '../../../../src/modules/cs/json_schema'

const fixtures = path.join(__dirname, '..', '..', '..', 'fixtures', 'm3a')
const vectors = JSON.parse(readFileSync(path.join(fixtures, 'jcs_vectors.json'), 'utf8')) as {
  accepted: { chain_id: string; id: number; input: string; stored: string }[]
  refused: { input: string; node_error: string }[]
}
const ecsFile = (name: string): string => readFileSync(path.join(fixtures, '..', 'v5', 'ecs', name), 'utf8')

const ECS_FILES: Record<(typeof ECS_KINDS)[number], string> = {
  SERVICE: 'service.json',
  ORGANIZATION: 'org.json',
  PERSONA: 'persona.json',
  USER_AGENT: 'ua.json',
  BADGE: 'badge.json',
}

describe('genesis transform against the node stored strings (A8, S10)', () => {
  test('the recording holds node strings for every create of the m3a run', () => {
    expect(vectors.accepted.length).toBeGreaterThanOrEqual(39)
  })

  test('every message schema, transformed with the chain id and its id, is the string the node stored', () => {
    for (const v of vectors.accepted) {
      expect({ id: v.id, got: genesisJsonSchema(v.input, v.chain_id, v.id) }).toEqual({ id: v.id, got: v.stored })
    }
  })

  test('the transform is idempotent on a stored string and moves the $id to another reference', () => {
    for (const v of vectors.accepted) {
      expect(genesisJsonSchema(v.stored, v.chain_id, v.id)).toBe(v.stored)
      const moved = genesisJsonSchema(v.stored, 'vna-idx5-2', v.id)
      expect(moved).toBe(v.stored.replace(`vpr:verana:${v.chain_id}:cs:`, 'vpr:verana:vna-idx5-2:cs:'))
    }
  })

  test('the forms of the run are there: unicode, escapes, number forms, key order, foreign $id', () => {
    const inputs = vectors.accepted.map((v) => v.input).join('\n')
    for (const needle of ['"$id":"https://example.com', '1e2', '\\u0001', '9007199254740992', '😀'])
      expect(inputs).toContain(needle)
  })

  test('the forms the node refused at the JSON level are refused with its reason', () => {
    expect(vectors.refused.length).toBe(8)
    for (const r of vectors.refused) {
      const reason = r.node_error.replace(/ at byte \d+$/, '')
      expect(() => genesisJsonSchema(r.input, 'c', 1)).toThrow(JsonError)
      expect(() => genesisJsonSchema(r.input, 'c', 1)).toThrow(reason)
    }
  })

  test('a document that is not an object is refused', () => {
    expect(() => genesisJsonSchema('[1]', 'c', 1)).toThrow('json schema must be a JSON object')
  })

  test('the reference is vpr:verana:<vpr id>:cs:<id>', () => {
    expect(schemaRef('vna-test-1', 7)).toBe('vpr:verana:vna-test-1:cs:7')
    expect(JSON.parse(genesisJsonSchema('{"$id":"x","title":"t"}', 'v', 12)).$id).toBe('vpr:verana:v:cs:12')
  })
})

describe('json_schema_digest_sri (S14)', () => {
  test('the $id is removed, so a stored schema and its input digest alike', () => {
    for (const v of vectors.accepted) {
      expect(jsonSchemaDigestSri(v.stored)).toBe(jsonSchemaDigestSri(v.input.includes('"$id"') ? v.stored : v.input))
    }
  })

  test('sha384-<64 base64 characters, no padding>', () => {
    for (const v of vectors.accepted) expect(jsonSchemaDigestSri(v.stored)).toMatch(/^sha384-[A-Za-z0-9+/]{64}$/)
  })

  test('only the top-level $id is removed', () => {
    const a = jsonSchemaDigestSri('{"$id":"a","p":{"$id":"b"}}')
    expect(a).toBe(jsonSchemaDigestSri('{"p":{"$id":"b"}}'))
    expect(a).not.toBe(jsonSchemaDigestSri('{"p":{}}'))
  })
})

describe('essential schemas (S15)', () => {
  test('the five reference digests are those of the VT schema files', () => {
    for (const kind of ECS_KINDS)
      expect({ kind, digest: jsonSchemaDigestSri(ecsFile(ECS_FILES[kind])) }).toEqual({
        kind,
        digest: ECS_DIGESTS[kind],
      })
  })

  test('the digest is the same once the schema is stored with its $id', () => {
    for (const kind of ECS_KINDS) {
      const stored = genesisJsonSchema(ecsFile(ECS_FILES[kind]), 'vna-idx5-1', 5)
      expect(jsonSchemaDigestSri(stored)).toBe(ECS_DIGESTS[kind])
      expect(ecsKindOf(jsonSchemaDigestSri(stored))).toBe(kind)
    }
  })

  test('the Organization schema recorded on the chains before the VT pin is not essential: no digest but the five is', () => {
    const recorded = jsonSchemaDigestSri(readFileSync(path.join(fixtures, 'ecs', 'org.json'), 'utf8'))
    expect(recorded).toBe('sha384-zutvarFnZ75EyRUPBP6TBFQk11WjVy9dxuaK/dD8IhNQMlVsVghBdMAKEzIxrj0L')
    expect(ecsKindOf(recorded)).toBeNull()
    expect(ECS_DIGESTS.ORGANIZATION).not.toBe(recorded)
  })

  test('ecsKindOf is null for any other digest', () => {
    expect(ecsKindOf(jsonSchemaDigestSri('{"title":"x"}'))).toBeNull()
    expect(ecsKindOf('')).toBeNull()
    expect(ECS_KINDS).toEqual(['SERVICE', 'ORGANIZATION', 'PERSONA', 'USER_AGENT', 'BADGE'])
    expect(new Set(Object.values(ECS_DIGESTS)).size).toBe(5)
  })

  test('title and description are the top-level strings', () => {
    expect(titleAndDescription('{"title":"T","description":"D","properties":{"title":"no"}}')).toEqual({
      title: 'T',
      description: 'D',
    })
    expect(() => titleAndDescription('{"title":1,"description":"D"}')).toThrow()
  })
})
