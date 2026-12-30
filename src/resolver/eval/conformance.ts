// The credential against the `json_schema` of its CredentialSchema entry (check 3, TR-3).
//
// JSON Schema 2020-12 only ([TR-3]): a `$schema` other than exactly the 2020-12 one, or none, validates no credential.
// `format` is an annotation, `dependencies` asserts nothing, numbers are doubles. Nothing is fetched. The other ways a
// schema validates nothing are the rules of schema_structure.ts. `pattern` and the keys of `patternProperties` run on a
// linear-time engine and are within the limit of [TR-3] or the schema validates nothing.
import { createHash } from 'node:crypto'
import Ajv2020 from 'ajv/dist/2020'
import { evaluatorOf } from './schema_evaluator'
import { brokenRule } from './schema_structure'

// `undecided`: the call stack or the memory was full, and a later check can have more room
export type Conformance = { ok: boolean; undecided?: true }

const DRAFT = 'https://json-schema.org/draft/2020-12/'
const META_ID = `${DRAFT}schema`

// Whether the `$schema` of the schema is exactly the 2020-12 one; the spec allows no default for an absent one
function declares2020(schema: unknown): schema is Record<string, unknown> {
  return (
    typeof schema === 'object' &&
    schema !== null &&
    !Array.isArray(schema) &&
    (schema as Record<string, unknown>).$schema === META_ID
  )
}

// ---- validators -------------------------------------------------------------------------------------------------

type Validate = (value: unknown) => boolean

const MAX_VALIDATORS = 512
// what a validator takes grows with the text of its schema
const MAX_SCHEMA_TEXT = 256 * 1024

const cache = new Map<string, { validate: Validate | null; size: number }>()
let cachedText = 0
export const conformanceStats = { compiled: 0, hits: 0 }

const VOCABULARIES = ['core', 'applicator', 'unevaluated', 'validation', 'meta-data', 'format-annotation', 'content']

// The 2020-12 meta-schema and its vocabularies, which the library holds, as one schema
function metaSchema(): Record<string, unknown> {
  const library = new Ajv2020({ validateFormats: false })
  const inOne = (node: unknown, self: string): unknown => {
    if (Array.isArray(node)) return node.map((item) => inOne(item, self))
    if (typeof node !== 'object' || node === null) return node
    return Object.fromEntries(
      Object.entries(node).flatMap(([key, value]) => {
        if (typeof value !== 'string') return [[key, inOne(value, self)]]
        if (key === '$dynamicRef') return [['$ref', '#']]
        if (key === '$ref') return [[key, value.startsWith('#') ? self + value.slice(1) : inDefs(value)]]
        return key === '$id' || key === '$dynamicAnchor' ? [] : [[key, value]]
      })
    )
  }
  const inDefs = (reference: string): string => `#/$defs/${reference.replace('meta/', '').replace('#', '')}`
  const read = (id: string, self: string) => inOne(library.getSchema(id)?.schema, self) as Record<string, unknown>
  const vocabularies = VOCABULARIES.map((name) => [name, read(`${DRAFT}meta/${name}`, inDefs(name))])
  return { ...read(META_ID, '#'), $defs: Object.fromEntries(vocabularies) }
}

const isSchema = evaluatorOf(metaSchema())

function compile(schema: Record<string, unknown>): Validate | null {
  return brokenRule(schema) === null && isSchema(schema) ? evaluatorOf(schema) : null
}

const digestOf = (text: string): string => createHash('sha256').update(text).digest('hex')

function validatorOf(key: string, schema: unknown, size: number): Validate | null {
  if (!declares2020(schema)) return null
  const held = cache.get(key)
  if (held !== undefined) {
    conformanceStats.hits++
    cache.delete(key)
    cache.set(key, held)
    return held.validate
  }
  const validate = compile(schema)
  conformanceStats.compiled++
  cache.set(key, { validate, size })
  cachedText += size
  for (const [oldest, { size: freed }] of cache) {
    if (oldest === key || (cache.size <= MAX_VALIDATORS && cachedText <= MAX_SCHEMA_TEXT)) break
    cache.delete(oldest)
    cachedText -= freed
  }
  return validate
}

export function clearConformanceCache(): void {
  cache.clear()
  cachedText = 0
  conformanceStats.compiled = 0
  conformanceStats.hits = 0
}

// `schema` is the stored `json_schema` (its text, or the parsed value); `credential` the stored credential document
export function conforms(schema: string | object, credential: unknown): Conformance {
  const text = typeof schema === 'string' ? schema : JSON.stringify(schema)
  try {
    const validate = validatorOf(digestOf(text), parsed(text), text.length)
    return { ok: validate?.(credential) ?? false }
  } catch {
    return { ok: false, undecided: true }
  }
}

function parsed(text: string): unknown {
  try {
    return JSON.parse(text)
  } catch (error) {
    if (error instanceof SyntaxError) return undefined
    throw error
  }
}
