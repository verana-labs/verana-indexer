// The credential against the `json_schema` of its CredentialSchema entry (check 3, TR-3).
//
// JSON Schema 2020-12 only ([TR-3]): a `$schema` other than exactly the 2020-12 one, or none, validates no credential.
// `format` is an annotation, `dependencies` asserts nothing, numbers are doubles. Nothing is fetched. The other ways a
// schema validates nothing are the rules of schema_structure.ts. `pattern` and the keys of `patternProperties` run on a
// linear-time engine and are within the limit of [TR-3] or the schema validates nothing.
import { createHash } from 'node:crypto'
import type { Options, ValidateFunction } from 'ajv'
import Ajv2020 from 'ajv/dist/2020'
import equal from 'ajv/dist/runtime/equal'
import { LinearRegExp } from './linear_regexp'
import { brokenRule, documentOf } from './schema_structure'
import { rfc3986Resolver } from './uri_reference'

// the library types it as a namespace
const equalValues = equal as unknown as (a: unknown, b: unknown) => boolean

export type Conformance = { ok: true } | { ok: false }

const META_ID = 'https://json-schema.org/draft/2020-12/schema'

// Whether the `$schema` of the schema is exactly the 2020-12 one; the spec allows no default for an absent one
export function declares2020(schema: unknown): boolean {
  if (typeof schema !== 'object' || schema === null || Array.isArray(schema)) return false
  const uri = (schema as Record<string, unknown>).$schema
  return uri === META_ID
}

// ---- validators -------------------------------------------------------------------------------------------------

const MAX_VALIDATORS = 512
const MAX_RESULTS = 4096

const cache = new Map<string, ValidateFunction | null>()
// the result depends on the schema and the credential only: key is the digest of the first and the identity of the second
const results = new Map<string, boolean>()
export const conformanceStats = { compiled: 0, hits: 0 }

const options: Options = {
  strict: false,
  validateFormats: false,
  logger: false,
  allErrors: false,
  uriResolver: rfc3986Resolver as unknown as Options['uriResolver'],
  code: {
    regExp: Object.assign((pattern: string, flags: string) => new LinearRegExp(pattern, flags), {
      code: 'new LinearRegExp',
    }),
  },
}

// The text of a JSON value, equal for two values exactly when JSON Schema equality holds: key order is free, numbers are
// doubles, arrays are ordered
function canonical(value: unknown): string {
  if (value === null) return 'null'
  switch (typeof value) {
    case 'string':
      return JSON.stringify(value)
    case 'boolean':
      return String(value)
    case 'number':
      if (!Number.isFinite(value)) throw new TypeError('not JSON')
      return String(value)
    case 'object': {
      if (Array.isArray(value)) return `[${value.map(canonical).join(',')}]`
      const members = value as Record<string, unknown>
      return `{${Object.keys(members)
        .sort()
        .map((k) => `${JSON.stringify(k)}:${canonical(members[k])}`)
        .join(',')}}`
    }
    default:
      throw new TypeError('not JSON')
  }
}

// No two items are equal; a value that has no canonical text is compared pairwise
function distinct(items: unknown[]): boolean {
  try {
    return new Set(items.map(canonical)).size === items.length
  } catch (e) {
    if (!(e instanceof TypeError || e instanceof RangeError)) throw e
  }
  for (let i = 1; i < items.length; i++) {
    for (let j = 0; j < i; j++) if (equalValues(items[i], items[j])) return false
  }
  return true
}

function validator(): Ajv2020 {
  const ajv = new Ajv2020(options)
  ajv.removeKeyword('dependencies')
  // an integer divisor is tested on doubles, as JCS reads numbers; a non-integer one fails check 3 before this
  ajv.removeKeyword('multipleOf')
  ajv.addKeyword({
    keyword: 'multipleOf',
    type: 'number',
    schemaType: 'number',
    validate: (divisor: number, value: number) => value % divisor === 0,
  })
  // the library compares every pair of items
  ajv.removeKeyword('uniqueItems')
  ajv.addKeyword({
    keyword: 'uniqueItems',
    type: 'array',
    schemaType: 'boolean',
    validate: (enabled: boolean, items: unknown[]) => !enabled || distinct(items),
  })
  return ajv
}

// Members the library gives a meaning although 2020-12 defines none
const OUTSIDE_2020 = ['nullable', 'id', '$async']

// A copy without those members in the subschemas 2020-12 defines; property names and the values of `const`, `enum`,
// `default` and `examples` are not subschemas
function withoutOutsideKeywords(schema: Record<string, unknown>): Record<string, unknown> {
  const copy = JSON.parse(JSON.stringify(schema)) as Record<string, unknown>
  for (const node of documentOf(copy)?.at.values() ?? []) for (const keyword of OUTSIDE_2020) delete node[keyword]
  return copy
}

function compile(schema: Record<string, unknown>): ValidateFunction | null {
  try {
    if (brokenRule(schema) !== null) return null
    return validator().compile(withoutOutsideKeywords(schema))
  } catch {
    return null
  }
}

const digestOf = (text: string): string => createHash('sha256').update(text).digest('hex')

function validatorOf(key: string, schema: unknown): ValidateFunction | null {
  if (!declares2020(schema)) return null
  if (cache.has(key)) {
    conformanceStats.hits++
    const held = cache.get(key) as ValidateFunction | null
    cache.delete(key)
    cache.set(key, held)
    return held
  }
  const validate = compile(schema as Record<string, unknown>)
  conformanceStats.compiled++
  cache.set(key, validate)
  if (cache.size > MAX_VALIDATORS) cache.delete(cache.keys().next().value as string)
  return validate
}

export function clearConformanceCache(): void {
  cache.clear()
  results.clear()
  conformanceStats.compiled = 0
  conformanceStats.hits = 0
}

// `schema` is the stored `json_schema` (its text, or the parsed value); `credential` the stored credential document;
// `identity` the digest of the credential that the caller holds, which keeps the result for the next call
export function conforms(schema: string | object, credential: unknown, identity?: string): Conformance {
  const text = typeof schema === 'string' ? schema : JSON.stringify(schema)
  const key = digestOf(text)
  const resultKey = identity === undefined ? null : `${key}:${identity}`
  const held = resultKey === null ? undefined : results.get(resultKey)
  if (held !== undefined) return { ok: held }
  const verdict = check(key, text, schema, credential)
  if (resultKey !== null) {
    results.set(resultKey, verdict.ok)
    if (results.size > MAX_RESULTS) results.delete(results.keys().next().value as string)
  }
  return verdict
}

function check(key: string, text: string, schema: string | object, credential: unknown): Conformance {
  let parsed: unknown
  if (typeof schema === 'string') {
    try {
      parsed = JSON.parse(text)
    } catch {
      return { ok: false }
    }
  } else parsed = schema
  try {
    const validate = validatorOf(key, parsed)
    return validate !== null && validate(credential) === true ? { ok: true } : { ok: false }
  } catch {
    // a schema too deep to read validates nothing
    return { ok: false }
  }
}
