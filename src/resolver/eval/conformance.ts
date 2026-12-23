// The credential against the `json_schema` of its CredentialSchema entry (check 3, TR-3).
//
// JSON Schema 2020-12 only ([TR-3]): a `$schema` other than exactly the 2020-12 one, or none, validates no credential.
// `format` is an annotation, `dependencies` asserts nothing, numbers are doubles. Nothing is fetched. The other ways a
// schema validates nothing are the rules of schema_structure.ts. `pattern` and the keys of `patternProperties` run on a
// linear-time engine and are within the limit of [TR-3] or the schema validates nothing.
import { createHash } from 'node:crypto'
import type { Options, ValidateFunction } from 'ajv'
import Ajv2020 from 'ajv/dist/2020'
import { LinearRegExp } from './linear_regexp'
import { brokenRule } from './schema_structure'
import { rfc3986Resolver } from './uri_reference'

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

const cache = new Map<string, ValidateFunction | null>()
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
  return ajv
}

function compile(schema: Record<string, unknown>): ValidateFunction | null {
  try {
    if (brokenRule(schema) !== null) return null
    return validator().compile(schema)
  } catch {
    return null
  }
}

function validatorOf(text: string, schema: unknown): ValidateFunction | null {
  if (!declares2020(schema)) return null
  const key = createHash('sha256').update(text).digest('hex')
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
  conformanceStats.compiled = 0
  conformanceStats.hits = 0
}

// `schema` is the stored `json_schema` (its text, or the parsed value); `credential` the stored credential document
export function conforms(schema: string | object, credential: unknown): Conformance {
  let text: string
  let parsed: unknown
  if (typeof schema === 'string') {
    text = schema
    try {
      parsed = JSON.parse(schema)
    } catch {
      return { ok: false }
    }
  } else {
    parsed = schema
    text = JSON.stringify(schema)
  }
  try {
    const validate = validatorOf(text, parsed)
    return validate !== null && validate(credential) === true ? { ok: true } : { ok: false }
  } catch {
    // a schema too deep to read validates nothing
    return { ok: false }
  }
}
