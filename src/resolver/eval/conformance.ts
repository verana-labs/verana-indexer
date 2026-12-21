// The credential against the `json_schema` of its CredentialSchema entry (check 3, TR-3). The rule ids TR-2 and TR-3
// follow the indexer spec as it states them (verifiable-trust-spec#94 words them).
//
// JSON Schema 2020-12 only ([TR-3]): a `$schema` that names another version, or none, validates no credential. `format`
// is an annotation. Nothing is fetched: a `$ref` outside the schema fails, and so does a schema that does not compile.
// `pattern` and the keys of `patternProperties` run on a linear-time engine; only a backreference or a lookaround, or
// text that is not an ECMA-262 `u` pattern, fails.
import { createHash } from 'node:crypto'
import type { Options, ValidateFunction } from 'ajv'
import Ajv2020 from 'ajv/dist/2020'
import { LinearRegExp } from './linear_regexp'

export type Conformance = { ok: true } | { ok: false }

const META_ID = 'https://json-schema.org/draft/2020-12/schema'

// `json-schema.org/draft/2020-12/schema`, http or https, trailing `#` optional
const DRAFT_URI = /^https?:\/\/json-schema\.org\/draft\/2020-12\/schema#?$/

// Whether the `$schema` of the schema names 2020-12; the spec allows no default for an absent one
export function declares2020(schema: unknown): boolean {
  if (typeof schema !== 'object' || schema === null || Array.isArray(schema)) return false
  const uri = (schema as Record<string, unknown>).$schema
  return typeof uri === 'string' && DRAFT_URI.test(uri)
}

// A `$ref` outside the schema, wherever it appears (the spec: nothing is fetched)
function holdsOutsideRef(node: unknown): boolean {
  if (Array.isArray(node)) return node.some(holdsOutsideRef)
  if (typeof node !== 'object' || node === null) return false
  for (const [key, value] of Object.entries(node)) {
    if (key === '$ref' && typeof value === 'string' && !value.startsWith('#')) return true
    if (holdsOutsideRef(value)) return true
  }
  return false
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
  code: {
    regExp: Object.assign((pattern: string, flags: string) => new LinearRegExp(pattern, flags), {
      code: 'new LinearRegExp',
    }),
  },
}

function compile(schema: Record<string, unknown>): ValidateFunction | null {
  try {
    if (holdsOutsideRef(schema)) return null
    // the meta-schema is looked up by its own id: spell it the canonical way whatever the http/https/`#` spelling
    return new Ajv2020(options).compile({ ...schema, $schema: META_ID })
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
  const validate = validatorOf(text, parsed)
  return validate !== null && validate(credential) === true ? { ok: true } : { ok: false }
}
