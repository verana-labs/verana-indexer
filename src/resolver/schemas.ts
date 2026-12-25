import { readFileSync } from 'node:fs'
import path from 'node:path'
import type { SchemaValidateFunction } from 'ajv'
import Ajv2020, { type FuncKeywordDefinition, type ValidateFunction } from 'ajv/dist/2020'
import addFormats from 'ajv-formats'
import { canonicalJson } from '../core/encode'

// The JSON Schemas of the resolver pinned with the indexer spec (see schemas/SOURCE)
export const VT_SCHEMA_FILES = [
  'changes.schema.json',
  'list-changes.schema.json',
  'list-indexed-dids.schema.json',
  'request.schema.json',
  'response.schema.json',
  'subscribe.schema.json',
] as const
export type VtSchemaFile = (typeof VT_SCHEMA_FILES)[number]

export interface VtSchemas {
  // validator of a whole file, or of one of its `$defs`
  validator(file: VtSchemaFile, def?: string): ValidateFunction
}

// `uniqueItems` as Ajv states it, with the same error, but in one pass: Ajv compares every pair of items that are a `$ref`
const unique: SchemaValidateFunction = (schema: boolean, data: unknown[]): boolean => {
  if (!schema) return true
  const last = new Map<string, number>()
  let i = -1
  let j = -1
  data.forEach((item, at) => {
    const key = canonicalJson(item)
    const earlier = last.get(key)
    if (earlier !== undefined) {
      i = at
      j = earlier
    }
    last.set(key, at)
  })
  if (i < 0) return true
  unique.errors = [
    {
      keyword: 'uniqueItems',
      message: `must NOT have duplicate items (items ## ${j} and ${i} are identical)`,
      params: { i, j },
    },
  ]
  return false
}

const uniqueItems: FuncKeywordDefinition = {
  keyword: 'uniqueItems',
  type: 'array',
  schemaType: 'boolean',
  before: 'maxContains',
  errors: true,
  validate: unique,
}

export const defaultSchemaDir = (cwd: string = process.cwd()): string => path.join(cwd, 'schemas', 'v5', 'vt')

export function loadVtSchemas(dir: string = defaultSchemaDir()): VtSchemas {
  // MatchPairing of the pinned schema has `required` under `if`/`then` with no `type` or property, which the two refuse
  const ajv = new Ajv2020({ strict: true, strictTypes: false, strictRequired: false, allErrors: true })
  addFormats(ajv)
  ajv.removeKeyword('uniqueItems')
  ajv.addKeyword(uniqueItems)
  const ids = new Map<VtSchemaFile, string>()
  for (const file of VT_SCHEMA_FILES) {
    const schema = JSON.parse(readFileSync(path.join(dir, file), 'utf8')) as Record<string, unknown>
    ajv.addSchema(schema)
    ids.set(file, String(schema.$id))
  }
  return {
    validator(file, def) {
      const id = ids.get(file)
      if (!id) throw new Error(`schema ${file} is not loaded`)
      const fn = ajv.getSchema(def ? `${id}#/$defs/${def}` : id)
      if (!fn) throw new Error(`schema ${file}${def ? `#/$defs/${def}` : ''} not found`)
      return fn
    },
  }
}

let cached: VtSchemas | undefined
export const vtSchemas = (): VtSchemas => {
  cached ??= loadVtSchemas()
  return cached
}
