import { readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'
import Ajv2020, { type ErrorObject, type ValidateFunction } from 'ajv/dist/2020'
import addFormats from 'ajv-formats'

// JSON Schemas pinned with the indexer spec (see the SOURCE file next to them)
export const SCHEMA_DIR = path.join(__dirname, '..', 'fixtures', 'v5', 'schemas')
export const SCHEMA_FILES = [
  'vt/changes.schema.json',
  'vt/list-changes.schema.json',
  'vt/list-indexed-dids.schema.json',
  'vt/request.schema.json',
  'vt/response.schema.json',
  'vt/subscribe.schema.json',
] as const
export type SchemaFile = (typeof SCHEMA_FILES)[number]

export interface SchemaSet {
  ajv: Ajv2020
  // validator of a whole file, or of one of its `$defs`
  validator(file: SchemaFile, def?: string): ValidateFunction
  // `trqp/profile.json` is a profile document, not a JSON Schema
  trqpProfile: Record<string, unknown>
}

const readJson = (rel: string): Record<string, unknown> => JSON.parse(readFileSync(path.join(SCHEMA_DIR, rel), 'utf8'))

export function loadSchemas(): SchemaSet {
  // response.schema.json MatchPairing uses `required` in if/then without type or properties there
  const ajv = new Ajv2020({ strict: true, strictTypes: false, strictRequired: false, allErrors: true })
  addFormats(ajv)
  const ids = new Map<string, string>()
  for (const file of SCHEMA_FILES) {
    const schema = readJson(file)
    ajv.addSchema(schema)
    ids.set(file, String(schema.$id))
  }
  return {
    ajv,
    trqpProfile: readJson('trqp/profile.json'),
    validator(file, def) {
      const id = ids.get(file)
      if (!id) throw new Error(`schema ${file} is not loaded`)
      const fn = ajv.getSchema(def ? `${id}#/$defs/${def}` : id)
      if (!fn) throw new Error(`schema ${file}${def ? `#/$defs/${def}` : ''} not found`)
      return fn
    },
  }
}

let cached: SchemaSet | undefined
export const schemas = (): SchemaSet => {
  cached ??= loadSchemas()
  return cached
}

export const formatErrors = (errors: ErrorObject[] | null | undefined): string =>
  (errors ?? []).map((e) => `${e.instancePath || '/'} ${e.message}`).join('; ')

// every file under the schema folder, so a new pinned file cannot be left out of SCHEMA_FILES
export function schemaFilesOnDisk(): string[] {
  const out: string[] = []
  for (const dir of readdirSync(SCHEMA_DIR, { withFileTypes: true })) {
    if (!dir.isDirectory()) continue
    for (const f of readdirSync(path.join(SCHEMA_DIR, dir.name))) out.push(`${dir.name}/${f}`)
  }
  return out.sort()
}
