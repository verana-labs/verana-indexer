import { readdirSync } from 'node:fs'
import type { ErrorObject, ValidateFunction } from 'ajv/dist/2020'
import { defaultSchemaDir, VT_SCHEMA_FILES, type VtSchemaFile, vtSchemas } from '../../src/resolver/schemas'
import { trqpSchemas } from '../../src/trqp/schemas'

// The pinned JSON schemas, read through the loader of the resolver
export const SCHEMA_FILES = VT_SCHEMA_FILES.map((f) => `vt/${f}`) as `vt/${VtSchemaFile}`[]
export type SchemaFile = (typeof SCHEMA_FILES)[number]

export interface SchemaSet {
  // validator of a whole file, or of one of its `$defs`
  validator(file: SchemaFile, def?: string): ValidateFunction
  // `trqp/profile.json` is a profile document, not a JSON Schema
  trqpProfile: Record<string, unknown>
}

export function loadSchemas(): SchemaSet {
  const vt = vtSchemas()
  return {
    trqpProfile: trqpSchemas().profile as unknown as Record<string, unknown>,
    validator: (file, def) => vt.validator(file.replace(/^vt\//, '') as VtSchemaFile, def),
  }
}

export const schemas = (): SchemaSet => loadSchemas()

export const formatErrors = (errors: ErrorObject[] | null | undefined): string =>
  (errors ?? []).map((e) => `${e.instancePath || '/'} ${e.message}`).join('; ')

// every vendored vt file, so a new pinned file cannot be left out of SCHEMA_FILES
export const schemaFilesOnDisk = (): string[] =>
  readdirSync(defaultSchemaDir())
    .map((f) => `vt/${f}`)
    .sort()
