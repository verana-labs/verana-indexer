import { Buffer } from 'node:buffer'
import { existsSync, readFileSync } from 'node:fs'
import path from 'node:path'
import Ajv, { type ValidateFunction } from 'ajv'
import addFormats from 'ajv-formats'

export const TRQP_SCHEMA_FILES = {
  authorizationRequest: 'trqp_authorization_request.schema.json',
  authorizationResponse: 'trqp_authorization_response.schema.json',
  recognitionRequest: 'trqp_recognition_request.schema.json',
  recognitionResponse: 'trqp_recognition_response.schema.json',
} as const
export type TrqpSchemaName = keyof typeof TRQP_SCHEMA_FILES

export interface TrqpSchemas {
  // the descriptor bytes, as the Profile serves them
  profileBytes: Buffer
  profile: ProfileDescriptor
  validator(name: TrqpSchemaName): ValidateFunction
}

// The parts of the descriptor the evaluation reads; the file is canonical
export interface ProfileDescriptor {
  profile_version: string
  actions: {
    authorization: string[]
    recognition: string[]
    action_role_map: Record<string, string | null>
    action_mode_field: Record<string, string | null>
  }
  resource_grammar: { pattern: string }
  authorization_rules: Record<string, Record<string, string[]>>
  errors: Record<string, string>
}

// Next to the code, or under the working directory when only compiled files are deployed
export const defaultSchemaDir = (
  moduleDir: string | null = typeof __dirname === 'string' ? __dirname : null
): string => {
  const near = moduleDir === null ? null : path.join(moduleDir, 'schemas')
  return near !== null && existsSync(near) ? near : path.join(process.cwd(), 'src', 'trqp', 'schemas')
}

export function loadTrqpSchemas(dir: string = defaultSchemaDir()): TrqpSchemas {
  const ajv = new Ajv({ strict: false, allErrors: true })
  addFormats(ajv)
  const compiled = new Map<TrqpSchemaName, ValidateFunction>()
  for (const [name, file] of Object.entries(TRQP_SCHEMA_FILES))
    compiled.set(name as TrqpSchemaName, ajv.compile(JSON.parse(readFileSync(path.join(dir, file), 'utf8'))))
  const profileBytes = readFileSync(path.join(dir, 'profile.json'))
  return {
    profileBytes,
    profile: JSON.parse(profileBytes.toString('utf8')) as ProfileDescriptor,
    validator(name) {
      return compiled.get(name) as ValidateFunction
    },
  }
}

let cached: TrqpSchemas | undefined
export const trqpSchemas = (): TrqpSchemas => {
  cached ??= loadTrqpSchemas()
  return cached
}
