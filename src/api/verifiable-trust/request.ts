import { vtSchemas } from '../../resolver/schemas'
import { badRequest } from '../framework'
import { isId, storedId } from './params'

// The Resolve request body, validated against request.schema.json and with the defaults applied
export interface ResolveBody {
  did: string
  vsId?: string
  credentialClaims: boolean
  evidence: boolean
  presentations: boolean
  services: boolean
  statistics: boolean
  corporation: false | { governanceFramework: boolean }
  accreditations: false | { states: string[]; roles: string[] | null; schemaIds: string[] | null }
  issuerAuthorizations: false | { schemaIds: string[] }
  ecosystems:
    | false
    | {
        includeArchived: boolean
        governanceFramework: boolean
        credentialSchemas: false | { includeArchived: boolean }
      }
}

type Json = Record<string, unknown>

const flag = (v: unknown): boolean => v === true

// A selector given as `true`, an options object or `false`
function options<T>(value: unknown, make: (o: Json) => T): false | T {
  if (value === undefined || value === false) return false
  return make(value === true ? {} : (value as Json))
}

export function parseResolveBody(text: string | null): ResolveBody {
  let value: unknown
  try {
    value = JSON.parse(text ?? '')
  } catch {
    throw badRequest('the body is not valid JSON')
  }
  const validate = vtSchemas().validator('request.schema.json')
  let valid = false
  try {
    valid = validate(value)
  } catch (error) {
    // a value nested beyond what the validator can compare does not conform
    if (!(error instanceof RangeError)) throw error
    validate.errors = null
  }
  if (!valid) {
    const first = validate.errors?.[0]
    throw badRequest(
      `the body does not conform to the request schema: ${first?.instancePath ?? ''} ${first?.message ?? ''}`.trim()
    )
  }
  const b = value as Json
  const list = (o: Json, name: string): string[] | null => (Array.isArray(o[name]) ? (o[name] as string[]) : null)
  // ids of at most 2^64-1; one above the stored range matches nothing
  const ids = (values: string[] | null): string[] | null =>
    values === null
      ? null
      : values.map((v) => {
          if (!isId(v)) throw badRequest('an id must be a decimal number of at most 2^64-1')
          return storedId(v)
        })
  return {
    did: b.did as string,
    ...(typeof b.vsId === 'string' ? { vsId: b.vsId } : {}),
    credentialClaims: flag(b.credentialClaims),
    evidence: flag(b.evidence),
    presentations: flag(b.presentations),
    services: flag(b.services),
    statistics: flag(b.statistics),
    corporation: options(b.corporation, (o) => ({ governanceFramework: flag(o.governanceFramework) })),
    accreditations: options(b.accreditations, (o) => ({
      states: list(o, 'states') ?? ['ACTIVE'],
      roles: list(o, 'roles'),
      schemaIds: ids(list(o, 'schemaIds')),
    })),
    issuerAuthorizations: options(b.issuerAuthorizations, (o) => ({
      schemaIds: ids(o.schemaIds as string[]) as string[],
    })),
    ecosystems: options(b.ecosystems, (o) => ({
      includeArchived: flag(o.includeArchived),
      governanceFramework: flag(o.governanceFramework),
      credentialSchemas: options(o.credentialSchemas, (c) => ({ includeArchived: flag(c.includeArchived) })),
    })),
  }
}
