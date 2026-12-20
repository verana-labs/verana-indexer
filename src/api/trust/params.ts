import { badRequest, enumParser, type Params, ParseError, type Parser, param, parseBoolean } from '../framework'

export const TRUST_DATA = ['summary', 'full'] as const
export const TRUST_SECTIONS = ['identity', 'reasons', 'services', 'evidence'] as const
export type TrustSection = (typeof TRUST_SECTIONS)[number]

export const MAX_SERVICE_TYPES = 16
export const MIN_QUERY = 2
export const MAX_QUERY = 64

const fail = (message: string): never => {
  throw new ParseError(message)
}

export const sectionsParser: Parser<TrustSection[]> = (raw) => {
  if (raw === '') return fail('must not be empty')
  const out: TrustSection[] = []
  for (const part of raw.split(',')) {
    if (!(TRUST_SECTIONS as readonly string[]).includes(part)) return fail(`has an unknown section "${part}"`)
    if (out.includes(part as TrustSection)) return fail(`repeats the section "${part}"`)
    out.push(part as TrustSection)
  }
  return out
}

export const serviceTypesParser: Parser<string[]> = (raw) => {
  if (raw === '') return fail('must not be empty')
  const parts = raw.split(',')
  if (parts.length > MAX_SERVICE_TYPES) return fail(`must have at most ${MAX_SERVICE_TYPES} types`)
  for (const p of parts) {
    if (p === '') return fail('must not have an empty type')
    if (/\p{Cc}/u.test(p)) return fail('must not hold control characters')
  }
  return [...new Set(parts)]
}

// `q`: 2 to 64 Unicode code points
const search: Parser<string> = (raw) => {
  const n = [...raw].length
  if (n < MIN_QUERY || n > MAX_QUERY) return fail(`must have ${MIN_QUERY} to ${MAX_QUERY} characters`)
  return raw
}

export const trustDataParam = param('trust_data', enumParser(TRUST_DATA))

// trust_data, trust_sections and trust_service_types
export const trustParams = [
  trustDataParam,
  param('trust_sections', sectionsParser),
  param('trust_service_types', serviceTypesParser),
]

// trust_data alone, where the sections are not accepted
export const trustDataOnly = [trustDataParam]

export const filterParams = [param('q', search), param('trusted', parseBoolean)]

// The rules between the trust parameters, for the `requires` of a route that takes all three
export const trustRequires: Record<string, string[]> = {
  trust_sections: ['trust_data'],
  trust_service_types: ['trust_sections'],
}

export interface TrustRequest {
  // `trust_data=full`: the credential results too
  full: boolean
  sections: ReadonlySet<TrustSection>
  // `trust_service_types`: narrows `services`, never `presentations`
  serviceTypes: readonly string[] | null
  // claims in the `reasons` credentials
  claims?: boolean
}

// The enrichment a request asks for; null when it asks for none. 400 for a combination that is not allowed.
export function trustRequestOf(p: Params): TrustRequest | null {
  if (p.trust_data === undefined) {
    if (p.trust_sections !== undefined) throw badRequest('parameter trust_sections needs trust_data')
    if (p.trust_service_types !== undefined) throw badRequest('parameter trust_service_types needs trust_data')
    return null
  }
  const list = (p.trust_sections as TrustSection[] | undefined) ?? []
  const types = (p.trust_service_types as string[] | undefined) ?? null
  if (types !== null && !list.includes('services'))
    throw badRequest('parameter trust_service_types needs the services section of trust_sections')
  return { full: p.trust_data === 'full', sections: new Set(list), serviceTypes: types }
}
