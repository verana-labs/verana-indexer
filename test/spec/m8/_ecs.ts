// The five essential schemas of the VT spec (the fixtures of the pin) with credentials that conform and credentials
// that do not
import type { EcsKind } from '../m3a/_jcs'
import { digestSri, ECS_DIGESTS, ecsText } from '../m3a/_jcs'
import type { State } from './_contract'
import { cr, sch, vtj } from './_world'

export const KINDS: EcsKind[] = ['SERVICE', 'ORGANIZATION', 'PERSONA', 'USER_AGENT', 'BADGE']

const SRI = 'sha384-AAAA'

const GOOD: Record<EcsKind, Record<string, unknown>> = {
  SERVICE: {
    name: 'Alpha Service',
    type: 'API',
    description: 'A service',
    logoUri: 'https://a.test/logo.png',
    logoDigestSri: SRI,
    minimumAgeRequired: 0,
    termsAndConditionsUri: 'https://a.test/terms',
    termsAndConditionsDigestSri: SRI,
    privacyPolicyUri: 'https://a.test/privacy',
    privacyPolicyDigestSri: SRI,
  },
  ORGANIZATION: {
    legalName: 'Alpha Org Ltd',
    logoUri: 'https://a.test/logo.png',
    logoDigestSri: SRI,
    registrationAuthorityId: 'RA000001',
    registrationAuthorityEntityId: '12345',
    legalJurisdiction: 'GB',
    legalAddress: { firstAddressLine: '1 High Street', city: 'London', country: 'GB' },
    evidenceBasis: 'VERIFIED_AGAINST_SOURCE',
  },
  PERSONA: { name: 'Pat Persona', controllerCountryCode: 'GB' },
  USER_AGENT: { version: '1.0.0' },
  BADGE: { badgeNumber: 'B-1', name: 'Pat Badge' },
}

// A member the schema requires, removed
const MISSING: Record<EcsKind, string> = {
  SERVICE: 'privacyPolicyDigestSri',
  ORGANIZATION: 'evidenceBasis',
  PERSONA: 'controllerCountryCode',
  USER_AGENT: 'version',
  BADGE: 'badgeNumber',
}

// credentialSubject.id is set by the credential itself
export const goodClaims = (kind: EcsKind): Record<string, unknown> => ({ ...GOOD[kind] })

export function badClaims(kind: EcsKind): Record<string, unknown> {
  const claims = goodClaims(kind)
  delete claims[MISSING[kind]]
  return claims
}

export const schemaText = (kind: EcsKind): string => ecsText(kind)

// The schema `id` of a world becomes the essential schema of `kind`, its record carrying the digest of the file
export function useEcs(s: State, id: string, kind: EcsKind): void {
  const x = sch(s, id)
  x.jsonSchema = ecsText(kind)
  x.jsonSchemaDigestSri = ECS_DIGESTS[kind]
  x.ecsKind = kind
  vtj(s, id).digestSri = ECS_DIGESTS[kind]
}

export function setClaims(s: State, key: string, claims: Record<string, unknown>): void {
  const c = cr(s, key)
  c.claims = claims
  c.document = undefined
}

export { digestSri }
