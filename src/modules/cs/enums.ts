// Enum values of x/cs by number: the node sends numbers in messages, the indexer stores and serves the names

export const ISSUER_ONBOARDING_MODES = [
  'ISSUER_ONBOARDING_MODE_UNSPECIFIED',
  'ISSUER_ONBOARDING_MODE_OPEN',
  'ISSUER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS',
  'ISSUER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS',
] as const

export const VERIFIER_ONBOARDING_MODES = [
  'VERIFIER_ONBOARDING_MODE_UNSPECIFIED',
  'VERIFIER_ONBOARDING_MODE_OPEN',
  'VERIFIER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS',
  'VERIFIER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS',
  'VERIFIER_ONBOARDING_MODE_CREDENTIAL',
] as const

export const HOLDER_ONBOARDING_MODES = [
  'HOLDER_ONBOARDING_MODE_UNSPECIFIED',
  'HOLDER_ONBOARDING_MODE_ISSUER_ONBOARDING_PROCESS',
  'HOLDER_ONBOARDING_MODE_NO_ONBOARDING_PROCESS',
] as const

export const SUBJECT_KINDS = ['SUBJECT_KIND_UNSPECIFIED', 'SUBJECT_KIND_SERVICE', 'SUBJECT_KIND_PERSON'] as const

export const PRESENTATION_MODES = [
  'PRESENTATION_MODE_UNSPECIFIED',
  'PRESENTATION_MODE_PUBLIC',
  'PRESENTATION_MODE_ON_REQUEST',
  'PRESENTATION_MODE_ON_APPROVAL',
] as const

export const CREDENTIAL_FORMATS = [
  'CREDENTIAL_FORMAT_UNSPECIFIED',
  'CREDENTIAL_FORMAT_W3C_JSONLD',
  'CREDENTIAL_FORMAT_ANONCREDS',
  'CREDENTIAL_FORMAT_SD_JWT',
  'CREDENTIAL_FORMAT_MDOC',
] as const

export const CREDENTIAL_ANCHORINGS = [
  'CREDENTIAL_ANCHORING_UNSPECIFIED',
  'CREDENTIAL_ANCHORING_NO_DIGEST',
  'CREDENTIAL_ANCHORING_DIGEST',
  'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST',
] as const

// 1 is reserved; the names are served without a prefix. The same enum types the assets of x/xr.
export const PRICING_ASSET_TYPES: Record<number, string> = { 2: 'COIN', 3: 'FIAT' }

// The enum filters of Credential Schema lists and the table of each, by field name
export const CS_ENUMS = {
  issuer_onboarding_mode: ISSUER_ONBOARDING_MODES,
  verifier_onboarding_mode: VERIFIER_ONBOARDING_MODES,
  holder_onboarding_mode: HOLDER_ONBOARDING_MODES,
  subject_kind: SUBJECT_KINDS,
  presentation_mode: PRESENTATION_MODES,
  credential_format: CREDENTIAL_FORMATS,
  credential_anchoring: CREDENTIAL_ANCHORINGS,
} as const

export type CsEnumField = keyof typeof CS_ENUMS

// Name of an enum value sent as a number (or as the name itself); throws on a value the node never sends
export function enumName(field: CsEnumField, value: unknown): string {
  const names: readonly string[] = CS_ENUMS[field]
  if (typeof value === 'string' && names.includes(value)) return value
  const name = names[Number(value)]
  if (name === undefined || Number.isNaN(Number(value)))
    throw new RangeError(`${field}: unknown value ${String(value)}`)
  return name
}

export function pricingAssetType(value: unknown): 'COIN' | 'FIAT' {
  const name = typeof value === 'string' ? value : PRICING_ASSET_TYPES[Number(value)]
  if (name !== 'COIN' && name !== 'FIAT') throw new RangeError(`pricing_asset_type: unknown value ${String(value)}`)
  return name
}
