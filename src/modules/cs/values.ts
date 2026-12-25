import { fieldOf } from '../../core/encode'
import { parseJsonObject } from '../../core/encode/jcs'
import type { Fields } from '../../core/types'
import { durationSeconds } from '../_values'
import { type CsEnumField, enumName, pricingAssetType } from './enums'
import { ecsKindOf, jsonSchemaDigestSri, titleAndDescription } from './json_schema'

export const PERIOD_FIELDS = [
  'issuer_grantor_accreditation_validity_period',
  'verifier_grantor_accreditation_validity_period',
  'issuer_accreditation_validity_period',
  'verifier_accreditation_validity_period',
  'holder_accreditation_validity_period',
] as const

const ENUM_FIELDS: CsEnumField[] = [
  'issuer_onboarding_mode',
  'verifier_onboarding_mode',
  'holder_onboarding_mode',
  'subject_kind',
  'presentation_mode',
  'credential_format',
  'credential_anchoring',
]

// An OptionalUInt32 (`{value}`), a bare number, or unset: 0
export function optionalUint32(value: unknown): number {
  if (value === null || value === undefined) return 0
  if (typeof value === 'object') return Number((value as { value?: unknown }).value ?? 0)
  return Number(value)
}

// The values the node derives from `json_schema` once: the `$id`, `title`, `description`, digest and ECS kind
export function computedOnce(jsonSchema: string): Fields {
  const id = parseJsonObject(jsonSchema).get('$id')
  if (typeof id !== 'string') throw new Error('json schema has no $id string')
  const { title, description } = titleAndDescription(jsonSchema)
  const digest = jsonSchemaDigestSri(jsonSchema)
  return {
    json_schema_id: id,
    title,
    description,
    json_schema_digest_sri: digest,
    ecs_kind: ecsKindOf(digest),
  }
}

const strings = (value: unknown): string[] => (Array.isArray(value) ? value.map((v) => String(v)) : [])

// Stored fields a `MsgCreateCredentialSchema` gives; `anchoring` is the event's value when the node defaulted it
export function fieldsOfMessage(value: unknown, anchoring: string | undefined): Fields {
  const f = (name: string): unknown => fieldOf(value, name)
  const fields: Fields = {
    ecosystem_id: BigInt(String(f('ecosystem_id'))),
    verifier_credential_schema_ids: strings(f('verifier_credential_schema_ids')),
    presentation_validity_period: durationSeconds(f('presentation_validity_period')),
    pricing_asset_type: pricingAssetType(f('pricing_asset_type')),
    pricing_asset: String(f('pricing_asset') ?? ''),
    digest_algorithm: String(f('digest_algorithm') ?? ''),
  }
  for (const name of PERIOD_FIELDS) fields[name] = optionalUint32(f(name))
  for (const name of ENUM_FIELDS) {
    fields[name] = name === 'credential_anchoring' && anchoring !== undefined ? anchoring : enumName(name, f(name) ?? 0)
  }
  return fields
}

// Stored fields of a genesis `credential_schemas[]` entry, `json_schema` aside
export function fieldsOfExport(e: Record<string, unknown>): Fields {
  const fields: Fields = {
    ecosystem_id: BigInt(String(e.ecosystem_id)),
    archived: e.archived === true,
    verifier_credential_schema_ids: strings(e.verifier_credential_schema_ids),
    root_accreditation_ids: strings(e.root_accreditation_ids),
    presentation_validity_period: durationSeconds(e.presentation_validity_period),
    pricing_asset_type: pricingAssetType(e.pricing_asset_type),
    pricing_asset: String(e.pricing_asset ?? ''),
    digest_algorithm: String(e.digest_algorithm ?? ''),
  }
  for (const name of PERIOD_FIELDS) fields[name] = optionalUint32(e[name])
  for (const name of ENUM_FIELDS) fields[name] = enumName(name, e[name])
  return fields
}
