import { encoders } from '../../core/encode'
import type { EntityDef, FieldEncoder, RouteHook } from '../../core/types'
import { derived, modifiedField, stored } from '../_fields'
import { ecosystemOfId } from '../ec/entities'

export const CREDENTIAL_SCHEMA_TYPE = 'CREDENTIAL_SCHEMA'

// bigint ids to the decimal strings of `string[]` fields, in stored order
export const idList: FieldEncoder = (value) =>
  value === null || value === undefined ? null : (value as (bigint | number | string)[]).map((v) => String(v))

// The entry of the schema's ecosystem and its owner; the signer is added by the item writer
export const credentialSchemaRoute: RouteHook = (ctx, entry) =>
  ecosystemOfId(ctx, Number(entry.fields.ecosystem_id), entry.validFrom)

// CS-QRY-1/-2 object. `json_schema` lives in the side table `credential_schema_json` (see json_store.ts), not in the
// version rows. The computed-once fields and `archived_at` are derived by the spec and kept as columns, so that a list
// page and its filters need no scan.
export const CREDENTIAL_SCHEMA: EntityDef = {
  type: CREDENTIAL_SCHEMA_TYPE,
  table: 'credential_schema',
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  deletable: false,
  fields: [
    stored('id', 'int8', encoders.int64, { source: 'event schema_id' }),
    stored('ecosystem_id', 'int8', encoders.int64, { source: 'decoded ecosystem_id' }),
    stored('created', 'time', encoders.time('seconds'), { source: 'event now' }),
    stored('archived', 'bool', encoders.bool, { source: 'false; decoded archive on archive_credential_schema' }),
    stored('issuer_grantor_accreditation_validity_period', 'int4', encoders.int32, {
      source: 'decoded value of the OptionalUInt32, 0 when absent; event on update',
    }),
    stored('verifier_grantor_accreditation_validity_period', 'int4', encoders.int32, {
      source: 'decoded value, 0 when absent; event on update',
    }),
    stored('issuer_accreditation_validity_period', 'int4', encoders.int32, {
      source: 'decoded value, 0 when absent; event on update',
    }),
    stored('verifier_accreditation_validity_period', 'int4', encoders.int32, {
      source: 'decoded value, 0 when absent; event on update',
    }),
    stored('holder_accreditation_validity_period', 'int4', encoders.int32, {
      source: 'decoded value, 0 when absent; event on update',
    }),
    stored('issuer_onboarding_mode', 'text', encoders.text, { source: 'decoded number, stored as its name' }),
    stored('verifier_onboarding_mode', 'text', encoders.text, { source: 'decoded number, stored as its name' }),
    stored('verifier_credential_schema_ids', 'int8[]', idList, {
      source: 'decoded ids; event verifier_credential_schema_ids on update, absent is empty',
    }),
    stored('holder_onboarding_mode', 'text', encoders.text, { source: 'decoded number, stored as its name' }),
    stored('subject_kind', 'text', encoders.text, { source: 'decoded number, stored as its name' }),
    stored('presentation_mode', 'text', encoders.text, { source: 'decoded number, stored as its name' }),
    stored('credential_format', 'text', encoders.text, { source: 'decoded number, stored as its name' }),
    stored('credential_anchoring', 'text', encoders.text, {
      source: 'event credential_anchoring when present (defaulted by the node), else the decoded number as its name',
    }),
    stored('presentation_validity_period', 'int8', encoders.duration, {
      source: 'decoded seconds, 0 when absent; event on update',
    }),
    stored('pricing_asset_type', 'text', encoders.text, { source: 'decoded number as COIN or FIAT' }),
    stored('pricing_asset', 'text', encoders.text, { source: 'decoded pricing_asset' }),
    stored('digest_algorithm', 'text', encoders.text, { source: 'decoded digest_algorithm' }),
    stored('root_accreditation_ids', 'int8[]', idList, {
      source:
        '[] at creation; from genesis; create_root_accreditation adds, revoke and expire of an ECOSYSTEM entry remove',
    }),
    stored('json_schema_id', 'text', encoders.text, { source: '$id of the stored json_schema, computed once' }),
    stored('title', 'text', encoders.text, { source: 'top-level title of json_schema, computed once' }),
    stored('description', 'text', encoders.text, { source: 'top-level description of json_schema, computed once' }),
    stored('json_schema_digest_sri', 'text', encoders.text, {
      source: 'sha384 SRI of json_schema without $id, computed once',
    }),
    stored('ecs_kind', 'text', encoders.text, { nullable: true, source: 'ECS kind of the digest, null for any other' }),
    stored('archived_at', 'time', encoders.time('sub'), {
      nullable: true,
      source: 'block time of the archive that set archived; null otherwise and for a genesis schema',
    }),
    stored('creation_fee', 'jsonb', encoders.json, {
      nullable: true,
      source: 'event creation_fee as a Coin; null from genesis',
    }),
    modifiedField(),
    derived('json_schema', 'credential_schema_json, the string the node stored; never changes'),
  ],
  route: credentialSchemaRoute,
}
