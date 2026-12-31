import { encoders } from '../../core/encode'
import type { EntityDef } from '../../core/types'
import { derived, stored } from '../_fields'
import { asNumber } from '../_values'
import { ecosystemLinks } from '../ec/entities'

export const DIGEST_TYPE = 'DIGEST'

export const DIGEST_SOURCES = ['STORE_DIGEST', 'CREDENTIAL_ISSUANCE', 'GENESIS'] as const
export type DigestSource = (typeof DIGEST_SOURCES)[number]

// No REVOKED reason exists for digests: a revoked entry still ends at `expires`
export const DIGEST_END_REASONS = ['EXPIRED', 'GENESIS_REMOVED'] as const
export type DigestEndReason = (typeof DIGEST_END_REASONS)[number]

// Columns the spec calls indexer-computed, written once with the row and carried by no item
export const DIGEST_HIDDEN = [
  'source',
  'created_height',
  'anchoring_record_id',
  'revoked_height',
  'revoked_tx_hash',
  'revoked_by_corporation_id',
] as const

// The anchoring entry and its owner; the item writer routes by the exchange id of the batch
export const digestRoute: EntityDef['route'] = async (ctx, entry) =>
  ecosystemLinks(ctx, [asNumber(entry.fields.vs_id)], entry.validFrom)

// DI-QRY-1 object. The key is the digest and is reused once an entry has ended: every anchoring after an end is a new
// row, and its entry id is the row id. `schema_id` is null for a notarization.
export const DIGEST: EntityDef = {
  type: DIGEST_TYPE,
  table: 'digest',
  key: { kind: 'composite', parts: ['digest'], reusable: true },
  deletable: true,
  seeded: true,
  hidden: DIGEST_HIDDEN,
  fields: [
    stored('digest', 'text', encoders.text, { source: 'event digest, standard base64; genesis digest' }),
    stored('vs_id', 'int8', encoders.int64, { source: 'event vs_id; the payer entry of an issuance' }),
    stored('schema_id', 'int8', encoders.int64, {
      nullable: true,
      source: 'issuance event schema_id; null for a notarization, genesis "0" is null',
    }),
    stored('created', 'time', encoders.time('seconds'), { source: 'event now; genesis created' }),
    stored('revoked', 'time', encoders.time('seconds'), { nullable: true, source: 'revoke_digest now' }),
    stored('expires', 'time', encoders.time('seconds'), {
      nullable: true,
      source: 'store_digest expires, issuance credential_valid_until, genesis expires',
    }),
    stored('revoked_accreditation_id', 'int8', encoders.int64, {
      nullable: true,
      source: 'revoke_digest accreditation_id',
    }),
    stored('source', 'text', encoders.text, { source: 'STORE_DIGEST, CREDENTIAL_ISSUANCE or GENESIS' }),
    stored('created_height', 'int8', encoders.int64, { source: 'block of the creation; initial height at genesis' }),
    stored('anchoring_record_id', 'int8', encoders.int64, {
      nullable: true,
      source: 'exchange record row id of the issuance that created the row',
    }),
    stored('revoked_height', 'int8', encoders.int64, {
      nullable: true,
      source: 'block of revoke_digest; initial height when seeded revoked',
    }),
    stored('revoked_tx_hash', 'text', encoders.text, {
      nullable: true,
      source: 'transaction of revoke_digest; null when seeded',
    }),
    stored('revoked_by_corporation_id', 'int8', encoders.int64, {
      nullable: true,
      source: 'corporation of the msg corporation of revoke_digest',
    }),
    stored('creation_fee', 'jsonb', encoders.json, {
      nullable: true,
      source: 'store_digest creation_fee; null for an issuance or genesis row',
    }),
    derived('id', 'entry id of the row'),
    derived('vid', 'vid of vs_id at the response block'),
    derived('corporation_id', 'owner of vs_id'),
    derived('ecosystem_id', 'ecosystem of schema_id; null for a notarization'),
  ],
  route: digestRoute,
}
