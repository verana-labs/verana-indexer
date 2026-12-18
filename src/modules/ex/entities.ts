import { emptyToNull, encoders } from '../../core/encode'
import type { BlockCtx, EntityDef, Fields, RouteHook } from '../../core/types'
import { derived, stored } from '../_fields'
import { unique } from '../_values'
import { ecosystemLinks } from '../ec/entities'

export const EXCHANGE_RECORD_TYPE = 'EXCHANGE_RECORD'

export const EXCHANGE_KINDS = ['ISSUANCE', 'PRESENTATION'] as const
export type ExchangeKind = (typeof EXCHANGE_KINDS)[number]

// Columns the spec calls indexer-computed or optional, written once with the row and carried by no item
export const EXCHANGE_HIDDEN = [
  'ecosystem_id',
  'presentation_valid_until',
  'payer_vs_id',
  'corporation_id',
  'issuer_entry_id',
  'verifier_entry_id',
  'vua_issuer_entry_id',
  'party_vs_ids',
  'party_corporation_ids',
  'stored_digest',
  'duplicate',
  'digest_entry_id',
  'settlement',
] as const

const idList = (v: unknown): number[] => (Array.isArray(v) ? v.map(Number) : [])

// The entries of the four roles and their owners; the exchange id of the record routes every item of its batch
export const exchangeRecordRoute: RouteHook = async (ctx: BlockCtx, entry) => {
  const links = await ecosystemLinks(ctx, idList(entry.fields.party_vs_ids), entry.validFrom)
  return { ...links, exchangeId: emptyToNull(entry.fields.exchange_id) }
}

// The parties of a record: payer, issuer, verifier and VUA issuer entries, each once, ascending
export const partyEntries = (fields: Fields): number[] =>
  unique(
    [fields.payer_vs_id, fields.issuer_entry_id, fields.verifier_entry_id, fields.vua_issuer_entry_id].map((v) =>
      v === null || v === undefined ? null : Number(v)
    )
  )

// EX-QRY-1/-2 object: one row per `credential_issuance` or `credential_presentation` event, never deleted or changed.
// Several rows may share an `exchange_id`; the ids the event omits are null.
export const EXCHANGE_RECORD: EntityDef = {
  type: EXCHANGE_RECORD_TYPE,
  table: 'exchange_record',
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  deletable: false,
  hidden: EXCHANGE_HIDDEN,
  fields: [
    stored('kind', 'text', encoders.text, {
      source: 'ISSUANCE for credential_issuance, PRESENTATION for credential_presentation',
    }),
    stored('exchange_id', 'text', encoders.text, {
      nullable: true,
      source: 'event exchange_id as emitted; null when empty',
    }),
    stored('tx_hash', 'text', encoders.text, { source: 'transaction of the event, upper-case hex' }),
    stored('height', 'int8', encoders.int64, { source: 'block of the event' }),
    stored('time', 'int8', encoders.time('seconds'), { column: 'time_ns', source: 'event now' }),
    stored('msg_index', 'int4', encoders.int32, { source: 'message index of the batch' }),
    stored('schema_id', 'int8', encoders.int64, { source: 'event schema_id' }),
    stored('issuer_accreditation_id', 'int8', encoders.int64, {
      nullable: true,
      source: 'event issuer_accreditation_id; null when omitted',
    }),
    stored('issuer_vs_id', 'int8', encoders.int64, { nullable: true, source: 'event issuer_vs_id; null when omitted' }),
    stored('verifier_accreditation_id', 'int8', encoders.int64, {
      nullable: true,
      source: 'event verifier_accreditation_id; presentation only',
    }),
    stored('verifier_vs_id', 'int8', encoders.int64, {
      nullable: true,
      source: 'event verifier_vs_id; presentation only',
    }),
    stored('vua_issuer_accreditation_id', 'int8', encoders.int64, {
      nullable: true,
      source: 'event vua_issuer_accreditation_id',
    }),
    stored('credential_digest', 'text', encoders.text, { nullable: true, source: 'event credential_digest, base64' }),
    stored('credential_valid_until', 'int8', encoders.time('seconds'), {
      nullable: true,
      source: 'event credential_valid_until',
    }),
    stored('presentation_digest', 'text', encoders.text, {
      nullable: true,
      source: 'event presentation_digest, base64',
    }),
    stored('signer', 'text', encoders.text, { source: 'decoded message signer, the VS account of the payer entry' }),
    stored('ecosystem_id', 'int8', encoders.int64, { source: 'ecosystem of schema_id' }),
    stored('presentation_valid_until', 'int8', encoders.time('seconds'), {
      nullable: true,
      source: 'time + presentation_validity_period of the schema at the event; null for 0s and for an issuance',
    }),
    stored('payer_vs_id', 'int8', encoders.int64, {
      source: 'issuer entry of an issuance, verifier entry of a presentation',
    }),
    stored('corporation_id', 'int8', encoders.int64, { source: 'owner of payer_vs_id' }),
    stored('issuer_entry_id', 'int8', encoders.int64, {
      source: 'entry of issuer_vs_id, or of issuer_accreditation_id',
    }),
    stored('verifier_entry_id', 'int8', encoders.int64, {
      nullable: true,
      source: 'entry of the verifier form; null for an issuance',
    }),
    stored('vua_issuer_entry_id', 'int8', encoders.int64, {
      nullable: true,
      source: 'entry of vua_issuer_accreditation_id; null when none',
    }),
    stored('party_vs_ids', 'int8[]', encoders.json, {
      source: 'payer, issuer, verifier and VUA issuer entries, ascending',
    }),
    stored('party_corporation_ids', 'int8[]', encoders.json, { source: 'owners of party_vs_ids, ascending' }),
    stored('stored_digest', 'bool', encoders.bool, { source: 'the issuance created a Digest row' }),
    stored('duplicate', 'bool', encoders.bool, {
      nullable: true,
      source:
        'issuance with a credential_digest: not the earliest anchoring of (digest, payer, schema); null otherwise',
    }),
    stored('digest_entry_id', 'int8', encoders.int64, {
      nullable: true,
      source: 'the Digest row live for the digest once a REVOCABLE issuance executed; null otherwise',
    }),
    stored('settlement', 'jsonb', encoders.json, {
      nullable: true,
      source: 'funder, funder_corporation_id, transfers and mints of the batch; sponsor_failure is joined at read time',
    }),
    derived('id', 'entry id of the row'),
    derived('issuer', 'VidRef of issuer_entry_id at the event block'),
    derived('verifier', 'VidRef of verifier_entry_id at the event block; null for an issuance'),
    derived('vua_issuer', 'VidRef of vua_issuer_entry_id at the event block; null when none'),
    derived('digest_revoked', 'revoked of the Digest row digest_entry_id at the response block'),
  ],
  route: exchangeRecordRoute,
}

// Row id of a new record: one above the highest
export async function nextExchangeRecordId(ctx: Pick<BlockCtx, 'trx'>): Promise<number> {
  const row = (await ctx.trx('exchange_record_v').max('entry_id as m').first()) as { m: string | null } | undefined
  return row?.m ? Number(row.m) + 1 : 1
}
