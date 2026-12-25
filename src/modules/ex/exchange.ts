import { writeEntity } from '../../core/activity/write_entity'
import { msgField } from '../../core/batch/msg_fields'
import { emptyToNull } from '../../core/encode'
import type { Fields, Handler, HandlerCtx } from '../../core/types'
import { optionalId, requiredId, requiredTime } from '../_attrs'
import type { ModuleUnit } from '../_unit'
import { wholeSecondsNs } from '../_values'
import { CREDENTIAL_SCHEMA } from '../cs/entities'
import { anchorDigest } from '../di/anchor'
import { isMintEvent, mintLinksOfBatch, resolveMintLinks } from '../td/mints'
import { ecosystemOfSchema, ownerOfEntry } from '../td/sanction_ops'
import { writeExchangeCounters } from './counters'
import { EXCHANGE_RECORD, type ExchangeKind, nextExchangeRecordId, partyEntries } from './entities'
import { entryOfAccreditation, partyOf } from './parties'
import { readSettlement, settlementDeps, storedSettlement } from './settlement'

const REVOCABLE = 'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST'
const ANCHORED = ['CREDENTIAL_ANCHORING_DIGEST', REVOCABLE]

// A repeated anchoring: an earlier issuance of the digest with the same payer and schema
async function isDuplicate(ctx: HandlerCtx, digest: string, payer: number, schemaId: number): Promise<boolean> {
  const row = await ctx
    .trx('exchange_record_v')
    .where({ kind: 'ISSUANCE', credential_digest: digest, payer_vs_id: String(payer), schema_id: String(schemaId) })
    .first('entry_id')
  return row !== undefined
}

// The SponsorFailure row the batch wrote: the newest of its message
async function failureOf(ctx: HandlerCtx): Promise<number | null> {
  const row = await ctx
    .trx('sponsor_failure_v')
    .where({ tx_hash: ctx.batch.txHash, msg_index: ctx.batch.msgIndex, height: String(ctx.block.height) })
    .orderBy('entry_id', 'desc')
    .first('entry_id')
  return row ? Number(row.entry_id) : null
}

// The record of one `credential_issuance` or `credential_presentation` event. Everything it keeps is read from the
// event, the decoded message and the state at the processing position; the revocable digest an issuance anchors is
// written first, so the record can name its row.
async function record(ctx: HandlerCtx, kind: ExchangeKind): Promise<void> {
  const { event, batch, block } = ctx
  const a = event.attrs
  if (batch.txHash === null || batch.msgIndex === null) throw new Error(`${event.type}: not in a transaction message`)
  const issuance = kind === 'ISSUANCE'
  const nowNs = wholeSecondsNs(requiredTime(event, 'now'))
  const schemaId = requiredId(event, 'schema_id')
  const height = block.height

  const issuerAcc = optionalId(a.issuer_accreditation_id)
  const issuerVs = optionalId(a.issuer_vs_id)
  const verifierAcc = optionalId(a.verifier_accreditation_id)
  const verifierVs = optionalId(a.verifier_vs_id)
  const vuaAcc = optionalId(a.vua_issuer_accreditation_id)

  const issuerEntry = await partyOf(ctx, issuerVs, issuerAcc)
  const verifierEntry = issuance ? null : await partyOf(ctx, verifierVs, verifierAcc)
  const vuaEntry = vuaAcc === null ? null : await entryOfAccreditation(ctx, vuaAcc)
  const payer = issuance ? issuerEntry : verifierEntry
  if (issuerEntry === null || payer === null) throw new Error(`${event.type}: no ${issuance ? 'issuer' : 'verifier'}`)
  const corporationId = await ownerOfEntry(ctx, payer)

  const schema = await ctx.store.get(ctx.trx, CREDENTIAL_SCHEMA, schemaId, height)
  if (schema === null) throw new Error(`${event.type}: schema ${schemaId} is not indexed`)
  const anchoring = String(schema.fields.credential_anchoring)
  const period = BigInt(String(schema.fields.presentation_validity_period ?? 0))
  const presentationUntil = !issuance && period > BigInt(0) ? nowNs + period * BigInt(1_000_000_000) : null

  const id = await nextExchangeRecordId(ctx)
  const digest = issuance ? (a.credential_digest ?? null) : null
  const validUntil =
    a.credential_valid_until === undefined ? null : wholeSecondsNs(requiredTime(event, 'credential_valid_until'))

  let storedDigest = false
  let digestEntry: number | null = null
  let duplicate: boolean | null = null
  if (digest !== null && ANCHORED.includes(anchoring)) {
    duplicate = await isDuplicate(ctx, digest, payer, schemaId)
    if (anchoring === REVOCABLE) {
      const anchored = await anchorDigest(ctx, {
        digest,
        vsId: payer,
        schemaId,
        createdNs: nowNs,
        expiresNs: validUntil,
        source: 'CREDENTIAL_ISSUANCE',
        anchoringRecordId: id,
      })
      storedDigest = anchored.created
      digestEntry = anchored.entryId
    }
  }

  const parts = await readSettlement(batch.events, event, settlementDeps(ctx.trx, height))
  const parties = partyEntries({
    payer_vs_id: payer,
    issuer_entry_id: issuerEntry,
    verifier_entry_id: verifierEntry,
    vua_issuer_entry_id: vuaEntry,
  })
  const owners = new Set<number>()
  for (const vs of parties) owners.add(await ownerOfEntry(ctx, vs))

  const fields: Fields = {
    kind,
    exchange_id: emptyToNull(a.exchange_id),
    tx_hash: batch.txHash,
    height,
    time: nowNs,
    msg_index: batch.msgIndex,
    schema_id: schemaId,
    issuer_accreditation_id: issuerAcc,
    issuer_vs_id: issuerVs,
    verifier_accreditation_id: issuance ? null : verifierAcc,
    verifier_vs_id: issuance ? null : verifierVs,
    vua_issuer_accreditation_id: vuaAcc,
    credential_digest: digest,
    credential_valid_until: issuance ? validUntil : null,
    presentation_digest: issuance ? null : (a.presentation_digest ?? null),
    signer: (batch.msg ? msgField(batch.msg, 'signer') : null) ?? batch.signer ?? '',
    ecosystem_id: await ecosystemOfSchema(ctx, schemaId),
    presentation_valid_until: presentationUntil,
    payer_vs_id: payer,
    corporation_id: corporationId,
    issuer_entry_id: issuerEntry,
    verifier_entry_id: verifierEntry,
    vua_issuer_entry_id: vuaEntry,
    party_vs_ids: parties,
    party_corporation_ids: [...owners].sort((x, y) => x - y),
    stored_digest: storedDigest,
    duplicate,
    digest_entry_id: digestEntry,
    settlement: {
      ...storedSettlement(parts),
      sponsor_failure_id: parts.sponsor_could_not_pay === null ? null : await failureOf(ctx),
    },
  }
  await writeEntity(ctx, EXCHANGE_RECORD, id, String(id), fields)

  const mints = batch.events.filter(isMintEvent).length
  if (mints > 0) {
    await resolveMintLinks(
      ctx.trx,
      { height, txHash: batch.txHash, msgIndex: batch.msgIndex },
      mintLinksOfBatch(batch.events),
      { exchange: true, last: mints }
    )
  }
  writeExchangeCounters(ctx, {
    issuance,
    ecosystemId: Number(fields.ecosystem_id),
    schemaId,
    corporationId,
    entryId: payer,
    accreditationId: issuance ? issuerAcc : verifierAcc,
  })
}

const issuance: Handler = (ctx) => record(ctx, 'ISSUANCE')
const presentation: Handler = (ctx) => record(ctx, 'PRESENTATION')

// Owned by the exchange unit: ac credential_issuance and credential_presentation, the Digest row of a revocable
// issuance, the exchange routing of the batch, the issued and verified counters
export const exchangeUnit: ModuleUnit = {
  handlers: { 'ac/credential_issuance': issuance, 'ac/credential_presentation': presentation },
}
