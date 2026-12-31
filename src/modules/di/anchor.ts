import { writeEntity } from '../../core/activity/write_entity'
import type { ActivityItem, Coin, Fields, HandlerCtx } from '../../core/types'
import { endDigest, isDue, liveDigest } from './end'
import { DIGEST, type DigestSource } from './entities'
import { armDigestExpiry } from './expiry'

export interface DigestInput {
  digest: string
  vsId: number
  // null for a notarization
  schemaId: number | null
  // the `now` of the creating event, whole seconds
  createdNs: bigint
  expiresNs: bigint | null
  source: Exclude<DigestSource, 'GENESIS'>
  // the exchange record that created the row, for an issuance
  anchoringRecordId: number | null
  // paid by `store_digest` only
  creationFee?: Coin | null
}

// The whole state of a new row: nothing revoked, nothing ended
export function newDigestFields(input: DigestInput, height: number): Fields {
  return {
    digest: input.digest,
    vs_id: input.vsId,
    schema_id: input.schemaId,
    created: input.createdNs,
    revoked: null,
    expires: input.expiresNs,
    revoked_accreditation_id: null,
    source: input.source,
    created_height: height,
    anchoring_record_id: input.anchoringRecordId,
    creation_fee: input.creationFee ?? null,
    revoked_height: null,
    revoked_tx_hash: null,
    revoked_by_corporation_id: null,
    deleted: false,
    deleted_at: null,
    deleted_height: null,
    swept_height: null,
    end_reason: null,
    deleted_tx_hash: null,
  }
}

export type AnchorResult =
  // a row was created
  | { created: true; entryId: number; fields: Fields; item: ActivityItem }
  // a live entry exists (a revoked one that has not expired included) and nothing changes
  | { created: false; entryId: number; fields: Fields }

// The anchoring both `store_digest` and a revocable `credential_issuance` perform. A live entry blocks it. An entry
// that is due at the event `now` is ended first (an issuance event comes before the trailing `expire_digest` of that
// entry; a store comes after it, and the entry is already ended), then the new row is created and its end armed.
export async function anchorDigest(ctx: HandlerCtx, input: DigestInput): Promise<AnchorResult> {
  const { height } = ctx.block
  const met = await liveDigest(ctx, input.digest, height)
  if (met !== null) {
    if (!isDue(met.fields, input.createdNs)) return { created: false, entryId: met.entryId, fields: met.fields }
    await endDigest(ctx, met.entryId, { height, timeNs: input.createdNs })
  }
  const entryId = await ctx.store.newEntry(ctx.trx, DIGEST, input.digest)
  const fields = newDigestFields(input, height)
  const { item } = await writeEntity(ctx, DIGEST, entryId, input.digest, fields)
  armDigestExpiry(ctx, fields)
  return { created: true, entryId, fields, item }
}
