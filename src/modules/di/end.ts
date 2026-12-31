import { encodeBool } from '../../core/encode'
import { type ActivityItem, type BlockCtx, type Fields, type HandlerCtx, toRowNumber } from '../../core/types'
import { storedNs } from '../_values'
import { DIGEST, type DigestEndReason } from './entities'

type StoreCtx = Pick<BlockCtx, 'trx' | 'store'>

// A digest is absent to the node from its `expires` on (rule 1). Whole seconds on both sides, so the nanosecond
// comparison is the node's `expires <= block.Unix()`. A revoked entry is due like any other.
export function isDue(fields: Fields, timeNs: bigint): boolean {
  const expires = storedNs(fields.expires)
  return fields.deleted !== true && expires !== null && expires <= timeNs
}

export interface EndAt {
  // block that makes the end visible: `deleted_height`
  height: number
  // `deleted_at`: `expires`, or the block time of a genesis removal
  deletedAtNs: bigint
}

// The marker of an ended entry; `swept_height` is null until a sweep event sets it and for good after a skipped sweep
export const endMarker = (reason: DigestEndReason, at: EndAt): Fields => ({
  deleted: true,
  deleted_at: at.deletedAtNs,
  deleted_height: at.height,
  swept_height: null,
  end_reason: reason,
  deleted_tx_hash: null,
})

// End by time: `deleted_at` is `expires`, `deleted_height` the first block at or after it, no hash
export const expiredMarker = (expiresNs: bigint, height: number): Fields =>
  endMarker('EXPIRED', { height, deletedAtNs: expiresNs })

// A digest seeded already due at genesis is ended at the initial height; null when it is not due
export function endedAtGenesis(fields: Fields, genesisTimeNs: bigint, initialHeight: number): Fields | null {
  const expires = storedNs(fields.expires)
  return expires !== null && isDue(fields, genesisTimeNs) ? expiredMarker(expires, initialHeight) : null
}

export type EndOutcome =
  // the entry is ended by this call
  | 'ended'
  // it was ended before: by the tick, by an earlier event of the block, or at genesis
  | 'already_ended'
  // no such entry, or not due at the given time
  | 'absent'
  | 'not_due'

// Ends a due entry at the block, writing the version and no item; safe to call from the tick, a store, an issuance or
// `expire_digest`. `timeNs` is the time the entry is tested against.
export async function endDigest(
  ctx: StoreCtx,
  entryId: number,
  block: { height: number; timeNs: bigint }
): Promise<EndOutcome> {
  const version = await ctx.store.get(ctx.trx, DIGEST, entryId, block.height)
  if (version === null) return 'absent'
  if (version.fields.deleted === true) return 'already_ended'
  if (!isDue(version.fields, block.timeNs)) return 'not_due'
  const expires = storedNs(version.fields.expires) as bigint
  await ctx.store.write(ctx.trx, DIGEST, entryId, block.height, expiredMarker(expires, block.height))
  return 'ended'
}

export interface DigestRow {
  entryId: number
  key: string
  fields: Fields
}

const rowOf = (v: { entryId: number; key: string; fields: Fields }): DigestRow => ({
  entryId: v.entryId,
  key: v.key,
  fields: v.fields,
})

// The live entry of a digest at the block, due or not: the row the next anchoring has to meet
export async function liveDigest(ctx: StoreCtx, digest: string, height: number): Promise<DigestRow | null> {
  const entryId = await ctx.store.liveKey(ctx.trx, DIGEST, digest)
  if (entryId === null) return null
  const version = await ctx.store.get(ctx.trx, DIGEST, entryId, height)
  return version === null ? null : rowOf(version)
}

export interface ExpiryEvent {
  digest: string
  vsId: number
  // null for a notarization (the event omits it)
  schemaId: number | null
  expiresNs: bigint
}

// The row an `expire_digest` event names: the newest of its digest with the same entry, schema and `expires`, live or
// already ended by the tick or by a call of this block
export async function locateExpired(ctx: StoreCtx, event: ExpiryEvent, height: number): Promise<DigestRow | null> {
  const query = ctx
    .trx('digest_v')
    .whereNull('valid_to')
    .where({ digest: event.digest, vs_id: String(event.vsId), expires: event.expiresNs.toString() })
  if (event.schemaId === null) query.whereNull('schema_id')
  else query.where('schema_id', String(event.schemaId))
  const row = (await query.orderBy('entry_id', 'desc').first('entry_id')) as { entry_id: string } | undefined
  if (!row) return null
  const version = await ctx.store.get(ctx.trx, DIGEST, toRowNumber(row.entry_id), height)
  return version === null ? null : rowOf(version)
}

// The row an `expire_digest_skipped` event names: it carries the digest only, so the newest row of it that is due at
// the block
export async function locateDue(
  ctx: StoreCtx,
  digest: string,
  block: { height: number; timeNs: bigint }
): Promise<DigestRow | null> {
  const row = (await ctx
    .trx('digest_v')
    .whereNull('valid_to')
    .where('digest', digest)
    .where('expires', '<=', block.timeNs.toString())
    .orderBy('entry_id', 'desc')
    .first('entry_id')) as { entry_id: string } | undefined
  if (!row) return null
  const version = await ctx.store.get(ctx.trx, DIGEST, toRowNumber(row.entry_id), block.height)
  return version === null ? null : rowOf(version)
}

// The deletion item of a sweep: the DeletedMarker fields as `changes`. The marker may be written already (by the tick,
// or by the issuance that met the entry), so `previous` is the unset marker whatever the version says.
export async function emitEndItem(ctx: HandlerCtx, row: DigestRow, marker: Fields): Promise<ActivityItem> {
  const item = await ctx.items.emit(ctx, DIGEST, row.entryId, row.key, marker)
  const previous: Record<string, unknown> = {}
  for (const name of Object.keys(item.changes)) previous[name] = name === 'deleted' ? encodeBool(false) : null
  item.previous = previous
  return item
}

export interface SweepResult {
  row: DigestRow
  item: ActivityItem
  marker: Fields
}

// What `expire_digest` and `expire_digest_skipped` do to the row they name, whatever ended it first: the entry is
// ended now when the tick has not done it, the deletion item is emitted, and `swept_height` is the block of the event
// for a sweep and stays null for a skipped one
export async function sweepDigest(
  ctx: HandlerCtx,
  row: DigestRow,
  options: { skipped: boolean }
): Promise<SweepResult> {
  const { height } = ctx.block
  const expires = storedNs(row.fields.expires) as bigint
  const ended = row.fields.deleted === true
  const base: Fields = ended
    ? {
        deleted: true,
        deleted_at: row.fields.deleted_at,
        deleted_height: row.fields.deleted_height,
        end_reason: row.fields.end_reason,
        deleted_tx_hash: row.fields.deleted_tx_hash ?? null,
      }
    : expiredMarker(expires, height)
  const marker: Fields = { ...base, swept_height: options.skipped ? null : height }
  const item = await emitEndItem(ctx, row, marker)
  await ctx.store.write(ctx.trx, DIGEST, row.entryId, height, marker)
  return { row, item, marker }
}
