import type { BlockCtx, Fields } from '../../core/types'
import { storedNs } from '../_values'
import { addChildOf } from './derived/u2_counters'
import { ACCREDITATION } from './entities'
import type { ACCREDITATION_END_REASONS } from './roles'

type StoreCtx = Pick<BlockCtx, 'trx' | 'store' | 'metrics'>

export type AccreditationEndReason = (typeof ACCREDITATION_END_REASONS)[number]

// A VALIDATED entry with an end at or before the block time is absent to the node
export function isDue(fields: Fields, timeNs: bigint): boolean {
  const until = storedNs(fields.effective_until)
  return fields.deleted !== true && fields.onboarding_state === 'VALIDATED' && until !== null && until <= timeNs
}

export interface EndAt {
  // `deleted_height`
  height: number
  // `deleted_at`: the block time, or `effective_until` for EXPIRED
  deletedAtNs: bigint
  // transaction of the ending batch, null in the end block, by time or at genesis
  txHash: string | null
}

// The DeletedMarker of an ended entry, `swept_height` null (a sweep sets it later)
export const endMarker = (reason: AccreditationEndReason, at: EndAt): Fields => ({
  deleted: true,
  deleted_at: at.deletedAtNs,
  deleted_height: at.height,
  swept_height: null,
  end_reason: reason,
  deleted_tx_hash: at.txHash,
})

// End by time: `deleted_at` is the end, `deleted_height` the first block at or after it, no hash
export const expiredMarker = (effectiveUntilNs: bigint, height: number): Fields =>
  endMarker('EXPIRED', { height, deletedAtNs: effectiveUntilNs, txHash: null })

// An entry seeded already due at genesis is ended at the initial height; null when it is not due
export function endedAtGenesis(fields: Fields, genesisTimeNs: bigint, initialHeight: number): Fields | null {
  const until = storedNs(fields.effective_until)
  return until !== null && isDue(fields, genesisTimeNs) ? expiredMarker(until, initialHeight) : null
}

export type EndOutcome =
  // the entry is ended by this call
  | 'ended'
  // it was ended before: by the tick, by a message that set an end in the past, or by a revoke
  | 'already_ended'
  // no such entry, or not due at the block time
  | 'absent'
  | 'not_due'

// Ends an entry by time at the block, with the version and no item; safe to call again, by the tick or the sweep event
export async function endAccreditation(
  ctx: StoreCtx,
  id: number,
  block: { height: number; timeNs: bigint }
): Promise<EndOutcome> {
  const version = await ctx.store.get(ctx.trx, ACCREDITATION, id, block.height)
  if (version === null) return 'absent'
  if (version.fields.deleted === true) return 'already_ended'
  if (!isDue(version.fields, block.timeNs)) return 'not_due'
  const until = storedNs(version.fields.effective_until) as bigint
  await ctx.store.write(ctx.trx, ACCREDITATION, id, block.height, expiredMarker(until, block.height))
  addChildOf(ctx, version.fields, -1)
  return 'ended'
}
