import { writeEntity } from '../../core/activity/write_entity'
import type { BlockCtx, Coin, Fields, HandlerCtx, MsgHookCtx, Version } from '../../core/types'
import { VALIDATOR } from './entities'

export const SEATED = 'SEATED'
export const UNBONDING = 'UNBONDING'
export const UNBONDED = 'UNBONDED'

export interface SeatStart {
  valoper: string
  consensusAddress: string | null
  tokens: Coin
  addedAt: bigint
  addedHeight: number
  addProposalId: string | null
  status?: string
  jailed?: boolean
}

// The stored state of a new seat
export const newSeat = (s: SeatStart): Fields => ({
  valoper: s.valoper,
  consensus_address: s.consensusAddress,
  status: s.status ?? SEATED,
  jailed: s.jailed ?? false,
  tokens: s.tokens,
  added_at: s.addedAt,
  added_height: s.addedHeight,
  add_proposal_id: s.addProposalId === null ? null : BigInt(s.addProposalId),
  removed_at: null,
  removed_height: null,
  removal: null,
  remove_proposal_id: null,
  unbonded_at: null,
  unbonded_height: null,
})

export interface Seat {
  entryId: number
  version: Version
}

// The seat of an account that has not ended, null when none
export async function liveSeat(ctx: BlockCtx, account: string): Promise<Seat | null> {
  const entryId = await ctx.store.liveKey(ctx.trx, VALIDATOR, account)
  if (entryId === null) return null
  const version = await ctx.store.get(ctx.trx, VALIDATOR, entryId, ctx.block.height)
  return version === null ? null : { entryId, version }
}

// The oldest seat of the valoper that is still unbonding, ended by a re-seat or not: unbondings complete in the order
// the seats were removed
export async function unbondingSeat(ctx: BlockCtx, valoper: string): Promise<Seat | null> {
  const [version] = await ctx.store.list(
    ctx.trx,
    VALIDATOR,
    { includeDeleted: true, equals: { valoper, status: UNBONDING } },
    ctx.block.height,
    { limit: 1 }
  )
  return version ? { entryId: version.entryId, version } : null
}

// The fields that end a seat: the row stays served, `deleted` lets the account take a new seat
const marker = (ctx: BlockCtx, reason: string, txHash: string | null): Fields => ({
  deleted: true,
  deleted_at: ctx.block.timeNs,
  deleted_height: ctx.block.height,
  end_reason: reason,
  deleted_tx_hash: txHash,
})

// The item of a change, then the version; `end` also closes the seat, which the item does not carry
export async function changeSeat(
  ctx: HandlerCtx | MsgHookCtx,
  seat: Seat,
  account: string,
  changes: Fields,
  end?: { reason: string; txHash: string | null }
): Promise<void> {
  const fields = end ? { ...changes, ...marker(ctx, end.reason, end.txHash) } : changes
  if (!end) {
    await writeEntity(ctx, VALIDATOR, seat.entryId, account, changes)
    return
  }
  await ctx.items.emit(ctx, VALIDATOR, seat.entryId, account, changes)
  await ctx.store.write(ctx.trx, VALIDATOR, seat.entryId, ctx.block.height, fields)
}

// Ends a seat that no event of its own closes (the account is seated again)
export async function endSeat(ctx: BlockCtx, seat: Seat, reason: string): Promise<void> {
  await ctx.store.write(ctx.trx, VALIDATOR, seat.entryId, ctx.block.height, marker(ctx, reason, null))
}
