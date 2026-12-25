import { writeEntity } from '../../core/activity/write_entity'
import { tableNames } from '../../core/store/entity_table'
import type { BlockCtx, ChainEvent, Fields, Handler } from '../../core/types'
import { required } from '../_attrs'
import type { ModuleUnit } from '../_unit'
import { VALIDATOR } from '../poa/entities'
import { canonicalAccount } from '../poa/keys'
import { liveSeat } from '../poa/seats'
import { EPOCH_PAYOUT } from './epoch_payout'
import { closesOfBatch } from './pairing'
import { insertValidatorPayout } from './validator_payout'

const DIGITS = /^\d+$/

// An integer attribute: a count, or an amount in bare uvna
function integer(event: ChainEvent, name: string, fallback?: string): bigint {
  const raw = event.attrs[name] ?? fallback
  if (raw === undefined || !DIGITS.test(raw)) throw new RangeError(`${event.type}: ${name} is not an integer`)
  return BigInt(raw)
}

const epochOf = (event: ChainEvent): number => Number(integer(event, 'epoch'))

const present = (event: ChainEvent, name: string): boolean => (event.attrs[name] ?? '') !== ''

// The ds part of an Epoch: only what the event carries (a skipped epoch has no amounts and no errors)
const closeEpoch: Handler = async (ctx) => {
  const event = ctx.event
  const epoch = epochOf(event)
  closesOfBatch(ctx.batch.events, ctx.log)
  const fields: Fields = { epoch, skipped: event.attrs.skipped === 'true' }
  if (present(event, 'epoch_blocks')) fields.epoch_blocks = integer(event, 'epoch_blocks')
  for (const name of ['council_payout', 'foundation_payout', 'burned'])
    if (present(event, name)) fields[name] = integer(event, name)
  for (const name of ['council_payout_error', 'foundation_payout_error', 'burn_error'])
    if (present(event, name)) fields[name] = event.attrs[name]
  const key = String(epoch)
  const entry = await ctx.store.newEntry(ctx.trx, EPOCH_PAYOUT, key)
  await writeEntity(ctx, EPOCH_PAYOUT, entry, key, fields)
}

// The seat of the account: the open one, else the latest that ended (the validator may leave within the epoch)
export async function seatOf(ctx: BlockCtx, account: string): Promise<number | null> {
  const open = await liveSeat(ctx, account)
  if (open) return open.entryId
  const row = (await ctx
    .trx(tableNames(VALIDATOR).keys)
    .where('key', account)
    .orderBy('entry_id', 'desc')
    .first('entry_id')) as { entry_id: string } | undefined
  return row ? Number(row.entry_id) : null
}

// An EPOCH item and a VALIDATOR item, neither with a change, and the payment row. The ds row of the epoch is written
// by the close that follows, so the item alone is emitted here.
const payValidator: Handler = async (ctx) => {
  const event = ctx.event
  const epoch = epochOf(event)
  const raw = required(event, 'validator')
  const account = canonicalAccount(raw)
  if (account === null) throw new Error(`pay_validator: validator "${raw}" is not an address`)
  await ctx.items.emit(ctx, EPOCH_PAYOUT, epoch, String(epoch), {})
  // a payout counts the blocks of a held seat: an account that never held one means the index and the node disagree
  const seat = await seatOf(ctx, account)
  if (seat === null) throw new Error(`pay_validator: ${account} never held a seat`)
  await ctx.items.emit(ctx, VALIDATOR, seat, account, {})
  await insertValidatorPayout(ctx.trx, {
    epoch,
    height: ctx.block.height,
    timeNs: ctx.block.timeNs,
    validator: account,
    signedBlocks: Number(integer(event, 'signed_blocks')),
    memberBlocks: Number(integer(event, 'member_blocks')),
    seatDelayBlocks: Number(integer(event, 'seat_delay_blocks', '0')),
    validatorPayout: integer(event, 'validator_payout').toString(),
    payoutError: present(event, 'payout_error') ? event.attrs.payout_error : null,
  })
}

export const payoutUnit: ModuleUnit = {
  handlers: { 'ds/close_epoch': closeEpoch, 'ds/pay_validator': payValidator },
}
