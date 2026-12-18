import type { BlockCtx, Trx } from '../../core/types'
import { valoperOf } from '../poa/keys'

export const VALIDATOR_PAYOUT_TABLE = 'validator_payout'

// One row of a `pay_validator` event; amounts are bare uvna integers as decimal strings
export interface ValidatorPayoutRow {
  id: number
  epoch: number
  height: number
  timeNs: bigint
  // lower-case account of the validator
  validator: string
  signedBlocks: number
  memberBlocks: number
  seatDelayBlocks: number
  validatorPayout: string
  payoutError: string | null
}

// Row id of a new payout: one above the highest, in processing order
export async function nextValidatorPayoutId(ctx: Pick<BlockCtx, 'trx'>): Promise<number> {
  const row = (await ctx.trx(VALIDATOR_PAYOUT_TABLE).max('id as m').first()) as { m: string | null } | undefined
  return row?.m ? Number(row.m) + 1 : 1
}

// Inserts the row with the next id and returns it
export async function insertValidatorPayout(
  trx: Trx,
  row: Omit<ValidatorPayoutRow, 'id'>
): Promise<ValidatorPayoutRow> {
  const id = await nextValidatorPayoutId({ trx })
  await trx(VALIDATOR_PAYOUT_TABLE).insert({
    id: String(id),
    epoch: String(row.epoch),
    height: String(row.height),
    time_ns: row.timeNs.toString(),
    validator: row.validator,
    signed_blocks: String(row.signedBlocks),
    member_blocks: String(row.memberBlocks),
    seat_delay_blocks: String(row.seatDelayBlocks),
    validator_payout: row.validatorPayout,
    payout_error: row.payoutError,
  })
  return { id, ...row }
}

// The operator address of an account
export const validatorValoper = (account: string): string => valoperOf(account)
