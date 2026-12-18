import { encoders } from '../../core/encode'
import { type Coin, type EntityDef, emptyRouting, type FieldEncoder, type RouteHook } from '../../core/types'
import { derived, stored } from '../_fields'

// The type of the items a ds close_epoch and pay_validator give. It is the type of the td Epoch row: the two events
// of an epoch change one entity, each its own part. This def holds the payout part and its table.
export const EPOCH_TYPE = 'EPOCH'

export const PAYOUT_STATUSES = ['PAID', 'SKIPPED', 'FAILED'] as const
export type PayoutStatus = (typeof PAYOUT_STATUSES)[number]

// A bare integer of the native denom as a Coin
const uvna: FieldEncoder = (v) =>
  v === null || v === undefined ? null : ({ denom: 'uvna', amount: encoders.int64(v) as string } satisfies Coin)

// Epochs are network scope
export const epochRoute: RouteHook = () => ({ ...emptyRouting(), network: true })

// The ds part of an Epoch, keyed by the epoch number and written by the ds `close_epoch`. `skipped` decides the status
// and is no response field; amounts are null when the event carries none.
export const EPOCH_PAYOUT: EntityDef = {
  type: EPOCH_TYPE,
  table: 'epoch_payout',
  key: { kind: 'chain_id', parts: ['epoch'], reusable: false },
  deletable: false,
  hidden: ['skipped'],
  fields: [
    stored('epoch', 'int8', encoders.int64, { source: 'event epoch' }),
    stored('skipped', 'bool', encoders.bool, { source: 'event skipped' }),
    stored('epoch_blocks', 'int8', encoders.int64, { nullable: true, source: 'event epoch_blocks' }),
    stored('council_payout', 'numeric', uvna, { nullable: true, source: 'event council_payout, null when skipped' }),
    stored('foundation_payout', 'numeric', uvna, {
      nullable: true,
      source: 'event foundation_payout, null when skipped',
    }),
    stored('burned', 'numeric', uvna, { nullable: true, source: 'event burned, null when skipped' }),
    stored('council_payout_error', 'text', encoders.text, { nullable: true, source: 'event council_payout_error' }),
    stored('foundation_payout_error', 'text', encoders.text, {
      nullable: true,
      source: 'event foundation_payout_error',
    }),
    stored('burn_error', 'text', encoders.text, { nullable: true, source: 'event burn_error' }),
    derived('payout_status', 'PAID, SKIPPED or FAILED from this row and the td payout_error'),
    derived('validators', 'pay_validator rows of the epoch at the response block'),
    derived('validator_payout_total', 'sum of their validator_payout, null unless PAID'),
  ],
  route: epochRoute,
}
