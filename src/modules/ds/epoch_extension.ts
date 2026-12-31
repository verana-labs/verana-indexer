import type { Db, Fields } from '../../core/types'
import { derived } from '../_fields'
import type { EpochExtension } from '../td/epoch'
import { EPOCH_PAYOUT, PAYOUT_STATUSES } from './epoch_payout'
import { epochsWithStatus, payoutParts, statusOfParts, tdPayoutErrors } from './payout_read'

// The ds side of the Epoch object (type EPOCH, defined by td): the payout status is read from the ds part and the td
// error; the ds part carries the payout fields and is the def the ds events write their items and rows with.
export const EPOCH_EXTENSION: EpochExtension = {
  fields: [derived('payout_status', 'PAID, SKIPPED or FAILED from the ds close_epoch and the td payout_error')],
  statuses: PAYOUT_STATUSES,
  part: EPOCH_PAYOUT,
  async join(db: Db, epochs: number[], height: number): Promise<Map<number, Fields>> {
    const [parts, errors] = await Promise.all([payoutParts(db, epochs, height), tdPayoutErrors(db, epochs, height)])
    return new Map(
      epochs.map((e) => [e, { payout_status: statusOfParts(parts.get(e) ?? null, errors.get(e) ?? null) }])
    )
  },
  epochsWithStatus,
}
