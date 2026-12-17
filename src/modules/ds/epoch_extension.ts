import type { EpochExtension } from '../td/epoch'

// The ds side of the Epoch object (type EPOCH, defined by td). Empty until the payout is built; that unit fills `fields`
// (read-time values such as `payout_status`), `join`, `statuses`, `epochsWithStatus` and `part`, and edits no td file.
export const EPOCH_EXTENSION: EpochExtension = {
  fields: [],
  statuses: [],
  join: async () => new Map(),
}
