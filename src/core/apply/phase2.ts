import type { Trx } from '../types'

// Phase 2 of a block with resolver work. `prepare` runs outside any transaction (fetches, parsing, proofs);
// `commit` runs inside the transaction that moves processed_height and writes only what prepare returned.
export interface Phase2<P = unknown> {
  prepare(height: number): Promise<P>
  commit(trx: Trx, height: number, prepared: P): Promise<void>
  // records the change envelopes of blocks that have no other work, inside the commit of the batch that holds them
  recordStream?(trx: Trx, heights: readonly number[]): Promise<void>
}
