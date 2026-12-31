import { type BlockEnd, registerBlockEnd } from '../../core/metrics/block_end'
import { writeBuckets } from './bucket_writer'
import { syncFiatValue } from './fiat'

export const FIAT_FLAG = 'stats.fiat'

// The network `tu` moved, or a handler asked for a new price: the network `fiat_value` follows
const fiatDue = (end: BlockEnd): boolean =>
  end.flags.has(FIAT_FLAG) || end.written.some((r) => r.kind === 'GLOBAL' && r.metric === 'tu')

// The statistics of a block, after all its handlers: the price of the network `tu`, then the buckets. A block with no
// change in the log, no touched entity and no price request costs no statement.
export async function statsBlockEnd(end: BlockEnd): Promise<void> {
  let wrote = end.wrote
  if (fiatDue(end) && (await syncFiatValue(end.trx, end.height)) !== BigInt(0)) wrote = true
  if (!wrote && end.touches.length === 0) return
  await writeBuckets(end.trx, end.height, end.timeNs, end.touches)
}

export const registerStatsBlockEnd = (): void => registerBlockEnd('stats', statsBlockEnd)
