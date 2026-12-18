import { type BlockCtx, type Fields, type TickSource, type Trx, toNs } from '../../core/types'
import { storedNs } from '../_values'
import { endDigest } from './end'

// Entries with an end that are not ended; a revoked one is among them
const ARMED = 'valid_to IS NULL AND deleted = false AND expires IS NOT NULL'

// The entry holds an end the tick has to act on: call after a write that creates a row or sets `expires`
export function armDigestExpiry(ctx: Pick<BlockCtx, 'scheduleAt'>, fields: Fields): void {
  const expires = storedNs(fields.expires)
  if (expires !== null && fields.deleted !== true) ctx.scheduleAt(expires)
}

// At the first block whose time is at or after `expires`, ends the entry (rule 1): no item, `deleted_height` is that
// block whatever the sweep does. No cap: the node takes 1,000 per block and only `swept_height` moves with it. Oldest
// first, then by id, as the sweep takes them.
export const diExpiry: TickSource = {
  name: 'di_expiry',
  expiry: true,
  async nextDue(trx: Trx): Promise<bigint | null> {
    const row = (await trx('digest_v').whereRaw(ARMED).min('expires as due').first()) as
      | { due: string | null }
      | undefined
    return row?.due ? toNs(row.due) : null
  },
  async run(ctx: BlockCtx, height: number, timeNs: bigint): Promise<void> {
    const rows = (await ctx
      .trx('digest_v')
      .whereRaw(ARMED)
      .where('expires', '<=', timeNs.toString())
      .orderBy([{ column: 'expires' }, { column: 'entry_id' }])
      .select('entry_id')) as { entry_id: string }[]
    for (const r of rows) await endDigest(ctx, Number(r.entry_id), { height, timeNs })
  },
}
