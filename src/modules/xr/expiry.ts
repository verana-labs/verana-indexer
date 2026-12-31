import { tickSource } from '../../core/activity/item_writer'
import { type BlockCtx, type TickSource, type Trx, toNs, toRowNumber } from '../../core/types'
import { EXCHANGE_RATE } from './entities'

// A rate has an expiry to do while its stored `expires` differs from `expired_marked_for`. A create, an update and a
// seed call `registerExpiry`; a seed or restart marks a rate whose `expires` is already past (`markAtSeed`).
const DUE = `valid_to IS NULL AND (expired_marked_for IS NULL OR expired_marked_for <> expires)`

export const registerExpiry = (ctx: Pick<BlockCtx, 'scheduleAt'>, expiresNs: bigint): void => ctx.scheduleAt(expiresNs)

// `expired_marked_for` of a rate seeded at `atNs` (genesis time): its `expires` when already reached, else null
export const markAtSeed = (expiresNs: bigint, atNs: bigint): bigint | null => (expiresNs <= atNs ? expiresNs : null)

interface DueRow {
  entry_id: string
  expires: string
  state: boolean
}

// At the end of the first block whose time is at or after the `expires` the rate holds at the end of the block,
// one END_BLOCK item per rate in id order, `changes` `{expired: true}` plus `usable: false` for an enabled rate,
// `previous` the values before. The rate is marked, so that a later update that revives it expires again.
export const xrExpiry: TickSource = {
  name: 'xr_expiry',
  expiry: true,
  async nextDue(trx: Trx): Promise<bigint | null> {
    const row = (await trx('exchange_rate_v').whereRaw(DUE).min('expires as due').first()) as
      | { due: string | null }
      | undefined
    return row?.due ? toNs(row.due) : null
  },
  async run(ctx: BlockCtx, height: number, timeNs: bigint): Promise<void> {
    const rows = (await ctx
      .trx('exchange_rate_v')
      .whereRaw(DUE)
      .where('expires', '<=', timeNs.toString())
      .orderBy('entry_id')
      .select('entry_id', 'expires', 'state')) as DueRow[]
    const source = tickSource(ctx, height, timeNs)
    for (const r of rows) {
      const id = toRowNumber(r.entry_id)
      const changes = r.state ? { expired: true, usable: false } : { expired: true }
      const item = await ctx.items.emit(source, EXCHANGE_RATE, id, String(id), changes)
      item.previous = r.state ? { expired: false, usable: true } : { expired: false }
      await ctx.store.write(ctx.trx, EXCHANGE_RATE, id, height, { expired_marked_for: toNs(r.expires) })
    }
  },
}
