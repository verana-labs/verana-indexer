import type { ActivityItem, Fields, HandlerCtx } from '../../core/types'
import {
  applyBarChange,
  BAR_CHANGES,
  type BarChange,
  type BarEntry,
  barKey,
  ECOSYSTEM_BAR,
  entriesOf,
  entryOf,
} from './bars'
import type { ParticipationRef } from './participation'

const idOf = (ctx: HandlerCtx, name: string): number => {
  const n = Number(ctx.event.attrs[name])
  if (!Number.isSafeInteger(n) || n <= 0) throw new Error(`${ctx.event.type}: bad ${name} with a bar change`)
  return n
}

// The DeletedMarker of a bar whose last participation left
const clearedMarker = (ctx: HandlerCtx): Fields => ({
  deleted: true,
  deleted_at: ctx.block.timeNs,
  deleted_height: ctx.block.height,
  end_reason: 'CLEARED',
  deleted_tx_hash: ctx.batch.txHash,
})

// Follows the `bar_change` of the event: `added` appends the participation (the bar is created when absent), `removed`
// takes it out, and the bar ends CLEARED with its last one, keeping the list as it was before. No attribute, no change.
export async function applyBarEvent(ctx: HandlerCtx, ref: ParticipationRef): Promise<ActivityItem | null> {
  const change = ctx.event.attrs.bar_change
  if (change === undefined) return null
  if (!(BAR_CHANGES as readonly string[]).includes(change))
    throw new Error(`${ctx.event.type}: unknown bar_change ${change}`)
  const ecosystemId = idOf(ctx, 'ecosystem_id')
  const corporationId = idOf(ctx, 'corporation_id')
  const key = barKey(ecosystemId, corporationId)
  const entry = entryOf(ref)
  const entryId = await ctx.store.liveKey(ctx.trx, ECOSYSTEM_BAR, key)

  if (entryId === null) {
    if (change === 'removed') throw new Error(`${ctx.event.type}: no live bar ${key} to remove from`)
    const id = await ctx.store.newEntry(ctx.trx, ECOSYSTEM_BAR, key)
    const fields: Fields = {
      ecosystem_id: ecosystemId,
      corporation_id: corporationId,
      participations: applyBarChange([], 'added', entry),
    }
    const item = await ctx.items.emit(ctx, ECOSYSTEM_BAR, id, key, fields)
    await ctx.store.write(ctx.trx, ECOSYSTEM_BAR, id, ctx.block.height, fields)
    return item
  }

  const version = await ctx.store.get(ctx.trx, ECOSYSTEM_BAR, entryId, ctx.block.height)
  if (version === null) throw new Error(`${ctx.event.type}: bar ${key} has no version`)
  const list: BarEntry[] = applyBarChange(entriesOf(version.fields.participations), change as BarChange, entry)
  const fields: Fields = list.length === 0 ? clearedMarker(ctx) : { participations: list }
  const item = await ctx.items.emit(ctx, ECOSYSTEM_BAR, entryId, key, fields)
  await ctx.store.write(ctx.trx, ECOSYSTEM_BAR, entryId, ctx.block.height, fields)
  return item
}
