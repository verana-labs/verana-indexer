import { writeEntity } from '../../core/activity/write_entity'
import type { ChainEvent, Handler } from '../../core/types'
import { requiredId } from '../_attrs'
import { VERIFIABLE_SERVICE } from '../vs/entities'

// The corporation that owns an entry created in the batch
function ownerInBatch(events: ChainEvent[], vsId: number): number | null {
  for (const e of events) {
    if (e.attrs.vs_id === String(vsId) && e.attrs.corporation_id !== undefined) return Number(e.attrs.corporation_id)
  }
  return null
}

// Budget events: an item of the entry whose terms changed, written even before the entry exists
export const vsAccountAuthorization: Handler = async (ctx) => {
  const vsId = requiredId(ctx.event, 'vs_id')
  const key = String(vsId)
  const current = await ctx.store.get(ctx.trx, VERIFIABLE_SERVICE, vsId, ctx.block.height)
  if (current) {
    await writeEntity(ctx, VERIFIABLE_SERVICE, vsId, key, {})
    return
  }
  const item = await ctx.items.emit(ctx, VERIFIABLE_SERVICE, vsId, key, {})
  const owner = ownerInBatch(ctx.batch.events, vsId)
  if (owner !== null) item.routing.corporationIds = [owner]
}
