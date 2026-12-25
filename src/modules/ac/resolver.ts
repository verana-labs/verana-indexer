import { writeEntity } from '../../core/activity/write_entity'
import { nullableId } from '../../core/encode'
import type { Handler } from '../../core/types'
import { requiredId } from '../_attrs'
import { asNumber } from '../_values'
import { ecosystemLinks } from '../ec/entities'
import { VERIFIABLE_SERVICE } from '../vs/entities'
import { ACCREDITATION } from './entities'

// An item with no change that moves `modified`, also linked to the entry of the accreditation the message names
export const triggerResolver: Handler = async (ctx) => {
  const vsId = requiredId(ctx.event, 'vs_id')
  const accreditationId = nullableId(ctx.event.attrs.accreditation_id)
  const named =
    accreditationId === null
      ? null
      : await ctx.store.get(ctx.trx, ACCREDITATION, Number(accreditationId), ctx.block.height)
  const key = String(vsId)
  const current = await ctx.store.get(ctx.trx, VERIFIABLE_SERVICE, vsId, ctx.block.height)
  const item = current
    ? (await writeEntity(ctx, VERIFIABLE_SERVICE, vsId, key, {})).item
    : await ctx.items.emit(ctx, VERIFIABLE_SERVICE, vsId, key, {})
  item.changes = {}
  item.previous = {}
  const links = await ecosystemLinks(ctx, [vsId, asNumber(named?.fields.vs_id)], ctx.block.height)
  item.routing = { ...item.routing, vsIds: links.vsIds, corporationIds: links.corporationIds }
}
