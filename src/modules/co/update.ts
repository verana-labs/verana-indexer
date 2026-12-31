import { writeEntity } from '../../core/activity/write_entity'
import { attrOf } from '../../core/batch/msg_fields'
import type { Handler } from '../../core/types'
import { CORPORATION } from './entities'

// The corporation points at another of its entries; its identifiers and windows do not change
export const updateCorporation: Handler = async (ctx) => {
  const id = attrOf(ctx.event, 'corporation_id')
  const vsId = attrOf(ctx.event, 'vs_id')
  if (!id || !vsId) throw new Error('update_corporation: no corporation_id or vs_id attribute')
  const current = await ctx.store.get(ctx.trx, CORPORATION, Number(id), ctx.block.height)
  if (!current) throw new Error(`update_corporation: corporation ${id} is not indexed`)
  await writeEntity(ctx, CORPORATION, Number(id), id, { vs_id: vsId })
}
