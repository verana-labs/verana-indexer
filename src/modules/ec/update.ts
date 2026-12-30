import type { Handler, HandlerCtx } from '../../core/types'
import { requiredId, requiredTime } from '../_attrs'
import { ECOSYSTEM } from './entities'
import { closeVsRow, openVsRow, vsRowBody, vsRowsOf } from './vs_history'

const historyOf = async (ctx: HandlerCtx, id: number) =>
  (await vsRowsOf(ctx.trx, [id], ctx.block.height)).map(vsRowBody)

// The ecosystem moves to another entry of its controller: the open row closes with the window, a new one opens
export const updateEcosystem: Handler = async (ctx) => {
  const { event, trx, block } = ctx
  const id = requiredId(event, 'ecosystem_id')
  const vsId = requiredId(event, 'vs_id')
  const now = requiredTime(event, 'now')
  const transitionUntil = requiredTime(event, 'transition_until')
  const current = await ctx.store.get(trx, ECOSYSTEM, id, block.height)
  if (!current) throw new Error(`ec/update_ecosystem: ecosystem ${id} is not indexed`)
  const former = await historyOf(ctx, id)
  const closed = await closeVsRow(trx, { ecosystemId: id, at: now, height: block.height, transitionUntil })
  if (closed === null) throw new Error(`ec/update_ecosystem: ecosystem ${id} has no open identifier row`)
  await openVsRow(trx, { ecosystemId: id, vsId, at: now, height: block.height })
  // the history is read, not stored: the item carries both lists, the version only `vs_id`
  const changes = { vs_id: vsId, modified: block.timeNs }
  const history = await historyOf(ctx, id)
  const item = await ctx.items.emit(ctx, ECOSYSTEM, id, String(id), { ...changes, ecosystem_vs_history: history })
  item.previous.ecosystem_vs_history = former
  await ctx.store.write(trx, ECOSYSTEM, id, block.height, changes)
}
