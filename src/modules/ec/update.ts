import { writeEntity } from '../../core/activity/write_entity'
import type { Handler } from '../../core/types'
import { requiredId, requiredTime } from '../_attrs'
import { ECOSYSTEM } from './entities'
import { closeVsRow, openVsRow } from './vs_history'

// The ecosystem moves to another entry of its controller: the open row closes with the window, a new one opens
export const updateEcosystem: Handler = async (ctx) => {
  const { event, trx, block } = ctx
  const id = requiredId(event, 'ecosystem_id')
  const vsId = requiredId(event, 'vs_id')
  const now = requiredTime(event, 'now')
  const transitionUntil = requiredTime(event, 'transition_until')
  const current = await ctx.store.get(trx, ECOSYSTEM, id, block.height)
  if (!current) throw new Error(`ec/update_ecosystem: ecosystem ${id} is not indexed`)
  const closed = await closeVsRow(trx, { ecosystemId: id, at: now, height: block.height, transitionUntil })
  if (closed === null) throw new Error(`ec/update_ecosystem: ecosystem ${id} has no open identifier row`)
  await openVsRow(trx, { ecosystemId: id, vsId, at: now, height: block.height })
  await writeEntity(ctx, ECOSYSTEM, id, String(id), { vs_id: vsId })
}
