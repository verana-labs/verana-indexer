import { writeEntity } from '../../core/activity/write_entity'
import { msgField } from '../../core/batch/msg_fields'
import type { Handler } from '../../core/types'
import { messageOf, requiredId } from '../_attrs'
import { moveEcosystem } from '../stats/m7_metrics'
import { ECOSYSTEM } from './entities'

// The event names the ecosystem only; the direction is the message's `archive` (proto3 leaves a false out)
export const archiveEcosystem: Handler = async (ctx) => {
  const { event, batch, trx, block } = ctx
  const id = requiredId(event, 'ecosystem_id')
  const archived = msgField(messageOf(batch.msg, event), 'archive') === 'true'
  const current = await ctx.store.get(trx, ECOSYSTEM, id, block.height)
  if (!current) throw new Error(`ec/archive_ecosystem: ecosystem ${id} is not indexed`)
  await writeEntity(ctx, ECOSYSTEM, id, String(id), { archived, archived_at: archived ? block.timeNs : null })
  moveEcosystem(ctx, id, archived)
}
