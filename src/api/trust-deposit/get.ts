import { type Body, notFound, type RouteCtx } from '../framework'
import { addParticipationActions } from './actions'
import { keyOf } from './key'
import { pegOf } from './ledger'
import { depositsAt, entriesOfKey, renderDeposits } from './view'

// The live deposit of the key, else the latest deleted one
export async function getParticipationDeposit(ctx: RouteCtx): Promise<Body> {
  const key = keyOf(ctx.params)
  const row = await depositsAt(ctx)
    .whereIn('v.entry_id', entriesOfKey(ctx.db, key))
    .orderBy([
      { column: 'v.deleted' },
      { column: 'v.deleted_height', order: 'desc' },
      { column: 'v.entry_id', order: 'desc' },
    ])
    .first('v.*')
  if (!row) throw notFound(`no participation deposit ${key}`)
  const [deposit] = await renderDeposits(ctx, [row])
  await addParticipationActions(ctx, [deposit], ctx.params.for_corporation_id)
  return { participation_trust_deposit: deposit, tu_peg_value: await pegOf(ctx) }
}
