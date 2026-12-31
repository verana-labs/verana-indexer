import { PARTICIPATION_TRUST_DEPOSIT_TYPE } from '../../modules/td/participation'
import { applyIdPage, type Body, notFound, type RouteCtx, upToHeight } from '../framework'
import { ACTIVITY_COLUMNS, type ActivityRow, renderActivityItem } from '../indexer/activity'
import { keyOf } from './key'
import { DEPOSITS, entriesOfKey } from './view'

// The items of every deposit row of the participation
export async function participationHistory(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const key = keyOf(ctx.params)
  const seen = await ctx
    .db(DEPOSITS)
    .whereIn('entry_id', entriesOfKey(ctx.db, key))
    .where('valid_from', '<=', ctx.height)
    .first('entry_id')
  if (!seen) throw notFound(`no participation deposit ${key}`)
  const items = upToHeight(
    ctx.db('activity_items').where({ entity_type: PARTICIPATION_TRUST_DEPOSIT_TYPE, entity_key: key }),
    'height',
    ctx.view
  )
  const rows = (await applyIdPage(items.select(...ACTIVITY_COLUMNS), ctx.page, 'id')) as ActivityRow[]
  return { entity_type: PARTICIPATION_TRUST_DEPOSIT_TYPE, entity_key: key, activity: rows.map(renderActivityItem) }
}
