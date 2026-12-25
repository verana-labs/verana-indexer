import { TRUST_DEPOSIT_TYPE } from '../../modules/td/trust_deposit'
import { applyIdPage, type Body, notFound, type RouteCtx, upToHeight } from '../framework'
import { ACTIVITY_COLUMNS, type ActivityRow, renderActivityItem } from '../indexer/activity'
import { renderTrustDeposits, TRUST_DEPOSITS, tdAt } from './td_rows'

// The trust deposit of a corporation at the response block
export async function getTrustDeposit(ctx: RouteCtx): Promise<Body> {
  const id = String(ctx.params.corporation_id)
  const rows = await tdAt(ctx).where('t.entry_id', id).select('t.*')
  if (rows.length === 0) throw notFound(`no trust deposit of corporation ${id}`)
  return { trust_deposit: (await renderTrustDeposits(ctx, rows))[0] }
}

// The items of the trust deposit of a corporation
export async function trustDepositHistory(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const id = String(ctx.params.corporation_id)
  const seen = await ctx
    .db(TRUST_DEPOSITS)
    .where('entry_id', id)
    .where('valid_from', '<=', ctx.height)
    .first('entry_id')
  if (!seen) throw notFound(`no trust deposit of corporation ${id}`)
  const items = upToHeight(
    ctx.db('activity_items').where({ entity_type: TRUST_DEPOSIT_TYPE, entity_key: id }),
    'height',
    ctx.view
  )
  const rows = (await applyIdPage(items.select(...ACTIVITY_COLUMNS), ctx.page, 'id')) as ActivityRow[]
  return { entity_type: TRUST_DEPOSIT_TYPE, entity_key: id, activity: rows.map(renderActivityItem) }
}
