import { authKey } from '../../modules/xr/values'
import { applyIdPage, type Body, notFound, type RouteCtx, upToHeight } from '../framework'
import { ACTIVITY_COLUMNS, type ActivityRow, renderActivityItem } from '../indexer/activity'
import { ratesAt } from './read'

// Item keys of every authorization the rate ever had, read from the authorization rows
async function authorizationKeys(ctx: RouteCtx, id: string): Promise<string[]> {
  const rows = (await ctx.db('exchange_rate_authorization_v').where('xr_id', id).distinct('feeder')) as {
    feeder: string
  }[]
  return rows.map((r) => authKey(id, r.feeder))
}

// The items of the rate, with those of its authorizations (keys `<xr_id>/<feeder>`) on request
export async function exchangeRateHistory(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const id = String(ctx.params.id)
  if (!(await ratesAt(ctx).where('v.entry_id', id).first('v.entry_id'))) throw notFound(`no exchange rate ${id}`)
  const keys = ctx.params.include_authorizations === true ? await authorizationKeys(ctx, id) : []
  const q = upToHeight(ctx.db('activity_items'), 'height', ctx.view).where((b) => {
    b.where({ entity_type: 'EXCHANGE_RATE', entity_key: id })
    if (keys.length > 0)
      b.orWhere((c) => c.where('entity_type', 'EXCHANGE_RATE_AUTHORIZATION').whereIn('entity_key', keys))
  })
  const rows = (await applyIdPage(q.select(...ACTIVITY_COLUMNS), ctx.page, 'id')) as ActivityRow[]
  return { entity_type: 'EXCHANGE_RATE', entity_key: id, activity: rows.map(renderActivityItem) }
}
