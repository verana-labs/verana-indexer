import type { Knex } from 'knex'
import { applyIdPage, type Body, type RouteCtx, responseTimeNs } from '../framework'
import { type Row, ratesAt, renderRate, whereExpiresAfter } from './read'

const COLUMNS = ['base_asset_type', 'base_asset', 'quote_asset_type', 'quote_asset', 'state'] as const

// Rates at the response block, filters joined by AND; `usable` is read at the time of that block
export async function listExchangeRates(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  const nowNs = await responseTimeNs(ctx)
  const q = ratesAt(ctx)
  for (const name of COLUMNS) if (p[name] !== undefined) q.where(`v.${name}`, p[name])
  if (p.expires !== undefined) whereExpiresAfter(q, p.expires as bigint)
  if (p.usable !== undefined) {
    const usable = (b: Knex.QueryBuilder) => b.where('v.state', true).where('v.expires', '>', nowNs.toString())
    if (p.usable === true) q.where(usable)
    else q.whereNot(usable)
  }
  const rows = (await applyIdPage(q.select('v.*'), ctx.page, 'v.entry_id')) as Row[]
  return { exchange_rates: rows.map((r) => renderRate(r, nowNs)) }
}
