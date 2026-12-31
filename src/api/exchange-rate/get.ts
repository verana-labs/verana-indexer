import { type Body, badRequest, notFound, type RouteCtx, responseTimeNs } from '../framework'
import { authorizationsAt, type Row, ratesAt, renderAuthorization, renderRate, whereExpiresAfter } from './read'

const PAIR = ['base_asset_type', 'base_asset', 'quote_asset_type', 'quote_asset'] as const

// The rate by id or by its pair, filtered by `state` and a strictly later `expires`; 404 when no rate remains
export async function getExchangeRate(ctx: RouteCtx): Promise<Body> {
  const p = ctx.params
  const given = PAIR.filter((name) => p[name] !== undefined)
  if (p.id !== undefined && given.length > 0) throw badRequest('give id or the four asset fields, not both')
  if (p.id === undefined && given.length !== PAIR.length) throw badRequest('give id or all four asset fields')

  const q = ratesAt(ctx)
  if (p.id !== undefined) q.where('v.entry_id', String(p.id))
  else for (const name of PAIR) q.where(`v.${name}`, p[name])
  if (p.state !== undefined) q.where('v.state', p.state)
  if (p.expires !== undefined) whereExpiresAfter(q, p.expires as bigint)
  const row = await q.select('v.*').first()
  if (!row) throw notFound('no exchange rate matches')

  const nowNs = await responseTimeNs(ctx)
  const auths = (await authorizationsAt(ctx)
    .where('v.xr_id', String(row.entry_id))
    .where('v.deleted', false)
    .orderBy('v.entry_id', 'asc')
    .select('v.*')) as Row[]
  return {
    exchange_rate: renderRate(row, nowNs),
    authorizations: auths.map((a) => renderAuthorization(a, nowNs)),
  }
}
