import { applyIdPage, type Body, type RouteCtx, responseTimeNs } from '../framework'
import { authorizationsAt, type Row, renderAuthorization } from './read'

// Authorizations at the response block; deleted rows only with `include_deleted`
export async function listAuthorizations(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  const nowNs = await responseTimeNs(ctx)
  const q = authorizationsAt(ctx)
  if (p.xr_id !== undefined) q.where('v.xr_id', String(p.xr_id))
  if (p.feeder !== undefined) q.where('v.feeder', p.feeder.text)
  if (p.include_deleted !== true) q.where('v.deleted', false)
  if (p.only_active === true) q.where('v.deleted', false).where('v.expiration', '>', nowNs.toString())
  const rows = (await applyIdPage(q.select('v.*'), ctx.page, 'v.entry_id')) as Row[]
  return { authorizations: rows.map((r) => renderAuthorization(r, nowNs)) }
}
