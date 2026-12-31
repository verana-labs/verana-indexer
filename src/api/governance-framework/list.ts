import { applyIdPage, type Body, badRequest, notFound, type RouteCtx } from '../framework'
import { networkAt } from './network'
import { gfvTable, renderVersions, versionsOf } from './view'

// The versions of one subject at the response block; ascending id is ascending version
export async function listVersions(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  const subjects = [p.ecosystem_id !== undefined, p.corporation_id !== undefined, p.network === true].filter(Boolean)
  if (subjects.length !== 1)
    throw badRequest('exactly one of ecosystem_id, corporation_id and network=true is required')

  const q = gfvTable(ctx)
  if (p.ecosystem_id !== undefined) {
    const owner = await versionsOf(ctx, 'ecosystem_v', 'e')
      .where('e.entry_id', String(p.ecosystem_id))
      .first('e.active_version')
    if (!owner) throw notFound(`no ecosystem ${p.ecosystem_id}`)
    q.where('v.ecosystem_id', String(p.ecosystem_id))
    if (p.active_only === true) q.where('v.version', owner.active_version)
  } else if (p.corporation_id !== undefined) {
    const owner = await versionsOf(ctx, 'corporation_v', 'c')
      .where('c.entry_id', String(p.corporation_id))
      .first('c.active_version')
    if (!owner) throw notFound(`no corporation ${p.corporation_id}`)
    q.where('v.corporation_id', String(p.corporation_id))
    if (p.active_only === true) q.where('v.version', owner.active_version)
  } else {
    const network = await networkAt(ctx)
    q.whereIn('v.entry_id', network.ids)
    if (p.active_only === true) {
      if (network.inForce === null) q.whereRaw('false')
      else q.where('v.entry_id', String(network.inForce.gfvId))
    }
  }
  const rows = await applyIdPage(q.select('v.*'), ctx.page, 'v.entry_id')
  return { versions: await renderVersions(ctx, rows, p.preferred_language) }
}
