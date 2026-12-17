import { atHeight, type Body, notFound, type RouteCtx } from '../framework'
import { renderCorporations } from './read'

// The corporation at the response block, 404 when it does not exist yet
export async function getCorporation(ctx: RouteCtx): Promise<Body> {
  const rows = await atHeight(ctx.db('corporation_v as v'), ctx.view, { alias: 'v', current: true })
    .where('v.entry_id', String(ctx.params.id))
    .select('v.*')
  if (rows.length === 0) throw notFound(`no corporation ${ctx.params.id}`)
  return { corporation: (await renderCorporations(ctx, rows))[0] }
}
