import { type Body, notFound, type RouteCtx } from '../framework'
import { renderEcosystems, versions } from './view'

// The ecosystem at the response block, 404 when it does not exist yet
export async function getEcosystem(ctx: RouteCtx): Promise<Body> {
  const rows = await versions(ctx, 'ecosystem_v', 'v').where('v.entry_id', String(ctx.params.id)).select('v.*')
  if (rows.length === 0) throw notFound(`no ecosystem ${ctx.params.id}`)
  return { ecosystem: (await renderEcosystems(ctx, rows))[0] }
}
