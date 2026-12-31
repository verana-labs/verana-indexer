import { type Body, notFound, type RouteCtx } from '../framework'
import { enrich, trustRequestOf } from '../trust'
import { renderEcosystems, versions } from './view'

// The ecosystem at the response block, 404 when it does not exist yet
export async function getEcosystem(ctx: RouteCtx): Promise<Body> {
  const trust = trustRequestOf(ctx.params)
  const rows = await versions(ctx, 'ecosystem_v', 'v').where('v.entry_id', String(ctx.params.id)).select('v.*')
  if (rows.length === 0) throw notFound(`no ecosystem ${ctx.params.id}`)
  const ecosystem = (await renderEcosystems(ctx, rows))[0]
  await enrich(ctx, [{ body: ecosystem, vsId: String(rows[0].vs_id) }], { names: true, trust })
  return { ecosystem }
}
