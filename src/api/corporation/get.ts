import { atHeight, type Body, notFound, type RouteCtx } from '../framework'
import { enrich, trustRequestOf } from '../trust'
import { renderCorporations } from './read'

// The corporation at the response block, 404 when it does not exist yet
export async function getCorporation(ctx: RouteCtx): Promise<Body> {
  const trust = trustRequestOf(ctx.params)
  const rows = await atHeight(ctx.db('corporation_v as v'), ctx.view, { alias: 'v', current: true })
    .where('v.entry_id', String(ctx.params.id))
    .select('v.*')
  if (rows.length === 0) throw notFound(`no corporation ${ctx.params.id}`)
  const corporation = (await renderCorporations(ctx, rows))[0]
  await enrich(ctx, [{ body: corporation, vsId: rows[0].vs_id === null ? null : String(rows[0].vs_id) }], {
    names: true,
    trust,
  })
  return { corporation }
}
