import { type Body, notFound, type RouteCtx } from '../framework'
import { gfvTable, renderVersions } from './view'

// One version with its documents, 404 when it does not exist at the response block
export async function getVersion(ctx: RouteCtx): Promise<Body> {
  const rows = await gfvTable(ctx).where('v.entry_id', String(ctx.params.id)).select('v.*')
  if (rows.length === 0) throw notFound(`no governance framework version ${ctx.params.id}`)
  return { version: (await renderVersions(ctx, rows, ctx.params.preferred_language))[0] }
}
