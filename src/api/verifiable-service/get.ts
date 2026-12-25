import { VERIFIABLE_SERVICE } from '../../modules/vs/entities'
import { seenAt, type VidHistoryRow, vidRowsOfVid, viewOfRow } from '../../modules/vs/vid_history'
import type { RouteCtx } from '../framework'
import { type Body, badRequest, defineRoute, notFound, param, responseTimeNs, stringParser } from '../framework'
import { enrich, trustParams, trustRequestOf, trustRequires } from '../trust'
import { renderServices, rowFields, store } from './view'

export const getById = defineRoute({
  path: '/v5/verifiable-service/get/{id}',
  response: 'GetVerifiableServiceResponse',
  params: trustParams,
  requires: trustRequires,
  handler: async (ctx) => {
    const trust = trustRequestOf(ctx.params)
    const id = Number(ctx.params.id)
    const version = await store.get(ctx.db, VERIFIABLE_SERVICE, id, ctx.height)
    if (!version) throw notFound(`no verifiable service ${id}`)
    const [service] = await renderServices(ctx, [version])
    await enrich(ctx, [{ body: service, vsId: String(id) }], { names: true, trust })
    return { verifiable_service: service }
  },
})

// The DID lookup of one entry's row: `VidMatch`
export async function vidMatches(ctx: RouteCtx, rows: VidHistoryRow[], match: 'CURRENT' | 'FORMER'): Promise<Body[]> {
  const out: Body[] = []
  for (const row of rows) {
    const version = await store.get(ctx.db, VERIFIABLE_SERVICE, row.vsId, ctx.height)
    if (!version) throw new Error(`entry ${row.vsId} of a vid_history row is not indexed`)
    const seen = seenAt(row, ctx.height)
    const { vid, ...rest } = rowFields(seen)
    out.push({
      vs_id: String(row.vsId),
      corporation_id: String(version.fields.corporation_id),
      vid,
      current_vid: version.fields.vid as string,
      match,
      ...rest,
    })
  }
  return out
}

export const getByVid = defineRoute({
  path: '/v5/verifiable-service/get',
  response: 'GetVerifiableServiceResponse',
  params: [param('vid', stringParser(2048), { required: true }), ...trustParams],
  requires: trustRequires,
  handler: async (ctx) => {
    const trust = trustRequestOf(ctx.params)
    const at = await responseTimeNs(ctx)
    const views = (await vidRowsOfVid(ctx.db, ctx.params.vid, ctx.height)).map((r) => viewOfRow(r, ctx.height, at))
    const current = views.filter((v) => v.current).sort((a, b) => a.row.vsId - b.row.vsId)[0]
    const formerRows = views
      .filter((v) => v.windowOpen)
      .map((v) => v.row)
      .sort((a, b) => (b.replacedHeight as number) - (a.replacedHeight as number) || b.id - a.id)
    if (!current && formerRows.length === 0) throw notFound('the identifier has no holder at this block')
    let service: Body | null = null
    if (current) {
      const version = await store.get(ctx.db, VERIFIABLE_SERVICE, current.row.vsId, ctx.height)
      if (!version) throw badRequest('unreachable')
      service = (await renderServices(ctx, [version]))[0]
      await enrich(ctx, [{ body: service, vsId: String(current.row.vsId) }], { names: true, trust })
    }
    return { verifiable_service: service, former_holders: await vidMatches(ctx, formerRows, 'FORMER') }
  },
})
