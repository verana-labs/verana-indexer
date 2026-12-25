import { ACCREDITATION } from '../../modules/ac/entities'
import { defineRoute, notFound, responseTimeNs } from '../framework'
import { enrich, trustParams, trustRequestOf, trustRequires } from '../trust'
import { addActionFields, FOR_CORPORATION, stateReadsOf } from './actions'
import { renderAccreditation, store } from './view'

export default defineRoute({
  path: '/v5/accreditation/get/{id}',
  response: 'Accreditation',
  params: [FOR_CORPORATION, ...trustParams],
  requires: trustRequires,
  handler: async (ctx) => {
    const trust = trustRequestOf(ctx.params)
    const id = Number(ctx.params.id)
    const version = await store.get(ctx.db, ACCREDITATION, id, ctx.height)
    if (!version) throw notFound(`no accreditation ${id}`)
    const accreditation = await renderAccreditation(
      ctx.db,
      version,
      ctx.height,
      ctx.view.current,
      await responseTimeNs(ctx),
      await stateReadsOf(ctx)
    )
    await addActionFields(ctx, [{ id, body: accreditation }], ctx.params.for_corporation_id)
    await enrich(ctx, [{ body: accreditation, vsId: String(version.fields.vs_id) }], { names: true, trust })
    return { accreditation }
  },
})
