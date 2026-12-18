import { ACCREDITATION } from '../../modules/ac/entities'
import { defineRoute, notFound, responseTimeNs } from '../framework'
import { addActionFields, FOR_CORPORATION, stateReadsOf } from './actions'
import { renderAccreditation, store } from './view'

export const TRUST_PARAMS = ['trust_data', 'trust_sections', 'trust_service_types']

export default defineRoute({
  path: '/v5/accreditation/get/{id}',
  response: 'Accreditation',
  params: [FOR_CORPORATION],
  later: TRUST_PARAMS,
  handler: async (ctx) => {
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
    return { accreditation }
  },
})
