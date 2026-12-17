import { ACCREDITATION } from '../../modules/ac/entities'
import { defineRoute, notFound } from '../framework'
import { renderAccreditation, store } from './view'

export const TRUST_PARAMS = ['trust_data', 'trust_sections', 'trust_service_types', 'for_corporation_id']

export default defineRoute({
  path: '/v5/accreditation/get/{id}',
  response: 'Accreditation',
  later: TRUST_PARAMS,
  handler: async (ctx) => {
    const id = Number(ctx.params.id)
    const version = await store.get(ctx.db, ACCREDITATION, id, ctx.height)
    if (!version) throw notFound(`no accreditation ${id}`)
    return { accreditation: await renderAccreditation(ctx.db, version, ctx.height) }
  },
})
