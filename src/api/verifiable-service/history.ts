import { VERIFIABLE_SERVICE, VERIFIABLE_SERVICE_TYPE } from '../../modules/vs/entities'
import { applyIdPage, defineRoute, notFound, upToHeight } from '../framework'
import { ACTIVITY_COLUMNS, type ActivityRow, renderActivityItem } from '../indexer/activity'
import { store } from './view'

export default defineRoute({
  path: '/v5/verifiable-service/history/{id}',
  response: 'HistoryEnvelope',
  pagination: 'id',
  handler: async (ctx) => {
    if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
    const id = Number(ctx.params.id)
    if (!(await store.get(ctx.db, VERIFIABLE_SERVICE, id, ctx.height))) throw notFound(`no verifiable service ${id}`)
    const items = upToHeight(
      ctx.db('activity_items').where({ entity_type: VERIFIABLE_SERVICE_TYPE, entity_key: String(id) }),
      'height',
      ctx.view
    )
    const rows = (await applyIdPage(items.select(...ACTIVITY_COLUMNS), ctx.page, 'id')) as ActivityRow[]
    return { entity_type: VERIFIABLE_SERVICE_TYPE, entity_key: String(id), activity: rows.map(renderActivityItem) }
  },
})
