import { CREDENTIAL_SCHEMA, CREDENTIAL_SCHEMA_TYPE } from '../../modules/cs/entities'
import { applyIdPage, defineRoute, notFound, upToHeight } from '../framework'
import { ACTIVITY_COLUMNS, type ActivityRow, renderActivityItem } from '../indexer/activity'
import { store } from './view'

export default defineRoute({
  path: '/v5/credential-schema/history/{id}',
  response: 'HistoryEnvelope',
  pagination: 'id',
  handler: async (ctx) => {
    if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
    const id = Number(ctx.params.id)
    if (!(await store.get(ctx.db, CREDENTIAL_SCHEMA, id, ctx.height))) throw notFound(`no credential schema ${id}`)
    const items = upToHeight(
      ctx.db('activity_items').where({ entity_type: CREDENTIAL_SCHEMA_TYPE, entity_key: String(id) }),
      'height',
      ctx.view
    )
    const rows = (await applyIdPage(items.select(...ACTIVITY_COLUMNS), ctx.page, 'id')) as ActivityRow[]
    return { entity_type: CREDENTIAL_SCHEMA_TYPE, entity_key: String(id), activity: rows.map(renderActivityItem) }
  },
})
