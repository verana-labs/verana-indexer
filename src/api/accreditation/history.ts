import { ACCREDITATION_TYPE } from '../../modules/ac/entities'
import { applyIdPage, defineRoute, notFound, upToHeight } from '../framework'
import { ACTIVITY_COLUMNS, type ActivityRow, renderActivityItem } from '../indexer/activity'

export default defineRoute({
  path: '/v5/accreditation/history/{id}',
  response: 'HistoryEnvelope',
  pagination: 'id',
  handler: async (ctx) => {
    if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
    const id = String(ctx.params.id)
    const items = () =>
      upToHeight(
        ctx.db('activity_items').where({ entity_type: ACCREDITATION_TYPE, entity_key: id }),
        'height',
        ctx.view
      )
    if (!(await items().first('id'))) throw notFound(`no accreditation ${id}`)
    const rows = (await applyIdPage(items().select(...ACTIVITY_COLUMNS), ctx.page, 'id')) as ActivityRow[]
    return { entity_type: ACCREDITATION_TYPE, entity_key: id, activity: rows.map(renderActivityItem) }
  },
})
