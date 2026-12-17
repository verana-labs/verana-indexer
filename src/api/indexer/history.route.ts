import {
  applyIdPage,
  badRequest,
  defineRoute,
  notFound,
  ParseError,
  param,
  stringParser,
  upToHeight,
} from '../framework'
import { ACTIVITY_COLUMNS, type ActivityRow, renderActivityItem } from './activity'
import { entityTypeParser, KEY_PARSERS } from './entity_keys'

export default defineRoute({
  path: '/v5/indexer/history',
  response: 'HistoryEnvelope',
  pagination: 'id',
  params: [
    param('entity_type', entityTypeParser, { required: true }),
    param('entity_key', stringParser(512), { required: true }),
  ],
  handler: async (ctx) => {
    if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
    const type = ctx.params.entity_type as keyof typeof KEY_PARSERS
    let key: string
    try {
      key = KEY_PARSERS[type](ctx.params.entity_key)
    } catch (error) {
      if (error instanceof ParseError) throw badRequest(`parameter entity_key ${error.message}`)
      throw error
    }
    const items = () =>
      upToHeight(ctx.db('activity_items').where({ entity_type: type, entity_key: key }), 'height', ctx.view)
    if (!(await items().first('id'))) throw notFound(`no ${type} with key ${key}`)
    const rows = (await applyIdPage(items().select(...ACTIVITY_COLUMNS), ctx.page, 'id')) as ActivityRow[]
    return { entity_type: type, entity_key: key, activity: rows.map(renderActivityItem) }
  },
})
