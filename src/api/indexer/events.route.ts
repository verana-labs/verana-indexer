import { applyAfterIdPage, defineRoute } from '../framework'
import { itemOfRow, renderIndexerEvents } from './indexer_event'
import { filterOfParams, filterParams, resolveFilter, whereSql } from './selection'

export default defineRoute({
  path: '/v5/indexer/events',
  methods: ['GET', 'POST'],
  maxQueryBytes: 8192,
  response: 'ListIndexerEvents',
  params: filterParams(),
  pagination: 'after-id',
  page: { limit: { min: 1, max: 1024, default: 100 } },
  handler: async (ctx) => {
    if (ctx.page.kind !== 'after-id') throw new Error('after-id page expected')
    const filter = filterOfParams(ctx.params)
    const resolution = await resolveFilter(ctx.db, filter)
    const query = ctx
      .db('activity_items')
      .select('activity_items.*')
      .where(whereSql(filter, ctx.height, resolution, { id: ctx.page.afterId, height: ctx.page.afterBlockHeight }))
    const rows = await applyAfterIdPage(query, ctx.page, { id: 'activity_items.id', height: 'activity_items.height' })
    const events = await renderIndexerEvents(ctx.db, rows.map(itemOfRow))
    return {
      events,
      count: events.length,
      after_block_height: ctx.page.afterBlockHeight.toString(),
      next_after_id: events.length === 0 ? null : events[events.length - 1].id,
      last_processed_height: String(ctx.view.processedHeight),
    }
  },
})
