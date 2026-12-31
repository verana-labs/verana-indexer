import { defineRoute } from '../framework'
import { itemOfRow, renderIndexerEvents } from './indexer_event'
import { filterOfParams, filterParams, resolveFilter, selectEventRows } from './selection'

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
    const rows = await selectEventRows(ctx.db, filter, ctx.height, resolution, ctx.page)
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
