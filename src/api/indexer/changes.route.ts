import { encodeInt64 } from '../../core/encode'
import { applyIdPage, defineRoute } from '../framework'
import { ACTIVITY_COLUMNS, type ActivityRow, renderActivityItem } from './activity'

export default defineRoute({
  path: '/v5/indexer/changes',
  response: 'ListChanges',
  pagination: 'id',
  // processing order, and no sort parameter
  page: { sort: false, order: 'asc' },
  handler: async (ctx) => {
    if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
    const rows = (await applyIdPage(
      ctx
        .db('activity_items')
        .select(...ACTIVITY_COLUMNS)
        .where('height', ctx.height),
      ctx.page,
      'id'
    )) as ActivityRow[]
    // blocks above the last processed one are not indexed yet
    const next = await ctx
      .db('activity_items')
      .where('height', '>', ctx.height)
      .where('height', '<=', ctx.view.processedHeight)
      .min('height as height')
      .first()
    return {
      next_change_at: next?.height == null ? null : encodeInt64(next.height),
      activity: rows.map(renderActivityItem),
    }
  },
})
