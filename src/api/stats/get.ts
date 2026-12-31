import { bucketStartNs } from '../../modules/stats/buckets'
import type { Granularity } from '../../modules/stats/metrics'
import { type RowSelector, readStatsRow } from '../../modules/stats/read'
import { type Body, badRequest, notFound, type RouteCtx } from '../framework'
import { renderStatsEntry, safeId, scopeId } from './shared'

const KEY = ['granularity', 'timestamp', 'entity_type', 'entity_id'] as const

// One row by its id or by its natural key, as the index held it after the response block
export async function getStats(ctx: RouteCtx): Promise<Body> {
  const p = ctx.params
  let selector: RowSelector
  if (p.id !== undefined) {
    if (KEY.some((name) => p[name] !== undefined)) throw badRequest('give id or the natural key, not both')
    selector = { id: safeId(p.id) }
  } else {
    for (const name of ['granularity', 'timestamp', 'entity_type'] as const) {
      if (p[name] === undefined) throw badRequest('give id or the full natural key')
    }
    const entityId = scopeId(p.entity_type, p.entity_id)
    const granularity = p.granularity as Granularity
    // a time that is not a bucket start has no row
    if (bucketStartNs(p.timestamp, granularity) !== p.timestamp) throw notFound('no such row')
    selector = {
      granularity,
      bucketNs: p.timestamp,
      entityType: p.entity_type,
      entityId: safeId(entityId),
    }
  }
  const row = await readStatsRow(ctx.db, selector, ctx.height)
  if (row === null) throw notFound('no such row')
  return { stats: renderStatsEntry(row) }
}
