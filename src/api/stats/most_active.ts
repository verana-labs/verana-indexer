import { encodeTimeNs } from '../../core/encode'
import { blockTimeNs } from '../../core/store/block_time'
import { mostActive } from '../../modules/stats/aggregate'
import { bucketStartNs, HOUR_NS, runsOf, tileRange } from '../../modules/stats/buckets'
import { type Body, badRequest, type RouteCtx, responseTimeNs } from '../framework'

export const RANKED_TYPES = ['ECOSYSTEM', 'CREDENTIAL_SCHEMA', 'VERIFIABLE_SERVICE', 'CORPORATION'] as const

// Entities of one type ranked by the exchanges recorded in their scope over a range of whole hours
export async function listMostActive(ctx: RouteCtx): Promise<Body> {
  const p = ctx.params
  const origin = await blockTimeNs(ctx.db, ctx.state.segments[0].initialHeight)
  if (origin === null) throw new Error('the first indexed block has no stored time')
  const from: bigint = p.timestamp_from ?? bucketStartNs(origin, 'HOUR')
  const until: bigint = p.timestamp_until ?? bucketStartNs(await responseTimeNs(ctx), 'HOUR') + HOUR_NS
  for (const [name, value] of [
    ['timestamp_from', from],
    ['timestamp_until', until],
  ] as const) {
    if (value % HOUR_NS !== BigInt(0)) throw badRequest(`${name} must be on a whole hour`)
  }
  if (until <= from) throw badRequest('timestamp_until must be after timestamp_from')
  const ranked = await mostActive(ctx.db, {
    entityType: p.entity_type,
    runs: runsOf(tileRange(from, until)),
    height: ctx.height,
    limit: p.limit,
  })
  return {
    entity_type: p.entity_type,
    timestamp_from: encodeTimeNs(from, 'seconds'),
    timestamp_until: encodeTimeNs(until, 'seconds'),
    entities: ranked.map((e) => ({
      entity_id: String(e.entityId),
      issued: Number(e.issued),
      verified: Number(e.verified),
      total: Number(e.issued + e.verified),
    })),
  }
}
