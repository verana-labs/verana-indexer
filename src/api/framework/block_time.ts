import { blockTimeNs } from '../../core/store/block_time'
import type { RouteCtx } from './route'

// Time of the response block
export async function responseTimeNs(ctx: RouteCtx): Promise<bigint> {
  const time = (await blockTimeNs(ctx.db, ctx.height)) ?? ctx.state.processedTimeNs
  if (time === null) throw new Error(`block ${ctx.height} is not indexed`)
  return time
}
