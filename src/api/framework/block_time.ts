import { blockTimeNs } from '../../core/store/block_time'
import type { RouteCtx } from './route'

const held = new WeakMap<RouteCtx, Promise<bigint>>()

async function read(ctx: RouteCtx): Promise<bigint> {
  const time = (await blockTimeNs(ctx.db, ctx.height)) ?? ctx.state.processedTimeNs
  if (time === null) throw new Error(`block ${ctx.height} is not indexed`)
  return time
}

// Time of the response block, read once per request
export function responseTimeNs(ctx: RouteCtx): Promise<bigint> {
  let time = held.get(ctx)
  if (!time) {
    time = read(ctx)
    held.set(ctx, time)
  }
  return time
}
