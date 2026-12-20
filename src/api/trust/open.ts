import type { Resolver } from '../../resolver/eval'
import { ecsWhitelistAt } from '../../resolver/whitelist'
import { stateReadsOf } from '../accreditation/actions'
import { type RouteCtx, responseTimeNs } from '../framework'
import { resolverAt } from '../verifiable-trust/context'

const opened = new WeakMap<RouteCtx, Promise<Resolver>>()

async function openSql(ctx: RouteCtx): Promise<Resolver> {
  const timeNs = await responseTimeNs(ctx)
  return resolverAt(ctx.db, ctx.state, { height: ctx.height, timeNs, head: ctx.view.current }, await stateReadsOf(ctx))
}

// The evaluator of the request at its response block; its reads and verdicts are shared by everything the request asks
export function resolverOf(ctx: RouteCtx): Promise<Resolver> {
  let r = opened.get(ctx)
  if (!r) {
    r = openSql(ctx)
    opened.set(ctx, r)
  }
  return r
}

// The version of the whitelist in force at the response block, for the cache stamp
export async function whitelistVersionOf(ctx: RouteCtx): Promise<number> {
  return (await ecsWhitelistAt(ctx.db, ctx.height))?.fromHeight ?? 0
}
