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

// The head's whitelist version, kept for the block it was read at: a version that starts later is not in force there
const atHead = new WeakMap<object, { block: string; version: number }>()

// The version of the whitelist in force at the response block, for the cache stamp
export async function whitelistVersionOf(ctx: RouteCtx): Promise<number> {
  const block = `${ctx.view.segment.seq}:${ctx.height}`
  const held = ctx.view.current ? atHead.get(ctx.config) : undefined
  if (held && held.block === block) return held.version
  const version = (await ecsWhitelistAt(ctx.db, ctx.height))?.fromHeight ?? 0
  if (ctx.view.current) atHead.set(ctx.config, { block, version })
  return version
}
