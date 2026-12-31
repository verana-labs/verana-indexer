// Replaces where the evaluator of a request reads its state, for tests that serve a world held in memory
import { jest } from '@jest/globals'
import type { RouteCtx } from '../../src/api/framework'
import * as open from '../../src/api/trust/open'
import type { Resolver } from '../../src/resolver/eval'

// null leaves the request to the evaluator over SQL
export type OpenResolver = (ctx: RouteCtx) => Promise<Resolver | null>

let spy: { mockRestore(): void } | null = null

export function overrideOpenResolver(replacement: OpenResolver | null): void {
  spy?.mockRestore()
  spy = null
  if (replacement === null) return
  const real = open.resolverOf
  const opened = new WeakMap<RouteCtx, Promise<Resolver>>()
  spy = jest.spyOn(open, 'resolverOf').mockImplementation((ctx) => {
    let r = opened.get(ctx)
    if (!r) {
      r = replacement(ctx).then((o) => o ?? real(ctx))
      opened.set(ctx, r)
    }
    return r
  })
}
