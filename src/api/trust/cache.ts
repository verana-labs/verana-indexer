import type { ResolvedNames } from '../../resolver/eval'
import type { ApiConfig } from '../config'
import type { RouteCtx } from '../framework'
import { resolverOf, whitelistVersionOf } from './open'

// The resolved names of an entry with none: the object is always present, its four members null
export const NO_NAMES: ResolvedNames = Object.freeze({
  service_name: null,
  controller_name: null,
  controller_kind: null,
  trusted: null,
})

// What `trusted`, `q` and `resolved_names` read for an entry at the response block
export interface Derived {
  trusted: boolean
  names: ResolvedNames
  // the entry's identifier at the block; null when the entry is not indexed
  vid: string | null
}

// Values derived at the head, kept while the inputs they were derived from are the ones of the head: the stamp of a
// value is the segment, the height and the whitelist version. A read at another height, or at a past block, never
// takes a value from here, and a write that was derived under an older stamp is dropped.
class HeadCache {
  private stamp = ''
  private height = -1
  private readonly values = new Map<string, Derived>()

  // The stamp the request works under; null when it cannot use the cache because it is older than the cached values
  open(segment: number, height: number, whitelist: number): string | null {
    if (height < this.height) return null
    const stamp = `${segment}:${height}:${whitelist}`
    if (stamp !== this.stamp) {
      this.values.clear()
      this.stamp = stamp
      this.height = height
    }
    return stamp
  }

  get(stamp: string, id: string): Derived | undefined {
    return stamp === this.stamp ? this.values.get(id) : undefined
  }

  put(stamp: string, id: string, value: Derived): void {
    if (stamp === this.stamp) this.values.set(id, value)
  }
}

const caches = new WeakMap<ApiConfig, HeadCache>()

function cacheOf(ctx: RouteCtx): HeadCache {
  let c = caches.get(ctx.config)
  if (!c) {
    c = new HeadCache()
    caches.set(ctx.config, c)
  }
  return c
}

async function deriveOne(ctx: RouteCtx, vsId: string): Promise<Derived> {
  const resolver = await resolverOf(ctx)
  const entry = await resolver.cx.entry(vsId)
  if (!entry) return { trusted: false, names: NO_NAMES, vid: null }
  const [trusted, names] = await Promise.all([resolver.trustedOf(vsId), resolver.namesOf(vsId)])
  return { trusted, names: names ?? NO_NAMES, vid: entry.currentVid }
}

const BATCH = 512

// The derived values of the entries at the response block. The head serves them from the cache when the stamp holds;
// a past block evaluates directly.
export async function derivedOf(ctx: RouteCtx, vsIds: readonly string[]): Promise<Map<string, Derived>> {
  const out = new Map<string, Derived>()
  const wanted = [...new Set(vsIds)]
  const head = ctx.view.current
  const cache = head ? cacheOf(ctx) : null
  const stamp = cache?.open(ctx.view.segment.seq, ctx.height, await whitelistVersionOf(ctx)) ?? null
  const missing: string[] = []
  for (const id of wanted) {
    const hit = stamp === null ? undefined : cache?.get(stamp, id)
    if (hit) out.set(id, hit)
    else missing.push(id)
  }
  for (let at = 0; at < missing.length; at += BATCH) {
    const part = missing.slice(at, at + BATCH)
    const values = await Promise.all(part.map((id) => deriveOne(ctx, id)))
    part.forEach((id, i) => {
      out.set(id, values[i])
      if (stamp !== null) cache?.put(stamp, id, values[i])
    })
  }
  return out
}
