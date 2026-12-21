import { normaliseWords, type ResolvedNames } from '../../resolver/eval'
import type { ApiConfig } from '../config'
import type { Body, RouteCtx } from '../framework'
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
  // the normalised words of the two names, read by `q`; set on first use
  pool?: string[]
}

// Values derived at the head, kept while the inputs they were derived from are the ones of the head: the stamp of a
// value is the segment, the height and the whitelist version. A read at another height, or at a past block, never
// takes a value from here, and a write that was derived under an older stamp is dropped.
class HeadCache {
  private stamp = ''
  private height = -1
  // replaced, not cleared, when the stamp moves: a request that holds one keeps the values of its own stamp
  private values = new Map<string, Derived>()
  private pending = new Map<string, Promise<Derived>>()
  private envelopes = new Map<string, Body | null>()
  private selections = new Map<string, string | null>()
  private presented = new Map<string, Promise<unknown>>()

  // The stamp the request works under; null when it cannot use the cache because it is older than the cached values
  open(segment: number, height: number, whitelist: number): string | null {
    if (height < this.height) return null
    const stamp = `${segment}:${height}:${whitelist}`
    if (stamp !== this.stamp) {
      this.values = new Map()
      this.pending = new Map()
      this.envelopes = new Map()
      this.selections = new Map()
      this.presented = new Map()
      this.stamp = stamp
      this.height = height
    }
    return stamp
  }

  // The values of the stamp; they hold more than one request asked for
  valuesOf(stamp: string): Map<string, Derived> | null {
    return stamp === this.stamp ? this.values : null
  }

  // The evaluation of an entry under way, so that requests at one stamp share it
  inFlight(stamp: string, id: string): Promise<Derived> | undefined {
    return stamp === this.stamp ? this.pending.get(id) : undefined
  }

  start(stamp: string, id: string, work: Promise<Derived>): void {
    if (stamp !== this.stamp) return
    this.pending.set(id, work)
    const done = (): void => {
      if (this.pending.get(id) === work) this.pending.delete(id)
    }
    work.then(done, done)
  }

  envelope(stamp: string, key: string): Body | null | undefined {
    return stamp === this.stamp ? this.envelopes.get(key) : undefined
  }

  // The kept entries of a filter over a candidate set, as the text of an array; null when none is kept
  selection(stamp: string, key: string): string | null | undefined {
    return stamp === this.stamp ? this.selections.get(key) : undefined
  }

  keepSelection(stamp: string, key: string, value: string | null): void {
    if (stamp !== this.stamp) return
    if (this.selections.size >= MAX_SELECTIONS) this.selections.clear()
    this.selections.set(key, value)
  }

  // The result of one entry for List Presented Credentials, shared by the requests of the stamp, one evaluation each
  presentedOf<T>(stamp: string, key: string, work: () => Promise<T>): Promise<T> {
    if (stamp !== this.stamp) return work()
    const held = this.presented.get(key)
    if (held) return held as Promise<T>
    if (this.presented.size >= MAX_PRESENTED) this.presented.clear()
    const made = work()
    this.presented.set(key, made)
    // a failure is not kept
    made.catch(() => {
      if (this.presented.get(key) === made) this.presented.delete(key)
    })
    return made
  }

  keepEnvelope(stamp: string, key: string, value: Body | null): void {
    if (stamp !== this.stamp) return
    if (this.envelopes.size >= MAX_ENVELOPES) this.envelopes.clear()
    this.envelopes.set(key, value)
  }
}

const MAX_ENVELOPES = 8192
const MAX_SELECTIONS = 64
const MAX_PRESENTED = 50_000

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
// a past block evaluates directly. The map may hold other entries too. `distinct`: the ids repeat none.
export async function derivedOf(
  ctx: RouteCtx,
  vsIds: readonly string[],
  distinct = false
): Promise<ReadonlyMap<string, Derived>> {
  const wanted = distinct ? vsIds : [...new Set(vsIds)]
  const cache = ctx.view.current ? cacheOf(ctx) : null
  const stamp = cache?.open(ctx.view.segment.seq, ctx.height, await whitelistVersionOf(ctx)) ?? null
  const held = stamp === null || cache === null ? null : cache.valuesOf(stamp)
  const out = held ?? new Map<string, Derived>()
  const missing: string[] = []
  for (const id of wanted) if (!out.has(id)) missing.push(id)
  for (let at = 0; at < missing.length; at += BATCH) {
    const part = missing.slice(at, at + BATCH)
    const values = await Promise.all(
      part.map(async (id) => {
        if (stamp === null || cache === null) return deriveOne(ctx, id)
        const shared = cache.inFlight(stamp, id)
        if (shared) return shared.catch(() => deriveOne(ctx, id))
        const work = deriveOne(ctx, id)
        cache.start(stamp, id, work)
        return work
      })
    )
    part.forEach((id, i) => {
      out.set(id, values[i])
    })
  }
  return out
}

// The words of the two names, kept with the value
const poolOf = (d: Derived): string[] =>
  (d.pool ??= [...normaliseWords(d.names.service_name ?? ''), ...normaliseWords(d.names.controller_name ?? '')])

// The `q` match of resolver `matchesQuery`, with the words of the query folded once and those of the names kept
export function queryMatcher(q: string): (d: Derived) => boolean {
  const words = normaliseWords(q)
  return (d) => {
    if ((d.vid ?? '').includes(q)) return true
    if (words.length === 0) return false
    const pool = poolOf(d)
    return words.every((w) => pool.some((p) => p.startsWith(w)))
  }
}

// The envelopes of `trust_data` kept for the head, under the stamp of the request
export function envelopeCache(
  ctx: RouteCtx,
  stamp: string | null
): { get(key: string): Body | null | undefined; put(key: string, value: Body | null): void } {
  const cache = ctx.view.current ? cacheOf(ctx) : null
  return {
    get: (key) => (stamp === null || cache === null ? undefined : cache.envelope(stamp, key)),
    put: (key, value) => {
      if (stamp !== null) cache?.keepEnvelope(stamp, key, value)
    },
  }
}

// The kept selections of the head, under the stamp of the request
export function selectionCache(
  ctx: RouteCtx,
  stamp: string | null
): { get(key: string): string | null | undefined; put(key: string, value: string | null): void } {
  const cache = ctx.view.current ? cacheOf(ctx) : null
  return {
    get: (key) => (stamp === null || cache === null ? undefined : cache.selection(stamp, key)),
    put: (key, value) => {
      if (stamp !== null) cache?.keepSelection(stamp, key, value)
    },
  }
}

// The stamp of the head cache for the request; null at a past block
export async function headStamp(ctx: RouteCtx): Promise<string | null> {
  if (!ctx.view.current) return null
  return cacheOf(ctx).open(ctx.view.segment.seq, ctx.height, await whitelistVersionOf(ctx))
}

// The per-entry results of List Presented Credentials kept for the head, under the stamp of the request; `key` names what
// the result depends on. Undefined at a past block.
export type PresentedMemo = <T>(key: string, work: () => Promise<T>) => Promise<T>

export function presentedMemo(ctx: RouteCtx, stamp: string | null): PresentedMemo | undefined {
  const cache = ctx.view.current ? cacheOf(ctx) : null
  if (stamp === null || cache === null) return undefined
  return (key, work) => cache.presentedOf(stamp, key, work)
}
