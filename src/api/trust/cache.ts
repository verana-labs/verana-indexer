import { normaliseWords, type ResolvedNames } from '../../resolver/eval'
import type { ApiConfig } from '../config'
import type { Body, RouteCtx } from '../framework'
import { DeadlineError } from '../framework/errors'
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

// What is kept under one stamp
class Slot {
  readonly values = new Map<string, Derived>()
  readonly pending = new Map<string, Promise<Derived>>()
  readonly envelopes = new Map<string, Body | null>()
  readonly selections = new Map<string, string | null>()
  readonly presented = new Map<string, Promise<unknown>>()
}

// Values derived for the last few stamps, the head's and the pinned blocks', least recently used dropped first, the
// head's last. The stamp of a value is the segment, the height and the whitelist version; a value is only served for
// the stamp it was derived under, and a write under a stamp that is no longer kept is dropped.
class StampCache {
  // insertion order is the order of use
  private slots = new Map<string, Slot>()
  // the newest stamp opened by a request at the head; it is not dropped for pinned blocks
  private head: { stamp: string; segment: number; height: number } | null = null

  // The stamp the request works under; `current`: the request is at the head
  open(segment: number, height: number, whitelist: number, current: boolean): string {
    const stamp = `${segment}:${height}:${whitelist}`
    const held = this.slots.get(stamp)
    if (held) {
      this.slots.delete(stamp)
      this.slots.set(stamp, held)
    } else {
      this.slots.set(stamp, new Slot())
    }
    const at = this.head
    if (current && (at === null || segment > at.segment || (segment === at.segment && height >= at.height))) {
      this.head = { stamp, segment, height }
    }
    if (this.slots.size > MAX_STAMPS) {
      for (const key of this.slots.keys()) {
        if (key === this.head?.stamp) continue
        this.slots.delete(key)
        break
      }
    }
    return stamp
  }

  // The values of the stamp; they hold more than one request asked for
  valuesOf(stamp: string): Map<string, Derived> | null {
    return this.slots.get(stamp)?.values ?? null
  }

  // The evaluation of an entry under way, so that requests at one stamp share it
  inFlight(stamp: string, id: string): Promise<Derived> | undefined {
    return this.slots.get(stamp)?.pending.get(id)
  }

  start(stamp: string, id: string, work: Promise<Derived>): void {
    const pending = this.slots.get(stamp)?.pending
    if (!pending) return
    pending.set(id, work)
    const done = (): void => {
      if (pending.get(id) === work) pending.delete(id)
    }
    work.then(done, done)
  }

  envelope(stamp: string, key: string): Body | null | undefined {
    return this.slots.get(stamp)?.envelopes.get(key)
  }

  // The kept entries of a filter over a candidate set, as the text of an array; null when none is kept
  selection(stamp: string, key: string): string | null | undefined {
    return this.slots.get(stamp)?.selections.get(key)
  }

  keepSelection(stamp: string, key: string, value: string | null): void {
    const selections = this.slots.get(stamp)?.selections
    if (!selections) return
    if (selections.size >= MAX_SELECTIONS) selections.clear()
    selections.set(key, value)
  }

  // The result of one entry for List Presented Credentials, shared by the requests of the stamp, one evaluation each
  presentedOf<T>(stamp: string, key: string, work: () => Promise<T>): Promise<T> {
    const presented = this.slots.get(stamp)?.presented
    if (!presented) return work()
    const held = presented.get(key)
    // a failure of the request that started the work is not the failure of this one
    if (held) return (held as Promise<T>).catch(() => work())
    if (presented.size >= MAX_PRESENTED) presented.clear()
    const made = work()
    presented.set(key, made)
    // a failure is not kept
    made.catch(() => {
      if (presented.get(key) === made) presented.delete(key)
    })
    return made
  }

  keepEnvelope(stamp: string, key: string, value: Body | null): void {
    const envelopes = this.slots.get(stamp)?.envelopes
    if (!envelopes) return
    if (envelopes.size >= MAX_ENVELOPES) envelopes.clear()
    envelopes.set(key, value)
  }
}

// The head and three other blocks: one stamp holds the values of every entry a filter evaluated (a few hundred bytes
// each), up to 8192 envelopes, 64 selections and 50,000 presented results, so the cost of a stamp is bounded
export const MAX_STAMPS = 4
const MAX_ENVELOPES = 8192
const MAX_SELECTIONS = 64
const MAX_PRESENTED = 50_000

const caches = new WeakMap<ApiConfig, StampCache>()

function cacheOf(ctx: RouteCtx): StampCache {
  let c = caches.get(ctx.config)
  if (!c) {
    c = new StampCache()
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

// The derived values of the entries at the response block, served from the cache of the request's stamp. The map may
// hold other entries too. `distinct`: the ids repeat none.
export async function derivedOf(
  ctx: RouteCtx,
  vsIds: readonly string[],
  distinct = false
): Promise<ReadonlyMap<string, Derived>> {
  const wanted = distinct ? vsIds : [...new Set(vsIds)]
  const cache = cacheOf(ctx)
  const stamp = cache.open(ctx.view.segment.seq, ctx.height, await whitelistVersionOf(ctx), ctx.view.current)
  const held = cache.valuesOf(stamp)
  const out = held ?? new Map<string, Derived>()
  const missing: string[] = []
  for (const id of wanted) if (!out.has(id)) missing.push(id)
  for (let at = 0; at < missing.length; at += BATCH) {
    if (ctx.signal.aborted) throw new DeadlineError(ctx.config.retryAfterSeconds)
    const part = missing.slice(at, at + BATCH)
    const values = await Promise.all(
      part.map(async (id) => {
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

// The envelopes of `trust_data` kept under the stamp of the request
export function envelopeCache(
  ctx: RouteCtx,
  stamp: string
): { get(key: string): Body | null | undefined; put(key: string, value: Body | null): void } {
  const cache = cacheOf(ctx)
  return {
    get: (key) => cache.envelope(stamp, key),
    put: (key, value) => cache.keepEnvelope(stamp, key, value),
  }
}

// The kept selections under the stamp of the request
export function selectionCache(
  ctx: RouteCtx,
  stamp: string
): { get(key: string): string | null | undefined; put(key: string, value: string | null): void } {
  const cache = cacheOf(ctx)
  return {
    get: (key) => cache.selection(stamp, key),
    put: (key, value) => cache.keepSelection(stamp, key, value),
  }
}

// The stamp of the cache for the request
export async function stampOf(ctx: RouteCtx): Promise<string> {
  return cacheOf(ctx).open(ctx.view.segment.seq, ctx.height, await whitelistVersionOf(ctx), ctx.view.current)
}

// The per-entry results of List Presented Credentials kept under the stamp of the request; `key` names what the result
// depends on
export type PresentedMemo = <T>(key: string, work: () => Promise<T>) => Promise<T>

export function presentedMemo(ctx: RouteCtx, stamp: string): PresentedMemo {
  const cache = cacheOf(ctx)
  return (key, work) => cache.presentedOf(stamp, key, work)
}
