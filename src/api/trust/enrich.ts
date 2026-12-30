import type { Knex } from 'knex'
import { pgArray } from '../../core/pg_array'
import type { Body, RouteCtx } from '../framework'
import { trustDataOf } from '../verifiable-trust/envelope'
import { derivedOf, envelopeCache, NO_NAMES, queryMatcher, selectionCache, stampOf } from './cache'
import { resolverOf } from './open'
import type { TrustRequest } from './params'

// An object of a response and the entry the trust parameters evaluate for it; none when the object names no entry
export interface Target {
  body: Body
  vsId: string | null
}

export interface EnrichOptions {
  // adds `resolved_names` (VerifiableService, Corporation, Ecosystem, Accreditation)
  names: boolean
  // adds `trust_data`
  trust: TrustRequest | null
}

// Adds `resolved_names` and `trust_data` to the objects, evaluated at the response block
export async function enrich(ctx: RouteCtx, targets: readonly Target[], options: EnrichOptions): Promise<void> {
  if (targets.length === 0) return
  const entries = [...new Set(targets.flatMap((t) => (t.vsId === null ? [] : [t.vsId])))]
  if (options.names) {
    const derived = await derivedOf(ctx, entries)
    for (const t of targets)
      t.body.resolved_names = { ...(t.vsId === null ? NO_NAMES : (derived.get(t.vsId)?.names ?? NO_NAMES)) }
  }
  const request = options.trust
  if (request) {
    const resolver = await resolverOf(ctx)
    const kept = envelopeCache(ctx, await stampOf(ctx))
    const shape = envelopeShape(request)
    const envelopes = new Map<string, Body | null>()
    await Promise.all(
      entries.map(async (id) => {
        const key = `${id}|${shape}`
        const held = kept.get(key)
        if (held !== undefined) {
          envelopes.set(id, held)
          return
        }
        const made = await trustDataOf(resolver, id, request)
        kept.put(key, made)
        envelopes.set(id, made)
      })
    )
    for (const t of targets) {
      const envelope = t.vsId === null ? null : envelopes.get(t.vsId)
      if (envelope) t.body.trust_data = envelope
    }
  }
}

// What the envelope of an entry depends on besides the entry: the shape of the request
const envelopeShape = (r: TrustRequest): string =>
  JSON.stringify([r.full, [...r.sections].sort(), r.serviceTypes, r.claims === true])

export interface Filters {
  trusted?: boolean
  q?: string
}

// Narrows a query to the rows whose entry is trusted (or not) and matches `q`, evaluated at the response block. The
// query holds the other filters; `vsColumn` is the column that names the evaluated entry. A row that names none is not
// trusted: `trusted=false` alone keeps it, `trusted=true` and `q` leave it out.
export async function whereTrust(ctx: RouteCtx, q: Knex.QueryBuilder, vsColumn: string, f: Filters): Promise<void> {
  if (f.trusted === undefined && f.q === undefined) return
  const distinct = q
    .clone()
    .clearSelect()
    .clearOrder()
    .select(ctx.db.raw('DISTINCT ?? AS vs', [vsColumn]))
  // at the head the kept set of a candidate query and a filter holds for the stamp, so a repeat skips both reads
  const compiled = distinct.toSQL()
  const key = JSON.stringify([compiled.sql, compiled.bindings, f.trusted ?? null, f.q ?? null])
  const kept = selectionCache(ctx, await stampOf(ctx))
  const narrow = (text: string | null): void => {
    const unnamed = f.trusted === false && f.q === undefined
    q.where((b) => {
      if (text !== null) b.whereRaw(`${vsColumn} = ANY(?::int8[])`, [text])
      else b.whereRaw('false')
      if (unnamed) b.orWhereNull(vsColumn)
    })
  }
  const held = kept.get(key)
  if (held !== undefined) {
    narrow(held)
    return
  }
  const found = (await ctx.db.select(ctx.db.raw('array_agg(d.vs) AS ids')).from(distinct.as('d'))) as {
    ids: string[] | null
  }[]
  const ids = (found[0]?.ids ?? []).filter((v) => v !== null).map(String)
  const derived = await derivedOf(ctx, ids, true)
  const matches = f.q === undefined ? null : queryMatcher(f.q)
  const keep = ids.filter((id) => {
    const d = derived.get(id)
    if (!d) return false
    if (f.trusted !== undefined && d.trusted !== f.trusted) return false
    return matches === null || matches(d)
  })
  const text = keep.length === 0 ? null : pgArray(keep)
  kept.put(key, text)
  narrow(text)
}

// The entries `Corporation.vs_id` of the corporations, at the response block
export async function vsIdsOfCorporations(
  ctx: RouteCtx,
  corporationIds: readonly (string | null)[]
): Promise<Map<string, string>> {
  const ids = [...new Set(corporationIds.filter((c): c is string => c !== null))]
  const out = new Map<string, string>()
  if (ids.length === 0) return out
  const rows = (await ctx
    .db('corporation_v')
    .whereRaw('entry_id = ANY(?::int8[])', [pgArray(ids)])
    .where('valid_from', '<=', String(ctx.height))
    .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(ctx.height)))
    .select('entry_id', 'vs_id')) as { entry_id: string; vs_id: string | null }[]
  for (const r of rows) if (r.vs_id !== null) out.set(String(r.entry_id), String(r.vs_id))
  return out
}
