import type { Knex } from 'knex'
import { pgArray } from '../../core/pg_array'
import { matchesQuery } from '../../resolver/eval'
import type { Body, RouteCtx } from '../framework'
import { trustDataOf } from '../verifiable-trust/envelope'
import { derivedOf, NO_NAMES } from './cache'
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
    const envelopes = new Map<string, Body | null>()
    await Promise.all(
      entries.map(async (id) => {
        envelopes.set(id, await trustDataOf(resolver, id, request))
      })
    )
    for (const t of targets) {
      const envelope = t.vsId === null ? null : envelopes.get(t.vsId)
      if (envelope) t.body.trust_data = envelope
    }
  }
}

export interface Filters {
  trusted?: boolean
  q?: string
}

// Narrows a query to the rows whose entry is trusted (or not) and matches `q`, evaluated at the response block. The
// query holds the other filters; `vsColumn` is the column that names the evaluated entry.
export async function whereTrust(ctx: RouteCtx, q: Knex.QueryBuilder, vsColumn: string, f: Filters): Promise<void> {
  if (f.trusted === undefined && f.q === undefined) return
  const rows = (await q
    .clone()
    .clearSelect()
    .clearOrder()
    .select(ctx.db.raw('DISTINCT ?? AS vs', [vsColumn]))) as { vs: string }[]
  const ids = rows.map((r) => String(r.vs))
  const derived = await derivedOf(ctx, ids)
  const keep = ids.filter((id) => {
    const d = derived.get(id)
    if (!d) return false
    if (f.trusted !== undefined && d.trusted !== f.trusted) return false
    if (f.q !== undefined)
      return matchesQuery(f.q, { service: d.names.service_name, controller: d.names.controller_name }, d.vid ?? '')
    return true
  })
  if (keep.length === 0) q.whereRaw('false')
  else q.whereRaw(`${vsColumn} = ANY(?::int8[])`, [pgArray(keep)])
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
    .select('entry_id', 'vs_id')) as { entry_id: string; vs_id: string }[]
  for (const r of rows) out.set(String(r.entry_id), String(r.vs_id))
  return out
}
