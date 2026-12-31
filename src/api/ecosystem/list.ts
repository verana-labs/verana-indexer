import { metricSql, whereCounterBounds } from '../derived/counter_bounds'
import { sortedPage } from '../derived/sorted_page'
import { whereCounters } from '../exchange/counters'
import { type Body, type RouteCtx, responseTimeNs, whereModifiedAfter } from '../framework'
import { ecosystemsOfCorporation } from '../participants/live'
import { enrich, trustRequestOf, whereTrust } from '../trust'
import { ecosystemsOfFormerVid } from './vid'
import { renderEcosystems, versions } from './view'

const entries = (ctx: RouteCtx) => versions(ctx, 'verifiable_service_v', 's')

// Schemas of the ecosystem at the response block that are not archived
const activeSchemas = (ctx: RouteCtx) =>
  versions(ctx, 'credential_schema_v', 'c')
    .whereRaw('c.ecosystem_id = v.entry_id')
    .where('c.archived', false)
    .count('*')

// vid: the exact current identifier of the entry; with `include_former` also the entries inside a rotation window and
// the ecosystems a move leaves in its window
async function whereVid(ctx: RouteCtx, q: ReturnType<typeof versions>): Promise<void> {
  const vid = ctx.params.vid as string
  if (ctx.params.include_former !== true) {
    q.whereIn('v.vs_id', entries(ctx).where('s.vid', vid).select('s.entry_id'))
    return
  }
  const time = await responseTimeNs(ctx)
  const held = ctx
    .db('vid_history as h')
    .where('h.vid', vid)
    .where('h.acquired_height', '<=', String(ctx.height))
    .where((b) =>
      b
        .whereNull('h.replaced_height')
        .orWhere('h.replaced_height', '>', String(ctx.height))
        .orWhere('h.transition_until', '>', time.toString())
    )
    .select('h.vs_id')
  const moved = await ecosystemsOfFormerVid(ctx, vid, time)
  q.where((b) => b.whereIn('v.vs_id', held).orWhereIn('v.entry_id', moved))
}

// Ecosystems at the response block, filters joined by AND
export async function listEcosystems(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'sort') throw new Error('the route paginates by sort')
  const p = ctx.params
  const trust = trustRequestOf(p)
  const q = versions(ctx, 'ecosystem_v', 'v')
  if (p.archived !== undefined) q.where('v.archived', p.archived)
  if (p.corporation_id !== undefined)
    q.whereIn('v.vs_id', entries(ctx).where('s.corporation_id', p.corporation_id.toString()).select('s.entry_id'))
  if (p.participant_corporation_id !== undefined) {
    const of = ecosystemsOfCorporation(ctx.view, p.participant_corporation_id)
    q.whereRaw(`v.entry_id IN (${of.text})`, of.bindings)
  }
  if (p.vs_id !== undefined) q.where('v.vs_id', p.vs_id.toString())
  if (p.vid !== undefined) await whereVid(ctx, q)
  if (p.modified_after !== undefined) whereModifiedAfter(q, 'v.modified', p.modified_after)
  whereCounters(q, 'ECOSYSTEM', 'v.entry_id', ctx.height, p)
  whereCounterBounds(q, { kind: 'ECOSYSTEM', idColumn: 'v.entry_id' }, ctx.height, ctx.view.current, p)
  if (p.min_active_schemas !== undefined) q.whereRaw('(?) >= ?', [activeSchemas(ctx), p.min_active_schemas.toString()])
  if (p.max_active_schemas !== undefined) q.whereRaw('(?) < ?', [activeSchemas(ctx), p.max_active_schemas.toString()])
  await whereTrust(ctx, q, 'v.vs_id', { trusted: p.trusted, q: p.q })
  const tu = metricSql('ECOSYSTEM', 'v.entry_id', 'tu', ctx.height, ctx.view.current)
  const page = await sortedPage(ctx, q, ctx.page, tu)
  const ecosystems = await renderEcosystems(ctx, page.rows)
  await enrich(
    ctx,
    ecosystems.map((body) => ({ body, vsId: String(body.vs_id) })),
    { names: true, trust }
  )
  return { ecosystems, ...page.cursor }
}
