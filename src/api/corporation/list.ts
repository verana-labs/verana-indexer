import type { Knex } from 'knex'
import { councilGroupAt } from '../council/lookup'
import { applyIdPage, atHeight, type Body, type RouteCtx, responseTimeNs, whereModifiedAfter } from '../framework'
import { networkAt } from '../governance-framework/network'
import { membersOfGroups } from '../group/view'
import { tdAt } from '../trust-deposit/td_rows'
import { renderCorporations } from './read'

const ownersOf = (ctx: RouteCtx): Knex.QueryBuilder =>
  atHeight(ctx.db('verifiable_service_v as s'), ctx.view, {
    alias: 's',
    current: true,
  })

// The vid filter: owners of the entries that hold the string now, and with `include_former` also those inside a
// transition window at the time of the response block
async function whereVid(ctx: RouteCtx, q: Knex.QueryBuilder): Promise<void> {
  const vid = ctx.params.vid as string
  const current = ownersOf(ctx).where('s.vid', vid).select('s.corporation_id')
  if (ctx.params.include_former !== true) {
    q.whereIn('v.entry_id', current)
    return
  }
  const time = (await responseTimeNs(ctx)).toString()
  const former = ownersOf(ctx)
    .join('vid_history as h', 'h.vs_id', 's.entry_id')
    .where('h.vid', vid)
    .where('h.acquired_height', '<=', String(ctx.height))
    .where((b) => b.whereNull('h.replaced_at').orWhere('h.transition_until', '>', time))
    .select('s.corporation_id')
  q.where((b) => b.whereIn('v.entry_id', current).orWhereIn('v.entry_id', former))
}

// Corporations at the response block, filters joined by AND
export async function listCorporations(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  const q = atHeight(ctx.db('corporation_v as v'), ctx.view, {
    alias: 'v',
    current: true,
  })
  if (p.vs_id !== undefined)
    q.whereIn('v.entry_id', ownersOf(ctx).where('s.entry_id', String(p.vs_id)).select('s.corporation_id'))
  if (p.vid !== undefined) await whereVid(ctx, q)
  if (p.policy_address !== undefined) q.whereIn('v.policy_address', p.policy_address as string[])
  if (p.council_member !== undefined) {
    const council = await councilGroupAt(ctx.db, ctx.height)
    const members = membersOfGroups(ctx)
      .where('m.group_id', council ?? '0')
      .whereRaw('m.address = v.policy_address')
    if (p.council_member === true) {
      if (council === null) q.whereRaw('false')
      else q.whereExists(members)
    } else if (council !== null) q.whereNotExists(members)
  }
  if (p.ngf_pending !== undefined) {
    // pending: what was accepted is not the version in force, and with none in force every corporation is pending
    const inForce = (await networkAt(ctx)).inForce
    if (inForce === null) {
      if (p.ngf_pending === false) q.whereRaw('false')
    } else q.where('v.accepted_ngf_version', p.ngf_pending ? '<>' : '=', inForce.version)
  }
  if (p.sponsor_corporation_id !== undefined) q.where('v.sponsor_corporation_id', String(p.sponsor_corporation_id))
  for (const name of ['barred', 'excluded'] as const) {
    if (p[name] === undefined) continue
    const held = tdAt(ctx)
      .whereRaw('t.entry_id = v.entry_id')
      .whereRaw(name === 'barred' ? '(t.unrepaid_slash > 0 OR t.excluded)' : 't.excluded')
    if (p[name] === true) q.whereExists(held)
    else q.whereNotExists(held)
  }
  if (p.modified_after !== undefined) whereModifiedAfter(q, 'v.modified', p.modified_after as bigint)
  const rows = await applyIdPage(q.select('v.*'), ctx.page, 'v.entry_id')
  return { corporations: await renderCorporations(ctx, rows) }
}
