import type { Knex } from 'knex'
import { encodeInt64, encodeTimeNs } from '../../core/encode'
import { pgArray } from '../../core/pg_array'
import { pendingValidationCounts, readScopeCounters } from '../../modules/ac/derived/u2_counters'
import { inGrace, ngfPending } from '../../modules/gf/check_acceptance'
import { councilGroupAt } from '../council/lookup'
import { atHeight, modifiedOf, type RouteCtx, responseTimeNs } from '../framework'
import { networkAt } from '../governance-framework/network'
import { type GfData, versionsByOwner } from '../governance-framework/view'
import { membersOfGroups } from '../group/view'
import { renderSummaries, tdAt } from '../trust-deposit/td_rows'
import { spendableOfAll } from './spendable'

type Row = Record<string, unknown>
type Json = Record<string, unknown>

const anyOf = (q: Knex.QueryBuilder, col: string, ids: readonly string[], type: 'int8' | 'text'): Knex.QueryBuilder =>
  q.whereRaw(`?? = ANY(?::${type}[])`, [col, pgArray(ids)])

const versions = (ctx: RouteCtx, table: string, alias: string): Knex.QueryBuilder =>
  atHeight(ctx.db(`${table} as ${alias}`), ctx.view, { alias, current: true })

const countBy = (rows: Row[], key: string): Map<string, number> =>
  new Map(rows.map((r) => [String(r[key]), Number(r.n)]))

// Ids of the corporations whose elected sponsor has a live sponsorship of them that is active: a period, no expiration
// or an expiration after the response block
async function activeSponsorships(ctx: RouteCtx, rows: Row[], nowNs: bigint): Promise<Set<string>> {
  const elected = rows.filter((r) => r.sponsor_corporation_id !== null)
  if (elected.length === 0) return new Set()
  const found = (await versions(ctx, 'sponsorship_v', 'p')
    .where('p.deleted', false)
    .whereRaw('p.sponsored_corporation_id = ANY(?::int8[])', [pgArray(elected.map((r) => String(r.entry_id)))])
    .where((b) => b.whereNotNull('p.period').orWhereNull('p.expiration').orWhere('p.expiration', '>', nowNs.toString()))
    .select('p.sponsor_corporation_id', 'p.sponsored_corporation_id')) as Row[]
  const live = new Set(found.map((r) => `${r.sponsor_corporation_id}/${r.sponsored_corporation_id}`))
  return new Set(
    elected.filter((r) => live.has(`${r.sponsor_corporation_id}/${r.entry_id}`)).map((r) => String(r.entry_id))
  )
}

// Corporation objects for stored rows of `corporation_v`; derived fields are read in a few queries for the page
export async function renderCorporations(ctx: RouteCtx, rows: Row[]): Promise<Json[]> {
  if (rows.length === 0) return []
  const vsIds = [...new Set(rows.flatMap((r) => (r.vs_id === null ? [] : [String(r.vs_id)])))]
  const ids = rows.map((r) => String(r.entry_id))
  const policies = rows.map((r) => String(r.policy_address).toLowerCase())
  const nowNs = await responseTimeNs(ctx)

  const vids = new Map(
    (
      (await anyOf(versions(ctx, 'verifiable_service_v', 's'), 's.entry_id', vsIds, 'int8').select(
        's.entry_id',
        's.vid'
      )) as Row[]
    ).map((r) => [String(r.entry_id), String(r.vid)])
  )
  const groupOf = new Map(
    (
      (await anyOf(ctx.db('policy_map'), 'policy_address', policies, 'text')
        .where('anchored_height', '<=', String(ctx.height))
        .select('policy_address', 'group_id')) as Row[]
    ).map((r) => [String(r.policy_address), String(r.group_id)])
  )
  const groupIds = [...new Set(groupOf.values())]

  const council = await councilGroupAt(ctx.db, ctx.height)
  const councilMembers = new Set(
    council === null
      ? []
      : (
          (await membersOfGroups(ctx)
            .where('m.group_id', council)
            .whereIn('m.address', policies)
            .select('m.address')) as Row[]
        ).map((r) => String(r.address))
  )
  const serviceCount = countBy(
    (await anyOf(versions(ctx, 'verifiable_service_v', 's'), 's.corporation_id', ids, 'int8')
      .groupBy('s.corporation_id')
      .select('s.corporation_id')
      .count('* as n')) as Row[],
    'corporation_id'
  )
  const delegates = countBy(
    (await anyOf(versions(ctx, 'delegate_authorization_v', 'd'), 'd.corporation_id', ids, 'int8')
      .where('d.deleted', false)
      .groupBy('d.corporation_id')
      .select('d.corporation_id')
      .count('* as n')) as Row[],
    'corporation_id'
  )
  const controlled = new Map<string, string[]>()
  const ecosystems = (await anyOf(
    versions(ctx, 'ecosystem_v', 'e').join('verifiable_service_v as s', 's.entry_id', 'e.vs_id'),
    's.corporation_id',
    ids,
    'int8'
  )
    .andWhere((b) => b.whereNull('s.valid_to').orWhere('s.valid_to', '>', ctx.height))
    .where('s.valid_from', '<=', ctx.height)
    .orderBy('e.entry_id')
    .select('e.entry_id', 's.corporation_id')) as Row[]
  for (const r of ecosystems) {
    const list = controlled.get(String(r.corporation_id)) ?? []
    list.push(encodeInt64(String(r.entry_id)))
    controlled.set(String(r.corporation_id), list)
  }
  const groups = new Map(
    (
      (await anyOf(versions(ctx, 'group_state_v', 'g'), 'g.entry_id', groupIds, 'int8').select(
        'g.entry_id',
        'g.total_weight',
        'g.decision_policy'
      )) as Row[]
    ).map((r) => [String(r.entry_id), r])
  )
  const memberCount = countBy(
    (await membersOfGroups(ctx)
      .whereIn('m.group_id', groupIds)
      .groupBy('m.group_id')
      .select('m.group_id')
      .count('* as n')) as Row[],
    'group_id'
  )
  const open = countBy(
    (await anyOf(versions(ctx, 'group_proposal_v', 'p'), 'p.group_policy_address', policies, 'text')
      .where('p.status', 'PROPOSAL_STATUS_SUBMITTED')
      .where('p.voting_period_end', '>', nowNs.toString())
      .groupBy('p.group_policy_address')
      .select('p.group_policy_address')
      .count('* as n')) as Row[],
    'group_policy_address'
  )

  const mode: GfData = ctx.params.gf_data ?? 'NONE'
  const frameworks = await versionsByOwner(
    ctx,
    'corporation_id',
    new Map(rows.map((r) => [String(r.entry_id), Number(r.active_version)])),
    mode,
    ctx.params.preferred_language
  )
  const network = await networkAt(ctx)
  const active = await activeSponsorships(ctx, rows, nowNs)
  const tdRows = (await anyOf(tdAt(ctx), 't.entry_id', ids, 'int8').select('t.*')) as Row[]
  const tdBodies = await renderSummaries(ctx, tdRows)
  const counted = await readScopeCounters(
    ctx.db,
    'CORPORATION',
    ids.map(Number),
    { accreditations: true, participations: true },
    ctx.height,
    ctx.view.current
  )
  const validations = await pendingValidationCounts(ctx.db, ids.map(Number), ctx.height, ctx.view.current, nowNs)
  const summaries = new Map(tdRows.map((t, i) => [String(t.entry_id), tdBodies[i]]))
  const balances = await spendableOfAll(
    ctx,
    rows.map((r) => String(r.policy_address))
  )

  return rows.map((r) => {
    const policy = String(r.policy_address).toLowerCase()
    const pending = ngfPending(Number(r.accepted_ngf_version), network.inForce)
    const group = groupOf.get(policy) ?? null
    const state = group === null ? undefined : groups.get(group)
    return {
      id: encodeInt64(String(r.entry_id)),
      policy_address: String(r.policy_address),
      created: encodeTimeNs(BigInt(r.created as string), 'seconds'),
      language: String(r.language),
      active_version: Number(r.active_version),
      accepted_ngf_version: Number(r.accepted_ngf_version),
      acceptance_deadline:
        r.acceptance_deadline === null ? null : encodeTimeNs(BigInt(r.acceptance_deadline as string), 'seconds'),
      ngf_pending: pending,
      ngf_in_grace: inGrace(pending, network.deadline, nowNs),
      sponsor_corporation_id: r.sponsor_corporation_id === null ? null : encodeInt64(String(r.sponsor_corporation_id)),
      sponsorship_active: active.has(String(r.entry_id)),
      vs_id: r.vs_id === null ? null : encodeInt64(String(r.vs_id)),
      vid: r.vs_id === null ? null : (vids.get(String(r.vs_id)) ?? null),
      creation_fee: r.creation_fee ?? null,
      modified: modifiedOf({
        modified: BigInt(r.modified as string),
        created: BigInt(r.created as string),
      }),
      group_id: group,
      council_member: councilMembers.has(policy),
      verifiable_service_count: serviceCount.get(String(r.entry_id)) ?? 0,
      delegate_count: delegates.get(String(r.entry_id)) ?? 0,
      controlled_ecosystem_ids: controlled.get(String(r.entry_id)) ?? [],
      group:
        group === null || state === undefined
          ? null
          : {
              member_count: memberCount.get(group) ?? 0,
              total_weight: String(state.total_weight),
              decision_policy: state.decision_policy,
            },
      open_proposals: open.get(policy) ?? 0,
      trust_deposit: summaries.get(String(r.entry_id)) ?? null,
      ...counted.get(Number(r.entry_id)),
      pending_validations: validations.get(Number(r.entry_id)) ?? 0,
      spendable_balance: balances.get(String(r.policy_address)) ?? null,
      ...(mode === 'NONE' ? {} : { versions: frameworks.get(String(r.entry_id)) ?? [] }),
    }
  })
}
