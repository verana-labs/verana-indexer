import type { Knex } from 'knex'
import { encodeTimeNs } from '../../core/encode'
import { tableNames } from '../../core/store/entity_table'
import { POLICY_MAP } from '../../core/store/policy_map'
import { GROUP, GROUP_PROPOSAL, GROUP_VOTES } from '../../modules/group/entities'
import { byAccountBytes, GROUP_MEMBERS } from '../../modules/group/members'
import { decide, parsePolicy, type TallyResult, tallyVotes, type VoteOption } from '../../modules/group/policy'
import { atHeight, type Body, type RouteCtx } from '../framework'

export const GROUP_TABLE = tableNames(GROUP).versions
export const PROPOSAL_TABLE = tableNames(GROUP_PROPOSAL).versions
export { byAccountBytes, GROUP_MEMBERS, GROUP_VOTES, POLICY_MAP }

type Row = Record<string, unknown>

const SUBMITTED = 'PROPOSAL_STATUS_SUBMITTED'
const ACCEPTED = 'PROPOSAL_STATUS_ACCEPTED'
const REJECTED = 'PROPOSAL_STATUS_REJECTED'
const SUCCESS = 'PROPOSAL_EXECUTOR_RESULT_SUCCESS'

export const time = (raw: unknown): string => encodeTimeNs(BigInt(String(raw)), 'sub')
export const idOrNull = (raw: unknown): string | null => (raw === null || raw === undefined ? null : String(raw))

// Members of groups at the response block
export const membersOfGroups = (ctx: RouteCtx, alias = 'm'): Knex.QueryBuilder =>
  atHeight(ctx.db(`${GROUP_MEMBERS} as ${alias}`), ctx.view, { alias, current: true })

// Members of groups at the response block, by group id
export async function membersByGroup(
  ctx: RouteCtx,
  groupIds: number[],
  accounts?: string[]
): Promise<Map<number, Row[]>> {
  const out = new Map<number, Row[]>()
  if (groupIds.length === 0) return out
  const q = membersOfGroups(ctx).whereIn('m.group_id', groupIds.map(String))
  if (accounts) q.whereIn('m.address', accounts)
  for (const row of (await q) as Row[]) {
    const id = Number(row.group_id)
    out.set(id, [...(out.get(id) ?? []), row])
  }
  return out
}

export const memberBody = (row: Row): Body => ({
  address: row.address as string,
  weight: row.weight as string,
  metadata: row.metadata as string,
  added_at: time(row.added_at),
})

export const sortedMembers = (rows: Row[]): Row[] =>
  [...rows].sort((a, b) => byAccountBytes(a.address as string, b.address as string))

// Proposals of anchored policies at the response block, with what the policy map knows of the policy
export function proposalQuery(ctx: RouteCtx): Knex.QueryBuilder {
  const q = ctx
    .db(`${PROPOSAL_TABLE} as p`)
    .join(`${POLICY_MAP} as pm`, 'pm.policy_address', 'p.group_policy_address')
    .where('pm.anchored_height', '<=', String(ctx.height))
  return atHeight(q, ctx.view, { alias: 'p', current: true }).select(
    'p.id',
    'p.group_policy_address',
    'p.metadata',
    'p.proposers',
    'p.submit_time',
    'p.group_version',
    'p.group_policy_version',
    'p.status',
    'p.final_tally_result',
    'p.voting_period_end',
    'p.executor_result',
    'p.messages',
    'p.title',
    'p.summary',
    'p.executed_height',
    'p.exec_tx_hash',
    'p.council_proposal_id',
    'pm.corporation_id',
    'pm.council',
    'pm.group_id'
  )
}

interface Votes {
  byProposal: Map<number, Row[]>
}

async function votesOf(ctx: RouteCtx, ids: number[]): Promise<Votes> {
  const byProposal = new Map<number, Row[]>()
  if (ids.length > 0) {
    const rows = (await ctx
      .db(GROUP_VOTES)
      .whereIn('proposal_id', ids.map(String))
      .where('height', '<=', String(ctx.height))
      .orderBy('id')) as Row[]
    for (const r of rows) {
      const id = Number(r.proposal_id)
      byProposal.set(id, [...(byProposal.get(id) ?? []), r])
    }
  }
  return { byProposal }
}

const live = (status: string): boolean => status !== ACCEPTED && status !== REJECTED

// Proposal bodies for rows of `proposalQuery`, the derived fields included; `voteOf` adds `voter_vote`
export async function proposalBodies(ctx: RouteCtx, rows: Row[], voteOf: string | null): Promise<Body[]> {
  const groupIds = [...new Set(rows.map((r) => Number(r.group_id)))]
  const groups = new Map<number, Row>()
  if (groupIds.length > 0) {
    const found = (await atHeight(ctx.db(`${GROUP_TABLE} as g`), ctx.view, { alias: 'g', current: true })
      .whereIn('g.entry_id', groupIds.map(String))
      .select('g.entry_id', 'g.total_weight', 'g.decision_policy')) as Row[]
    for (const g of found) groups.set(Number(g.entry_id), g)
  }
  const votes = await votesOf(
    ctx,
    rows.map((r) => Number(r.id))
  )
  const voters = [...new Set([...votes.byProposal.values()].flat().map((v) => v.voter as string))]
  const members = await membersByGroup(ctx, groupIds, voters)
  const weightOf = new Map<string, string>()
  for (const [groupId, list] of members)
    for (const m of list) weightOf.set(`${groupId}:${m.address}`, m.weight as string)

  return rows.map((r) => {
    const id = Number(r.id)
    const status = r.status as string
    const groupId = Number(r.group_id)
    const group = groups.get(groupId)
    const own = votes.byProposal.get(id) ?? []
    const counted = own.map((v) => ({
      option: v.option as VoteOption,
      weight: weightOf.get(`${groupId}:${v.voter}`) ?? null,
    }))
    const tally: TallyResult = live(status) ? tallyVotes(counted) : (r.final_tally_result as TallyResult)
    const policy = group ? parsePolicy(group.decision_policy) : null
    const submit = BigInt(String(r.submit_time))
    const waiting = status === SUBMITTED || (status === ACCEPTED && r.executor_result !== SUCCESS)
    const body: Body = {
      id: String(r.id),
      group_policy_address: r.group_policy_address,
      metadata: r.metadata,
      proposers: r.proposers,
      submit_time: time(r.submit_time),
      group_version: String(r.group_version),
      group_policy_version: String(r.group_policy_version),
      status,
      final_tally_result: r.final_tally_result,
      voting_period_end: time(r.voting_period_end),
      executor_result: r.executor_result,
      messages: r.messages,
      title: r.title,
      summary: r.summary,
      corporation_id: idOrNull(r.corporation_id),
      council: r.council as boolean,
      tally,
      executed_height: idOrNull(r.executed_height),
      exec_tx_hash: (r.exec_tx_hash as string | null) ?? null,
      earliest_execution: waiting && policy ? encodeTimeNs(submit + policy.minExecutionPeriodNs, 'sub') : null,
      decision: status === SUBMITTED && policy && group ? decide(policy, tally, group.total_weight as string) : null,
      council_proposal_id: idOrNull(r.council_proposal_id),
    }
    if (voteOf !== null) {
      const vote = own.find((v) => v.voter === voteOf)
      body.voter_vote = vote ? (vote.option as string) : null
    }
    return body
  })
}

// Vote bodies for rows of the votes query: `weight` is the one the closing tally fixed, else the current member weight
export async function voteBodies(ctx: RouteCtx, rows: Row[]): Promise<Body[]> {
  const groupIds = [...new Set(rows.map((r) => Number(r.group_id)))]
  const voters = [...new Set(rows.map((r) => r.voter as string))]
  const members = await membersByGroup(ctx, groupIds, voters)
  const weightOf = new Map<string, string>()
  for (const [groupId, list] of members)
    for (const m of list) weightOf.set(`${groupId}:${m.address}`, m.weight as string)
  const corporations = new Map<string, string>()
  if (voters.length > 0) {
    const found = (await ctx
      .db(POLICY_MAP)
      .whereIn('policy_address', voters)
      .whereNotNull('corporation_id')
      .where('anchored_height', '<=', String(ctx.height))
      .select('policy_address', 'corporation_id')) as Row[]
    for (const f of found) corporations.set(f.policy_address as string, String(f.corporation_id))
  }
  return rows.map((r) => {
    const fixed = r.weight_height !== null && Number(r.weight_height) <= ctx.height
    const weight = fixed ? (r.weight as string | null) : (weightOf.get(`${Number(r.group_id)}:${r.voter}`) ?? null)
    return {
      id: String(r.id),
      proposal_id: String(r.proposal_id),
      voter: r.voter,
      option: r.option,
      metadata: r.metadata,
      submit_time: time(r.submit_time),
      voter_corporation_id: corporations.get(r.voter as string) ?? null,
      via_proposal_id: idOrNull(r.via_proposal_id),
      weight,
    }
  })
}
