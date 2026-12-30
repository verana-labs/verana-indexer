// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Expected response objects of the M2 methods, built from the model by the rules of the spec.
import type { GroupState, Member, Model, ProposalState, SeatState, VidRow, VoteRow } from './_model'
import { parseNs } from './_recording'

// T of the response block
export const T = (m: Model, h: number): bigint => m.timeNs(h)

const str = (n: number | null): string | null => (n === null ? null : String(n))

// The row as the identifier history and the lookups return it (without the owner)
export function rowJson(r: VidRow) {
  return {
    vid: r.vid,
    vs_id: r.vs_id,
    acquired_at: r.acquired_at,
    acquired_height: String(r.acquired_height),
    replaced_at: r.replaced_at,
    replaced_height: str(r.replaced_height),
    transition_until: r.transition_until,
  }
}

// A row of Get Identifier History at height h
export function identifierRow(m: Model, r: VidRow & { current: boolean }, h: number) {
  const open = r.replaced_at !== null && parseNs(r.transition_until as string) > T(m, h)
  return {
    ...rowJson(r),
    corporation_id: m.ownerOf(r.vs_id),
    current: r.current,
    window_open: r.replaced_at !== null && open,
  }
}

// Order of IDX-VS-QRY-5: acquired_height, then vs_id, then event order
export function identifierRows(m: Model, h: number, pick: (r: VidRow) => boolean) {
  return m
    .rowsAt(h)
    .filter(pick)
    .sort((a, b) => a.acquired_height - b.acquired_height || Number(a.vs_id) - Number(b.vs_id) || a.seq - b.seq)
    .map((r) => identifierRow(m, r, h))
}

// DID lookup at the response block: one VidMatch per row
export function lookup(m: Model, vid: string, h: number) {
  const t = T(m, h)
  const out: any[] = []
  for (const r of m.rowsAt(h)) {
    if (r.vid !== vid) continue
    const closed = r.replaced_at !== null
    const match = !closed || parseNs(r.replaced_at as string) > t ? 'CURRENT' : null
    const former =
      closed && parseNs(r.replaced_at as string) <= t && t < parseNs(r.transition_until as string) ? 'FORMER' : null
    const kind = match ?? former
    if (!kind) continue
    out.push({
      row: r,
      body: {
        vs_id: r.vs_id,
        corporation_id: m.ownerOf(r.vs_id),
        vid: r.vid,
        current_vid: (m.vsAt(r.vs_id, h) as any).vid,
        match: kind,
        acquired_at: r.acquired_at,
        acquired_height: String(r.acquired_height),
        replaced_at: r.replaced_at,
        replaced_height: str(r.replaced_height),
        transition_until: r.transition_until,
      },
    })
  }
  return out
}

export function current(m: Model, vid: string, h: number): string | null {
  const c = lookup(m, vid, h).filter((x) => x.body.match === 'CURRENT')
  return c.length === 0 ? null : c[0].body.vs_id
}

export function former(m: Model, vid: string, h: number) {
  return lookup(m, vid, h)
    .filter((x) => x.body.match === 'FORMER')
    .sort(
      (a, b) =>
        Number(parseNs(b.body.replaced_at) - parseNs(a.body.replaced_at)) ||
        (b.row.replaced_height as number) - (a.row.replaced_height as number) ||
        b.row.seq - a.row.seq
    )
    .map((x) => x.body)
}

// The VerifiableService object at M2, `modified` as the model has it from the M2 items only
export function vsJson(m: Model, id: string, h: number): any {
  const s = m.vsAt(id, h)
  if (!s) throw new Error(`no entry ${id} at ${h}`)
  const t = T(m, h)
  const rows = m
    .rowsAt(h)
    .filter((r) => r.vs_id === id && r.replaced_at !== null && parseNs(r.transition_until as string) > t)
    .sort(
      (a, b) =>
        Number(parseNs(b.replaced_at as string) - parseNs(a.replaced_at as string)) ||
        (b.replaced_height as number) - (a.replaced_height as number) ||
        b.seq - a.seq
    )
  const corp = m.corpAt(s.corporation_id, h)
  return {
    id: s.id,
    corporation_id: s.corporation_id,
    vid: s.vid,
    vs_account: s.vs_account,
    msg_types: s.msg_types,
    period: s.period,
    spend_limit: s.spend_limit,
    fee_spend_limit: s.fee_spend_limit,
    created: s.created,
    modified: m.modifiedOf('vs', id, h)?.time ?? s.created,
    creation_fee: s.creation_fee,
    reserved_vid: s.reserved_vid,
    corporation_identifier: corp?.vs_id === id,
    former_vids: rows.map((r) => ({
      vid: r.vid,
      acquired_at: r.acquired_at,
      acquired_height: String(r.acquired_height),
      replaced_at: r.replaced_at,
      replaced_height: str(r.replaced_height),
      transition_until: r.transition_until,
    })),
    budget: null,
  }
}

export function groupSummary(g: GroupState) {
  return { member_count: g.members.length, total_weight: g.total_weight, decision_policy: g.policy.decision_policy }
}

export function openProposals(m: Model, policy: string, h: number): number {
  const t = T(m, h)
  return m
    .proposalIds(h)
    .map((id) => m.proposalAt(id, h) as ProposalState)
    .filter(
      (p) =>
        p.group_policy_address === policy &&
        p.status === 'PROPOSAL_STATUS_SUBMITTED' &&
        parseNs(p.voting_period_end) > t
    ).length
}

export function corpJson(m: Model, id: string, h: number): any {
  const c = m.corpAt(id, h)
  if (!c) throw new Error(`no corporation ${id} at ${h}`)
  const gid = m.groupOfCorp.get(id) as string
  const g = m.groupAt(gid, h) as GroupState
  const own = m.vsAt(c.vs_id, h)
  const council = m.councilMembers(h).some((x) => x.address === c.policy_address)
  return {
    id: c.id,
    policy_address: c.policy_address,
    created: c.created,
    language: c.language,
    vs_id: c.vs_id,
    creation_fee: c.creation_fee,
    vid: own?.vid ?? null,
    modified: m.modifiedOf('corp', id, h)?.time ?? c.created,
    group_id: gid,
    council_member: council,
    verifiable_service_count: m.vsOfCorp(id, h).length,
    group: groupSummary(g),
    open_proposals: openProposals(m, c.policy_address, h),
    spendable_balance: null,
  }
}

export const memberJson = (x: Member) => ({
  address: x.address,
  weight: x.weight,
  metadata: x.metadata,
  added_at: x.added_at,
})

export function policyJsonOf(g: GroupState) {
  return {
    address: g.policy.address,
    version: String(g.policy.version),
    decision_policy: g.policy.decision_policy,
    metadata: g.policy.metadata,
    created_at: g.policy.created_at,
  }
}

export function groupJson(m: Model, corp: string, h: number): any {
  const g = m.groupAt(m.groupOfCorp.get(corp) as string, h) as GroupState
  return {
    corporation_id: corp,
    group_id: g.group_id,
    version: String(g.version),
    total_weight: g.total_weight,
    metadata: g.metadata,
    created_at: g.created_at,
    policy: policyJsonOf(g),
    members: g.members.map(memberJson),
  }
}

export function proposalJson(m: Model, id: string, h: number, voteOf?: string): any {
  const p = m.proposalAt(id, h) as ProposalState
  const corp = m.corporationOfPolicy(p.group_policy_address)
  const council = p.group_policy_address === m.councilAccount
  const out: any = {
    id: p.id,
    group_policy_address: p.group_policy_address,
    metadata: p.metadata,
    proposers: p.proposers,
    submit_time: p.submit_time,
    group_version: String(p.group_version),
    group_policy_version: String(p.group_policy_version),
    status: p.status,
    final_tally_result: p.final_tally_result,
    voting_period_end: p.voting_period_end,
    executor_result: p.executor_result,
    title: p.title,
    summary: p.summary,
    corporation_id: council ? null : corp,
    council,
    tally: m.tallyOf(p, h),
    executed_height: str(p.executed_height),
    exec_tx_hash: p.exec_tx_hash,
    earliest_execution: m.earliestExecution(p, h),
    decision: m.decision(p, h),
    council_proposal_id: council ? null : p.council_proposal_id,
  }
  if (voteOf !== undefined) {
    const vote = m.votesAt(h).find((v) => v.proposal_id === id && v.voter === voteOf)
    out.voter_vote = vote ? vote.option : null
  }
  return out
}

export function voteJson(m: Model, v: VoteRow, h: number): any {
  const p = m.proposalAt(v.proposal_id, h) as ProposalState
  return {
    proposal_id: v.proposal_id,
    voter: v.voter,
    option: v.option,
    metadata: v.metadata,
    submit_time: v.submit_time,
    voter_corporation_id: m.corporationOfPolicy(v.voter),
    via_proposal_id: v.via_proposal_id,
    weight: m.voteWeight(v, p, h),
  }
}

export function seatJson(m: Model, s: SeatState, h: number): any {
  return {
    validator: { account: s.account, valoper: s.valoper, corporation_id: m.corporationOfPolicy(s.account) },
    status: s.status,
    jailed: s.jailed,
    council_member: m.councilMembers(h).some((x) => x.address === s.account),
    tokens: s.tokens,
    added_at: s.added_at,
    added_height: String(s.added_height),
    add_proposal_id: s.add_proposal_id,
    removed_at: s.removed_at,
    removed_height: str(s.removed_height),
    removal: s.removal,
    remove_proposal_id: s.remove_proposal_id,
    unbonded_at: s.unbonded_at,
    unbonded_height: str(s.unbonded_height),
  }
}

// The response object without the indexer row id
export const withoutId = (o: any): any => {
  const { id: _id, ...rest } = o
  return rest
}
