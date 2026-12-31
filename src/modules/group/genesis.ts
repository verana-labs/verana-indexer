import { parseTimeNs } from '../../core/decode/time'
import { setPolicy } from '../../core/store/policy_map'
import type { Fields, SeedCtx, SeedRecord } from '../../core/types'
import { type Json, list, text } from '../_values'
import { timeText } from './context'
import { type Env, lower } from './data'
import { GROUP, GROUP_PROPOSAL, GROUP_VOTES } from './entities'
import { dropMember, membersAt, putMember } from './members'
import { emptyTally, optionName, type TallyResult } from './policy'

const time = (v: unknown): bigint => parseTimeNs(text(v))

// Value without the defaults a decoded message omits
function bare(value: unknown): unknown {
  if (Array.isArray(value)) {
    const items = value.map(bare)
    return items.length === 0 ? undefined : items
  }
  if (value !== null && typeof value === 'object') {
    const entries = Object.entries(value as Json)
      .map(([k, v]) => [k, bare(v)] as const)
      .filter(([, v]) => v !== undefined)
      .sort(([a], [b]) => (a < b ? -1 : 1))
    return entries.length === 0 ? undefined : Object.fromEntries(entries)
  }
  if (typeof value === 'string' && (value === 'UNSPECIFIED' || value.endsWith('_UNSPECIFIED'))) return undefined
  return value === null || value === '' || value === 0 || value === false || value === '0' ? undefined : value
}

export const sameMessages = (a: unknown, b: unknown): boolean =>
  JSON.stringify(bare(a) ?? null) === JSON.stringify(bare(b) ?? null)

const tallyOf = (v: unknown): TallyResult => {
  const t = (v ?? {}) as Json
  const d = emptyTally()
  return {
    yes_count: text(t.yes_count ?? d.yes_count),
    abstain_count: text(t.abstain_count ?? d.abstain_count),
    no_count: text(t.no_count ?? d.no_count),
    no_with_veto_count: text(t.no_with_veto_count ?? d.no_with_veto_count),
  }
}

interface Anchors {
  // lower-case policy address to corporation id
  corporations: Map<string, number>
  council: string | null
}

// Corporation policies from the genesis of co, the council account from gf or, failing it, the policy of group 1
export function anchorsOf(appState: unknown): Anchors {
  const state = (appState ?? {}) as Json
  const corporations = new Map<string, number>()
  for (const c of list((state.co as Json | undefined)?.corporations))
    corporations.set(lower(text(c.policy_address)), Number(c.id))
  const gf = ((state.gf as Json | undefined)?.params ?? {}) as Json
  const first = list((state.group as Json | undefined)?.group_policies).find((p) => text(p.group_id) === '1')
  const given = text(gf.council_account)
  const council = given !== '' ? lower(given) : first ? lower(text(first.address)) : null
  return { corporations, council }
}

export async function seedGroups(appState: unknown, ctx: SeedCtx): Promise<SeedRecord[]> {
  const state = ((appState ?? {}) as Json).group as Json | undefined
  if (!state) return []
  const { corporations, council } = anchorsOf(appState)
  const height = ctx.genesis.initialHeight
  const before = height - 1
  const records: SeedRecord[] = []
  const policyOfGroup = new Map<number, string>()
  const groups = new Map(list(state.groups).map((g) => [text(g.id), g]))
  const membersOfGroup = new Map<string, Json[]>()
  for (const m of list(state.group_members)) {
    const key = text(m.group_id)
    const members = membersOfGroup.get(key)
    if (members) members.push(m)
    else membersOfGroup.set(key, [m])
  }
  const env: Env = { trx: ctx.trx, store: ctx.store, height, timeNs: ctx.genesis.genesisTimeNs }

  for (const p of list(state.group_policies)) {
    const address = lower(text(p.address))
    const corporation = corporations.get(address) ?? null
    const isCouncil = address === council
    if (corporation === null && !isCouncil) continue
    const group = groups.get(text(p.group_id))
    if (!group) continue
    const id = Number(group.id)
    policyOfGroup.set(id, address)
    await setPolicy(ctx.trx, {
      policyAddress: address,
      groupId: id,
      corporationId: corporation,
      council: isCouncil,
      height,
    })

    // members the index does not hold as the genesis says are written at the genesis height
    const kept = new Map((await membersAt(ctx.trx, id, before)).map((m) => [m.address, m]))
    const wanted = membersOfGroup.get(text(group.id)) ?? []
    for (const row of wanted) {
      const member = (row.member ?? {}) as Json
      const address2 = lower(text(member.address))
      const had = kept.get(address2)
      kept.delete(address2)
      const added = time(member.added_at)
      if (had && had.weight === text(member.weight) && had.metadata === text(member.metadata) && had.addedAt === added)
        continue
      await putMember(ctx.trx, {
        groupId: id,
        address: address2,
        weight: text(member.weight),
        metadata: text(member.metadata),
        addedAt: added,
        height,
      })
    }
    for (const gone of kept.keys()) await dropMember(ctx.trx, id, gone, height)
    const members = (await membersAt(ctx.trx, id, height)).map((m) => ({
      address: m.address,
      weight: m.weight,
      metadata: m.metadata,
      added_at: timeText(m.addedAt),
    }))

    records.push({
      entityType: GROUP.type,
      key: String(id),
      fields: {
        group_id: id,
        version: text(group.version),
        total_weight: text(group.total_weight),
        metadata: text(group.metadata),
        created_at: time(group.created_at),
        policy_address: address,
        policy_version: text(p.version),
        decision_policy: p.decision_policy,
        policy_metadata: text(p.metadata),
        policy_created_at: time(p.created_at),
        members,
      },
    })
  }

  const policies = new Set(policyOfGroup.values())
  const proposals = list(state.proposals).filter((p) => policies.has(lower(text(p.group_policy_address))))
  const policyOfProposal = new Map(proposals.map((p) => [text(p.id), lower(text(p.group_policy_address))]))
  for (const p of proposals) {
    const id = Number(p.id)
    const fields: Fields = {
      id,
      group_policy_address: lower(text(p.group_policy_address)),
      metadata: text(p.metadata),
      proposers: Array.isArray(p.proposers) ? p.proposers.map((a) => lower(text(a))) : [],
      submit_time: time(p.submit_time),
      group_version: text(p.group_version),
      group_policy_version: text(p.group_policy_version),
      status: text(p.status),
      final_tally_result: tallyOf(p.final_tally_result),
      voting_period_end: time(p.voting_period_end),
      executor_result: text(p.executor_result),
      messages: Array.isArray(p.messages) ? p.messages : [],
      title: text(p.title),
      summary: text(p.summary),
    }
    const held = await ctx.store.get(ctx.trx, GROUP_PROPOSAL, id, before)
    // the export spells out defaults a decoded message omits: equal messages keep the indexed spelling
    if (held && sameMessages(held.fields.messages, fields.messages)) fields.messages = held.fields.messages
    // a proposal new to the index also gets its own columns, which the record does not carry
    if (held === null) {
      let council_proposal_id: number | null = null
      if (policyOfProposal.get(text(p.id)) !== council) {
        for (const m of fields.messages as Json[]) {
          if (m['@type'] !== '/cosmos.group.v1.MsgVote') continue
          const voted = policyOfProposal.get(text(m.proposal_id))
          if (voted !== undefined && voted === council) {
            council_proposal_id = Number(m.proposal_id)
            break
          }
        }
      }
      await ctx.store.write(ctx.trx, GROUP_PROPOSAL, id, height, {
        ...fields,
        executed_height: null,
        exec_tx_hash: null,
        council_proposal_id,
        modified_at: env.timeNs,
      })
    }
    records.push({ entityType: GROUP_PROPOSAL.type, key: String(id), fields })
  }

  for (const v of list(state.votes)) {
    if (!policyOfProposal.has(text(v.proposal_id))) continue
    await ctx
      .trx(GROUP_VOTES)
      .insert({
        proposal_id: text(v.proposal_id),
        voter: lower(text(v.voter)),
        option: optionName(v.option),
        metadata: text(v.metadata),
        submit_time: time(v.submit_time).toString(),
        height: String(height),
        via_proposal_id: null,
      })
      .onConflict(['proposal_id', 'voter'])
      .ignore()
  }
  return records
}
