import { toProtoJson } from '../../core/encode'
import { fieldOf } from '../../core/encode/fields'
import { policyAt } from '../../core/store/policy_map'
import { type Db, type DecodedMsg, type Store, type Trx, toNs, toRowNumber, type Version } from '../../core/types'
import { GROUP, GROUP_PROPOSAL, GROUP_VOTES } from './entities'
import { membersAt } from './members'
import { type DecisionPolicy, parsePolicy, type TallyResult, type VoteOption } from './policy'

export const SUBMITTED = 'PROPOSAL_STATUS_SUBMITTED'
export const ACCEPTED = 'PROPOSAL_STATUS_ACCEPTED'
export const REJECTED = 'PROPOSAL_STATUS_REJECTED'
export const ABORTED = 'PROPOSAL_STATUS_ABORTED'
export const WITHDRAWN = 'PROPOSAL_STATUS_WITHDRAWN'
export const NOT_RUN = 'PROPOSAL_EXECUTOR_RESULT_NOT_RUN'
export const SUCCESS = 'PROPOSAL_EXECUTOR_RESULT_SUCCESS'
export const FAILURE = 'PROPOSAL_EXECUTOR_RESULT_FAILURE'

// What the group code needs of a block context
export interface Env {
  trx: Trx
  store: Store
  height: number
  timeNs: bigint
}

type Row = Record<string, unknown>

export const lower = (address: string): string => address.toLowerCase()

export const proposalAt = (env: Env, id: number): Promise<Version | null> =>
  env.store.get(env.trx, GROUP_PROPOSAL, id, env.height)

export const groupAt = (env: Env, id: number): Promise<Version | null> => env.store.get(env.trx, GROUP, id, env.height)

// The tracked group of a policy address at the block
export async function groupOfPolicy(env: Env, address: string): Promise<Version | null> {
  const policy = await policyAt(env.trx, address, env.height)
  return policy === null ? null : groupAt(env, policy.groupId)
}

export const policyOfGroupRow = (group: Version): DecisionPolicy => parsePolicy(group.fields.decision_policy)

export interface VoteRow {
  id: number
  proposalId: number
  voter: string
  option: VoteOption
  metadata: string
  submitTime: bigint
  height: number
  viaProposalId: number | null
  weight: string | null
  weightHeight: number | null
}

export const toVote = (r: Row): VoteRow => ({
  id: toRowNumber(r.id as string),
  proposalId: toRowNumber(r.proposal_id as string),
  voter: r.voter as string,
  option: r.option as VoteOption,
  metadata: r.metadata as string,
  submitTime: toNs(r.submit_time as string),
  height: toRowNumber(r.height as string),
  viaProposalId: r.via_proposal_id === null ? null : toRowNumber(r.via_proposal_id as string),
  weight: r.weight as string | null,
  weightHeight: r.weight_height === null ? null : toRowNumber(r.weight_height as string),
})

// Votes of a proposal cast at or before `height`, in cast order
export async function votesOf(db: Db, proposalId: number, height: number): Promise<VoteRow[]> {
  const rows = (await db(GROUP_VOTES)
    .where('proposal_id', String(proposalId))
    .where('height', '<=', String(height))
    .orderBy('id')) as Row[]
  return rows.map(toVote)
}

export async function insertVote(
  trx: Trx,
  vote: {
    proposalId: number
    voter: string
    option: VoteOption
    metadata: string
    submitTime: bigint
    height: number
    viaProposalId: number | null
  }
): Promise<void> {
  await trx(GROUP_VOTES).insert({
    proposal_id: String(vote.proposalId),
    voter: lower(vote.voter),
    option: vote.option,
    metadata: vote.metadata,
    submit_time: vote.submitTime.toString(),
    height: String(vote.height),
    via_proposal_id: vote.viaProposalId === null ? null : String(vote.viaProposalId),
  })
}

// The weight each voter has in the group at `height` (null: not a member)
export async function weightsOf(db: Db, groupId: number, votes: VoteRow[], height: number): Promise<(string | null)[]> {
  const members = new Map((await membersAt(db, groupId, height)).map((m) => [m.address, m.weight]))
  return votes.map((v) => members.get(lower(v.voter)) ?? null)
}

export interface Closure {
  status: string
  tally: TallyResult
  weights: { id: number; weight: string | null }[]
}

export async function fixWeights(trx: Trx, weights: Closure['weights'], height: number): Promise<void> {
  for (const w of weights)
    await trx(GROUP_VOTES)
      .where('id', String(w.id))
      .update({ weight: w.weight, weight_height: String(height) })
}

// The messages of a MsgSubmitProposal as the node renders them
export const proposalMessages = (msg: DecodedMsg): unknown[] => {
  const list = fieldOf(msg.value, 'messages')
  return Array.isArray(list) ? (toProtoJson(list) as unknown[]) : []
}
