import type { Trx, Version } from '../../core/types'
import {
  ACCEPTED,
  type Closure,
  type Env,
  groupOfPolicy,
  policyOfGroupRow,
  REJECTED,
  SUBMITTED,
  votesOf,
  weightsOf,
} from './data'
import { allow, tallyVotes } from './policy'

// Closures computed before an executing proposal's messages change the group; the execution's EventExec takes them
const stash = new WeakMap<Trx, Map<number, Closure>>()

export const stashed = (trx: Trx, id: number): Closure | undefined => stash.get(trx)?.get(id)

export function stashClosure(trx: Trx, id: number, closure: Closure): void {
  const map = stash.get(trx) ?? new Map<number, Closure>()
  map.set(id, closure)
  stash.set(trx, map)
}

export function takeClosure(trx: Trx, id: number): Closure | undefined {
  const map = stash.get(trx)
  const hit = map?.get(id)
  map?.delete(id)
  return hit
}

const voteCount = async (env: Env, id: number) => votesOf(env.trx, id, env.height)

// x/group's doTallyAndUpdate against the state at the block: the tally of the votes of current members, and the
// closure when the decision policy has decided or the voting period is over. Null while the proposal stays open.
export async function closureOf(env: Env, proposal: Version): Promise<Closure | null> {
  if (proposal.fields.status !== SUBMITTED) return null
  const group = await groupOfPolicy(env, proposal.fields.group_policy_address as string)
  if (group === null) return null
  const votes = await voteCount(env, proposal.entryId)
  const weights = await weightsOf(env.trx, group.entryId, votes, env.height)
  const tally = tallyVotes(votes.map((v, i) => ({ option: v.option, weight: weights[i] })))
  const result = allow(policyOfGroupRow(group), tally, group.fields.total_weight as string)
  const over = env.timeNs > (proposal.fields.voting_period_end as bigint)
  if (!result.final && !over) return null
  return {
    status: result.allow ? ACCEPTED : REJECTED,
    tally,
    weights: votes.map((v, i) => ({ id: v.id, weight: weights[i] })),
  }
}

// The weights the votes have now, for a closure the event dictates
export async function weightsNow(env: Env, proposal: Version): Promise<Closure['weights']> {
  const group = await groupOfPolicy(env, proposal.fields.group_policy_address as string)
  const votes = await voteCount(env, proposal.entryId)
  if (group === null) return votes.map((v) => ({ id: v.id, weight: null }))
  const weights = await weightsOf(env.trx, group.entryId, votes, env.height)
  return votes.map((v, i) => ({ id: v.id, weight: weights[i] }))
}
