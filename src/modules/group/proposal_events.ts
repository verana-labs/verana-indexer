import { attrOf, msgField } from '../../core/batch/msg_fields'
import { fieldOf } from '../../core/encode/fields'
import { cleanText } from '../../core/encode/sanitize'
import { policyAt } from '../../core/store/policy_map'
import type { DecodedMsg, Fields, HandlerCtx, Version } from '../../core/types'
import { text } from '../_values'
import { closureOf, takeClosure, weightsNow } from './close'
import { dropped, envOf, flatten, groupMsg, isType, policyAddressOf, precedingOfType, proposalIdOf } from './context'
import {
  ACCEPTED,
  type Closure,
  FAILURE,
  fixWeights as fixVoteWeights,
  groupOfPolicy,
  insertVote,
  lower,
  NOT_RUN,
  proposalAt,
  proposalMessages,
  REJECTED,
  SUBMITTED,
  SUCCESS,
  WITHDRAWN,
} from './data'
import { GROUP_PROPOSAL } from './entities'
import { emptyTally, optionName, parsePolicy, type TallyResult, type VoteOption } from './policy'

const INTERNAL = new Set(['executed_height', 'exec_tx_hash', 'council_proposal_id', 'modified_at'])

// Items carry the on-chain fields; the indexer's own columns are only stored
async function put(ctx: HandlerCtx, id: number, changes: Fields, extra: Fields = {}, touch = true): Promise<void> {
  const shown: Fields = {}
  for (const [name, value] of Object.entries(changes)) if (!INTERNAL.has(name)) shown[name] = value
  await ctx.items.emit(ctx, GROUP_PROPOSAL, id, String(id), shown)
  await ctx.store.write(ctx.trx, GROUP_PROPOSAL, id, ctx.block.height, {
    ...changes,
    ...extra,
    ...(touch ? { modified_at: ctx.block.timeNs } : {}),
  })
}

const sameJson = (a: unknown, b: unknown): boolean => JSON.stringify(a) === JSON.stringify(b)

const tallyJson = (t: TallyResult): TallyResult => ({
  yes_count: t.yes_count,
  abstain_count: t.abstain_count,
  no_count: t.no_count,
  no_with_veto_count: t.no_with_veto_count,
})

// The message of the batch that makes this proposal: `nth` of the MsgSubmitProposal it holds
function submitMessage(ctx: HandlerCtx, nth: number): DecodedMsg | null {
  const list = flatten(ctx.batch.msg).filter((m) => isType(m, groupMsg.SubmitProposal))
  return list[nth] ?? list[0] ?? null
}

// First message of a corporation proposal that acts on the council: a vote on a council proposal, or a submission to
// the council account
async function councilAction(
  ctx: HandlerCtx,
  messages: unknown[]
): Promise<{ kind: 'vote'; proposalId: number } | { kind: 'submit' } | null> {
  const env = envOf(ctx)
  for (const m of messages) {
    const type = fieldOf(m, '@type')
    if (type === groupMsg.Vote) {
      const id = Number(fieldOf(m, 'proposal_id'))
      const voted = await proposalAt(env, id)
      const policy = voted ? await policyAt(ctx.trx, text(voted.fields.group_policy_address), env.height) : null
      if (policy?.council) return { kind: 'vote', proposalId: id }
    } else if (type === groupMsg.SubmitProposal) {
      const policy = await policyAt(ctx.trx, text(fieldOf(m, 'group_policy_address')).toLowerCase(), env.height)
      if (policy?.council) return { kind: 'submit' }
    }
  }
  return null
}

export async function submitProposal(ctx: HandlerCtx): Promise<void> {
  const id = proposalIdOf(ctx.event)
  if (id === null) throw new Error('EventSubmitProposal without proposal_id')
  const msg = submitMessage(ctx, precedingOfType(ctx, ctx.event.type, id))
  const address = msg ? policyAddressOf(msg) : (ctx.proposals.proposal(String(id))?.policy ?? '').toLowerCase()
  const env = envOf(ctx)
  const policy = address === '' ? null : await policyAt(ctx.trx, address, env.height)
  const group = policy === null ? null : await groupOfPolicy(env, address)
  if (msg === null || group === null) return dropped(ctx)

  const votingPeriod = parsePolicy(group.fields.decision_policy).votingPeriodNs
  const proposers = fieldOf(msg.value, 'proposers')
  const messages = proposalMessages(msg)
  const stored: Fields = {
    id,
    group_policy_address: address,
    metadata: msgField(msg, 'metadata') ?? '',
    proposers: Array.isArray(proposers) ? proposers.map((p) => lower(String(p))) : [],
    submit_time: ctx.block.timeNs,
    group_version: group.fields.version,
    group_policy_version: group.fields.policy_version,
    status: SUBMITTED,
    final_tally_result: tallyJson(emptyTally()),
    voting_period_end: ctx.block.timeNs + votingPeriod,
    executor_result: NOT_RUN,
    messages,
    title: msgField(msg, 'title') ?? '',
    summary: msgField(msg, 'summary') ?? '',
  }
  const action = policy?.council ? null : await councilAction(ctx, messages)
  await ctx.items.emit(ctx, GROUP_PROPOSAL, id, String(id), stored)
  await ctx.store.write(ctx.trx, GROUP_PROPOSAL, id, env.height, {
    ...stored,
    executed_height: null,
    exec_tx_hash: null,
    council_proposal_id: action?.kind === 'vote' ? action.proposalId : null,
    modified_at: ctx.block.timeNs,
  })
  ctx.scheduleAt(ctx.block.timeNs + votingPeriod + BigInt(1))

  // a council proposal made by the execution of a corporation proposal is that proposal's council proposal
  if (policy?.council && ctx.batch.origin === 'PROPOSAL' && ctx.batch.proposalId) {
    const parentId = Number(ctx.batch.proposalId)
    const parent = await proposalAt(env, parentId)
    if (parent && parent.fields.council_proposal_id === null) {
      const first = await councilAction(ctx, parent.fields.messages as unknown[])
      if (first?.kind === 'submit')
        await ctx.store.write(ctx.trx, GROUP_PROPOSAL, parentId, env.height, { council_proposal_id: id })
    }
  }
}

export async function vote(ctx: HandlerCtx): Promise<void> {
  const id = proposalIdOf(ctx.event)
  const row = id === null ? null : await proposalAt(envOf(ctx), id)
  if (id === null || row === null) return dropped(ctx)
  const flat = flatten(ctx.batch.msg)
  const voteMsg = flat.find((m) => isType(m, groupMsg.Vote) && Number(msgField(m, 'proposal_id')) === id)
  let voter: string
  let option: VoteOption
  let metadata = ''
  if (voteMsg) {
    voter = msgField(voteMsg, 'voter') ?? ''
    option = optionName(fieldOf(voteMsg.value, 'option'))
    metadata = msgField(voteMsg, 'metadata') ?? ''
  } else {
    const submit = flat.find((m) => isType(m, groupMsg.SubmitProposal))
    const proposers = submit ? fieldOf(submit.value, 'proposers') : undefined
    const nth = precedingOfType(ctx, ctx.event.type, id)
    if (!Array.isArray(proposers) || proposers[nth] === undefined)
      throw new Error(`proposal ${id}: vote without a voter`)
    voter = String(proposers[nth])
    option = optionName('VOTE_OPTION_YES')
  }
  const via = ctx.batch.origin === 'PROPOSAL' && ctx.batch.proposalId ? Number(ctx.batch.proposalId) : null
  await insertVote(ctx.trx, {
    proposalId: id,
    voter,
    option,
    metadata,
    submitTime: ctx.block.timeNs,
    height: ctx.block.height,
    viaProposalId: via,
  })
  await put(ctx, id, {})
}

export async function withdrawProposal(ctx: HandlerCtx): Promise<void> {
  const id = proposalIdOf(ctx.event)
  const row = id === null ? null : await proposalAt(envOf(ctx), id)
  if (id === null || row === null) return dropped(ctx)
  await put(ctx, id, { status: WITHDRAWN })
}

export async function tallyError(ctx: HandlerCtx): Promise<void> {
  const id = proposalIdOf(ctx.event)
  const env = envOf(ctx)
  const row = id === null ? null : await proposalAt(env, id)
  if (id === null || row === null) return dropped(ctx)
  const weights = await weightsNow(env, row)
  await put(ctx, id, { status: REJECTED })
  await fixVoteWeights(ctx.trx, weights, env.height)
}

// What closes a submitted proposal at this event: the tally x/group took, or a status the event itself carries
async function closing(
  ctx: HandlerCtx,
  row: Version,
  event?: { status: string; tally: TallyResult | null }
): Promise<Closure | null> {
  const env = envOf(ctx)
  if (row.fields.status !== SUBMITTED) return null
  const closure = takeClosure(ctx.trx, row.entryId) ?? (await closureOf(env, row))
  if (!event) return closure
  const weights = closure ? closure.weights : await weightsNow(env, row)
  return { status: event.status, tally: event.tally ?? closure?.tally ?? tallyJson(emptyTally()), weights }
}

function closeChanges(row: Version, closure: Closure | null): Fields {
  const changes: Fields = {}
  if (closure === null) return changes
  if (closure.status !== row.fields.status) changes.status = closure.status
  if (!sameJson(row.fields.final_tally_result, closure.tally)) changes.final_tally_result = closure.tally
  return changes
}

export async function proposalPruned(ctx: HandlerCtx): Promise<void> {
  const id = proposalIdOf(ctx.event)
  const env = envOf(ctx)
  const row = id === null ? null : await proposalAt(env, id)
  if (id === null || row === null) return dropped(ctx)
  const status = attrOf(ctx.event, 'status')
  const raw = ctx.event.attrs.tally_result
  const tally = raw ? (JSON.parse(raw) as TallyResult) : null
  const closure = status ? await closing(ctx, row, { status, tally: tally ? tallyJson(tally) : null }) : null
  const changes: Fields = closure ? closeChanges(row, closure) : {}
  if (!closure && status && status !== row.fields.status) changes.status = status
  if (!closure && tally && !sameJson(row.fields.final_tally_result, tallyJson(tally)))
    changes.final_tally_result = tallyJson(tally)
  await put(ctx, id, changes, {}, Object.keys(changes).length > 0)
  if (closure) await fixVoteWeights(ctx.trx, closure.weights, env.height)
}

// Every execution attempt of a transaction is kept, whatever its result
async function recordAttempt(ctx: HandlerCtx): Promise<void> {
  const { txIndex } = ctx.batch
  const proposalId = attrOf(ctx.event, 'proposal_id')
  if (txIndex === null || proposalId === null) return
  await ctx.trx.raw('INSERT INTO tx_exec (height, tx_idx, seq, proposal_id, executor_result) VALUES (?, ?, ?, ?, ?)', [
    String(ctx.block.height),
    txIndex,
    ctx.event.seq,
    cleanText(proposalId),
    cleanText(attrOf(ctx.event, 'result') ?? NOT_RUN),
  ])
}

export async function exec(ctx: HandlerCtx): Promise<void> {
  await recordAttempt(ctx)
  const id = proposalIdOf(ctx.event)
  const env = envOf(ctx)
  const row = id === null ? null : await proposalAt(env, id)
  if (id === null || row === null) return dropped(ctx)
  const result = attrOf(ctx.event, 'result') ?? NOT_RUN
  const closure = await closing(ctx, row)
  const changes = closeChanges(row, closure)
  const status = (changes.status as string | undefined) ?? (row.fields.status as string)
  // an execution that ran, or failed, was accepted
  if ((result === SUCCESS || result === FAILURE) && status !== ACCEPTED && status !== REJECTED)
    changes.status = ACCEPTED
  if (result !== row.fields.executor_result) changes.executor_result = result
  const extra: Fields = result === SUCCESS ? { executed_height: env.height, exec_tx_hash: ctx.batch.txHash } : {}
  await put(ctx, id, changes, extra)
  if (closure) await fixVoteWeights(ctx.trx, closure.weights, env.height)
}
