import { fieldOf } from '../encode/fields'
import type {
  Batch,
  ChainEvent,
  DecodedBlock,
  DecodedMsg,
  DecodedTx,
  Origin,
  ProposalLookup,
  ProposalRecord,
} from '../types'
import { captureProposals } from './capture'
import { closes, closingOf, EVENTLESS_MSGS, eventKeyOf } from './closes'
import { GROUP_EVENT_TYPES, GROUP_MSG_TYPES } from './group_types'
import { AUTHZ_EXEC, attrOf, policyOf, signerOf } from './msg_fields'

const SUCCESS = 'PROPOSAL_EXECUTOR_RESULT_SUCCESS'
const GROUP_EXEC_MSGS = new Set<string>([GROUP_MSG_TYPES.Exec, GROUP_MSG_TYPES.Vote, GROUP_MSG_TYPES.SubmitProposal])
// Events a message's children emit between a closing event and its trailing events
const CHILD_NOISE = new Set(['coin_spent', 'coin_received', 'transfer', 'message', 'burn', 'coinbase'])

interface Frame {
  origin: Origin
  proposalId: string | null
  // the executing group policy, for PROPOSAL
  policy?: string | null
}

interface Ctx {
  height: number
  tx: DecodedTx
  proposal: (proposalId: string) => ProposalRecord | null
  overlay: Map<string, ProposalRecord>
}

interface Slice {
  // position of the message among the inner messages
  index: number
  msg: DecodedMsg
  events: ChainEvent[]
  closer: ChainEvent
}

export interface SplitResult {
  batches: Batch[]
  // every proposal the block submitted, nested ones included, with its messages and policy
  proposals: Map<string, ProposalRecord>
}

// Batches in processing order: PreBlock (when not empty), BeginBlock, per transaction its ante events and one batch
// per message (split for executions), EndBlock
export function splitBlock(block: DecodedBlock, proposals: ProposalLookup): Batch[] {
  return splitBlockWithProposals(block, proposals).batches
}

export function splitBlockWithProposals(block: DecodedBlock, proposals: ProposalLookup): SplitResult {
  const overlay = captureProposals(block)
  const proposal = (id: string) => overlay.get(id) ?? proposals.proposal(id)
  const out: Batch[] = []
  if (block.preBlock.length > 0) out.push(blockBatch(block.preBlock))
  out.push(blockBatch(block.beginBlock))
  for (const tx of block.txs) out.push(...splitTx({ height: block.height, tx, proposal, overlay }))
  out.push(blockBatch(block.endBlock))
  return { batches: out, proposals: overlay }
}

function blockBatch(events: ChainEvent[]): Batch {
  return {
    origin: 'END_BLOCK',
    txIndex: null,
    txHash: null,
    msgIndex: null,
    msg: null,
    proposalId: null,
    signer: null,
    failed: false,
    ante: false,
    events,
  }
}

function splitTx(ctx: Ctx): Batch[] {
  const { tx } = ctx
  const ante: ChainEvent[] = []
  const byIndex = new Map<number, ChainEvent[]>()
  for (const ev of tx.events) {
    if (ev.msgIndex === null) ante.push(ev)
    else {
      const list = byIndex.get(ev.msgIndex)
      if (list) list.push(ev)
      else byIndex.set(ev.msgIndex, [ev])
    }
  }
  const failed = tx.code !== 0
  const out: Batch[] = []
  if (failed || ante.length > 0)
    out.push(batch(ctx, null, ante, { origin: 'TX', proposalId: null }, null, { ante: true, failed }))
  if (failed) return out
  for (const index of [...byIndex.keys()].sort((a, b) => a - b)) {
    const events = byIndex.get(index) as ChainEvent[]
    out.push(...splitMessage(ctx, tx.messages[index] ?? null, events, { origin: 'TX', proposalId: null }, index))
  }
  return out
}

function batch(
  ctx: Ctx,
  msg: DecodedMsg | null,
  events: ChainEvent[],
  frame: Frame,
  msgIndex: number | null,
  flags: { ante: boolean; failed: boolean } = { ante: false, failed: false }
): Batch {
  return {
    origin: frame.origin,
    txIndex: ctx.tx.index,
    txHash: ctx.tx.hash,
    msgIndex,
    msg,
    proposalId: frame.origin === 'PROPOSAL' ? frame.proposalId : null,
    signer: frame.origin === 'PROPOSAL' && frame.policy ? frame.policy : signerOf(msg),
    failed: flags.failed,
    ante: flags.ante,
    events,
  }
}

function flatten(msgs: DecodedMsg[]): DecodedMsg[] {
  return msgs.flatMap((m) => (m.typeUrl === AUTHZ_EXEC ? flatten(m.inner ?? []) : [m]))
}

// Splits the events of one message when it runs several inner messages; one batch otherwise
function splitMessage(ctx: Ctx, msg: DecodedMsg | null, events: ChainEvent[], frame: Frame, msgIndex: number): Batch[] {
  if (events.length === 0) return []
  const whole = () => [batch(ctx, msg, events, frame, msgIndex)]
  if (!msg) return whole()

  if (msg.typeUrl === AUTHZ_EXEC) {
    const children = flatten(msg.inner ?? [])
    if (children.length === 0) return [batch(ctx, null, events, frame, msgIndex)]
    const { slices, rest } = walk(children, events)
    const silent = silentParts(ctx, children, frame, msgIndex)
    if (slices.length === 0) return [batch(ctx, null, events, frame, msgIndex), ...silent.flatMap((p) => p.batches)]
    const out = inMessageOrder(
      slices.map((s) => ({ index: s.index, batches: splitMessage(ctx, s.msg, s.events, frame, msgIndex) })),
      silent
    )
    if (rest.length > 0) out.push(batch(ctx, null, rest, frame, msgIndex))
    return out
  }

  if (!GROUP_EXEC_MSGS.has(msg.typeUrl)) return whole()
  const prefixLength = ownPrefix(ctx, msg, events)
  const exec = lastOfType(events, GROUP_EVENT_TYPES.Exec)
  if (!exec) return whole()
  const proposalId = attrOf(exec, 'proposal_id')
  if (!proposalId || attrOf(exec, 'result') !== SUCCESS) return whole()
  const found = ctx.proposal(proposalId)
  if (!found) throw new Error(`proposal ${proposalId} ran in block ${ctx.height} but its messages are not known`)

  const children = flatten(found.messages)
  const { slices, rest } = walk(children, events.slice(prefixLength))
  const child: Frame = { origin: 'PROPOSAL', proposalId, policy: found.policy }
  const silent = silentParts(ctx, children, child, msgIndex)
  if (slices.length === 0) return [...whole(), ...silent.flatMap((p) => p.batches)]
  const out: Batch[] = []
  if (prefixLength > 0) out.push(batch(ctx, msg, events.slice(0, prefixLength), frame, msgIndex))
  out.push(
    ...inMessageOrder(
      slices.map((s) => ({ index: s.index, batches: splitMessage(ctx, s.msg, s.events, child, msgIndex) })),
      silent
    )
  )
  if (rest.length > 0) out.push(batch(ctx, msg, rest, frame, msgIndex))
  return out
}

interface Part {
  index: number
  batches: Batch[]
}

// Executed inner messages that emit no event get a batch of their own
function silentParts(ctx: Ctx, children: DecodedMsg[], frame: Frame, msgIndex: number): Part[] {
  return children.flatMap((m, index) =>
    EVENTLESS_MSGS.includes(m.typeUrl) ? [{ index, batches: [batch(ctx, m, [], frame, msgIndex)] }] : []
  )
}

// The batches of the inner messages, evented and silent, in message order
const inMessageOrder = (evented: Part[], silent: Part[]): Batch[] =>
  [...evented, ...silent].sort((a, b) => a.index - b.index).flatMap((p) => p.batches)

const lastOfType = (events: ChainEvent[], type: string): ChainEvent | null => {
  for (let i = events.length - 1; i >= 0; i--) if (events[i].type === type) return events[i]
  return null
}

// Leading events of an executing group message that are its own, not its inner messages'. Registers the proposal a
// MsgSubmitProposal created.
function ownPrefix(ctx: Ctx, msg: DecodedMsg, events: ChainEvent[]): number {
  let start = 0
  while (events[start]?.type === 'message') start++
  let i = start
  if (msg.typeUrl === GROUP_MSG_TYPES.SubmitProposal && events[i]?.type === GROUP_EVENT_TYPES.SubmitProposal) {
    const id = attrOf(events[i], 'proposal_id')
    if (id && !ctx.overlay.has(id)) ctx.overlay.set(id, { messages: msg.inner ?? [], policy: policyOf(msg) })
    i++
    const proposers = fieldOf(msg.value, 'proposers')
    let votes = Array.isArray(proposers) ? proposers.length : Number.POSITIVE_INFINITY
    while (votes-- > 0 && events[i]?.type === GROUP_EVENT_TYPES.Vote) i++
  } else if (msg.typeUrl === GROUP_MSG_TYPES.Vote && events[i]?.type === GROUP_EVENT_TYPES.Vote) {
    i++
  }
  // a bare action event goes with the first inner message
  return i === start ? 0 : i
}

// Rules 2 and 3: a closing event closes the first remaining inner message it matches; messages passed over emitted
// nothing. Rule 4: trailing events stay with the message they follow. Events after the last closing event are `rest`.
function walk(children: DecodedMsg[], events: ChainEvent[]): { slices: Slice[]; rest: ChainEvent[] } {
  const slices: Slice[] = []
  let next = 0
  let pending: ChainEvent[] = []
  // every pending event is child noise
  let noise = true
  for (const ev of events) {
    const last = slices[slices.length - 1]
    const at = findClosed(children, next, ev)
    // an event a remaining message closes is that message's: a cascade cannot revoke what the message revokes later
    if (last && noise && at < 0 && isTrailer(last.closer, ev)) {
      for (const p of pending) last.events.push(p)
      last.events.push(ev)
      pending = []
      continue
    }
    if (at < 0) {
      pending.push(ev)
      noise = noise && CHILD_NOISE.has(ev.type)
      continue
    }
    slices.push({ index: at, msg: children[at], events: [...pending, ev], closer: ev })
    pending = []
    noise = true
    next = at + 1
  }
  return { slices, rest: pending }
}

function findClosed(children: DecodedMsg[], from: number, ev: ChainEvent): number {
  for (let i = from; i < children.length; i++) {
    const closing = closingOf(children[i])
    if (closing && closes(closing, children[i], ev)) return i
  }
  return -1
}

const sameAttrs = (a: ChainEvent, b: ChainEvent, names: string[]): boolean =>
  names.every((n) => {
    const x = attrOf(a, n)
    const y = attrOf(b, n)
    return x === null || y === null || x === y
  })

// revoke_accreditation of the slashed participation after slash_participation_trust_deposit, expire_digest of the
// issued digest after credential_issuance
function isTrailer(closer: ChainEvent, ev: ChainEvent): boolean {
  const closing = eventKeyOf(closer)
  const key = eventKeyOf(ev)
  if (closing === 'ac/slash_participation_trust_deposit' && key === 'ac/revoke_accreditation')
    return sameAttrs(closer, ev, ['vs_id', 'schema_id', 'role'])
  if (closing === 'ac/credential_issuance' && key === 'di/expire_digest') {
    const issued = attrOf(closer, 'credential_digest')
    const expired = attrOf(ev, 'digest')
    return issued === null || expired === null || issued === expired
  }
  return false
}
