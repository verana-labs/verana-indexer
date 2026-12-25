import { readFileSync } from 'node:fs'
import path from 'node:path'
import type { ChainEvent, DecodedBlock, DecodedMsg, DecodedTx, Mode, ProposalLookup } from '../../../../src/core/types'

export const POLICY = 'verana1policy'
export const SIGNER = 'verana1signer'

let seq = 0

export const q = (v: string | number): string => JSON.stringify(String(v))

export function ev(
  type: string,
  attrs: Record<string, string> = {},
  msgIndex: number | null = 0,
  extra: { module?: string; mode?: Mode } = {}
): ChainEvent {
  return { type, attrs, msgIndex, mode: extra.mode ?? null, module: extra.module ?? null, seq: seq++ }
}

// A VPR event of a module
export const vpr = (module: string, type: string, attrs: Record<string, string> = {}, msgIndex: number | null = 0) =>
  ev(type, attrs, msgIndex, { module })

// An x/group event; its attribute values are JSON-quoted
export function grp(name: string, attrs: Record<string, string | number> = {}, msgIndex: number | null = 0) {
  const quoted: Record<string, string> = {}
  for (const [k, v] of Object.entries(attrs)) quoted[k] = q(v)
  return ev(`cosmos.group.v1.${name}`, quoted, msgIndex)
}

export const exec = (proposalId: number, result = 'SUCCESS', msgIndex = 0) =>
  grp('EventExec', { proposal_id: proposalId, result: `PROPOSAL_EXECUTOR_RESULT_${result}` }, msgIndex)

export const action = (typeUrl: string, msgIndex = 0) => ev('message', { action: typeUrl, sender: SIGNER }, msgIndex)

export const msg = (typeUrl: string, value: unknown = {}, inner: DecodedMsg[] | null = null): DecodedMsg => ({
  typeUrl,
  value,
  inner,
})

export const authzExec = (...inner: DecodedMsg[]) => msg('/cosmos.authz.v1beta1.MsgExec', { grantee: SIGNER }, inner)

export const submit = (inner: DecodedMsg[], exec = true) =>
  msg(
    '/cosmos.group.v1.MsgSubmitProposal',
    { group_policy_address: POLICY, proposers: [SIGNER], exec: exec ? 1 : 0 },
    inner
  )

export const vote = (proposalId: number, exec = true) =>
  msg('/cosmos.group.v1.MsgVote', { proposal_id: String(proposalId), voter: SIGNER, exec: exec ? 1 : 0 })

export const groupExec = (proposalId: number) =>
  msg('/cosmos.group.v1.MsgExec', { proposal_id: String(proposalId), executor: SIGNER })

export function tx(messages: DecodedMsg[], events: ChainEvent[], over: Partial<DecodedTx> = {}): DecodedTx {
  return {
    index: 0,
    hash: 'AB'.repeat(32),
    code: 0,
    codespace: '',
    log: '',
    gasWanted: '1',
    gasUsed: '1',
    fee: [],
    feePayer: SIGNER,
    declaredFeePayer: '',
    feeGranter: '',
    messages,
    events,
    ...over,
  }
}

export function block(txs: DecodedTx[] = [], over: Partial<DecodedBlock> = {}): DecodedBlock {
  return {
    chainId: 'test-1',
    height: 10,
    timeNs: BigInt(10_000_000_000),
    hash: 'CD'.repeat(32),
    txs: txs.map((t, index) => ({ ...t, index })),
    preBlock: [],
    beginBlock: [],
    endBlock: [],
    ...over,
  }
}

export const lookupOf = (map: Record<string, DecodedMsg[]> = {}, policy: string | null = null): ProposalLookup => ({
  proposal: (id) => (map[id] ? { messages: map[id], policy } : null),
})

const fixtureDir = path.join(__dirname)

interface JsonBlock extends Omit<DecodedBlock, 'timeNs'> {
  timeNs: string
}

// Blocks recorded from a node, named <case>_<height>
export function loadBlock(name: string): DecodedBlock {
  const raw = JSON.parse(readFileSync(path.join(fixtureDir, `${name}.json`), 'utf8')) as JsonBlock
  const stamp = (e: ChainEvent, i: number): ChainEvent => ({ ...e, seq: i })
  return {
    ...raw,
    timeNs: BigInt(raw.timeNs),
    txs: raw.txs.map((t) => ({ ...t, events: t.events.map(stamp) })),
  }
}

export function loadProposals(): Record<string, DecodedMsg[]> {
  return JSON.parse(readFileSync(path.join(fixtureDir, 'proposals.json'), 'utf8')) as Record<string, DecodedMsg[]>
}

export const types = (batches: { events: ChainEvent[] }[]): string[][] =>
  batches.map((b) => b.events.map((e) => e.type))
