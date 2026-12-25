import { Buffer } from 'node:buffer'
import { expect } from '@jest/globals'
import type {
  Batch,
  ChainEvent,
  DecodedBlock,
  DecodedMsg,
  DecodedTx,
  Mode,
  ProposalLookup,
} from '../../../src/core/types'

export const USER = 'verana1user0000000000000000000000000000000'
export const POLICY = 'verana1policy00000000000000000000000000000'

export const T = {
  authzExec: '/cosmos.authz.v1beta1.MsgExec',
  groupExec: '/cosmos.group.v1.MsgExec',
  groupVote: '/cosmos.group.v1.MsgVote',
  groupSubmit: '/cosmos.group.v1.MsgSubmitProposal',
  groupMembers: '/cosmos.group.v1.MsgUpdateGroupMembers',
  send: '/cosmos.bank.v1beta1.MsgSend',
  registerVs: '/verana.vs.v1.MsgRegisterVerifiableService',
  updateVs: '/verana.vs.v1.MsgUpdateVerifiableService',
  archiveSchema: '/verana.cs.v1.MsgArchiveCredentialSchema',
  revokeAccreditation: '/verana.ac.v1.MsgRevokeAccreditation',
  slash: '/verana.ac.v1.MsgSlashParticipationTrustDeposit',
  issuance: '/verana.ac.v1.MsgRecordCredentialIssuance',
  storeDigest: '/verana.di.v1.MsgStoreDigest',
  createCorporation: '/verana.co.v1.MsgCreateCorporation',
  updateParams: '/verana.td.v1.MsgUpdateParams',
}

// proto exec enum: EXEC_TRY
export const EXEC_TRY = 1

let counter = 0
export const resetSeq = (): void => {
  counter = 0
}

interface EvOpts {
  module?: string | null
  msgIndex?: number | null
  mode?: Mode | null
}

export function ev(type: string, attrs: Record<string, string> = {}, o: EvOpts = {}): ChainEvent {
  counter += 1
  return { type, attrs, msgIndex: o.msgIndex ?? null, mode: o.mode ?? null, module: o.module ?? null, seq: counter }
}

// VPR event: carries a `module` attribute
export const vpr = (module: string, type: string, attrs: Record<string, string> = {}, msgIndex: number | null = null) =>
  ev(type, attrs, { module, msgIndex })

// SDK or poa event: no `module` attribute
export const sdk = (type: string, attrs: Record<string, string> = {}, msgIndex: number | null = null) =>
  ev(type, attrs, { msgIndex })

export const endEv = (type: string, attrs: Record<string, string> = {}, module: string | null = null) =>
  ev(type, attrs, { module, mode: 'EndBlock' })

// x/group attribute values are JSON-encoded
export const q = (v: string | number): string => JSON.stringify(String(v))

// camelCase fields of a decoded message also under their proto JSON spelling, so a fixture does not depend on the shape
const snake = (k: string): string => k.replace(/[A-Z]/g, (c) => `_${c.toLowerCase()}`)
export function both(value: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = {}
  for (const [k, v] of Object.entries(value)) {
    out[k] = v
    out[snake(k)] = v
  }
  return out
}

export const msg = (
  typeUrl: string,
  value: Record<string, unknown> = {},
  inner: DecodedMsg[] | null = null
): DecodedMsg => ({
  typeUrl,
  value: both(value),
  inner,
})

export const updateVs = (id: number, signer = USER) => msg(T.updateVs, { corporation: 'c', signer, vsId: BigInt(id) })
export const archiveSchema = (id: number) =>
  msg(T.archiveSchema, { corporation: 'c', signer: USER, id: BigInt(id), archive: true })
export const registerVs = (vid = 'did:example:x') => msg(T.registerVs, { corporation: 'c', signer: USER, vid })
export const revokeAccreditation = (id: number) =>
  msg(T.revokeAccreditation, { corporation: 'c', signer: USER, id: BigInt(id) })

export const authzExec = (inner: DecodedMsg[]) => msg(T.authzExec, { grantee: USER, msgs: [] }, inner)
export const groupExec = (proposalId: number) => msg(T.groupExec, { proposalId: BigInt(proposalId), executor: USER })
export const groupVote = (proposalId: number) =>
  msg(T.groupVote, { proposalId: BigInt(proposalId), voter: USER, option: 1, exec: EXEC_TRY })
export const submitProposal = (inner: DecodedMsg[], exec: number = EXEC_TRY) =>
  msg(T.groupSubmit, { groupPolicyAddress: POLICY, proposers: [USER], exec }, inner)

export function tx(o: { index?: number; code?: number; messages: DecodedMsg[]; events: ChainEvent[] }): DecodedTx {
  const index = o.index ?? 0
  return {
    index,
    hash: `${index}`.padStart(64, 'A'),
    code: o.code ?? 0,
    codespace: '',
    log: '',
    gasWanted: '200000',
    gasUsed: '100000',
    fee: [],
    feePayer: USER,
    declaredFeePayer: '',
    feeGranter: '',
    messages: o.messages,
    events: o.events,
  }
}

export function block(o: Partial<DecodedBlock> = {}): DecodedBlock {
  return {
    chainId: 'vna-test-1',
    height: 10,
    timeNs: 1_700_000_000_000_000_000n,
    hash: 'B'.repeat(64),
    txs: [],
    preBlock: [],
    beginBlock: [],
    endBlock: [],
    ...o,
  }
}

export const lookup = (map: Record<string, DecodedMsg[]>, policy: string | null = null): ProposalLookup => ({
  proposal: (id) => (map[id] ? { messages: map[id], policy } : null),
})
export const NO_PROPOSALS: ProposalLookup = { proposal: () => null }

export function deepFreeze<T>(value: T): T {
  if (typeof value === 'object' && value !== null && !Object.isFrozen(value)) {
    Object.freeze(value)
    for (const child of Object.values(value)) deepFreeze(child)
  }
  return value
}

// result helpers
export const types = (b: Batch): string[] => b.events.map((e) => e.type)
export const withEvents = (batches: Batch[]): Batch[] => batches.filter((b) => b.events.length > 0)
export const allEvents = (batches: Batch[]): ChainEvent[] => batches.flatMap((b) => b.events)

export function batchOf(batches: Batch[], type: string): Batch {
  const found = batches.filter((b) => b.events.some((e) => e.type === type))
  if (found.length !== 1) throw new Error(`expected one batch with ${type}, found ${found.length}`)
  return found[0]
}

export const base64 = (bytes: number[] | Uint8Array): string => Buffer.from(bytes).toString('base64')

export const batchBySeq = (batches: Batch[], event: ChainEvent): Batch => {
  const found = batches.filter((b) => b.events.some((e) => e.seq === event.seq))
  if (found.length !== 1) throw new Error(`expected one batch with event seq ${event.seq}, found ${found.length}`)
  return found[0]
}

// checks a table of (input, expected output) rows in one assertion, so a failure prints the row
export function table<I, O>(rows: [I, O][], fn: (input: I) => O): void {
  expect(rows.map(([i]) => [i, fn(i)])).toEqual(rows.map(([i, o]) => [i, o]))
}
