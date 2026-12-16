import { createHash } from 'node:crypto'
import { toBech32 } from '@cosmjs/encoding'
import { Applier, type ApplierOptions } from '../../../../src/core/apply/applier'
import type { BlockSource } from '../../../../src/core/fetch/source'
import { buildRegistry } from '../../../../src/core/registry'
import {
  type ChainEvent,
  type DecodedBlock,
  type DecodedMsg,
  defineModule,
  type Mode,
} from '../../../../src/core/types'
import poa from '../../../../src/modules/poa'
import { consensusAddressOf, valoperOf } from '../../../../src/modules/poa/keys'
import { decode } from '../../../fixtures/core/apply/blocks'
import { openTestDb, type TestDb } from '../../core/harness'

export const SEC = 1_000_000_000n
export const T0 = 1_800_000_000n * SEC
export const COUNCIL = toBech32('verana', new Uint8Array(20).fill(200))

export const addr = (n: number): string => toBech32('verana', new Uint8Array(20).fill(n))

export interface Key {
  b64: string
  consensus: string
}

// A deterministic ed25519 key and its consensus address
export function keyOf(n: number): Key {
  const bytes = createHash('sha256').update(`key-${n}`).digest()
  return { b64: bytes.toString('base64'), consensus: consensusAddressOf(new Uint8Array(bytes)) }
}

export const pubkey = (k: Key) => ({ '@type': '/cosmos.crypto.ed25519.PubKey', key: k.b64 })

let seq = 0
export const event = (
  type: string,
  attrs: Record<string, string>,
  msgIndex: number | null,
  extra: { module?: string; mode?: Mode } = {}
): ChainEvent => ({
  type,
  attrs,
  msgIndex,
  mode: extra.mode ?? null,
  module: extra.module ?? null,
  seq: seq++,
})

const q = (v: string | number): string => JSON.stringify(String(v))
export const grp = (name: string, attrs: Record<string, string | number>, msgIndex = 0): ChainEvent =>
  event(`cosmos.group.v1.${name}`, Object.fromEntries(Object.entries(attrs).map(([k, v]) => [k, q(v)])), msgIndex)

export const message = (msgIndex = 0) => event('message', {}, msgIndex)

export const ADD = '/verana.poa.v1.MsgAddValidator'
export const REMOVE = '/verana.poa.v1.MsgRemoveValidator'
export const SELF_REMOVE = '/verana.poa.v1.MsgSelfRemoveValidator'
export const UNJAIL = '/cosmos.slashing.v1beta1.MsgUnjail'
export const SUBMIT = '/cosmos.group.v1.MsgSubmitProposal'
export const AUTHZ = '/cosmos.authz.v1beta1.MsgExec'

export const msg = (typeUrl: string, value: unknown, inner: DecodedMsg[] | null = null): DecodedMsg => ({
  typeUrl,
  value,
  inner,
})

export const addMsg = (account: string, k: Key): DecodedMsg =>
  msg(ADD, { validator_address: account, description: { moniker: 'v' }, pubkey: pubkey(k) })
export const removeMsg = (account: string): DecodedMsg => msg(REMOVE, { validator_address: account })
export const selfRemoveMsg = (account: string): DecodedMsg => msg(SELF_REMOVE, { validator_address: account })
export const unjailMsg = (valoperAddress: string): DecodedMsg => msg(UNJAIL, { validator_addr: valoperAddress })

// The events the node emits for MsgAddValidator of a new record (staking create_validator first) and of a kept one
export const addEvents = (account: string, tokens: string, k: Key, kept = false, msgIndex = 0): ChainEvent[] => [
  ...(kept ? [] : [event('create_validator', { validator: valoperOf(account), amount: `${tokens}uvna` }, msgIndex)]),
  event(
    'add_validator',
    { validator: account, tokens, msg: JSON.stringify({ validator_address: account, pubkey: pubkey(k) }) },
    msgIndex,
    { module: 'poa' }
  ),
]

export const removeEvents = (account: string, tokens: string, msgIndex = 0): ChainEvent[] => [
  event('remove_validator', { validator: account, tokens }, msgIndex, { module: 'poa' }),
]

// A council proposal with exec: submit, the proposer's vote, the inner events, the execution
export function proposalTx(proposalId: number, inner: DecodedMsg[], innerEvents: ChainEvent[], policy = COUNCIL) {
  return {
    messages: [msg(SUBMIT, { group_policy_address: policy, proposers: [addr(1)], exec: 1 }, inner)],
    events: [
      message(0),
      grp('EventSubmitProposal', { proposal_id: proposalId }),
      grp('EventVote', { proposal_id: proposalId }),
      ...innerEvents,
      grp('EventExec', { proposal_id: proposalId, result: 'PROPOSAL_EXECUTOR_RESULT_SUCCESS' }),
    ],
  }
}

const GROUP_SKIPS = [
  'EventCreateGroup',
  'EventCreateGroupPolicy',
  'EventUpdateGroup',
  'EventUpdateGroupPolicy',
  'EventLeaveGroup',
  'EventSubmitProposal',
  'EventVote',
  'EventWithdrawProposal',
  'EventExec',
  'EventProposalPruned',
  'EventTallyError',
].map((n) => `group/cosmos.group.v1.${n}`)

// Stand-in for the group module: its events are skipped, poa seeds after it
export const stubGroup = defineModule({
  name: 'group',
  entities: [],
  handlers: {},
  skips: GROUP_SKIPS,
  seedAfter: [],
  ticks: [],
})

export const registry = () => buildRegistry([stubGroup, poa])

export async function openPoaDb(): Promise<TestDb> {
  const t = await openTestDb({}, [])
  await t.db('indexer_state').update({ partition_step: '1000' })
  return t
}

export function makeApplier(t: TestDb, source: BlockSource, over: Partial<ApplierOptions> = {}): Applier {
  return new Applier({
    db: t.db,
    registry: registry(),
    source,
    decode,
    partitionStep: 1000,
    follow: false,
    sleep: async () => undefined,
    ...over,
  })
}

export type { DecodedBlock }
