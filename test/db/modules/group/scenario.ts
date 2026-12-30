import path from 'node:path'
import { toBech32 } from '@cosmjs/encoding'
import { Applier } from '../../../../src/core/apply/applier'
import { RecordingSource } from '../../../../src/core/fetch/recording_source'
import { loadRegistry } from '../../../../src/core/registry'
import type { ChainEvent, DecodedBlock, DecodedMsg, DecodedTx } from '../../../../src/core/types'
import { blk, decode, genesisDoc, MemorySource, SEC, T0, tx } from '../../../fixtures/core/apply/blocks'
import { openTestDb, type TestDb } from '../../core/harness'

// biome-ignore lint/suspicious/noExplicitAny: test rows and bodies are read freely
export type Row = Record<string, any>

export { SEC, T0 }

export const addr = (n: number): string => toBech32('verana', new Uint8Array(20).fill(n))
export const addr32 = (n: number): string => toBech32('verana', new Uint8Array(32).fill(n))
export const at = (n: number): bigint => T0 + BigInt(n) * SEC

let seq = 1000
const quoted = (v: string): string => (v.startsWith('{') ? v : JSON.stringify(v))

// An x/group event as the decoder gives it: values JSON quoted, no module
export function gev(name: string, attrs: Record<string, string> = {}, msgIndex = 0): ChainEvent {
  const out: Record<string, string> = {}
  for (const [k, v] of Object.entries(attrs)) out[k] = quoted(v)
  out.msg_index = String(msgIndex)
  return { type: `cosmos.group.v1.${name}`, attrs: out, msgIndex, mode: null, module: null, seq: seq++ }
}

// A VPR event of module co
export function createCorporationEvent(corporationId: number, policy: string, msgIndex = 0): ChainEvent {
  return {
    type: 'create_corporation',
    attrs: {
      module: 'co',
      corporation_id: String(corporationId),
      policy_address: policy,
      accepted_ngf_version: '1',
      vs_id: String(corporationId),
      vid: `did:example:corp-${corporationId}`,
      gfv_id: String(corporationId),
      gfd_id: String(corporationId),
      deposit: '0',
      now: '2026-12-15T19:30:40Z',
      msg_index: String(msgIndex),
    },
    msgIndex,
    mode: null,
    module: 'co',
    seq: seq++,
  }
}

export const msg = (typeUrl: string, value: Record<string, unknown>): DecodedMsg => ({ typeUrl, value, inner: null })

export const dur = (seconds: number) => ({ seconds: String(seconds), nanos: 0 })

export const thresholdPolicy = (threshold: string, voting: number, minExec = 0) => ({
  '@type': '/cosmos.group.v1.ThresholdDecisionPolicy',
  threshold,
  windows: { votingPeriod: dur(voting), minExecutionPeriod: dur(minExec) },
})

export const member = (address: string, weight: string, metadata = '') => ({ address, weight, metadata })

export function createCorporationTx(
  corporationId: number,
  groupId: number,
  policy: string,
  members: ReturnType<typeof member>[],
  decisionPolicy: unknown,
  groupMetadata = 'corporation'
): DecodedTx {
  return tx(
    [
      gev('EventCreateGroup', { group_id: String(groupId) }),
      gev('EventCreateGroupPolicy', { address: policy }),
      gev('EventUpdateGroup', { group_id: String(groupId) }),
      gev('EventUpdateGroupPolicy', { address: policy }),
      createCorporationEvent(corporationId, policy),
    ],
    {},
    [
      msg('/verana.co.v1.MsgCreateCorporation', {
        signer: members[0].address,
        members,
        groupMetadata,
        groupPolicyMetadata: 'policy',
        decisionPolicy,
        language: 'en',
      }),
    ]
  )
}

// A group message with its events
export const groupTx = (typeUrl: string, value: Record<string, unknown>, events: ChainEvent[]): DecodedTx =>
  tx(events, {}, [msg(typeUrl, value)])

const FIXTURE = path.join(__dirname, '..', '..', '..', 'fixtures', 'v5', 'seg1-cut.jsonl.gz')

// The genesis state of the recorded chain with the group and corporation state replaced
export async function baseState(over: Record<string, unknown> = {}): Promise<Record<string, unknown>> {
  const doc = await new RecordingSource(FIXTURE).genesis()
  const state = { ...(doc.app_state as Record<string, unknown>) }
  state.group = {
    group_seq: '0',
    groups: [],
    group_members: [],
    group_policies: [],
    proposal_seq: '0',
    proposals: [],
    votes: [],
  }
  state.co = { ...((state.co as Record<string, unknown>) ?? {}), corporations: [] }
  state.vs = { ...((state.vs as Record<string, unknown>) ?? {}), verifiable_services: [] }
  // an override replaces the state of a module, not its params
  for (const [module, next] of Object.entries(over))
    state[module] = { ...(state[module] as object), ...(next as object) }
  return state
}

export interface Scenario {
  t: TestDb
  run(blocks: DecodedBlock[], appState?: Record<string, unknown>, genesisTimeNs?: bigint): Promise<void>
}

// The real modules over synthetic blocks
export async function openScenario(): Promise<Scenario> {
  const registry = await loadRegistry()
  const t = await openTestDb({}, [...registry.entities.values()].flat())
  return {
    t,
    async run(blocks, appState, genesisTimeNs = T0 - 5n * SEC) {
      const source = new MemorySource(genesisDoc('test-1', 1, genesisTimeNs, appState ?? (await baseState())), blocks)
      const result = await new Applier({ db: t.db, registry, source, decode, follow: false }).run()
      if (result.status !== 'done')
        throw new Error(`the run ended with ${result.status}: ${JSON.stringify(result.error)}`)
    },
  }
}

export { blk, tx }
