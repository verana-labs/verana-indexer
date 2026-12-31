// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Independent reader of the recordings for M2: raw transaction messages, group events, time and decimal helpers.
// It does not import src/; the wire field numbers come from the node protos.
import { Buffer } from 'node:buffer'
import { existsSync, readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { gunzipSync } from 'node:zlib'
import { Reader } from 'protobufjs/minimal'
import { M2_DIR, RECORDINGS_DIR } from '../../helper/recordings'
import { encodeTime, SEG1, SEG2 } from '../m1b/_recording'

export * from '../m1b/_recording'

// The export of the recording the main model reads
const exportName = readdirSync(RECORDINGS_DIR).find((f) => /^export-\d+\.json$/.test(f)) ?? ''
export const EXPORT918 = path.join(RECORDINGS_DIR, exportName)
// the committed M2 recording
export const M2_SEG1 = path.join(M2_DIR, 'seg1.jsonl.gz')
export const M2_SEG2 = path.join(M2_DIR, 'seg2.jsonl.gz')
export const hasM2Recording = (): boolean => existsSync(M2_SEG1)

// Time and decimals

export function parseNs(raw: string): bigint {
  const m = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?Z$/.exec(raw)
  if (!m) throw new Error(`not a UTC time: ${raw}`)
  const secs = BigInt(Math.floor(Date.parse(`${m[1]}Z`) / 1000))
  return secs * 1_000_000_000n + BigInt((m[2] ?? '').padEnd(9, '0'))
}

// 0, 3, 6 or 9 fraction digits, trailing zero groups dropped
export function renderNs(ns: bigint): string {
  const secs = ns / 1_000_000_000n
  const frac = (ns % 1_000_000_000n).toString().padStart(9, '0')
  const base = new Date(Number(secs) * 1000).toISOString().slice(0, 19)
  return encodeTime(`${base}.${frac}Z`)
}

export const addSeconds = (raw: string, seconds: number | bigint): string =>
  renderNs(parseNs(raw) + BigInt(seconds) * 1_000_000_000n)

// "<n>s" or "<n>.<f>s" to nanoseconds
export function durationNs(text: string): bigint {
  const m = /^(\d+)(?:\.(\d{1,9}))?s$/.exec(text)
  if (!m) throw new Error(`not a duration: ${text}`)
  return BigInt(m[1]) * 1_000_000_000n + BigInt((m[2] ?? '').padEnd(9, '0'))
}

const SCALE = 18n
const ONE = 10n ** SCALE

export function decOf(text: string): bigint {
  const m = /^(\d+)(?:\.(\d+))?$/.exec(text)
  if (!m) throw new Error(`not a decimal: ${text}`)
  return BigInt(m[1]) * ONE + BigInt((m[2] ?? '').padEnd(18, '0').slice(0, 18))
}

// the x/group rendering: no trailing zeros, no trailing point
export function decText(v: bigint): string {
  const int = v / ONE
  const frac = (v % ONE).toString().padStart(18, '0').replace(/0+$/, '')
  return frac === '' ? int.toString() : `${int}.${frac}`
}

export const decMul = (a: bigint, b: bigint): bigint => (a * b) / ONE

// Wire reading

type Wire = [number, any]

function wire(buf: Uint8Array): Wire[] {
  const r = new Reader(buf)
  const out: Wire[] = []
  while (r.pos < r.len) {
    const tag = r.uint32()
    const f = tag >>> 3
    const w = tag & 7
    if (w === 0) out.push([f, r.uint64().toString()])
    else if (w === 2) out.push([f, r.bytes()])
    else if (w === 1) out.push([f, r.fixed64().toString()])
    else if (w === 5) out.push([f, r.fixed32()])
    else r.skipType(w)
  }
  return out
}

const utf8 = (b: Uint8Array): string => Buffer.from(b).toString('utf8')

export const MSG_TYPES = [
  'MSG_TYPE_UNSPECIFIED',
  'MSG_TYPE_UPDATE_CORPORATION',
  'MSG_TYPE_CREATE_ECOSYSTEM',
  'MSG_TYPE_UPDATE_ECOSYSTEM',
  'MSG_TYPE_ARCHIVE_ECOSYSTEM',
  'MSG_TYPE_ADD_GOVERNANCE_FRAMEWORK_DOCUMENT',
  'MSG_TYPE_INCREASE_ACTIVE_GOVERNANCE_FRAMEWORK_VERSION',
  'MSG_TYPE_CREATE_CREDENTIAL_SCHEMA',
  'MSG_TYPE_UPDATE_CREDENTIAL_SCHEMA',
  'MSG_TYPE_ARCHIVE_CREDENTIAL_SCHEMA',
  'MSG_TYPE_START_ONBOARDING',
  'MSG_TYPE_RENEW_ONBOARDING',
  'MSG_TYPE_VALIDATE_ONBOARDING',
  'MSG_TYPE_WITHDRAW_ONBOARDING_REQUEST',
  'MSG_TYPE_CREATE_ROOT_ACCREDITATION',
  'MSG_TYPE_SET_ACCREDITATION_EFFECTIVE_UNTIL',
  'MSG_TYPE_REVOKE_ACCREDITATION',
  'MSG_TYPE_RECORD_CREDENTIAL_ISSUANCE',
  'MSG_TYPE_SLASH_PARTICIPATION_TRUST_DEPOSIT',
  'MSG_TYPE_SELF_CREATE_ACCREDITATION',
  'MSG_TYPE_TRIGGER_RESOLVER',
  'MSG_TYPE_REPAY_SLASH',
  'MSG_TYPE_GRANT_DELEGATE_AUTHORIZATION',
  'MSG_TYPE_REVOKE_DELEGATE_AUTHORIZATION',
  'MSG_TYPE_STORE_DIGEST',
  'MSG_TYPE_REVOKE_DIGEST',
  'MSG_TYPE_REGISTER_VERIFIABLE_SERVICE',
  'MSG_TYPE_UPDATE_VERIFIABLE_SERVICE',
  'MSG_TYPE_SET_PARTICIPATION_EXCLUSION',
  'MSG_TYPE_REVOKE_SPONSORSHIP',
  'MSG_TYPE_ACCEPT_GOVERNANCE_FRAMEWORK_VERSION',
  'MSG_TYPE_ACCEPT_CORPORATION_GOVERNANCE_FRAMEWORK',
  'MSG_TYPE_RECORD_CREDENTIAL_PRESENTATION',
]
const VOTE_OPTIONS = [
  'VOTE_OPTION_UNSPECIFIED',
  'VOTE_OPTION_YES',
  'VOTE_OPTION_ABSTAIN',
  'VOTE_OPTION_NO',
  'VOTE_OPTION_NO_WITH_VETO',
]
const EXECS = ['EXEC_UNSPECIFIED', 'EXEC_TRY']

interface FD {
  n: number
  name: string
  kind: 'string' | 'u64' | 'u32' | 'msgtype' | 'vote' | 'exec' | 'msg' | 'any' | 'duration'
  rep?: boolean
  ref?: string
}

const f = (n: number, name: string, kind: FD['kind'], extra: Partial<FD> = {}): FD => ({ n, name, kind, ...extra })

// Message layouts of the node protos (verana.co, verana.vs, cosmos.group.v1) that the M2 tests read
const DESC: Record<string, FD[]> = {
  Member: [f(1, 'address', 'string'), f(2, 'weight', 'string'), f(3, 'metadata', 'string')],
  Windows: [f(1, 'voting_period', 'duration'), f(2, 'min_execution_period', 'duration')],
  Coin: [f(1, 'denom', 'string'), f(2, 'amount', 'string')],
  '/cosmos.group.v1.ThresholdDecisionPolicy': [f(1, 'threshold', 'string'), f(2, 'windows', 'msg', { ref: 'Windows' })],
  '/cosmos.group.v1.PercentageDecisionPolicy': [
    f(1, 'percentage', 'string'),
    f(2, 'windows', 'msg', { ref: 'Windows' }),
  ],
  '/verana.co.v1.MsgCreateCorporation': [
    f(1, 'signer', 'string'),
    f(2, 'members', 'msg', { rep: true, ref: 'Member' }),
    f(3, 'group_metadata', 'string'),
    f(4, 'group_policy_metadata', 'string'),
    f(5, 'decision_policy', 'any'),
    f(7, 'language', 'string'),
    f(8, 'doc_url', 'string'),
    f(9, 'doc_digest_sri', 'string'),
    f(10, 'vid', 'string'),
    f(11, 'vs_account', 'string'),
    f(12, 'ngf_version', 'u32'),
    f(13, 'vs_account_msg_types', 'msgtype', { rep: true }),
    f(14, 'vs_account_spend_limit', 'msg', { rep: true, ref: 'Coin' }),
    f(15, 'vs_account_fee_spend_limit', 'msg', { rep: true, ref: 'Coin' }),
    f(16, 'vs_account_period', 'duration'),
  ],
  '/verana.co.v1.MsgUpdateCorporation': [f(1, 'corporation', 'string'), f(2, 'signer', 'string'), f(4, 'vs_id', 'u64')],
  '/verana.vs.v1.MsgRegisterVerifiableService': [
    f(1, 'corporation', 'string'),
    f(2, 'signer', 'string'),
    f(3, 'vid', 'string'),
    f(4, 'vs_account', 'string'),
    f(5, 'vs_account_msg_types', 'msgtype', { rep: true }),
    f(6, 'vs_account_spend_limit', 'msg', { rep: true, ref: 'Coin' }),
    f(7, 'vs_account_fee_spend_limit', 'msg', { rep: true, ref: 'Coin' }),
    f(8, 'vs_account_period', 'duration'),
  ],
  '/verana.vs.v1.MsgUpdateVerifiableService': [
    f(1, 'corporation', 'string'),
    f(2, 'signer', 'string'),
    f(3, 'vs_id', 'u64'),
    f(4, 'vs_account', 'string'),
    f(5, 'vs_account_msg_types', 'msgtype', { rep: true }),
    f(6, 'vs_account_spend_limit', 'msg', { rep: true, ref: 'Coin' }),
    f(7, 'vs_account_fee_spend_limit', 'msg', { rep: true, ref: 'Coin' }),
    f(8, 'vs_account_period', 'duration'),
  ],
  '/verana.vs.v1.MsgRotateVerifiableIdentifier': [
    f(1, 'signer', 'string'),
    f(2, 'vs_id', 'u64'),
    f(3, 'vid', 'string'),
    f(4, 'transition', 'duration'),
  ],
  '/cosmos.group.v1.MsgCreateGroupWithPolicy': [
    f(1, 'admin', 'string'),
    f(2, 'members', 'msg', { rep: true, ref: 'Member' }),
    f(3, 'group_metadata', 'string'),
    f(4, 'group_policy_metadata', 'string'),
    f(6, 'decision_policy', 'any'),
  ],
  '/cosmos.group.v1.MsgSubmitProposal': [
    f(1, 'group_policy_address', 'string'),
    f(2, 'proposers', 'string', { rep: true }),
    f(3, 'metadata', 'string'),
    f(4, 'messages', 'any', { rep: true }),
    f(5, 'exec', 'exec'),
    f(6, 'title', 'string'),
    f(7, 'summary', 'string'),
  ],
  '/cosmos.group.v1.MsgVote': [
    f(1, 'proposal_id', 'u64'),
    f(2, 'voter', 'string'),
    f(3, 'option', 'vote'),
    f(4, 'metadata', 'string'),
    f(5, 'exec', 'exec'),
  ],
  '/cosmos.group.v1.MsgExec': [f(1, 'proposal_id', 'u64'), f(2, 'executor', 'string')],
  '/cosmos.group.v1.MsgWithdrawProposal': [f(1, 'proposal_id', 'u64'), f(2, 'address', 'string')],
  '/cosmos.group.v1.MsgUpdateGroupMembers': [
    f(1, 'admin', 'string'),
    f(2, 'group_id', 'u64'),
    f(3, 'member_updates', 'msg', { rep: true, ref: 'Member' }),
  ],
  '/cosmos.group.v1.MsgUpdateGroupMetadata': [
    f(1, 'admin', 'string'),
    f(2, 'group_id', 'u64'),
    f(3, 'metadata', 'string'),
  ],
  '/cosmos.group.v1.MsgUpdateGroupPolicyDecisionPolicy': [
    f(1, 'admin', 'string'),
    f(2, 'group_policy_address', 'string'),
    f(3, 'decision_policy', 'any'),
  ],
  '/cosmos.group.v1.MsgUpdateGroupPolicyMetadata': [
    f(1, 'admin', 'string'),
    f(2, 'group_policy_address', 'string'),
    f(3, 'metadata', 'string'),
  ],
  '/cosmos.group.v1.MsgLeaveGroup': [f(1, 'address', 'string'), f(2, 'group_id', 'u64')],
  '/cosmos.slashing.v1beta1.MsgUnjail': [f(1, 'validator_addr', 'string')],
}

function durationText(buf: Uint8Array): string {
  let secs = 0n
  let nanos = 0
  for (const [n, v] of wire(buf)) {
    if (n === 1) secs = BigInt(v)
    if (n === 2) nanos = Number(v)
  }
  if (nanos === 0) return `${secs}s`
  return `${secs}.${String(nanos).padStart(9, '0').replace(/0+$/, '')}s`
}

function decodeFields(layout: FD[], buf: Uint8Array): any {
  const out: any = {}
  for (const d of layout) out[d.name] = d.rep ? [] : defaultOf(d)
  for (const [n, v] of wire(buf)) {
    const d = layout.find((x) => x.n === n)
    if (!d) continue
    const put = (value: any) => {
      if (d.rep) out[d.name].push(value)
      else out[d.name] = value
    }
    switch (d.kind) {
      case 'string':
        put(utf8(v))
        break
      case 'u64':
        put(String(v))
        break
      case 'u32':
        put(Number(v))
        break
      case 'msgtype':
        if (typeof v === 'string') put(MSG_TYPES[Number(v)])
        else {
          const r = new Reader(v)
          while (r.pos < r.len) put(MSG_TYPES[r.uint32()])
        }
        break
      case 'vote':
        put(VOTE_OPTIONS[Number(v)])
        break
      case 'exec':
        put(EXECS[Number(v)])
        break
      case 'duration':
        put(durationText(v))
        break
      case 'msg':
        put(decodeFields(DESC[d.ref as string], v))
        break
      case 'any':
        put(decodeAny(v))
        break
    }
  }
  return out
}

const defaultOf = (d: FD): any => {
  if (d.kind === 'string') return ''
  if (d.kind === 'u64') return '0'
  if (d.kind === 'u32') return 0
  if (d.kind === 'vote') return VOTE_OPTIONS[0]
  if (d.kind === 'exec') return EXECS[0]
  if (d.kind === 'duration') return null
  return null
}

export function decodeAny(buf: Uint8Array): any {
  let url = ''
  let value: Uint8Array = new Uint8Array()
  for (const [n, v] of wire(buf)) {
    if (n === 1) url = utf8(v)
    if (n === 2) value = v
  }
  return decodeByUrl(url, value)
}

export function decodeByUrl(url: string, value: Uint8Array): any {
  const layout = DESC[url]
  if (!layout) return { '@type': url }
  const body = decodeFields(layout, value)
  return { '@type': url, ...body }
}

// x/group DecisionPolicy as the node renders it in proto JSON
export function policyJson(any: any): any {
  const base = { '@type': any['@type'] }
  const windows = {
    voting_period: any.windows?.voting_period ?? '0s',
    min_execution_period: any.windows?.min_execution_period ?? '0s',
  }
  if (any['@type'].endsWith('ThresholdDecisionPolicy')) return { ...base, threshold: any.threshold, windows }
  return { ...base, percentage: any.percentage, windows }
}

export interface RawMsg {
  url: string
  // proto-JSON-like decoded fields, with '@type'; just '@type' for a message that has no layout here
  body: any
}

export function txMessages(b64: string): RawMsg[] {
  const tx = wire(Buffer.from(b64, 'base64'))
  const bodyBytes = tx.find((x) => x[0] === 1)?.[1]
  if (!bodyBytes) return []
  return wire(bodyBytes)
    .filter((x) => x[0] === 1)
    .map((x) => {
      const any = decodeAny(x[1])
      return { url: any['@type'], body: any }
    })
}

// Chain reading

export interface Ev {
  type: string
  attrs: Record<string, string>
  module: string | null
  msgIndex: number | null
  // order inside the transaction or the end-block list
  order: number
}

export interface TxM2 {
  index: number
  hash: string
  code: number
  msgs: RawMsg[]
  events: Ev[]
}

export interface BlockM2 {
  height: number
  timeRaw: string
  time: string
  ns: bigint
  txs: TxM2[]
  finalize: Ev[]
}

export interface ChainM2 {
  path: string
  chainId: string
  initialHeight: number
  lastHeight: number
  genesisTimeRaw: string
  genesisTime: string
  appState: Record<string, any>
  blocks: BlockM2[]
  block(height: number): BlockM2
}

const chains = new Map<string, ChainM2>()

export function loadChain(path: string): ChainM2 {
  const hit = chains.get(path)
  if (hit) return hit
  const lines = gunzipSync(readFileSync(path)).toString('utf8').split('\n').filter(Boolean)
  const header = JSON.parse(lines[0])
  // transaction hash as the M1b reader computes it
  const { createHash } = require('node:crypto')
  const hashOf = (b64: string): string =>
    createHash('sha256').update(Buffer.from(b64, 'base64')).digest('hex').toUpperCase()
  const toEv = (e: any, order: number): Ev => {
    const attrs: Record<string, string> = {}
    for (const a of e.attributes ?? []) attrs[a.key] = a.value ?? ''
    return {
      type: e.type,
      attrs,
      module: attrs.module ?? null,
      msgIndex: attrs.msg_index === undefined ? null : Number(attrs.msg_index),
      order,
    }
  }
  const blocks: BlockM2[] = lines.slice(1).map((line) => {
    const row = JSON.parse(line)
    const raw: string = row.block.block.header.time
    const txsB64: string[] = row.block.block.data.txs ?? []
    const results: any[] = row.block_results.txs_results ?? []
    return {
      height: Number(row.height),
      timeRaw: raw,
      time: encodeTime(raw),
      ns: parseNs(raw),
      txs: txsB64.map((tx, index) => ({
        index,
        hash: hashOf(tx),
        code: results[index]?.code ?? 0,
        msgs: txMessages(tx),
        events: (results[index]?.events ?? []).map(toEv),
      })),
      finalize: (row.block_results.finalize_block_events ?? []).map(toEv),
    }
  })
  const first = blocks[0].height
  const chain: ChainM2 = {
    path,
    chainId: header.chain_id,
    initialHeight: Number(header.initial_height),
    lastHeight: blocks[blocks.length - 1].height,
    genesisTimeRaw: header.genesis.genesis_time,
    genesisTime: encodeTime(header.genesis.genesis_time),
    appState: header.genesis.app_state,
    blocks,
    block: (height) => {
      const b = blocks[height - first]
      if (!b || b.height !== height) throw new Error(`height ${height} not in ${path}`)
      return b
    },
  }
  chains.set(path, chain)
  return chain
}

export const seg1 = (): ChainM2 => loadChain(SEG1)
export const seg2 = (): ChainM2 => loadChain(SEG2)

// JSON-quoted attribute of an x/group event
export const jattr = (e: Ev, key: string): any => (e.attrs[key] === undefined ? undefined : JSON.parse(e.attrs[key]))

export const isGroupEvent = (e: Ev): boolean => e.type.startsWith('cosmos.group.v1.')
export const groupEventName = (e: Ev): string => e.type.replace('cosmos.group.v1.', '')

// Events of a block in processing order with their transaction
export interface Located {
  where: 'tx' | 'end'
  tx: TxM2 | null
  ev: Ev
}

export function located(b: BlockM2): Located[] {
  const out: Located[] = []
  for (const tx of b.txs) for (const ev of tx.events) out.push({ where: 'tx', tx, ev })
  for (const ev of b.finalize) out.push({ where: 'end', tx: null, ev })
  return out
}

export const allBlocks = (): BlockM2[] => [...seg1().blocks, ...seg2().blocks]
export const chainOf = (height: number): ChainM2 => (height >= seg2().initialHeight ? seg2() : seg1())
export const blockAt = (height: number): BlockM2 => chainOf(height).block(height)
export { SEG1, SEG2 }
