// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Independent reader of the recordings for M3a: transaction messages of ec, cs and xr, events, time helpers.
// It does not import src/; the wire field numbers come from the node protos.
import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import path from 'node:path'
import { gunzipSync } from 'node:zlib'
import { Reader } from 'protobufjs/minimal'
import { M3A_DIR } from '../../helper/recordings'
import { encodeTime, SEG1, SEG2 } from '../m1b/_recording'

export { encodeTime, M3A_DIR, SEG1, SEG2 }
export const M3A_SEG1 = path.join(M3A_DIR, 'seg1.jsonl.gz')
export const M3A_SEG2 = path.join(M3A_DIR, 'seg2.jsonl.gz')

// Time and durations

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

// Stored fields keep whole seconds
export const wholeSeconds = (raw: string): string => renderNs((parseNs(raw) / 1_000_000_000n) * 1_000_000_000n)

export function durationSeconds(text: string): bigint {
  const m = /^(\d+)s$/.exec(text)
  if (!m) throw new Error(`not a duration: ${text}`)
  return BigInt(m[1])
}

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

interface FD {
  n: number
  name: string
  kind: 'string' | 'u64' | 'u32' | 'bool' | 'msg' | 'any' | 'duration' | 'timestamp' | 'u64s'
  ref?: string
}

const f = (n: number, name: string, kind: FD['kind'], ref?: string): FD => ({ n, name, kind, ref })

const OPT = (n: number, name: string): FD => f(n, name, 'msg', 'OptionalUInt32')

// Message layouts of the node protos (verana.ec, verana.cs, verana.xr, cosmos.group.v1) that the M3a tests read
const DESC: Record<string, FD[]> = {
  OptionalUInt32: [f(1, 'value', 'u32')],
  '/verana.ec.v1.MsgCreateEcosystem': [
    f(1, 'corporation', 'string'),
    f(2, 'signer', 'string'),
    f(3, 'vs_id', 'u64'),
    f(4, 'language', 'string'),
    f(5, 'doc_url', 'string'),
    f(6, 'doc_digest_sri', 'string'),
  ],
  '/verana.ec.v1.MsgUpdateEcosystem': [
    f(1, 'corporation', 'string'),
    f(2, 'signer', 'string'),
    f(3, 'id', 'u64'),
    f(4, 'vs_id', 'u64'),
    f(5, 'transition', 'duration'),
  ],
  '/verana.ec.v1.MsgArchiveEcosystem': [
    f(1, 'corporation', 'string'),
    f(2, 'signer', 'string'),
    f(3, 'id', 'u64'),
    f(4, 'archive', 'bool'),
  ],
  '/verana.cs.v1.MsgCreateCredentialSchema': [
    f(1, 'corporation', 'string'),
    f(2, 'signer', 'string'),
    f(4, 'json_schema', 'string'),
    OPT(5, 'issuer_grantor_accreditation_validity_period'),
    OPT(6, 'verifier_grantor_accreditation_validity_period'),
    OPT(7, 'issuer_accreditation_validity_period'),
    OPT(8, 'verifier_accreditation_validity_period'),
    OPT(9, 'holder_accreditation_validity_period'),
    f(10, 'issuer_onboarding_mode', 'u32'),
    f(11, 'verifier_onboarding_mode', 'u32'),
    f(12, 'pricing_asset_type', 'u32'),
    f(13, 'pricing_asset', 'string'),
    f(14, 'digest_algorithm', 'string'),
    f(15, 'holder_onboarding_mode', 'u32'),
    f(16, 'ecosystem_id', 'u64'),
    f(17, 'verifier_credential_schema_ids', 'u64s'),
    f(18, 'subject_kind', 'u32'),
    f(19, 'presentation_mode', 'u32'),
    f(20, 'credential_format', 'u32'),
    f(21, 'credential_anchoring', 'u32'),
    f(22, 'presentation_validity_period', 'duration'),
  ],
  '/verana.cs.v1.MsgUpdateCredentialSchema': [
    f(1, 'corporation', 'string'),
    f(2, 'signer', 'string'),
    f(3, 'id', 'u64'),
    OPT(4, 'issuer_grantor_accreditation_validity_period'),
    OPT(5, 'verifier_grantor_accreditation_validity_period'),
    OPT(6, 'issuer_accreditation_validity_period'),
    OPT(7, 'verifier_accreditation_validity_period'),
    OPT(8, 'holder_accreditation_validity_period'),
    f(9, 'presentation_validity_period', 'duration'),
    f(10, 'verifier_credential_schema_ids', 'u64s'),
  ],
  '/verana.cs.v1.MsgArchiveCredentialSchema': [
    f(1, 'corporation', 'string'),
    f(2, 'signer', 'string'),
    f(3, 'id', 'u64'),
    f(4, 'archive', 'bool'),
  ],
  '/verana.xr.v1.MsgCreateExchangeRate': [
    f(1, 'signer', 'string'),
    f(2, 'base_asset_type', 'u32'),
    f(3, 'base_asset', 'string'),
    f(4, 'quote_asset_type', 'u32'),
    f(5, 'quote_asset', 'string'),
    f(6, 'rate', 'u64'),
    f(7, 'rate_scale', 'u32'),
    f(8, 'validity_duration', 'duration'),
  ],
  '/verana.xr.v1.MsgUpdateExchangeRate': [
    f(1, 'signer', 'string'),
    f(2, 'id', 'u64'),
    f(3, 'rate', 'u64'),
    f(4, 'rate_scale', 'u32'),
    f(5, 'rate_scale_set', 'bool'),
  ],
  '/verana.xr.v1.MsgSetExchangeRateState': [f(1, 'signer', 'string'), f(2, 'id', 'u64'), f(3, 'state', 'bool')],
  '/verana.xr.v1.MsgGrantExchangeRateAuthorization': [
    f(1, 'signer', 'string'),
    f(2, 'xr_id', 'u64'),
    f(3, 'feeder', 'string'),
    f(4, 'expiration', 'timestamp'),
    f(5, 'min_interval', 'duration'),
    f(6, 'max_deviation_bps', 'u32'),
  ],
  '/verana.xr.v1.MsgRevokeExchangeRateAuthorization': [
    f(1, 'signer', 'string'),
    f(2, 'xr_id', 'u64'),
    f(3, 'feeder', 'string'),
  ],
  '/cosmos.group.v1.MsgSubmitProposal': [f(1, 'group_policy_address', 'string'), f(2, 'proposers', 'string')],
  '/cosmos.group.v1.MsgExec': [f(1, 'proposal_id', 'u64'), f(2, 'executor', 'string')],
  '/cosmos.group.v1.MsgVote': [f(1, 'proposal_id', 'u64'), f(2, 'voter', 'string')],
}

function durationText(buf: Uint8Array): string {
  let secs = 0n
  for (const [n, v] of wire(buf)) if (n === 1) secs = BigInt(v)
  return `${secs}s`
}

function timestampText(buf: Uint8Array): string {
  let secs = 0n
  let nanos = 0
  for (const [n, v] of wire(buf)) {
    if (n === 1) secs = BigInt(v)
    if (n === 2) nanos = Number(v)
  }
  return renderNs(secs * 1_000_000_000n + BigInt(nanos))
}

// proto JSON of the message as the node renders it: u64 as string, enums as numbers, set optional wrappers as
// {value}, unset messages as null. Repeated strings are lists.
function decodeFields(layout: FD[], buf: Uint8Array): any {
  const out: any = {}
  for (const d of layout) {
    out[d.name] =
      d.kind === 'string'
        ? ''
        : d.kind === 'u64'
          ? '0'
          : d.kind === 'u32'
            ? 0
            : d.kind === 'bool'
              ? false
              : d.kind === 'u64s'
                ? []
                : null
  }
  for (const [n, v] of wire(buf)) {
    const d = layout.find((x) => x.n === n)
    if (!d) continue
    switch (d.kind) {
      case 'string':
        if (d.name === 'proposers') {
          out.proposers = [...(out.proposers || []), utf8(v)]
        } else out[d.name] = utf8(v)
        break
      case 'u64':
        out[d.name] = String(v)
        break
      case 'u32':
        out[d.name] = Number(v)
        break
      case 'bool':
        out[d.name] = v === '1'
        break
      case 'u64s': {
        if (typeof v === 'string') out[d.name].push(v)
        else {
          const r = new Reader(v)
          while (r.pos < r.len) out[d.name].push(r.uint64().toString())
        }
        break
      }
      case 'duration':
        out[d.name] = durationText(v)
        break
      case 'timestamp':
        out[d.name] = timestampText(v)
        break
      case 'msg':
        out[d.name] = decodeFields(DESC[d.ref as string], v)
        break
    }
  }
  return out
}

export function decodeAny(buf: Uint8Array): any {
  let url = ''
  let value: Uint8Array = new Uint8Array()
  for (const [n, v] of wire(buf)) {
    if (n === 1) url = utf8(v)
    if (n === 2) value = v
  }
  const layout = DESC[url]
  return layout ? { '@type': url, ...decodeFields(layout, value) } : { '@type': url }
}

export interface RawMsg {
  url: string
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
  where: 'tx' | 'end'
}

export interface TxR {
  index: number
  hash: string
  code: number
  msgs: RawMsg[]
  events: Ev[]
}

export interface BlockR {
  height: number
  timeRaw: string
  time: string
  ns: bigint
  txs: TxR[]
  finalize: Ev[]
}

export interface ChainR {
  path: string
  chainId: string
  initialHeight: number
  lastHeight: number
  genesisTimeRaw: string
  genesisTime: string
  appState: Record<string, any>
  blocks: BlockR[]
  block(height: number): BlockR
}

const chains = new Map<string, ChainR>()

const hashOf = (b64: string): string =>
  createHash('sha256').update(Buffer.from(b64, 'base64')).digest('hex').toUpperCase()

const toEv = (e: any, where: 'tx' | 'end'): Ev => {
  const attrs: Record<string, string> = {}
  for (const a of e.attributes ?? []) attrs[a.key] = a.value ?? ''
  return {
    type: e.type,
    attrs,
    module: attrs.module ?? null,
    msgIndex: attrs.msg_index === undefined ? null : Number(attrs.msg_index),
    where,
  }
}

export function loadChain(file: string): ChainR {
  const hit = chains.get(file)
  if (hit) return hit
  const lines = gunzipSync(readFileSync(file)).toString('utf8').split('\n').filter(Boolean)
  const header = JSON.parse(lines[0])
  const blocks: BlockR[] = lines.slice(1).map((line) => {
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
        events: (results[index]?.events ?? []).map((e: any) => toEv(e, 'tx')),
      })),
      finalize: (row.block_results.finalize_block_events ?? []).map((e: any) => toEv(e, 'end')),
    }
  })
  const first = blocks[0].height
  const chain: ChainR = {
    path: file,
    chainId: header.chain_id,
    initialHeight: Number(header.initial_height),
    lastHeight: blocks[blocks.length - 1].height,
    genesisTimeRaw: header.genesis.genesis_time,
    genesisTime: encodeTime(header.genesis.genesis_time),
    appState: header.genesis.app_state,
    blocks,
    block: (height) => {
      const b = blocks[height - first]
      if (!b || b.height !== height) throw new Error(`height ${height} not in ${file}`)
      return b
    },
  }
  chains.set(file, chain)
  return chain
}

export const seg1 = (): ChainR => loadChain(SEG1)
export const seg2 = (): ChainR => loadChain(SEG2)

export interface Located {
  where: 'tx' | 'end'
  tx: TxR | null
  ev: Ev
}

// Events of a block in processing order: transaction events, then end-block events
export function located(b: BlockR): Located[] {
  const out: Located[] = []
  for (const tx of b.txs) for (const ev of tx.events) out.push({ where: 'tx', tx, ev })
  for (const ev of b.finalize) out.push({ where: 'end', tx: null, ev })
  return out
}

// Heights of the events of a module and type
export function heightsOf(cs: ChainR[], module: string, type: string): number[] {
  const out: number[] = []
  for (const c of cs) {
    for (const b of c.blocks) {
      if (located(b).some((l) => l.ev.module === module && l.ev.type === type)) out.push(b.height)
    }
  }
  return out
}

export const jattr = (e: Ev, key: string): any => (e.attrs[key] === undefined ? undefined : JSON.parse(e.attrs[key]))

// The decoded message that caused an event: the `msg` attribute on the group path, else the message of the
// transaction at the event's message index
export function messageOf(l: Located): { url: string; body: any; proposal: boolean } {
  const type = l.ev.type
  const url = MSG_URL[`${l.ev.module}/${type}`]
  if (l.ev.attrs.msg !== undefined) return { url, body: JSON.parse(l.ev.attrs.msg), proposal: true }
  const raw = l.tx?.msgs[l.ev.msgIndex ?? 0]
  if (!raw) throw new Error(`no message for ${l.ev.module}/${type}`)
  return { url: raw.url, body: raw.body, proposal: false }
}

// The type URL of the message behind each M3a event
export const MSG_URL: Record<string, string> = {
  'ec/create_ecosystem': '/verana.ec.v1.MsgCreateEcosystem',
  'ec/update_ecosystem': '/verana.ec.v1.MsgUpdateEcosystem',
  'ec/archive_ecosystem': '/verana.ec.v1.MsgArchiveEcosystem',
  'cs/create_credential_schema': '/verana.cs.v1.MsgCreateCredentialSchema',
  'cs/update_credential_schema': '/verana.cs.v1.MsgUpdateCredentialSchema',
  'cs/archive_credential_schema': '/verana.cs.v1.MsgArchiveCredentialSchema',
  'xr/create_exchange_rate': '/verana.xr.v1.MsgCreateExchangeRate',
  'xr/update_exchange_rate': '/verana.xr.v1.MsgUpdateExchangeRate',
  'xr/set_exchange_rate_state': '/verana.xr.v1.MsgSetExchangeRateState',
  'xr/grant_exchange_rate_authorization': '/verana.xr.v1.MsgGrantExchangeRateAuthorization',
  'xr/revoke_exchange_rate_authorization': '/verana.xr.v1.MsgRevokeExchangeRateAuthorization',
}

// MsgType names of the VPR (spec: the MsgType enum); the xr messages have none
export const MSG_TYPE: Record<string, string | null> = {
  '/verana.ec.v1.MsgCreateEcosystem': 'MSG_TYPE_CREATE_ECOSYSTEM',
  '/verana.ec.v1.MsgUpdateEcosystem': 'MSG_TYPE_UPDATE_ECOSYSTEM',
  '/verana.ec.v1.MsgArchiveEcosystem': 'MSG_TYPE_ARCHIVE_ECOSYSTEM',
  '/verana.cs.v1.MsgCreateCredentialSchema': 'MSG_TYPE_CREATE_CREDENTIAL_SCHEMA',
  '/verana.cs.v1.MsgUpdateCredentialSchema': 'MSG_TYPE_UPDATE_CREDENTIAL_SCHEMA',
  '/verana.cs.v1.MsgArchiveCredentialSchema': 'MSG_TYPE_ARCHIVE_CREDENTIAL_SCHEMA',
}

export const msgName = (url: string): string => url.slice(url.lastIndexOf('.') + 1)

// The node's enum numbers of the cs messages and the names the indexer serves (spec, enum tables of the schema)
export const ISSUER_MODE = [
  'UNSPECIFIED',
  'ISSUER_ONBOARDING_MODE_OPEN',
  'ISSUER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS',
  'ISSUER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS',
]
export const VERIFIER_MODE = [
  'UNSPECIFIED',
  'VERIFIER_ONBOARDING_MODE_OPEN',
  'VERIFIER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS',
  'VERIFIER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS',
  'VERIFIER_ONBOARDING_MODE_CREDENTIAL',
]
export const HOLDER_MODE = [
  'UNSPECIFIED',
  'HOLDER_ONBOARDING_MODE_ISSUER_ONBOARDING_PROCESS',
  'HOLDER_ONBOARDING_MODE_NO_ONBOARDING_PROCESS',
]
export const SUBJECT_KIND = ['UNSPECIFIED', 'SUBJECT_KIND_SERVICE', 'SUBJECT_KIND_PERSON']
export const PRESENTATION_MODE = [
  'PRESENTATION_MODE_UNSPECIFIED',
  'PRESENTATION_MODE_PUBLIC',
  'PRESENTATION_MODE_ON_REQUEST',
  'PRESENTATION_MODE_ON_APPROVAL',
]
export const CREDENTIAL_FORMAT = [
  'UNSPECIFIED',
  'CREDENTIAL_FORMAT_W3C_JSONLD',
  'CREDENTIAL_FORMAT_ANONCREDS',
  'CREDENTIAL_FORMAT_SD_JWT',
  'CREDENTIAL_FORMAT_MDOC',
]
export const CREDENTIAL_ANCHORING = [
  'UNSPECIFIED',
  'CREDENTIAL_ANCHORING_NO_DIGEST',
  'CREDENTIAL_ANCHORING_DIGEST',
  'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST',
]
// PricingAssetType: COIN = 2, FIAT = 3
export const PRICING_ASSET_TYPE = ['UNSPECIFIED', 'UNSPECIFIED', 'COIN', 'FIAT']
