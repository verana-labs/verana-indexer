// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of recordings
// Independent reader of the recordings: events with their transaction, the fee of each transaction, time and
// coin helpers, the datasets. It does not import src/; wire field numbers come from the node protos.
import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import { existsSync, readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { gunzipSync } from 'node:zlib'
import { Reader } from 'protobufjs/minimal'
import { M0_DIR, M2_DIR } from '../../helper/recordings'
import { encodeTime } from '../m1b/_recording'

export { encodeTime }

// Datasets: the recordings of the repo, and the later ones when their folders exist

export interface Dataset {
  name: string
  // segment files in chain order
  files: string[]
  // the export that starts the second segment, when present
  exportFile: string | null
}

const fixtures = path.resolve(__dirname, '../../fixtures/recordings')
const pair = (dir: string): string[] => [path.join(dir, 'seg1.jsonl.gz'), path.join(dir, 'seg2.jsonl.gz')]

function dataset(name: string, dir: string | undefined): Dataset[] {
  if (!dir) return []
  const files = pair(dir).filter((f) => existsSync(f))
  if (files.length === 0) return []
  const exp = readdirSync(dir).find((f) => /^export-\d+\.json$/.test(f))
  return [{ name, files, exportFile: exp ? path.join(dir, exp) : null }]
}

export const M3A_DIR = process.env.IDX5_M3A_RECORDINGS_DIR ?? path.join(fixtures, 'm3a')
export const M3B_DIR = process.env.IDX5_M3B_RECORDINGS_DIR ?? path.join(fixtures, 'm3b')
export const M4_DIR = process.env.IDX5_M4_RECORDINGS_DIR ?? path.join(fixtures, 'm4')
export const M4_SYNTHETIC_DIR = process.env.IDX5_M4_SYNTHETIC_DIR ?? path.join(M4_DIR, 'synthetic')

// Live mode (IDX5_LIVE_API): the checks run against running services over the recordings of that chain, the m4 dataset alone
export const LIVE_API = process.env.IDX5_LIVE_API

export const DATASETS: Dataset[] = LIVE_API
  ? dataset('m4', M4_DIR)
  : [
      ...dataset('m0', M0_DIR),
      ...dataset('m2', M2_DIR),
      ...dataset('m3a', M3A_DIR),
      ...dataset('m3b', M3B_DIR),
      ...dataset('m4', M4_DIR),
    ]

// The dataset the offline checks and the synthetic edits use
export const M0 = DATASETS.find((d) => d.name === 'm0') as Dataset

// Time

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

export const NS = 1_000_000_000n
export const addSeconds = (raw: string, seconds: number | bigint): string =>
  renderNs(parseNs(raw) + BigInt(seconds) * NS)

// "86400s" or "1.5s" to nanoseconds
export function durationNs(text: string): bigint {
  const m = /^(\d+)(?:\.(\d{1,9}))?s$/.exec(text)
  if (!m) throw new Error(`not a duration: ${text}`)
  return BigInt(m[1]) * NS + BigInt((m[2] ?? '').padEnd(9, '0'))
}

// A duration as a response renders it: whole seconds "<n>s" (E5), a fraction kept when there is one
export function durationText(ns: bigint): string {
  const frac = (ns % NS).toString().padStart(9, '0').replace(/0+$/, '')
  return frac === '' ? `${ns / NS}s` : `${ns / NS}.${frac}s`
}

// Coins

export interface Coin {
  denom: string
  amount: string
}

// "3uusd,5uvna" to coins sorted by denom; "" is none; zero amounts are dropped
export function parseCoins(text: string | undefined): Coin[] {
  if (!text) return []
  return text
    .split(',')
    .map((c) => {
      const m = /^(\d+)(.+)$/.exec(c)
      if (!m) throw new Error(`not a coin: ${c}`)
      return { denom: m[2], amount: m[1] }
    })
    .filter((c) => BigInt(c.amount) > 0n)
    .sort((a, b) => (a.denom < b.denom ? -1 : 1))
}

export const sortCoins = (coins: Coin[]): Coin[] => [...coins].sort((a, b) => (a.denom < b.denom ? -1 : 1))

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

// Tx { body = 1, auth_info = 2 }, AuthInfo { fee = 2 }, Fee { amount = 1, gas_limit = 2, payer = 3, granter = 4 }
export interface TxFee {
  amount: Coin[]
  payer: string
  granter: string
}

// The messages of the transaction body, as type URL and raw value
export function txMsgs(b64: string): { url: string; value: Uint8Array }[] {
  const tx = wire(Buffer.from(b64, 'base64'))
  const body = tx.find((x) => x[0] === 1)?.[1]
  if (!body) return []
  return wire(body)
    .filter((x) => x[0] === 1)
    .map((x) => {
      const any = wire(x[1])
      return {
        url: utf8(any.find((y) => y[0] === 1)?.[1] ?? new Uint8Array()),
        value: any.find((y) => y[0] === 2)?.[1] ?? new Uint8Array(),
      }
    })
}

function timestampText(buf: Uint8Array): string {
  let secs = 0n
  let nanos = 0n
  for (const [n, v] of wire(buf)) {
    if (n === 1) secs = BigInt(v)
    if (n === 2) nanos = BigInt(v)
  }
  return renderNs(secs * NS + nanos)
}

function durationOf(buf: Uint8Array): string {
  let secs = 0n
  let nanos = 0n
  for (const [n, v] of wire(buf)) {
    if (n === 1) secs = BigInt(v)
    if (n === 2) nanos = BigInt(v)
  }
  return durationText(secs * NS + nanos)
}

function coinOf(buf: Uint8Array): Coin {
  const c = wire(buf)
  return {
    denom: utf8(c.find((x) => x[0] === 1)?.[1] ?? new Uint8Array()),
    amount: utf8(c.find((x) => x[0] === 2)?.[1] ?? new Uint8Array()),
  }
}

// MsgGrantDelegateAuthorization (node tx.proto) as the proto JSON the proposal path carries in the `msg` attribute
export function decodeGrantDelegate(value: Uint8Array): any {
  const out: any = {
    corporation: '',
    signer: '',
    grantee: '',
    msg_types: [],
    expiration: null,
    authz_spend_limit: [],
    authz_spend_limit_period: null,
    feegrant_spend_limit: [],
    feegrant_spend_limit_period: null,
  }
  for (const [n, v] of wire(value)) {
    if (n === 1) out.corporation = utf8(v)
    if (n === 2) out.signer = utf8(v)
    if (n === 3) out.grantee = utf8(v)
    if (n === 4) {
      if (typeof v === 'string') out.msg_types.push(MSG_TYPES[Number(v)])
      else {
        const r = new Reader(v)
        while (r.pos < r.len) out.msg_types.push(MSG_TYPES[r.uint32()])
      }
    }
    if (n === 5) out.expiration = timestampText(v)
    if (n === 6) out.authz_spend_limit.push(coinOf(v))
    if (n === 7) out.authz_spend_limit_period = durationOf(v)
    if (n === 9) out.feegrant_spend_limit.push(coinOf(v))
    if (n === 10) out.feegrant_spend_limit_period = durationOf(v)
  }
  return out
}

export function txFee(b64: string): TxFee {
  const tx = wire(Buffer.from(b64, 'base64'))
  const auth = tx.find((x) => x[0] === 2)?.[1]
  const out: TxFee = { amount: [], payer: '', granter: '' }
  if (!auth) return out
  const fee = wire(auth).find((x) => x[0] === 2)?.[1]
  if (!fee) return out
  for (const [n, v] of wire(fee)) {
    if (n === 1) {
      const c = wire(v)
      out.amount.push({
        denom: utf8(c.find((x) => x[0] === 1)?.[1] ?? new Uint8Array()),
        amount: utf8(c.find((x) => x[0] === 2)?.[1] ?? new Uint8Array()),
      })
    }
    if (n === 3) out.payer = utf8(v)
    if (n === 4) out.granter = utf8(v)
  }
  return out
}

// The MsgType enum names in value order (node msg_type.proto) and the message each names (node msg_type.go)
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

const MODULE_OF: Record<string, string> = {
  UPDATE_CORPORATION: 'co',
  CREATE_ECOSYSTEM: 'ec',
  UPDATE_ECOSYSTEM: 'ec',
  ARCHIVE_ECOSYSTEM: 'ec',
  ADD_GOVERNANCE_FRAMEWORK_DOCUMENT: 'gf',
  INCREASE_ACTIVE_GOVERNANCE_FRAMEWORK_VERSION: 'gf',
  ACCEPT_GOVERNANCE_FRAMEWORK_VERSION: 'gf',
  ACCEPT_CORPORATION_GOVERNANCE_FRAMEWORK: 'gf',
  CREATE_CREDENTIAL_SCHEMA: 'cs',
  UPDATE_CREDENTIAL_SCHEMA: 'cs',
  ARCHIVE_CREDENTIAL_SCHEMA: 'cs',
  REPAY_SLASH: 'td',
  GRANT_DELEGATE_AUTHORIZATION: 'de',
  REVOKE_DELEGATE_AUTHORIZATION: 'de',
  REVOKE_SPONSORSHIP: 'de',
  STORE_DIGEST: 'di',
  REVOKE_DIGEST: 'di',
  REGISTER_VERIFIABLE_SERVICE: 'vs',
  UPDATE_VERIFIABLE_SERVICE: 'vs',
}

// The short message name and type URL of a MsgType value
export function messageOfType(name: string): { msg: string; url: string } {
  const bare = name.replace(/^MSG_TYPE_/, '')
  const camel = bare
    .split('_')
    .map((w) => w[0] + w.slice(1).toLowerCase())
    .join('')
  const mod = MODULE_OF[bare] ?? 'ac'
  return { msg: `Msg${camel}`, url: `/verana.${mod}.v1.Msg${camel}` }
}

// Chain reading

export interface Ev {
  type: string
  attrs: Record<string, string>
  module: string | null
  msgIndex: number | null
  // position inside the transaction or the end-block list
  order: number
}

export interface TxR {
  index: number
  hash: string
  code: number
  events: Ev[]
  fee: TxFee
  msgs: { url: string; value: Uint8Array }[]
  // first signer, from the tx event `acc_seq`
  signer: string | null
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

export function loadChain(file: string): ChainR {
  const hit = chains.get(file)
  if (hit) return hit
  const lines = gunzipSync(readFileSync(file)).toString('utf8').split('\n').filter(Boolean)
  const header = JSON.parse(lines[0])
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
      txs: txsB64.map((tx, index) => {
        const events: Ev[] = (results[index]?.events ?? []).map(toEv)
        const seq = events.find((e) => e.type === 'tx' && e.attrs.acc_seq !== undefined)?.attrs.acc_seq
        return {
          index,
          hash: hashOf(tx),
          code: results[index]?.code ?? 0,
          events,
          fee: txFee(tx),
          msgs: txMsgs(tx),
          signer: seq === undefined ? null : seq.split('/')[0],
        }
      }),
      finalize: (row.block_results.finalize_block_events ?? []).map(toEv),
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

// Events of a block in processing order with their transaction
export interface Located {
  where: 'tx' | 'end'
  tx: TxR | null
  ev: Ev
}

export function located(b: BlockR): Located[] {
  const out: Located[] = []
  for (const tx of b.txs) for (const ev of tx.events) out.push({ where: 'tx', tx, ev })
  for (const ev of b.finalize) out.push({ where: 'end', tx: null, ev })
  return out
}

export const jattr = (e: Ev, key: string): any => (e.attrs[key] === undefined ? undefined : JSON.parse(e.attrs[key]))

// The recording that holds a height
export function chainOf(cs: ChainR[], height: number): ChainR {
  const c = cs.find((x) => height >= x.initialHeight && height <= x.lastHeight)
  if (!c) throw new Error(`height ${height} outside the recordings`)
  return c
}
