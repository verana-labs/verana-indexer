// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Independent reader of the recordings for M3b: the gf, co and ec messages, events, time helpers, datasets.
// It does not import src/; the wire field numbers come from the node protos.
import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import { existsSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { gunzipSync } from 'node:zlib'
import { Reader } from 'protobufjs/minimal'
import { RECORDINGS_DIR } from '../../helper/recordings'
import { encodeTime } from '../m1b/_recording'

export { encodeTime }

// Datasets: the M0 recording always; the M2, M3a and M3b recordings when their folders exist

export interface Dataset {
  name: string
  // segment files in chain order
  files: string[]
}

const pair = (dir: string): string[] => [path.join(dir, 'seg1.jsonl.gz'), path.join(dir, 'seg2.jsonl.gz')]

const optional = (name: string, envName: string, fallback?: string): Dataset[] => {
  const dir = process.env[envName] ?? fallback
  if (!dir) return []
  const files = pair(dir).filter((f) => existsSync(f))
  return files.length === 0 || path.resolve(dir) === path.resolve(RECORDINGS_DIR) ? [] : [{ name, files }]
}

export const M3B_DIR = process.env.IDX5_M3B_RECORDINGS_DIR ?? path.resolve(__dirname, '../../fixtures/recordings/m3b')

// Live mode (IDX5_LIVE_API): the checks run against running services over the recordings of that chain, the m3b dataset alone
export const LIVE_API = process.env.IDX5_LIVE_API

export const DATASETS: Dataset[] = LIVE_API
  ? optional('m3b', 'IDX5_M3B_RECORDINGS_DIR', M3B_DIR)
  : [
      { name: 'm0', files: pair(RECORDINGS_DIR) },
      // the restart segment alone: its genesis seeds everything, per-version deadlines follow the genesis rule
      { name: 'm0g', files: [pair(RECORDINGS_DIR)[1]] },
      ...optional('m2', 'IDX5_M2_RECORDINGS_DIR'),
      ...optional('m3a', 'IDX5_M3A_RECORDINGS_DIR', path.resolve(__dirname, '../../fixtures/recordings/m3a')),
      ...optional('m3b', 'IDX5_M3B_RECORDINGS_DIR', M3B_DIR),
    ]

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

export const wholeSeconds = (raw: string): string => renderNs((parseNs(raw) / 1_000_000_000n) * 1_000_000_000n)

export const ZERO_TIME = '0001-01-01T00:00:00Z'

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

type Kind = 'string' | 'u64' | 'u32' | 'bool'
const f = (n: number, name: string, kind: Kind): [number, string, Kind] => [n, name, kind]

// Layouts of the node protos (verana.gf, verana.co, verana.ec) that the M3b tests read
const DESC: Record<string, [number, string, Kind][]> = {
  '/verana.co.v1.MsgCreateCorporation': [
    f(1, 'signer', 'string'),
    f(7, 'language', 'string'),
    f(8, 'doc_url', 'string'),
    f(9, 'doc_digest_sri', 'string'),
    f(10, 'vid', 'string'),
    f(12, 'ngf_version', 'u32'),
  ],
  '/verana.ec.v1.MsgCreateEcosystem': [
    f(1, 'corporation', 'string'),
    f(2, 'signer', 'string'),
    f(3, 'vs_id', 'u64'),
    f(4, 'language', 'string'),
    f(5, 'doc_url', 'string'),
    f(6, 'doc_digest_sri', 'string'),
  ],
  '/verana.gf.v1.MsgAddGovernanceFrameworkDocument': [
    f(1, 'corporation', 'string'),
    f(2, 'signer', 'string'),
    f(3, 'ecosystem_id', 'u64'),
    f(4, 'doc_language', 'string'),
    f(5, 'doc_url', 'string'),
    f(6, 'doc_digest_sri', 'string'),
    f(7, 'version', 'u32'),
    f(8, 'network', 'bool'),
  ],
  '/verana.gf.v1.MsgIncreaseActiveGovernanceFrameworkVersion': [
    f(1, 'corporation', 'string'),
    f(2, 'signer', 'string'),
    f(3, 'ecosystem_id', 'u64'),
    f(4, 'network', 'bool'),
  ],
  '/verana.gf.v1.MsgAcceptGovernanceFrameworkVersion': [
    f(1, 'corporation', 'string'),
    f(2, 'signer', 'string'),
    f(3, 'ecosystem_id', 'u64'),
    f(4, 'network', 'bool'),
    f(5, 'version', 'u32'),
  ],
}

function decodeFields(layout: [number, string, Kind][], buf: Uint8Array): any {
  const out: any = {}
  for (const [, name, kind] of layout)
    out[name] = kind === 'string' ? '' : kind === 'u64' ? '0' : kind === 'u32' ? 0 : false
  for (const [n, v] of wire(buf)) {
    const d = layout.find((x) => x[0] === n)
    if (!d) continue
    const [, name, kind] = d
    out[name] = kind === 'string' ? utf8(v) : kind === 'u64' ? String(v) : kind === 'u32' ? Number(v) : v === '1'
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

export interface Located {
  where: 'tx' | 'end'
  tx: TxR | null
  ev: Ev
}

// Events of a block in processing order: transaction events (failed transactions carry ante events only), then
// end-block events
export function located(b: BlockR): Located[] {
  const out: Located[] = []
  for (const tx of b.txs) for (const ev of tx.events) out.push({ where: 'tx', tx, ev })
  for (const ev of b.finalize) out.push({ where: 'end', tx: null, ev })
  return out
}

const MSG_URL: Record<string, string> = {
  'co/create_corporation': '/verana.co.v1.MsgCreateCorporation',
  'ec/create_ecosystem': '/verana.ec.v1.MsgCreateEcosystem',
  'gf/add_governance_framework_document': '/verana.gf.v1.MsgAddGovernanceFrameworkDocument',
  'gf/increase_active_governance_framework_version': '/verana.gf.v1.MsgIncreaseActiveGovernanceFrameworkVersion',
  'gf/accept_governance_framework_version': '/verana.gf.v1.MsgAcceptGovernanceFrameworkVersion',
}

// The decoded message that caused an event: the `msg` attribute on the group path, else the message of the
// transaction at the event's message index
export function messageOf(l: Located): { url: string; body: any; proposal: boolean } {
  const url = MSG_URL[`${l.ev.module}/${l.ev.type}`]
  if (l.ev.attrs.msg !== undefined) return { url, body: JSON.parse(l.ev.attrs.msg), proposal: true }
  const raw = l.tx?.msgs[l.ev.msgIndex ?? 0]
  if (!raw) throw new Error(`no message for ${l.ev.module}/${l.ev.type}`)
  return { url: raw.url, body: raw.body, proposal: false }
}

export const GF_EVENTS = [
  'add_governance_framework_document',
  'increase_active_governance_framework_version',
  'accept_governance_framework_version',
]

// Heights of the gf events of a chain list
export function gfHeights(cs: ChainR[]): number[] {
  const out: number[] = []
  for (const c of cs) {
    for (const b of c.blocks) {
      if (located(b).some((l) => l.ev.module === 'gf' && GF_EVENTS.includes(l.ev.type))) out.push(b.height)
    }
  }
  return out
}

export interface RawEvent {
  height: number
  time: string
  timeRaw: string
  attrs: Record<string, string>
  txHash: string | null
  proposal: boolean
  // decoded message of the event
  body: any
}

// The events of one module and type over the chains, in processing order, with their decoded messages
export function rawEvents(cs: ChainR[], module: string, type: string): RawEvent[] {
  const out: RawEvent[] = []
  for (const c of cs) {
    for (const b of c.blocks) {
      for (const l of located(b)) {
        if (l.ev.module !== module || l.ev.type !== type) continue
        let body: any = null
        try {
          body = messageOf(l).body
        } catch {
          body = null
        }
        out.push({
          height: b.height,
          time: b.time,
          timeRaw: b.timeRaw,
          attrs: l.ev.attrs,
          txHash: l.tx?.hash ?? null,
          proposal: l.ev.attrs.msg !== undefined,
          body,
        })
      }
    }
  }
  return out
}
