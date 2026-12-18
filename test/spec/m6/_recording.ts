// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of recordings
// Independent reader of the recordings: events with their transaction, the messages the model needs, time helpers,
// the datasets. It does not import src/.
import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import { existsSync, readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { gunzipSync } from 'node:zlib'
import { fromBech32, toBech32 } from '@cosmjs/encoding'
import { Reader } from 'protobufjs/minimal'
import { M0_DIR, M2_DIR, M3A_DIR, M3B_DIR } from '../../helper/recordings'
import { encodeTime } from '../m1b/_recording'

export { encodeTime }

export interface Dataset {
  name: string
  // segment files in chain order
  files: string[]
  // the export that starts the second segment, when present
  exportFile: string | null
}

const fixtures = path.resolve(__dirname, '../../fixtures/recordings')
const pair = (dir: string): string[] => [path.join(dir, 'seg1.jsonl.gz'), path.join(dir, 'seg2.jsonl.gz')]

function dataset(name: string, dir: string): Dataset[] {
  const files = pair(dir).filter((f) => existsSync(f))
  if (files.length === 0) return []
  const exp = readdirSync(dir).find((f) => /^export-\d+\.json$/.test(f))
  return [{ name, files, exportFile: exp ? path.join(dir, exp) : null }]
}

// The later recordings arrive in the repo under fixtures/recordings; until then the env vars point at them
const dirOf = (env: string, name: string): string => process.env[env] ?? path.join(fixtures, name)
export const M4_DIR = dirOf('IDX5_M4_RECORDINGS_DIR', 'm4')
export const M5A1_DIR = dirOf('IDX5_M5A1_RECORDINGS_DIR', 'm5a1')
export const M5A2_DIR = dirOf('IDX5_M5A2_RECORDINGS_DIR', 'm5a2')
export const M6_DIR = dirOf('IDX5_M6_RECORDINGS_DIR', 'm6')
export const M6_SYNTHETIC_DIR = process.env.IDX5_M6_SYNTHETIC_DIR ?? path.join(M6_DIR, 'synthetic')

export const DATASETS: Dataset[] = [
  ...dataset('m0', M0_DIR),
  ...dataset('m2', M2_DIR),
  ...dataset('m3a', M3A_DIR),
  ...dataset('m3b', M3B_DIR),
  ...dataset('m4', M4_DIR),
  ...dataset('m5a1', M5A1_DIR),
  ...dataset('m5a2', M5A2_DIR),
  ...dataset('m6', M6_DIR),
]

export const dsNamed = (name: string): Dataset | undefined => DATASETS.find((d) => d.name === name)

// Time

export function parseNs(raw: string): bigint {
  const m = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?Z$/.exec(raw)
  if (!m) throw new Error(`not a UTC time: ${raw}`)
  const secs = BigInt(Math.floor(Date.parse(`${m[1]}Z`) / 1000))
  return secs * 1_000_000_000n + BigInt((m[2] ?? '').padEnd(9, '0'))
}

export const NS = 1_000_000_000n

// 0, 3, 6 or 9 fraction digits, trailing zero groups dropped
export function renderNs(ns: bigint): string {
  const secs = ns / NS
  const frac = (ns % NS).toString().padStart(9, '0')
  const base = new Date(Number(secs) * 1000).toISOString().slice(0, 19)
  return encodeTime(`${base}.${frac}Z`)
}

// Whole seconds of a stored time (the node stores Unix seconds)
export const wholeSecond = (raw: string): string => renderNs((parseNs(raw) / NS) * NS)

// A genesis time field: RFC 3339, or Unix seconds as digits; "", 0 and null are none
export function genTime(v: any): string | null {
  if (v === null || v === undefined || v === '' || v === '0' || v === 0) return null
  if (/^\d+$/.test(String(v))) return renderNs(BigInt(String(v)) * NS)
  return wholeSecond(String(v))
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

export interface RawMsg {
  url: string
  value: Uint8Array
}

export function txMsgs(b64: string): RawMsg[] {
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

// The authz MsgExec inner messages
export function execInner(m: RawMsg): RawMsg[] {
  return wire(m.value)
    .filter((x) => x[0] === 2)
    .map((x) => {
      const any = wire(x[1])
      return {
        url: utf8(any.find((y) => y[0] === 1)?.[1] ?? new Uint8Array()),
        value: any.find((y) => y[0] === 2)?.[1] ?? new Uint8Array(),
      }
    })
}

// corporation (field 1) and signer (field 2) of a VPR message
export function actor(m: RawMsg): { corporation: string; signer: string } {
  const f = wire(m.value)
  const str = (n: number): string => {
    const v = f.find((x) => x[0] === n)?.[1]
    return v === undefined ? '' : utf8(v)
  }
  return { corporation: str(1), signer: str(2) }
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
  msgs: RawMsg[]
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
  // a file of blocks that continues the previous one: no genesis, no restart
  continuation: boolean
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
      txs: txsB64.map((tx, index) => ({
        index,
        hash: hashOf(tx),
        code: results[index]?.code ?? 0,
        events: (results[index]?.events ?? []).map(toEv),
        msgs: txMsgs(tx),
      })),
      finalize: (row.block_results.finalize_block_events ?? []).map(toEv),
    }
  })
  const first = blocks[0].height
  const continuation = header.genesis === undefined
  const chain: ChainR = {
    path: file,
    chainId: header.chain_id,
    initialHeight: Number(header.initial_height),
    lastHeight: blocks[blocks.length - 1].height,
    continuation,
    genesisTimeRaw: continuation ? '' : header.genesis.genesis_time,
    genesisTime: continuation ? '' : encodeTime(header.genesis.genesis_time),
    appState: continuation ? {} : header.genesis.app_state,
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

// The genesis document of the second segment, from an export or a fixture file
export function loadGenesis(file: string): { genesisTimeRaw: string; initialHeight: number; appState: any } {
  const raw = readFileSync(file)
  const doc = JSON.parse((file.endsWith('.gz') ? gunzipSync(raw) : raw).toString('utf8'))
  return { genesisTimeRaw: doc.genesis_time, initialHeight: Number(doc.initial_height), appState: doc.app_state }
}

// Events of a block in processing order with their transaction
export interface Located {
  where: 'tx' | 'end'
  tx: TxR | null
  ev: Ev
}

export function located(b: BlockR): Located[] {
  const out: Located[] = []
  for (const tx of b.txs) {
    if (tx.code !== 0) continue
    for (const ev of tx.events) out.push({ where: 'tx', tx, ev })
  }
  for (const ev of b.finalize) out.push({ where: 'end', tx: null, ev })
  return out
}

// The message that an event of a transaction belongs to: the proposal path carries it in `msg`, the signed path in
// the transaction, one level down for an authz MsgExec
export function msgOfEvent(tx: TxR | null, ev: Ev): { url: string; corporation: string; signer: string } | null {
  if (ev.attrs.msg !== undefined) {
    try {
      const j = JSON.parse(ev.attrs.msg)
      return { url: '', corporation: j.corporation ?? '', signer: j.signer ?? '' }
    } catch {
      return null
    }
  }
  if (!tx || ev.msgIndex === null) return null
  let m: RawMsg | undefined = tx.msgs[ev.msgIndex]
  if (!m) return null
  if (m.url === '/cosmos.authz.v1beta1.MsgExec') {
    m = execInner(m)[Number(ev.attrs.authz_msg_index ?? 0)]
    if (!m) return null
  }
  return { url: m.url, ...actor(m) }
}

// Addresses

export function reHrp(addr: string, hrp: string): string {
  return toBech32(hrp, fromBech32(addr).data)
}
export const valoperOf = (account: string): string => reHrp(account, 'veranavaloper')

// The distribution module account: the first 20 bytes of sha256("ds")
export const DS_ADDRESS = toBech32('verana', createHash('sha256').update('ds').digest().subarray(0, 20))

// Coin text: "95000000uvna" or "1uvna,2uusdc"
export function parseCoins(text: string): { denom: string; amount: string }[] {
  if (text === '' || text === '0') return []
  return text
    .split(',')
    .map((p) => {
      const m = /^(\d+)([a-zA-Z][a-zA-Z0-9/:._-]*)$/.exec(p)
      if (!m) throw new Error(`not a coin: ${p}`)
      return { denom: m[2], amount: m[1] }
    })
    .sort((a, b) => (a.denom < b.denom ? -1 : 1))
}

export const uvna = (amount: string | bigint): { denom: string; amount: string } => ({
  denom: 'uvna',
  amount: String(amount),
})

// The recording that holds a height
export function chainOf(cs: ChainR[], height: number): ChainR {
  const c = cs.find((x) => height >= x.initialHeight && height <= x.lastHeight)
  if (!c) throw new Error(`height ${height} outside the recordings`)
  return c
}

// The synthetic scenarios: the first recording of the m6 set, then the fixture blocks
const seg1 = path.join(M6_DIR, 'seg1.jsonl.gz')
const synth = (f: string): string => path.join(M6_SYNTHETIC_DIR, f)
const present = (...fs: string[]): boolean => fs.every((f) => existsSync(f))

export interface Synthetic {
  name: string
  files: string[]
  // the genesis of the last segment, when it has one
  genesis: string | null
}

export const SYNTHETIC: Synthetic[] = (
  [
    ['backlog', [seg1, synth('run-di-due-backlog.jsonl.gz')], synth('genesis-di-due-backlog.json.gz')],
    ['due_at_genesis', [seg1, synth('run-di-due-at-genesis.jsonl.gz')], synth('genesis-di-due-at-genesis.json.gz')],
    ['restart_removed', [seg1, synth('run-restart-removed.jsonl.gz')], synth('genesis-restart-removed.json.gz')],
    ['skipped', [seg1, synth('blocks-expire-skipped.jsonl.gz')], null],
    [
      'restart_after_skip',
      [seg1, synth('blocks-expire-skipped.jsonl.gz'), synth('run-restart-after-skip.jsonl.gz')],
      synth('genesis-restart-after-skip.json.gz'),
    ],
    ['payout_errors', [seg1, synth('blocks-payout-errors.jsonl.gz')], null],
  ] as [string, string[], string | null][]
)
  .filter(([, files, g]) => present(...files) && (g === null || present(g)))
  .map(([name, files, genesis]) => ({ name, files, genesis }))

export const syntheticNamed = (name: string): Synthetic | undefined => SYNTHETIC.find((s) => s.name === name)
