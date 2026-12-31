// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of recordings
// Independent reader of the recordings: events with their transaction, the ac messages, time helpers, the datasets.
// It does not import src/; wire field numbers come from the node protos.
import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import { existsSync, readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { gunzipSync } from 'node:zlib'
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

// The later recordings arrive in the repo as fixtures/recordings/m4, m5a1 and m5a2; until then the env vars point at them
export const M4_DIR = process.env.IDX5_M4_RECORDINGS_DIR ?? path.join(fixtures, 'm4')
export const M5A1_DIR = process.env.IDX5_M5A1_RECORDINGS_DIR ?? path.join(fixtures, 'm5a1')
export const M5A2_DIR = process.env.IDX5_M5A2_RECORDINGS_DIR ?? path.join(fixtures, 'm5a2')
export const M6_DIR = process.env.IDX5_M6_RECORDINGS_DIR ?? path.join(fixtures, 'm6')
export const M5B_DIR = process.env.IDX5_M5B_RECORDINGS_DIR ?? path.join(fixtures, 'm5b')
export const M5A1_DIR_SYNTHETIC = process.env.IDX5_M5A1_SYNTHETIC_DIR ?? path.join(M5A1_DIR, 'synthetic')
export const M5A2_SYNTHETIC_DIR = process.env.IDX5_M5A2_SYNTHETIC_DIR ?? path.join(M5A2_DIR, 'synthetic')
export const M5B_SYNTHETIC_DIR = process.env.IDX5_M5B_SYNTHETIC_DIR ?? path.join(M5B_DIR, 'synthetic')

const ALL_DATASETS: Dataset[] = [
  ...dataset('m0', M0_DIR),
  ...dataset('m2', M2_DIR),
  ...dataset('m3a', M3A_DIR),
  ...dataset('m3b', M3B_DIR),
  ...dataset('m4', M4_DIR),
  ...dataset('m5a1', M5A1_DIR),
  ...dataset('m5a2', M5A2_DIR),
  ...dataset('m6', M6_DIR),
  ...dataset('m5b', M5B_DIR),
]

// IDX5_ONLY_DATASET limits a run to one dataset (a run against a live API)
export const DATASETS: Dataset[] = process.env.IDX5_ONLY_DATASET
  ? ALL_DATASETS.filter((d) => d.name === process.env.IDX5_ONLY_DATASET)
  : ALL_DATASETS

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

// A genesis time field: RFC 3339, or Unix seconds as digits; "" and 0 are none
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

function timestampText(buf: Uint8Array): string | null {
  let secs = 0n
  let nanos = 0n
  for (const [n, v] of wire(buf)) {
    if (n === 1) secs = BigInt(v)
    if (n === 2) nanos = BigInt(v)
  }
  return secs === 0n && nanos === 0n ? null : renderNs(secs * NS + nanos)
}

export const ROLES = ['UNSPECIFIED', 'ISSUER', 'VERIFIER', 'ISSUER_GRANTOR', 'VERIFIER_GRANTOR', 'ECOSYSTEM', 'HOLDER']
// Numeric order of the roles, ISSUER first (the enum order the roles lists follow)
export const roleRank = (role: string): number => ROLES.indexOf(role)

// LegacyDec on the wire is its scaled integer text; a decimal text passes through
export function decText(raw: string): string {
  if (raw === '') return '0.000000000000000000'
  if (raw.includes('.')) {
    const [i, f = ''] = raw.split('.')
    return `${i}.${f.padEnd(18, '0')}`
  }
  const s = raw.padStart(19, '0')
  return `${s.slice(0, -18)}.${s.slice(-18)}`
}

// The ac messages of the model as the proto JSON the proposal path carries, read from the transaction body when the
// event has no `msg` attribute. Absent timestamps are null, absent numbers "0".
export function decodeAcMsg(url: string, value: Uint8Array): any {
  const f = wire(value)
  const num = (n: number): string => f.find((x) => x[0] === n)?.[1] ?? '0'
  const str = (n: number): string => {
    const v = f.find((x) => x[0] === n)?.[1]
    return v === undefined ? '' : utf8(v)
  }
  const ts = (n: number): string | null => {
    const v = f.find((x) => x[0] === n)?.[1]
    return v === undefined ? null : timestampText(v)
  }
  const base = { corporation: str(1), signer: str(2) }
  switch (url) {
    case '/verana.ac.v1.MsgCreateRootAccreditation':
      return {
        ...base,
        schema_id: num(3),
        vs_id: num(4),
        effective_from: ts(5),
        effective_until: ts(6),
        validation_fees: num(7),
        issuance_fees: num(8),
        verification_fees: num(9),
      }
    case '/verana.ac.v1.MsgSelfCreateAccreditation':
      return {
        ...base,
        role: ROLES[Number(num(3))],
        validator_accreditation_id: num(4),
        vs_id: num(5),
        effective_from: ts(6),
        effective_until: ts(7),
        verification_fees: num(8),
        validation_fees: num(9),
      }
    case '/verana.ac.v1.MsgStartOnboarding': {
      const vua = str(8)
      return {
        ...base,
        role: ROLES[Number(num(3))],
        validator_accreditation_id: num(4),
        validation_fees: num(5),
        issuance_fees: num(6),
        verification_fees: num(7),
        vua_reward_rate: vua === '' ? null : decText(vua),
        vs_id: num(9),
      }
    }
    case '/verana.ac.v1.MsgValidateOnboarding':
      return {
        ...base,
        id: num(3),
        effective_until: ts(4),
        validation_fees: num(5),
        issuance_fees: num(6),
        verification_fees: num(7),
        onboarding_summary_digest: str(8),
        issuance_fee_discount: decText(str(9)),
        verification_fee_discount: decText(str(10)),
      }
    case '/verana.ac.v1.MsgSetAccreditationEffectiveUntil':
      return { ...base, id: num(3), effective_until: ts(4) }
    case '/verana.ac.v1.MsgRevokeAccreditation':
    case '/verana.ac.v1.MsgRenewOnboarding':
    case '/verana.ac.v1.MsgWithdrawOnboardingRequest':
      return { ...base, id: num(3) }
    case '/verana.ac.v1.MsgTriggerResolver':
      return { ...base, vs_id: num(3), id: num(4) }
    default:
      return base
  }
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
      txs: txsB64.map((tx, index) => {
        const events: Ev[] = (results[index]?.events ?? []).map(toEv)
        const seq = events.find((e) => e.type === 'tx' && e.attrs.acc_seq !== undefined)?.attrs.acc_seq
        return {
          index,
          hash: hashOf(tx),
          code: results[index]?.code ?? 0,
          events,
          msgs: txMsgs(tx),
          signer: seq === undefined ? null : seq.split('/')[0],
        }
      }),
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

// Decimal with 18 fractional digits as a scaled integer, and back
export const D18 = 10n ** 18n
export function dec(text: string | undefined | null): bigint {
  if (text === undefined || text === null || text === '') return 0n
  const neg = text.startsWith('-')
  const [i, f = ''] = text.replace('-', '').split('.')
  const v = BigInt(i || '0') * D18 + BigInt(f.padEnd(18, '0').slice(0, 18))
  return neg ? -v : v
}
export function decOut(v: bigint): string {
  const neg = v < 0n
  const a = neg ? -v : v
  return `${neg ? '-' : ''}${a / D18}.${(a % D18).toString().padStart(18, '0')}`
}

// The synthetic runs: a recording file that starts from an edited genesis, or the first segment followed by the
// restart run of an edited export. Each is guarded by the existence of its files.
export interface Synthetic {
  name: string
  files: string[]
}

const present = (...fs: string[]): boolean => fs.every((f) => existsSync(f))
const seg = (dir: string, n: number): string => path.join(dir, `seg${n}.jsonl.gz`)

export const SYNTHETIC: Synthetic[] = (
  [
    // entries removed by a restart, entries due at genesis, a backlog of due entries (M5a1)
    ['restart_removed', [seg(M5A1_DIR, 1), path.join(M5A1_DIR_SYNTHETIC, 'run-restart-removed.jsonl.gz')]],
    ['due_at_genesis', [path.join(M5A1_DIR_SYNTHETIC, 'run-ac-due-at-genesis.jsonl.gz')]],
    ['due_backlog', [path.join(M5A1_DIR_SYNTHETIC, 'run-ac-due-backlog.jsonl.gz')]],
    // restart with more barred participations (M5a2)
    ['genesis_bars', [seg(M5A2_DIR, 1), path.join(M5A2_SYNTHETIC_DIR, 'run-genesis-bars.jsonl.gz')]],
    [
      'restart_bars_removed',
      [seg(M5A2_DIR, 1), path.join(M5A2_SYNTHETIC_DIR, 'run-genesis-restart-bars-removed.jsonl.gz')],
    ],
  ] as [string, string[]][]
)
  .filter(([, files]) => present(...files))
  .map(([name, files]) => ({ name, files }))

// Every run of the M5b synthetic folder (HOLDER and VERIFIER_GRANTOR genesis entries, barred participations)
export const M5B_SYNTHETIC: Synthetic[] = existsSync(M5B_SYNTHETIC_DIR)
  ? readdirSync(M5B_SYNTHETIC_DIR)
      .filter((f) => /^run-.*\.jsonl\.gz$/.test(f))
      .sort()
      .map((f) => ({
        name: f.replace(/^run-/, '').replace(/\.jsonl\.gz$/, ''),
        files: [path.join(M5B_SYNTHETIC_DIR, f)],
      }))
  : []

export const syntheticNamed = (name: string): Synthetic | undefined =>
  [...SYNTHETIC, ...M5B_SYNTHETIC].find((s) => s.name === name)
