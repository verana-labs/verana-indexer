// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of recordings
// Independent reader of the chain recordings: events with their transaction, the few messages the statistics
// depend on, time and bucket helpers, the datasets, and a re-timer for boundary cases. It does not import src/.
import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import { existsSync, readFileSync, writeFileSync } from 'node:fs'
import path from 'node:path'
import { gunzipSync, gzipSync } from 'node:zlib'
import { Reader } from 'protobufjs/minimal'
import { M0_DIR, M2_DIR, M3A_DIR, M3B_DIR } from '../../helper/recordings'
import { encodeTime } from '../m1b/_recording'

export { encodeTime }

// Time

export const NS = 1_000_000_000n
export const HOUR_NS = 3600n * NS
export const DAY_NS = 24n * HOUR_NS

export function parseNs(raw: string): bigint {
  const m = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?Z$/.exec(raw)
  if (!m) throw new Error(`not a UTC time: ${raw}`)
  const secs = BigInt(Math.floor(Date.parse(`${m[1]}Z`) / 1000))
  return secs * NS + BigInt((m[2] ?? '').padEnd(9, '0'))
}

// RFC 3339 with all nine fraction digits, for recordings
export function rawNs(ns: bigint): string {
  const secs = ns / NS
  const frac = (ns % NS).toString().padStart(9, '0')
  return `${new Date(Number(secs) * 1000).toISOString().slice(0, 19)}.${frac}Z`
}

// 0, 3, 6 or 9 fraction digits, trailing zero groups dropped
export const renderNs = (ns: bigint): string => encodeTime(rawNs(ns))

export type Granularity = 'HOUR' | 'DAY' | 'MONTH'
export const GRANULARITIES: Granularity[] = ['HOUR', 'DAY', 'MONTH']

const utc = (ns: bigint): Date => new Date(Number(ns / 1_000_000n))
const dateNs = (ms: number): bigint => BigInt(ms) * 1_000_000n

// First instant of the bucket of the given granularity that holds ns
export function bucketStart(g: Granularity, ns: bigint): bigint {
  if (g === 'HOUR') return (ns / HOUR_NS) * HOUR_NS
  if (g === 'DAY') return (ns / DAY_NS) * DAY_NS
  const d = utc(ns)
  return dateNs(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), 1))
}

export function nextBucket(g: Granularity, start: bigint): bigint {
  if (g === 'HOUR') return start + HOUR_NS
  if (g === 'DAY') return start + DAY_NS
  const d = utc(start)
  return dateNs(Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 1))
}

export const isBucketStart = (g: Granularity, ns: bigint): boolean => bucketStart(g, ns) === ns

// The v4 greedy walk. Tiles of [from, until): a month when cur starts a month that ends at or before until, else a
// day likewise, else an hour; the walk starts at the floor hour of from
export interface Tile {
  g: Granularity
  start: bigint
}

export function tiling(from: bigint, until: bigint): Tile[] {
  const out: Tile[] = []
  let cur = bucketStart('HOUR', from)
  while (cur < until) {
    if (isBucketStart('MONTH', cur) && nextBucket('MONTH', cur) <= until) {
      out.push({ g: 'MONTH', start: cur })
      cur = nextBucket('MONTH', cur)
    } else if (isBucketStart('DAY', cur) && nextBucket('DAY', cur) <= until) {
      out.push({ g: 'DAY', start: cur })
      cur = nextBucket('DAY', cur)
    } else {
      out.push({ g: 'HOUR', start: cur })
      cur = nextBucket('HOUR', cur)
    }
  }
  return out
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

function timestampNs(buf: Uint8Array): bigint | null {
  let secs = 0n
  let nanos = 0n
  for (const [n, v] of wire(buf)) {
    if (n === 1) secs = BigInt(v)
    if (n === 2) nanos = BigInt(v)
  }
  return secs === 0n && nanos === 0n ? null : secs * NS + nanos
}

// The fields of the messages the statistics read from the transaction body when the event carries no `msg`
// (the transaction path); the proposal path carries the proto JSON in the `msg` attribute
export interface MsgView {
  archive?: boolean
  ecosystem_id?: string
  vs_id?: string
  effective_from?: string | null
  effective_until?: string | null
}

const tsText = (ns: bigint | null): string | null => (ns === null ? null : rawNs(ns))

export function decodeMsg(url: string, value: Uint8Array): MsgView {
  const f = wire(value)
  const field = (n: number): any => f.find((x) => x[0] === n)?.[1]
  const ts = (n: number): string | null => {
    const v = field(n)
    return v === undefined ? null : tsText(timestampNs(v))
  }
  switch (url) {
    case '/verana.ec.v1.MsgArchiveEcosystem':
    case '/verana.cs.v1.MsgArchiveCredentialSchema':
      return { archive: field(4) === '1' }
    case '/verana.ec.v1.MsgCreateEcosystem':
      return { vs_id: field(3) ?? '0' }
    case '/verana.cs.v1.MsgCreateCredentialSchema':
      return { ecosystem_id: field(16) ?? '0' }
    case '/verana.ac.v1.MsgCreateRootAccreditation':
      return { effective_from: ts(5), effective_until: ts(6) }
    case '/verana.ac.v1.MsgSelfCreateAccreditation':
      return { effective_from: ts(6), effective_until: ts(7) }
    default:
      return {}
  }
}

// Chain reading

export interface Ev {
  type: string
  attrs: Record<string, string>
  module: string | null
}

export interface TxR {
  index: number
  code: number
  events: Ev[]
  msgs: { url: string; value: Uint8Array }[]
}

export interface BlockR {
  height: number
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
  genesisNs: bigint
  appState: Record<string, any>
  blocks: BlockR[]
}

const chains = new Map<string, ChainR>()

export function loadChain(file: string): ChainR {
  const hit = chains.get(file)
  if (hit) return hit
  const lines = gunzipSync(readFileSync(file)).toString('utf8').split('\n').filter(Boolean)
  const header = JSON.parse(lines[0])
  const toEv = (e: any): Ev => {
    const attrs: Record<string, string> = {}
    for (const a of e.attributes ?? []) attrs[a.key] = a.value ?? ''
    return { type: e.type, attrs, module: attrs.module ?? null }
  }
  const blocks: BlockR[] = lines.slice(1).map((line) => {
    const row = JSON.parse(line)
    const txsB64: string[] = row.block.block.data.txs ?? []
    const results: any[] = row.block_results.txs_results ?? []
    return {
      height: Number(row.height),
      ns: parseNs(row.block.block.header.time),
      txs: txsB64.map((tx, index) => ({
        index,
        code: results[index]?.code ?? 0,
        events: (results[index]?.events ?? []).map(toEv),
        msgs: txMsgs(tx),
      })),
      finalize: (row.block_results.finalize_block_events ?? []).map(toEv),
    }
  })
  const continuation = header.genesis === undefined
  const chain: ChainR = {
    path: file,
    chainId: header.chain_id,
    initialHeight: Number(header.initial_height),
    lastHeight: blocks[blocks.length - 1].height,
    continuation,
    genesisNs: continuation ? 0n : parseNs(header.genesis.genesis_time),
    appState: continuation ? {} : header.genesis.app_state,
    blocks,
  }
  chains.set(file, chain)
  return chain
}

export const hashOf = (b64: string): string =>
  createHash('sha256').update(Buffer.from(b64, 'base64')).digest('hex').toUpperCase()

// Datasets: the repo recordings always; the later sets and the synthetic runs when their files exist. IDX5_RUNS_DIR
// is a folder with one sub-folder per set (m4, m5a1, ...); IDX5_<SET>_RECORDINGS_DIR overrides one set.

export interface Dataset {
  name: string
  // segment files in chain order
  files: string[]
}

const fixtures = path.resolve(__dirname, '../../fixtures/recordings')
const runs = process.env.IDX5_RUNS_DIR

function setDir(set: string): string {
  const own = process.env[`IDX5_${set.toUpperCase()}_RECORDINGS_DIR`]
  if (own) return own
  if (runs && existsSync(path.join(runs, set))) return path.join(runs, set)
  return path.join(fixtures, set)
}

export const seg = (dir: string, n: number): string => path.join(dir, `seg${n}.jsonl.gz`)
const present = (...fs: string[]): boolean => fs.every((f) => existsSync(f))

const REPO_DIRS: Record<string, string> = { m0: M0_DIR, m2: M2_DIR, m3a: M3A_DIR, m3b: M3B_DIR }
export const REPO_SETS = Object.keys(REPO_DIRS)
export const LATER_SETS = ['m4', 'm5a1', 'm5a2', 'm6', 'm5b', 'm7']

export const dirOf = (set: string): string => REPO_DIRS[set] ?? setDir(set)

const pair = (dir: string): string[] => [seg(dir, 1), seg(dir, 2)]

export const DATASETS: Dataset[] = [...REPO_SETS, ...LATER_SETS]
  .map((name) => ({ name, files: pair(dirOf(name)).filter((f) => existsSync(f)) }))
  .filter((d) => d.files.length > 0)

// Restart and genesis runs of the later milestones, as two-file chains (first segment, then the edited restart) or as
// a first segment of their own
const synthetic = (set: string, ...names: string[]): string[] => names.map((n) => path.join(dirOf(set), 'synthetic', n))

export const SYNTHETIC: Dataset[] = (
  [
    ['restart_removed', [seg(dirOf('m5a1'), 1), ...synthetic('m5a1', 'run-restart-removed.jsonl.gz')]],
    ['due_at_genesis', synthetic('m5a1', 'run-ac-due-at-genesis.jsonl.gz')],
    ['due_backlog', synthetic('m5a1', 'run-ac-due-backlog.jsonl.gz')],
    ['genesis_bars', [seg(dirOf('m5a2'), 1), ...synthetic('m5a2', 'run-genesis-bars.jsonl.gz')]],
    [
      'restart_bars_removed',
      [seg(dirOf('m5a2'), 1), ...synthetic('m5a2', 'run-genesis-restart-bars-removed.jsonl.gz')],
    ],
    ['roles_barred', [seg(dirOf('m5b'), 1), ...synthetic('m5b', 'run-roles-barred.jsonl.gz')]],
    ['m6_restart_removed', [seg(dirOf('m6'), 1), ...synthetic('m6', 'run-restart-removed.jsonl.gz')]],
    ...m7Synthetic(),
  ] as [string, string[]][]
)
  .filter((x): x is [string, string[]] => Array.isArray(x[1]))
  .filter(([, files]) => files.length > 0 && present(...files))
  .map(([name, files]) => ({ name, files }))

// The shifted-time fixtures of the statistics recording: a restart after the first segment, with idle blocks after some
function m7Synthetic(): [string, string[]][] {
  const one = path.join(dirOf('m7'), 'seg1.jsonl.gz')
  const dir = path.join(dirOf('m7'), 'synthetic')
  const f = (...names: string[]): string[] => names.map((n) => path.join(dir, `${n}.jsonl.gz`))
  return [
    ['m7_day_midnight', [one, ...f('time-day-midnight')]],
    ['m7_month_start', [one, ...f('time-month-start')]],
    ['m7_year_start', [one, ...f('time-year-start')]],
    ['m7_year_end', [one, ...f('time-year-end-edge')]],
    ['m7_idle_month', [one, ...f('time-month-start', 'idle-days-after-month-start')]],
    ['m7_idle_year', [one, ...f('time-year-end-edge', 'idle-days-after-year-end-edge')]],
    ['m7_restart_across_day', f('restart-across-day-seg1', 'restart-across-day-seg2')],
  ]
}

// Retiming: a copy of a recording whose block header times follow `blockNs(height, original)`, and whose other UTC
// timestamps (events, genesis, messages quoted in events) move by `attrSeconds(height)` whole seconds. The time
// stamps inside the transaction bytes stay as they are, so a window set by a transaction message keeps its old
// date; the oracle and the indexer read the same file, so they agree on it.
const TIME_RE = /\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?Z/g

function shiftText(text: string, seconds: number): string {
  if (seconds === 0) return text
  return text.replace(TIME_RE, (t) => {
    // the zero time of an unset deadline stays unset
    if (t.startsWith('0001-')) return t
    const ns = parseNs(t) + BigInt(seconds) * NS
    const hasFrac = t.includes('.')
    return hasFrac ? rawNs(ns).replace(/0+Z$/, 'Z').replace(/\.Z$/, 'Z') : rawNs(ns).slice(0, 19).concat('Z')
  })
}

export interface Retime {
  // new header time of a block
  blockNs: (height: number, original: bigint) => bigint
  // whole seconds added to every other timestamp of the block and of the header (height 0)
  attrSeconds: (height: number) => number
}

export function retime(src: string, dst: string, how: Retime): string {
  const lines = gunzipSync(readFileSync(src)).toString('utf8').split('\n').filter(Boolean)
  const out: string[] = [shiftText(lines[0], how.attrSeconds(0))]
  for (const line of lines.slice(1)) {
    const row0 = JSON.parse(line)
    const height = Number(row0.height)
    const original = parseNs(row0.block.block.header.time)
    const row = JSON.parse(shiftText(line, how.attrSeconds(height)))
    row.block.block.header.time = rawNs(how.blockNs(height, original))
    out.push(JSON.stringify(row))
  }
  writeFileSync(dst, gzipSync(out.join('\n')))
  return dst
}
