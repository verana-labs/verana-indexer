// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Independent reader of the chain recordings (gzip JSONL). It does not import src/.
import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { gunzipSync } from 'node:zlib'
import { recordingFile } from '../../helper/recordings'

export const SEG1 = recordingFile('seg1.jsonl.gz')
export const SEG2 = recordingFile('seg2.jsonl.gz')

export interface RecEvent {
  type: string
  attrs: Record<string, string>
  // the `module` attribute, null for SDK and poa events
  module: string | null
}

export interface RecTx {
  index: number
  hash: string
  code: number
  events: RecEvent[]
}

export interface RecBlock {
  height: number
  timeRaw: string
  // the time as an M1b response renders it (E1, E3)
  time: string
  txs: RecTx[]
  finalize: RecEvent[]
}

export interface Recording {
  chainId: string
  initialHeight: number
  lastHeight: number
  genesisTimeRaw: string
  genesisTime: string
  appState: Record<string, any>
  blocks: RecBlock[]
  block(height: number): RecBlock
}

// RFC 3339 time with 0-9 fraction digits to the E1 form: 0/3/6/9 digits, trailing zero groups dropped
export function encodeTime(raw: string): string {
  const m = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?Z$/.exec(raw)
  if (!m) throw new Error(`not a UTC time: ${raw}`)
  const frac = (m[2] ?? '').padEnd(9, '0')
  let keep = 9
  while (keep > 0 && frac.slice(keep - 3, keep) === '000') keep -= 3
  return keep === 0 ? `${m[1]}Z` : `${m[1]}.${frac.slice(0, keep)}Z`
}

export const fractionDigits = (raw: string): number => /\.(\d+)Z$/.exec(raw)?.[1].length ?? 0

export function txHash(base64Tx: string): string {
  return createHash('sha256').update(Buffer.from(base64Tx, 'base64')).digest('hex').toUpperCase()
}

const toEvent = (e: any): RecEvent => {
  const attrs: Record<string, string> = {}
  for (const a of e.attributes ?? []) attrs[a.key] = a.value ?? ''
  return { type: e.type, attrs, module: attrs.module ?? null }
}

const cache = new Map<string, Recording>()

export function loadRecording(path: string): Recording {
  const hit = cache.get(path)
  if (hit) return hit
  const lines = gunzipSync(readFileSync(path)).toString('utf8').split('\n').filter(Boolean)
  const header = JSON.parse(lines[0])
  const blocks: RecBlock[] = lines.slice(1).map((line) => {
    const row = JSON.parse(line)
    const raw: string = row.block.block.header.time
    const txsB64: string[] = row.block.block.data.txs ?? []
    const results: any[] = row.block_results.txs_results ?? []
    return {
      height: Number(row.height),
      timeRaw: raw,
      time: encodeTime(raw),
      txs: txsB64.map((tx, index) => ({
        index,
        hash: txHash(tx),
        code: results[index]?.code ?? 0,
        events: (results[index]?.events ?? []).map(toEvent),
      })),
      finalize: (row.block_results.finalize_block_events ?? []).map(toEvent),
    }
  })
  const first = blocks[0].height
  const rec: Recording = {
    chainId: header.chain_id,
    initialHeight: Number(header.initial_height),
    lastHeight: blocks[blocks.length - 1].height,
    genesisTimeRaw: header.genesis.genesis_time,
    genesisTime: encodeTime(header.genesis.genesis_time),
    appState: header.genesis.app_state,
    blocks,
    block: (height) => {
      const b = blocks[height - first]
      if (!b || b.height !== height) throw new Error(`height ${height} not in recording ${path}`)
      return b
    },
  }
  cache.set(path, rec)
  return rec
}

// Events of a block in processing order: transaction events, then end-block events
export function eventsOf(block: RecBlock): { where: 'tx' | 'end'; tx: RecTx | null; event: RecEvent }[] {
  const out: { where: 'tx' | 'end'; tx: RecTx | null; event: RecEvent }[] = []
  for (const tx of block.txs) for (const event of tx.events) out.push({ where: 'tx', tx, event })
  for (const event of block.finalize) out.push({ where: 'end', tx: null, event })
  return out
}

// Heights at which a module has a parameter update event
export function updateHeights(rec: Recording, mod: ModuleName): number[] {
  const type = UPDATE_TYPE[mod]
  const heights: number[] = []
  for (const b of rec.blocks) {
    if (eventsOf(b).some((e) => e.event.type === type && e.event.module === mod)) heights.push(b.height)
  }
  return heights
}

export function heightsOfEvent(rec: Recording, module: string, type: string): number[] {
  return rec.blocks
    .filter((b) => eventsOf(b).some((e) => e.event.type === type && e.event.module === module))
    .map((b) => b.height)
}

// Module params as the M1b methods serve them

export type ModuleName = 'vs' | 'cs' | 'ac' | 'td' | 'ds' | 'xr' | 'co' | 'ec' | 'de' | 'di'
export const UPDATE_TYPE: Record<ModuleName, string> = {
  vs: 'update_module_parameters',
  cs: 'update_module_parameters',
  ac: 'update_accreditation_module_parameters',
  td: 'update_module_parameters',
  ds: 'update_module_parameters',
  xr: 'update_module_parameters',
  co: 'update_module_parameters',
  ec: 'update_module_parameters',
  de: 'update_module_parameters',
  di: 'update_module_parameters',
}

const DURATION_KEYS = new Set(['vid_rotation_max_transition', 'epoch_length', 'unbonding_period', 'twap_window'])

// Go duration text ("1m", "1h30m", "60s") to the E5 form "<n>s"
export function seconds(text: string): string {
  let total = 0
  const re = /(\d+)(h|m|s)/g
  let rest = text
  for (let m = re.exec(text); m; m = re.exec(text)) {
    total += Number(m[1]) * (m[2] === 'h' ? 3600 : m[2] === 'm' ? 60 : 1)
    rest = rest.replace(m[0], '')
  }
  if (rest !== '') throw new Error(`not a whole-second duration: ${text}`)
  return `${total}s`
}

// genesis carries them as uint64 text, the response as numbers
const NUMBER_KEYS = new Set(['vs_max_published_credentials', 'vs_max_document_size'])

const norm = (key: string, value: any) => {
  if (NUMBER_KEYS.has(key)) return Number(value)
  return DURATION_KEYS.has(key) && typeof value === 'string' ? seconds(value) : value
}

export interface ParamsView {
  params: Record<string, any>
  // td only
  pending: string | null
}

// B24, B26, B28, B31, B32: genesis of the segment, then each update event up to `height`
export function paramsAt(rec: Recording, mod: ModuleName, height: number): ParamsView {
  const g = rec.appState[mod]
  const params: Record<string, any> = {}
  for (const [k, v] of Object.entries<any>(g.params)) params[k] = norm(k, v)
  let pending: string | null = mod === 'td' ? (g.pending_tu_decay_rate ?? null) : null
  for (const b of rec.blocks) {
    if (b.height > height) break
    for (const { event } of eventsOf(b)) {
      if (event.type !== UPDATE_TYPE[mod] || event.module !== mod) continue
      const msg = JSON.parse(event.attrs.msg)
      const keys: string[] | null = msg.keys?.length ? msg.keys : null
      for (const [k, v] of Object.entries<any>(msg.params)) {
        if (keys && !keys.includes(k)) continue
        // the rate in force keeps its value when named, the event carries the pending one
        if (mod === 'td' && k === 'tu_decay_rate' && keys) continue
        params[k] = norm(k, v)
      }
      if (mod === 'td') pending = event.attrs.pending_tu_decay_rate ?? null
    }
    // each td close_epoch carrying applied_tu_decay_rate
    if (mod === 'td') {
      for (const { event } of eventsOf(b)) {
        if (event.type === 'close_epoch' && event.module === 'td' && event.attrs.applied_tu_decay_rate !== undefined) {
          params.tu_decay_rate = event.attrs.applied_tu_decay_rate
          pending = null
        }
      }
    }
  }
  return { params, pending }
}

// Attributes of an event as an ActivityItem carries them (without module, msg, msg_index, mode)
export function itemAttributes(event: RecEvent): Record<string, string> {
  const out: Record<string, string> = {}
  for (const [k, v] of Object.entries(event.attrs)) {
    if (k === 'module' || k === 'msg' || k === 'msg_index' || k === 'mode') continue
    out[k] = v
  }
  return out
}
