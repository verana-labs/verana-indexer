import { createReadStream } from 'node:fs'
import { createInterface } from 'node:readline'
import { createGunzip } from 'node:zlib'

// Independent reader: module params as the recording itself shows them, from raw JSON only (no indexer code)
export type Params = Record<string, unknown>

const MODULES = ['ac', 'co', 'cs', 'de', 'di', 'ds', 'ec', 'gf', 'td', 'vs', 'xr']
const EVENT: Record<string, string> = { ac: 'update_accreditation_module_parameters' }

interface Update {
  height: number
  module: string
  keys: string[] | null
  params: Params
  pending: string | null
  // a closed td epoch: the pending rate is applied
  applied?: string
}

export interface Recording {
  genesis: Record<string, Params>
  pendingGenesis: string | null
  updates: Update[]
  heights: number[]
}

const goDuration = (v: string): string => {
  const m = /^(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s)?$/.exec(v)
  if (!m || v === '') return v
  return `${Number(m[1] ?? 0) * 3600 + Number(m[2] ?? 0) * 60 + Number(m[3] ?? 0)}s`
}

// decimals with 18 digits, Go durations in seconds, numbers as text
export function normalise(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(normalise)
  if (value !== null && typeof value === 'object')
    return Object.fromEntries(Object.entries(value as Params).map(([k, v]) => [k, normalise(v)]))
  if (typeof value === 'number') return String(value)
  if (typeof value === 'string') {
    if (/^\d+\.\d+$/.test(value)) {
      const [i, f] = value.split('.')
      return `${i}.${f.padEnd(18, '0')}`
    }
    return goDuration(value)
  }
  return value
}

export async function readRecording(file: string): Promise<Recording> {
  const lines = createInterface({ input: createReadStream(file).pipe(createGunzip()), crlfDelay: Infinity })
  const out: Recording = { genesis: {}, pendingGenesis: null, updates: [], heights: [] }
  for await (const line of lines) {
    const row = JSON.parse(line)
    if (row.kind === 'header') {
      const app = row.genesis.app_state
      for (const m of MODULES) out.genesis[m] = app[m].params
      out.pendingGenesis = app.td.pending_tu_decay_rate ?? null
      continue
    }
    out.heights.push(row.height)
    for (const ev of row.block_results.finalize_block_events ?? []) {
      if (ev.type !== 'close_epoch') continue
      const attr = (k: string) => ev.attributes.find((a: { key: string }) => a.key === k)?.value
      if (attr('module') === 'td' && attr('applied_tu_decay_rate') !== undefined)
        out.updates.push({
          height: row.height,
          module: 'td',
          keys: null,
          params: {},
          pending: null,
          applied: attr('applied_tu_decay_rate'),
        })
    }
    for (const tx of row.block_results.txs_results ?? []) {
      if (tx.code !== 0) continue
      for (const ev of tx.events) {
        const attr = (k: string) => ev.attributes.find((a: { key: string }) => a.key === k)?.value
        const module = attr('module')
        if (!MODULES.includes(module) || ev.type !== (EVENT[module] ?? 'update_module_parameters')) continue
        const msg = JSON.parse(attr('msg'))
        out.updates.push({
          height: row.height,
          module,
          keys: msg.keys?.length ? msg.keys : null,
          params: msg.params ?? {},
          pending: attr('pending_tu_decay_rate') ?? null,
        })
      }
    }
  }
  return out
}

// Params of every module after block `height` of the recordings read in order (genesis of the first, then each update)
export function paramsAt(recordings: Recording[], height: number): Record<string, Params> {
  const state: Record<string, Params> = {}
  for (const m of MODULES) state[m] = normalise(recordings[0].genesis[m]) as Params
  state.td.pending_tu_decay_rate = normalise(recordings[0].pendingGenesis)
  for (const rec of recordings)
    for (const u of rec.updates) {
      if (u.height > height) continue
      if (u.applied !== undefined) {
        state.td.tu_decay_rate = normalise(u.applied)
        state.td.pending_tu_decay_rate = null
        continue
      }
      const named = u.keys ?? Object.keys(u.params)
      for (const k of named) {
        if (u.module === 'td' && k === 'tu_decay_rate' && u.keys) continue
        state[u.module][k] = normalise(u.params[k])
      }
      if (u.module === 'td' && (u.keys === null || u.keys.includes('tu_decay_rate')))
        state.td.pending_tu_decay_rate = normalise(u.pending)
    }
  return state
}
