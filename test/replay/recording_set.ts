import { existsSync, readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { type ChainEvent, readBlocks, readHeader } from './recording'

// A recording folder as the chain kit writes it: seg1, seg2, export-<height>.json with its .meta. Everything here is
// read from the files themselves, so the replay suites hold no constant of one particular recording.
export interface SegmentInfo {
  file: string
  chainId: string
  initialHeight: number
  first: number
  last: number
  blocks: number
  txs: number
  failedTxs: number
  // heights of the `message` events carrying each action, one entry per event
  actionHeights: Map<string, number[]>
}

export interface ExportMeta {
  chain_id: string
  initial_height: number
  requested_height: string
  last_signed_height: string
}

export interface RecordingSet {
  dir: string
  seg1: SegmentInfo
  seg2: SegmentInfo
  exportFile: string
  exportMeta: ExportMeta
}

// the first genesis names the id, else it is the chain id without its -<n> ending (L5749)
export async function vprIdOf(file: string): Promise<string> {
  const { chain_id, genesis } = await readHeader(file)
  const state = (genesis as { app_state?: { gf?: { network_governance?: { vpr_id?: string } } } }).app_state
  return state?.gf?.network_governance?.vpr_id || chain_id.replace(/-\d+$/, '')
}

// an export of the latest state names no height: it is the last signed one
function exportMetaOf(file: string): ExportMeta {
  const meta = JSON.parse(readFileSync(file, 'utf8')) as ExportMeta
  return { ...meta, requested_height: meta.requested_height ?? meta.last_signed_height }
}

const attr = (ev: ChainEvent, key: string): string | undefined => ev.attributes.find((a) => a.key === key)?.value

const cache = new Map<string, Promise<SegmentInfo>>()

export function readSegment(file: string): Promise<SegmentInfo> {
  let pending = cache.get(file)
  if (!pending) {
    pending = scan(file)
    cache.set(file, pending)
  }
  return pending
}

async function scan(file: string): Promise<SegmentInfo> {
  const header = await readHeader(file)
  const info: SegmentInfo = {
    file,
    chainId: header.chain_id,
    initialHeight: header.initial_height,
    first: 0,
    last: 0,
    blocks: 0,
    txs: 0,
    failedTxs: 0,
    actionHeights: new Map(),
  }
  for await (const b of readBlocks(file)) {
    if (info.blocks === 0) info.first = b.height
    info.blocks++
    info.last = b.height
    info.txs += (b.block.block.data.txs ?? []).length
    for (const tx of b.block_results.txs_results ?? []) {
      if (tx.code !== 0) info.failedTxs++
      if (tx.code !== 0) continue
      for (const ev of tx.events) {
        const action = ev.type === 'message' ? attr(ev, 'action') : undefined
        if (action === undefined) continue
        const list = info.actionHeights.get(action) ?? []
        list.push(b.height)
        info.actionHeights.set(action, list)
      }
    }
  }
  return info
}

export async function readRecordingSet(dir: string): Promise<RecordingSet> {
  // a run whose second segment starts from an edited export names that file
  const names = readdirSync(dir)
  const exportName =
    names.find((f) => /^export-\d+-edited\.json$/.test(f)) ?? names.find((f) => /^export-\d+\.json$/.test(f))
  if (!exportName) throw new Error(`${dir}: no export-<height>.json`)
  const exportFile = path.join(dir, exportName)
  const metaFile = `${exportFile}.meta`
  if (!existsSync(metaFile)) throw new Error(`${metaFile}: missing`)
  return {
    dir,
    seg1: await readSegment(path.join(dir, 'seg1.jsonl.gz')),
    seg2: await readSegment(path.join(dir, 'seg2.jsonl.gz')),
    exportFile,
    exportMeta: exportMetaOf(metaFile),
  }
}

interface AppState {
  vs?: { verifiable_services?: { id: string }[] }
  [module: string]: unknown
}

// The app state of the genesis of a segment
export async function genesisState(file: string): Promise<AppState> {
  return (await readHeader(file)).genesis.app_state as AppState
}
