import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import { performance } from 'node:perf_hooks'
import { type ChainEvent, type RecordedBlock, type RecordingHeader, readLines } from './recording'

export type BlockBucket = 'PreBlock' | 'BeginBlock' | 'EndBlock'

export interface StubTx {
  index: number
  hash: string
  code: number
  codespace: string
  // events with a msg_index attribute, by message index
  msgEvents: Map<number, ChainEvent[]>
  // events without msg_index (fee, tx, feegrant)
  anteEvents: ChainEvent[]
}

export interface StubBlock {
  height: number
  time: string
  txs: StubTx[]
  preBlock: ChainEvent[]
  beginBlock: ChainEvent[]
  endBlock: ChainEvent[]
}

export interface ReplayReport {
  file: string
  chainId: string
  initialHeight: number
  firstHeight: number
  lastHeight: number
  blocks: number
  emptyBlocks: number
  txs: number
  failedTxs: number
  events: { txMsg: number; txAnte: number; preBlock: number; beginBlock: number; endBlock: number }
  msgTypeUrls: Record<string, number>
  elapsedMs: number
}

export interface ReplayOptions {
  onBlock?: (block: StubBlock) => void | Promise<void>
}

export const txHash = (base64: string): string =>
  createHash('sha256').update(Buffer.from(base64, 'base64')).digest('hex').toUpperCase()

const sha256 = (...parts: Uint8Array[]): Uint8Array => {
  const h = createHash('sha256')
  for (const p of parts) h.update(p)
  return h.digest()
}

const splitPoint = (n: number): number => {
  let k = 1
  while (k * 2 < n) k *= 2
  return k
}

// CometBFT simple merkle root (RFC 6962 style) over the given leaves.
function merkleRoot(leaves: Uint8Array[]): Uint8Array {
  if (leaves.length === 0) return sha256()
  if (leaves.length === 1) return sha256(Uint8Array.of(0), leaves[0])
  const k = splitPoint(leaves.length)
  return sha256(Uint8Array.of(1), merkleRoot(leaves.slice(0, k)), merkleRoot(leaves.slice(k)))
}

// header.data_hash of a block with these base64 transactions
export function dataHash(txs: string[]): string {
  const leaves = txs.map((t) => sha256(Buffer.from(t, 'base64')))
  return Buffer.from(merkleRoot(leaves)).toString('hex').toUpperCase()
}

const attr = (event: ChainEvent, key: string): string | undefined => event.attributes.find((a) => a.key === key)?.value

export function eventBucket(event: ChainEvent): BlockBucket {
  const mode = attr(event, 'mode')
  if (mode === undefined) return 'PreBlock'
  if (mode === 'BeginBlock' || mode === 'EndBlock') return mode
  throw new Error(`event ${event.type}: unknown mode ${mode}`)
}

export function toStubBlock(rec: RecordedBlock): StubBlock {
  const header = rec.block.block.header
  const height = rec.height
  if (Number(header.height) !== height) throw new Error(`block ${height}: header height ${header.height}`)
  if (Number(rec.block_results.height) !== height) {
    throw new Error(`block ${height}: block_results height ${rec.block_results.height}`)
  }
  const rawTxs = rec.block.block.data.txs ?? []
  const results = rec.block_results.txs_results ?? []
  if (rawTxs.length !== results.length) {
    throw new Error(`block ${height}: ${rawTxs.length} txs but ${results.length} txs_results`)
  }
  if (header.data_hash !== undefined && dataHash(rawTxs) !== header.data_hash.toUpperCase()) {
    throw new Error(`block ${height}: data_hash does not match the transactions`)
  }
  const txs: StubTx[] = rawTxs.map((raw, index) => {
    const result = results[index]
    const msgEvents = new Map<number, ChainEvent[]>()
    const anteEvents: ChainEvent[] = []
    for (const ev of result.events ?? []) {
      const idx = attr(ev, 'msg_index')
      if (idx === undefined) {
        anteEvents.push(ev)
        continue
      }
      const n = Number(idx)
      if (!Number.isInteger(n) || n < 0) throw new Error(`block ${height} tx ${index}: bad msg_index ${idx}`)
      const list = msgEvents.get(n)
      if (list) list.push(ev)
      else msgEvents.set(n, [ev])
    }
    if (result.code !== 0 && msgEvents.size > 0) {
      throw new Error(`block ${height} tx ${index}: failed tx (code ${result.code}) carries message events`)
    }
    return { index, hash: txHash(raw), code: result.code, codespace: result.codespace, msgEvents, anteEvents }
  })
  const out: StubBlock = { height, time: header.time, txs, preBlock: [], beginBlock: [], endBlock: [] }
  for (const ev of rec.block_results.finalize_block_events ?? []) {
    const bucket = eventBucket(ev)
    if (bucket === 'PreBlock') out.preBlock.push(ev)
    else if (bucket === 'BeginBlock') out.beginBlock.push(ev)
    else out.endBlock.push(ev)
  }
  return out
}

// Walks a recording block by block: checks the chain, heights and times, splits events into buckets and hashes txs.
export async function replayFile(file: string, options: ReplayOptions = {}): Promise<ReplayReport> {
  const started = performance.now()
  let header: RecordingHeader | undefined
  let expected = 0
  let lastTime = 0
  const report: ReplayReport = {
    file,
    chainId: '',
    initialHeight: 0,
    firstHeight: 0,
    lastHeight: 0,
    blocks: 0,
    emptyBlocks: 0,
    txs: 0,
    failedTxs: 0,
    events: { txMsg: 0, txAnte: 0, preBlock: 0, beginBlock: 0, endBlock: 0 },
    msgTypeUrls: {},
    elapsedMs: 0,
  }
  for await (const line of readLines(file)) {
    if (line.kind === 'header') {
      header = line
      report.chainId = line.chain_id
      report.initialHeight = line.initial_height
      expected = line.cut?.from ?? line.initial_height
      if (line.genesis.chain_id !== line.chain_id) throw new Error(`${file}: genesis chain_id differs from the header`)
      if (Number(line.genesis.initial_height) !== line.initial_height) {
        throw new Error(`${file}: genesis initial_height differs from the header`)
      }
      continue
    }
    if (!header) throw new Error(`${file}: block before header`)
    if (line.height !== expected) throw new Error(`${file}: expected height ${expected}, got ${line.height}`)
    if (line.block.block.header.chain_id !== header.chain_id) {
      throw new Error(`${file}: block ${line.height} has chain_id ${line.block.block.header.chain_id}`)
    }
    const block = toStubBlock(line)
    const time = Date.parse(block.time)
    if (!(time >= lastTime)) throw new Error(`${file}: block ${block.height} time goes backwards`)
    lastTime = time
    if (report.blocks === 0) report.firstHeight = block.height
    report.lastHeight = block.height
    report.blocks++
    if (block.txs.length === 0) report.emptyBlocks++
    report.txs += block.txs.length
    for (const tx of block.txs) {
      if (tx.code !== 0) report.failedTxs++
      report.events.txAnte += tx.anteEvents.length
      for (const evs of tx.msgEvents.values()) {
        report.events.txMsg += evs.length
        for (const ev of evs) {
          if (ev.type !== 'message') continue
          const action = attr(ev, 'action')
          if (action) report.msgTypeUrls[action] = (report.msgTypeUrls[action] ?? 0) + 1
        }
      }
    }
    report.events.preBlock += block.preBlock.length
    report.events.beginBlock += block.beginBlock.length
    report.events.endBlock += block.endBlock.length
    await options.onBlock?.(block)
    expected = block.height + 1
  }
  if (!header) throw new Error(`${file}: no header`)
  report.elapsedMs = performance.now() - started
  return report
}
