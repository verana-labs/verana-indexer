import { HeightNotFound } from '../../../../src/core/fetch/errors'
import type { BlockSource, GenesisDoc, RawBlock } from '../../../../src/core/fetch/source'
import type { ChainEvent, DecodedBlock, DecodedMsg, DecodedTx } from '../../../../src/core/types'

export const SEC = BigInt(1_000_000_000)
export const T0 = BigInt(1_800_000_000) * SEC

export function isoOf(ns: bigint): string {
  const seconds = ns / SEC
  const frac = (ns % SEC).toString().padStart(9, '0')
  return `${new Date(Number(seconds) * 1000).toISOString().slice(0, 19)}.${frac}Z`
}

let seq = 0

// A VPR event of module `vs`
export function vev(
  type: string,
  attrs: Record<string, string> = {},
  msgIndex: number | null = 0,
  extra: Partial<ChainEvent> = {}
): ChainEvent {
  return { type, attrs, msgIndex, mode: null, module: 'vs', seq: seq++, ...extra }
}

export const sdk = (type: string, msgIndex: number | null = 0): ChainEvent => ({
  type,
  attrs: {},
  msgIndex,
  mode: null,
  module: null,
  seq: seq++,
})

export const tx = (events: ChainEvent[], over: Partial<DecodedTx> = {}, messages: DecodedMsg[] = []): DecodedTx => ({
  index: 0,
  hash: 'AB'.repeat(32),
  code: 0,
  codespace: '',
  log: '',
  gasWanted: '1',
  gasUsed: '1',
  fee: [],
  feePayer: 'verana1payer',
  declaredFeePayer: '',
  feeGranter: '',
  messages,
  events,
  ...over,
})

export function blk(
  height: number,
  timeNs: bigint,
  over: Partial<DecodedBlock> = {},
  chainId = 'test-1'
): DecodedBlock {
  const txs = (over.txs ?? []).map((t, index) => ({ ...t, index, hash: `${index}`.padStart(2, '0').repeat(32) }))
  return {
    chainId,
    height,
    timeNs,
    hash: height.toString(16).toUpperCase().padStart(8, '0').repeat(8),
    preBlock: [],
    beginBlock: [],
    endBlock: [],
    ...over,
    txs,
  }
}

const decoded = new WeakMap<RawBlock, DecodedBlock>()

// A raw block with a valid header; `decode` below hands back the decoded block it was made from
export function rawOf(b: DecodedBlock): RawBlock {
  const raw: RawBlock = {
    height: b.height,
    block: {
      block_id: { hash: b.hash },
      block: { header: { chain_id: b.chainId, height: String(b.height), time: isoOf(b.timeNs) } },
    },
    block_results: {},
  }
  decoded.set(raw, b)
  return raw
}

export const decode = (raw: RawBlock): DecodedBlock => decoded.get(raw) as DecodedBlock

export function genesisDoc(chainId: string, initialHeight: number, timeNs: bigint, appState: unknown = {}): GenesisDoc {
  return { chain_id: chainId, genesis_time: isoOf(timeNs), initial_height: String(initialHeight), app_state: appState }
}

// The genesis of an export of the `test` network, which carries its vpr_id
export function exportDoc(chainId: string, initialHeight: number, timeNs: bigint, appState: object): GenesisDoc {
  const gf = (appState as { gf?: { network_governance?: object } }).gf
  const governance = { ...gf?.network_governance, vpr_id: 'test' }
  return genesisDoc(chainId, initialHeight, timeNs, { ...appState, gf: { ...gf, network_governance: governance } })
}

export interface MemoryOptions {
  // wait before each block, ms
  delayMs?: number
  // fail with this error when asked for `at`
  failAt?: { height: number; error: Error; once?: boolean }
}

export class MemorySource implements BlockSource {
  constructor(
    private doc: GenesisDoc,
    private blocks_: DecodedBlock[],
    private options: MemoryOptions = {}
  ) {}

  async genesis(): Promise<GenesisDoc> {
    return this.doc
  }

  async latestHeight(): Promise<number> {
    return this.blocks_.length === 0 ? 0 : this.blocks_[this.blocks_.length - 1].height
  }

  async *blocks(from: number, to: number): AsyncGenerator<RawBlock> {
    for (let h = from; h <= to; h++) {
      const b = this.blocks_.find((x) => x.height === h)
      if (!b) throw new HeightNotFound(h, 'pruned')
      if (this.options.delayMs) await new Promise((r) => setTimeout(r, this.options.delayMs))
      const fail = this.options.failAt
      if (fail && fail.height === h) {
        if (fail.once) this.options.failAt = undefined
        throw fail.error
      }
      yield rawOf(b)
    }
  }
}

// n empty blocks one second apart
export function emptyBlocks(from: number, n: number, startNs: bigint, chainId = 'test-1'): DecodedBlock[] {
  return Array.from({ length: n }, (_, i) => blk(from + i, startNs + BigInt(i) * SEC, {}, chainId))
}
