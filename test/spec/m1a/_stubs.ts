// Seam between the spec-first tests and the M1a implementation. Modules load lazily, so the files type-check and
// the suite only fails at call time while a unit has not landed. Adapt names and paths here, nowhere else.
import type {
  Batch,
  ChainEvent,
  Coin,
  Db,
  DecodedBlock,
  GenesisKind,
  ItemWriter,
  ProposalLookup,
  ProposalRecord,
  Store,
  Trx,
} from '../../../src/core/types'

export interface RawBlock {
  height: number
  block: unknown
  block_results: unknown
}

export type Codecs = unknown

export interface Under {
  // U3 src/core/batch
  splitBlock(block: DecodedBlock, proposals: ProposalLookup): Batch[]
  captureProposals(block: DecodedBlock): Map<string, ProposalRecord>
  // U2 src/core/decode
  decodeBlock(raw: RawBlock, chainId: string, codecs: Codecs): DecodedBlock
  txHash(base64Tx: string): string
  parseTimeNs(rfc3339: string): bigint
  createCodecs(): Codecs
  // U1 src/core/encode
  encodeTimeNs(ns: bigint, precision: 'seconds' | 'sub'): string
  encodeDuration(seconds: bigint | number | string): string
  encodeInt64(value: bigint | number | string): string
  encodeDec18(value: string): string
  encodeCoins(coins: Coin[]): Coin[]
  encodeBase64(bytes: Uint8Array): string
  // U1 src/core/encode: the forms an event attribute takes (R64)
  eventCoin(text: string): Coin
  eventCoins(text: string): Coin[]
  nativeCoin(text: string): Coin
  feeAllowanceTotal(text: string): Coin[]
  nullableId(value: string | number | bigint | null | undefined): string | null
  enumEncoder(names: Record<number, string> | readonly string[]): (value: unknown) => unknown
  // U1 src/core/store, src/core/activity (adapters over the classes)
  createStore(db: Db): Store | Promise<Store>
  createItemWriter(trx: Trx, store: Store): ItemWriter | Promise<ItemWriter>
  // U4 src/core/genesis
  genesisKind(appState: unknown): GenesisKind
  resolveVprId(appState: unknown, configured: string | undefined, firstChainId: string): string
  // U4 src/core/apply: the module the indexer sets on an event that carries none
  withModule(event: ChainEvent): ChainEvent
  // history_complete of the first segment of an index, by the kind of its genesis
  historyCompleteAtFirstSync(kind: GenesisKind): boolean
}

interface Where {
  files: string[]
  name: string
}

type Adapted = 'createStore' | 'createItemWriter'

const WHERE: { [K in Exclude<keyof Under, Adapted>]: Where } = {
  splitBlock: { files: ['core/batch/split'], name: 'splitBlock' },
  captureProposals: { files: ['core/batch/capture'], name: 'captureProposals' },
  decodeBlock: { files: ['core/decode/block'], name: 'decodeBlock' },
  txHash: { files: ['core/decode/tx_hash'], name: 'txHash' },
  parseTimeNs: { files: ['core/decode/time'], name: 'parseTimeNs' },
  createCodecs: { files: ['core/decode/codecs'], name: 'createCodecs' },
  encodeTimeNs: { files: ['core/encode/time'], name: 'encodeTimeNs' },
  encodeDuration: { files: ['core/encode/numbers'], name: 'encodeDuration' },
  encodeInt64: { files: ['core/encode/numbers'], name: 'encodeInt64' },
  encodeDec18: { files: ['core/encode/numbers'], name: 'encodeDec18' },
  encodeCoins: { files: ['core/encode/numbers'], name: 'encodeCoins' },
  encodeBase64: { files: ['core/encode/bytes'], name: 'encodeBase64' },
  eventCoin: { files: ['core/encode/event_values'], name: 'eventCoin' },
  eventCoins: { files: ['core/encode/event_values'], name: 'eventCoins' },
  nativeCoin: { files: ['core/encode/event_values'], name: 'nativeCoin' },
  feeAllowanceTotal: { files: ['core/encode/event_values'], name: 'feeAllowanceTotal' },
  nullableId: { files: ['core/encode/event_values'], name: 'nullableId' },
  enumEncoder: { files: ['core/encode/enum'], name: 'enumEncoder' },
  withModule: { files: ['core/apply/event_key'], name: 'withModule' },
  genesisKind: { files: ['core/genesis/kind'], name: 'genesisKind' },
  historyCompleteAtFirstSync: { files: ['core/genesis/kind'], name: 'historyCompleteAt' },
  resolveVprId: { files: ['core/genesis/vpr_id'], name: 'resolveVprId' },
}

function load(where: Where): unknown {
  const tried: string[] = []
  for (const file of where.files) {
    let mod: Record<string, unknown> | undefined
    try {
      mod = require(`../../../src/${file}`)
    } catch (error) {
      tried.push(`${file}: ${(error as Error).message.split('\n')[0]}`)
      continue
    }
    if (mod && typeof mod[where.name] !== 'undefined') return mod[where.name]
    tried.push(`${file}: no export ${where.name}`)
  }
  throw new Error(`not landed or renamed: ${where.name} (${tried.join('; ')})`)
}

const cache = new Map<string, unknown>()

const ADAPTERS: Record<Adapted, (...args: never[]) => unknown> = {
  createStore: () => {
    const { VersionStore } = require('../../../src/core/store/store')
    return new VersionStore()
  },
  createItemWriter: () => {
    const { ActivityItemWriter } = require('../../../src/core/activity/item_writer')
    return new ActivityItemWriter()
  },
}

export const under = new Proxy({} as Under, {
  get(_target, prop: string) {
    const adapter = ADAPTERS[prop as Adapted]
    if (adapter) return adapter
    const where = WHERE[prop as Exclude<keyof Under, Adapted>]
    if (!where) throw new Error(`unknown seam entry ${prop}`)
    return (...args: unknown[]) => {
      let fn = cache.get(prop)
      if (!fn) {
        fn = load(where)
        cache.set(prop, fn)
      }
      return (fn as (...a: unknown[]) => unknown)(...args)
    }
  },
})
