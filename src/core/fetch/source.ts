export interface RawBlock {
  height: number
  // result of the RPC `block` call
  block: unknown
  // result of the RPC `block_results` call
  block_results: unknown
}

// parsed genesis JSON
export interface GenesisDoc {
  chain_id: string
  genesis_time: string
  initial_height: string
  app_state?: unknown
  [key: string]: unknown
}

// A source that holds blocks of a chain the index already follows, with no genesis of its own
export interface Continuation {
  chainId: string
  // the block the source continues: the index must have reached it
  afterHeight: number
}

export interface BlockSource {
  genesis(): Promise<GenesisDoc>
  // Recording-replay option: blocks that follow an indexed prefix, with no genesis
  continuation?(): Promise<Continuation | null>
  latestHeight(): Promise<number>
  // heights from..to inclusive, in order; throws HeightNotFound at the first height the source cannot serve
  blocks(from: number, to: number): AsyncIterable<RawBlock>
}

interface BlockShape {
  block_id?: { hash?: string }
  block?: { header?: { chain_id?: string; height?: string; time?: string } }
}

export function blockHeader(raw: RawBlock): { chainId: string; height: number; time: string; hash: string } {
  const b = raw.block as BlockShape | null
  const header = b?.block?.header
  if (!header?.chain_id || !header.height || !header.time) throw new Error(`block ${raw.height} has no header`)
  return { chainId: header.chain_id, height: Number(header.height), time: header.time, hash: b?.block_id?.hash ?? '' }
}
