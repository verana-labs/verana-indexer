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

export interface BlockSource {
  genesis(): Promise<GenesisDoc>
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
