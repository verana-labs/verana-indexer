import { createReadStream } from 'node:fs'
import { createInterface } from 'node:readline'
import { createGunzip } from 'node:zlib'
import { HeightNotFound } from './errors'
import type { BlockSource, Continuation, GenesisDoc, RawBlock } from './source'

export interface RecordingHeader {
  chain_id: string
  initial_height: number
  genesis: GenesisDoc
}

// A recording of blocks that follow `after_height` of a recording already synced: no genesis
export interface ContinuationHeader {
  chain_id: string
  initial_height: number
  after_height?: number
}

const HEIGHT = /^\{"kind":\s*"block",\s*"height":\s*(\d+)/

// Reads a kit recording: gzip JSONL, a header line, then one line per block
export class RecordingSource implements BlockSource {
  private last: number | null = null
  private first: number | null = null

  constructor(private path: string) {}

  async anyHeader(): Promise<RecordingHeader | ContinuationHeader> {
    for await (const line of this.lines()) {
      const h = JSON.parse(line) as (RecordingHeader | ContinuationHeader) & { kind: string }
      if (h.kind !== 'header') throw new Error(`recording ${this.path} has no header line`)
      return h
    }
    throw new Error(`recording ${this.path} is empty`)
  }

  async header(): Promise<RecordingHeader> {
    const h = await this.anyHeader()
    if (!('genesis' in h)) throw new Error(`recording ${this.path} is a continuation and has no genesis`)
    return h
  }

  async genesis(): Promise<GenesisDoc> {
    return (await this.header()).genesis
  }

  async continuation(): Promise<Continuation | null> {
    const h = await this.anyHeader()
    if ('genesis' in h) return null
    return { chainId: h.chain_id, afterHeight: h.after_height ?? h.initial_height - 1 }
  }

  async latestHeight(): Promise<number> {
    if (this.last === null) await this.scanRange()
    if (this.last === null) throw new Error(`recording ${this.path} has no blocks`)
    return this.last
  }

  async firstHeight(): Promise<number> {
    if (this.first === null) await this.scanRange()
    if (this.first === null) throw new Error(`recording ${this.path} has no blocks`)
    return this.first
  }

  // every block in file order, no contiguity check
  async *scan(): AsyncGenerator<RawBlock> {
    for await (const line of this.lines()) {
      if (HEIGHT.test(line)) yield this.parse(line)
    }
  }

  async *blocks(from: number, to: number): AsyncGenerator<RawBlock> {
    let expected = from
    if (from > to) return
    for await (const line of this.lines()) {
      const m = HEIGHT.exec(line)
      if (!m) continue
      const height = Number(m[1])
      if (height < from) continue
      if (height > to) break
      if (height !== expected) throw new HeightNotFound(expected, 'missing')
      yield this.parse(line)
      expected++
      if (expected > to) return
    }
    if (expected <= to) throw new HeightNotFound(expected, 'ahead')
  }

  private parse(line: string): RawBlock {
    const d = JSON.parse(line) as { height: number; block: unknown; block_results: unknown }
    return { height: d.height, block: d.block, block_results: d.block_results }
  }

  private async scanRange(): Promise<void> {
    for await (const line of this.lines()) {
      const m = HEIGHT.exec(line)
      if (!m) continue
      const height = Number(m[1])
      if (this.first === null) this.first = height
      this.last = height
    }
  }

  private async *lines(): AsyncGenerator<string> {
    const input = createReadStream(this.path)
    const gunzip = createGunzip()
    input.on('error', (e) => gunzip.destroy(e))
    const rl = createInterface({ input: input.pipe(gunzip), crlfDelay: Number.POSITIVE_INFINITY })
    try {
      for await (const line of rl) if (line.length > 0) yield line
    } finally {
      rl.close()
      gunzip.destroy()
      input.destroy()
    }
  }
}
