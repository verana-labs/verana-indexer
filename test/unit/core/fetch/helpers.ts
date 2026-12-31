import { HeightNotFound } from '../../../../src/core/fetch/errors'
import type { BlockSource, GenesisDoc, RawBlock } from '../../../../src/core/fetch/source'

export const raw = (height: number, chainId = 'test-1', pad = 0): RawBlock => ({
  height,
  block: {
    block_id: { hash: 'H' },
    block: { header: { chain_id: chainId, height: String(height), time: '2026-01-01T00:00:00Z' } },
    pad: 'x'.repeat(pad),
  },
  block_results: { height: String(height) },
})

export interface FakeOptions {
  chainId?: string
  // heights that fail with this error when reached
  fail?: Map<number, Error>
  delay?: (height: number) => number
  pad?: number
  last?: number
}

export class FakeSource implements BlockSource {
  calls: [number, number][] = []
  active = 0
  maxActive = 0
  started: number[] = []

  constructor(private opts: FakeOptions = {}) {}

  async genesis(): Promise<GenesisDoc> {
    return { chain_id: this.opts.chainId ?? 'test-1', genesis_time: '2026-01-01T00:00:00Z', initial_height: '1' }
  }

  async latestHeight(): Promise<number> {
    return this.opts.last ?? 1000
  }

  async *blocks(from: number, to: number): AsyncGenerator<RawBlock> {
    this.calls.push([from, to])
    this.started.push(from)
    this.active++
    this.maxActive = Math.max(this.maxActive, this.active)
    try {
      for (let h = from; h <= to; h++) {
        const wait = this.opts.delay?.(h) ?? 0
        if (wait > 0) await new Promise((r) => setTimeout(r, wait))
        const err = this.opts.fail?.get(h)
        if (err) throw err
        if (this.opts.last !== undefined && h > this.opts.last) throw new HeightNotFound(h, 'ahead')
        yield raw(h, this.opts.chainId, this.opts.pad)
      }
    } finally {
      this.active--
    }
  }
}

export async function collect<T>(it: AsyncIterable<T>, limit = Number.POSITIVE_INFINITY): Promise<T[]> {
  const out: T[] = []
  for await (const v of it) {
    out.push(v)
    if (out.length >= limit) break
  }
  return out
}
