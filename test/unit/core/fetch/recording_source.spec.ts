import { mkdtempSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { gzipSync } from 'node:zlib'
import { HeightNotFound } from '../../../../src/core/fetch/errors'
import { BlockGuard } from '../../../../src/core/fetch/guard'
import { prefetchBlocks } from '../../../../src/core/fetch/prefetch'
import { RecordingSource } from '../../../../src/core/fetch/recording_source'
import { collect, raw } from './helpers'

const fixtures = path.join(__dirname, '..', '..', '..', 'fixtures', 'v5', 'u2')

function writeRecording(heights: number[], chainId = 'test-1'): string {
  const dir = mkdtempSync(path.join(tmpdir(), 'rec-'))
  const file = path.join(dir, 'r.jsonl.gz')
  const header = {
    kind: 'header',
    chain_id: chainId,
    initial_height: heights[0],
    genesis: { chain_id: chainId, genesis_time: 'x', initial_height: String(heights[0]), app_state: {} },
  }
  const lines = [header, ...heights.map((h) => ({ kind: 'block', ...raw(h, chainId) }))].map((l) => JSON.stringify(l))
  writeFileSync(file, gzipSync(`${lines.join('\n')}\n`))
  return file
}

describe('RecordingSource', () => {
  it('reads the header and the genesis', async () => {
    const src = new RecordingSource(path.join(fixtures, 'slice.jsonl.gz'))
    const h = await src.header()
    expect(h).toMatchObject({ chain_id: 'vna-idx5-1', initial_height: 1 })
    expect((await src.genesis()).chain_id).toBe('vna-idx5-1')
  })

  it('reports the first and last height', async () => {
    const src = new RecordingSource(writeRecording([3, 4, 5, 6]))
    expect(await src.firstHeight()).toBe(3)
    expect(await src.latestHeight()).toBe(6)
  })

  it('streams the requested range in order', async () => {
    const src = new RecordingSource(writeRecording([1, 2, 3, 4, 5, 6]))
    expect((await collect(src.blocks(2, 5))).map((b) => b.height)).toEqual([2, 3, 4, 5])
  })

  it('reads the recorded block and block_results of the fixture', async () => {
    const src = new RecordingSource(path.join(fixtures, 'slice.jsonl.gz'))
    const [b] = await collect(src.blocks(1, 1))
    expect(b.height).toBe(1)
    expect((b.block as { block: { header: { chain_id: string } } }).block.header.chain_id).toBe('vna-idx5-1')
    expect((b.block_results as { height: string }).height).toBe('1')
  })

  it('throws HeightNotFound ahead when the range runs past the last block', async () => {
    const src = new RecordingSource(writeRecording([1, 2, 3]))
    await expect(collect(src.blocks(2, 5))).rejects.toMatchObject({
      name: 'HeightNotFound',
      height: 4,
      reason: 'ahead',
    })
  })

  it('throws HeightNotFound for a gap and for a start before the recording', async () => {
    await expect(collect(new RecordingSource(writeRecording([1, 2, 4, 5])).blocks(1, 5))).rejects.toBeInstanceOf(
      HeightNotFound
    )
    await expect(collect(new RecordingSource(writeRecording([5, 6])).blocks(3, 6))).rejects.toMatchObject({ height: 3 })
  })

  it('scan yields every block of a sparse recording in file order', async () => {
    const src = new RecordingSource(writeRecording([1, 2, 10, 20]))
    expect((await collect(src.scan())).map((b) => b.height)).toEqual([1, 2, 10, 20])
  })

  it('feeds the prefetcher over a long contiguous recording', async () => {
    const heights = Array.from({ length: 200 }, (_, i) => 1 + i)
    const src = new RecordingSource(writeRecording(heights))
    const out = await collect(
      prefetchBlocks(src, 1, 200, { guard: new BlockGuard('test-1'), windowSize: 25, concurrency: 3 })
    )
    expect(out.map((b) => b.height)).toEqual(heights)
  })

  it('stops reading after the last requested height', async () => {
    const src = new RecordingSource(writeRecording(Array.from({ length: 50 }, (_, i) => 1 + i)))
    expect(await collect(src.blocks(1, 2))).toHaveLength(2)
  })
})
