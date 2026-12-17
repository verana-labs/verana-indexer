import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { blk, emptyBlocks, genesisDoc, MemorySource, SEC, T0, tx, vev } from '../../../fixtures/core/apply/blocks'
import { control } from '../../../fixtures/modules_m1a/control'
import type { TestDb } from '../harness'
import { makeApplier, openApplierDb } from './helpers'

let t: TestDb

beforeEach(async () => {
  control.reset()
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

const doc = genesisDoc('test-1', 1, T0 - BigInt(5) * SEC)

// Heights announced, each with processed_height as the database shows it after the call
function recorder() {
  const heights: number[] = []
  const seen: Promise<number>[] = []
  return {
    heights,
    seen,
    onProcessed: (height: number) => {
      heights.push(height)
      seen.push(
        t
          .db('indexer_state')
          .where('id', 1)
          .first()
          .then((r: { processed_height: string }) => Number(r.processed_height))
      )
    },
  }
}

describe('processed-block notification', () => {
  test('is called after each commit that moved processed_height, with that height', async () => {
    const rec = recorder()
    await makeApplier(t, new MemorySource(doc, emptyBlocks(1, 6, T0)), {
      commitBlocks: 2,
      onProcessed: rec.onProcessed,
    }).run()
    expect(rec.heights).toEqual([2, 4, 6])
    const shown = await Promise.all(rec.seen)
    for (const [i, processed] of shown.entries()) expect(processed).toBeGreaterThanOrEqual(rec.heights[i])
  })

  test('a block with resolver work is announced after phase 2, not after phase 1', async () => {
    const blocks = emptyBlocks(1, 6, T0)
    blocks[2] = blk(3, T0 + 2n * SEC, { txs: [tx([vev('fx_work', { id: '1' })])] })
    const rec = recorder()
    await makeApplier(t, new MemorySource(doc, blocks), { commitBlocks: 100, onProcessed: rec.onProcessed }).run()
    expect(rec.heights).toEqual([3, 6])
    const shown = await Promise.all(rec.seen)
    expect(shown[0]).toBeGreaterThanOrEqual(3)
  })

  test('a failing listener does not stop the run', async () => {
    const result = await makeApplier(t, new MemorySource(doc, emptyBlocks(1, 4, T0)), {
      commitBlocks: 2,
      onProcessed: () => {
        throw new Error('listener died')
      },
    }).run()
    expect(result.status).toBe('done')
    expect(result.processedHeight).toBe(4)
  })

  test('nothing is announced when nothing was processed', async () => {
    const rec = recorder()
    await makeApplier(t, new MemorySource(doc, []), { onProcessed: rec.onProcessed }).run()
    expect(rec.heights).toEqual([])
  })
})
