import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import blockHeight from '../../../../src/api/indexer/block_height.route'
import { createApiServer } from '../../../../src/api/server'
import { blk, emptyBlocks, genesisDoc, MemorySource, SEC, T0, tx, vev } from '../../../fixtures/core/apply/blocks'
import { control } from '../../../fixtures/modules_m1a/control'
import { testConfig } from '../../api/harness'
import type { TestDb } from '../harness'
import { items, makeApplier, openApplierDb, snapshot, state } from './helpers'

let t: TestDb

beforeEach(async () => {
  control.reset()
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

const doc = genesisDoc('test-1', 1, T0 - 5n * SEC)

const script = () => {
  const blocks = emptyBlocks(1, 6, T0)
  blocks[0] = blk(1, T0, { txs: [tx([vev('fx_create', { id: '1', name: 'a' }), vev('fx_metric', { delta: '3' })])] })
  blocks[1] = blk(2, T0 + SEC, { txs: [tx([vev('fx_create', { id: '2', name: 'b' })])] })
  blocks[2] = blk(3, T0 + 2n * SEC, { txs: [tx([vev('fx_rename', { id: '1', name: 'uno' })])] })
  blocks[3] = blk(4, T0 + 3n * SEC, { txs: [tx([vev('fx_create', { id: '4', name: 'd' })]), tx([vev('fx_boom')])] })
  blocks[4] = blk(5, T0 + 4n * SEC, { txs: [tx([vev('fx_create', { id: '5', name: 'e' })])] })
  return blocks
}

async function served(db: TestDb['db']): Promise<{ status: number; height: string }> {
  const api = createApiServer({ db, routes: [blockHeight], config: testConfig() })
  const port = await api.listen(0, '127.0.0.1')
  try {
    const res = await fetch(`http://127.0.0.1:${port}/v5/indexer/block-height`)
    const body = (await res.json()) as { height: string }
    return { status: res.status, height: body.height }
  } finally {
    await api.close()
  }
}

describe('a handler that fails in the middle of a run', () => {
  test('the blocks before it are stored and served, the stop names it, and the tables equal a clean run of those blocks', async () => {
    control.failAt.add(4)
    const result = await makeApplier(t, new MemorySource(doc, script())).run()
    expect(result.status).toBe('stopped')
    expect(result.error?.message).toBe('block 4: boom')
    expect(await state(t.db)).toMatchObject({
      processed_height: '3',
      chain_applied_height: '3',
      is_running: true,
      is_crawling: false,
      stopped_reason: 'fail-stop',
    })
    expect(await t.db('blocks').count('* as n')).toEqual([{ n: '3' }])
    expect(Math.max(...(await items(t.db)).map((i) => Number(i.height)))).toBe(3)
    expect(await served(t.db)).toEqual({ status: 200, height: '3' })

    const clean = await openApplierDb()
    try {
      await makeApplier(clean, new MemorySource(doc, script().slice(0, 3))).run()
      const [stopped, reference] = [await snapshot(t.db), await snapshot(clean.db)]
      expect(stopped).toEqual(reference)
    } finally {
      await clean.close()
    }
  })

  test('a restart without the fault continues at the failed block and ends equal to a clean run', async () => {
    control.failAt.add(4)
    await makeApplier(t, new MemorySource(doc, script())).run()
    control.failAt.clear()
    const resumed = await makeApplier(t, new MemorySource(doc, script())).run()
    expect(resumed.status).toBe('done')
    expect(resumed.blocks).toBe(3)

    const clean = await openApplierDb()
    try {
      await makeApplier(clean, new MemorySource(doc, script())).run()
      expect(await snapshot(t.db)).toEqual(await snapshot(clean.db))
    } finally {
      await clean.close()
    }
  })

  test('a failed block that opens its run leaves nothing to commit and the stop is recorded', async () => {
    control.failAt.add(4)
    const result = await makeApplier(t, new MemorySource(doc, script()), { commitBlocks: 3 }).run()
    expect(result.status).toBe('stopped')
    expect(await state(t.db)).toMatchObject({ processed_height: '3', stopped_reason: 'fail-stop' })
    expect(await t.db('blocks').count('* as n')).toEqual([{ n: '3' }])
  })

  test('when the second pass fails too, nothing is half written and the stop is recorded as before', async () => {
    control.failAt.add(4)
    const source = new MemorySource(doc, script())
    const real = source.blocks.bind(source)
    let reads = 0
    source.blocks = async function* (from, to) {
      if (from === 1 && ++reads === 2) throw new Error('read failed')
      yield* real(from, to)
    }
    const result = await makeApplier(t, source).run()
    expect(result.status).toBe('stopped')
    expect(result.error?.message).toBe('block 4: boom')
    expect(reads).toBe(2)
    expect(await state(t.db)).toMatchObject({ processed_height: '0', stopped_reason: 'fail-stop' })
    expect(await t.db('blocks')).toHaveLength(0)
    expect(await items(t.db)).toEqual([])
  })
})
