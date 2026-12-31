import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { Applier } from '../../../../src/core/apply/applier'
import { markShutdown } from '../../../../src/core/apply/status'
import { RpcError } from '../../../../src/core/fetch/errors'
import { emptyBlocks, genesisDoc, MemorySource, SEC, T0 } from '../../../fixtures/core/apply/blocks'
import { control } from '../../../fixtures/modules_m1a/control'
import type { TestDb } from '../harness'
import { makeApplier, openApplierDb, state } from './helpers'

let t: TestDb

beforeEach(async () => {
  control.reset()
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

const doc = genesisDoc('test-1', 1, T0 - BigInt(5) * SEC)

describe('status and recovery', () => {
  test('transient fetch errors retry with backoff 10 s, 15 s, 22.5 s and keep what was committed', async () => {
    const error = new RpcError('HTTP 503 from http://10.1.2.3:26657', 503, true)
    let failures = 3
    const waits: number[] = []
    const source = new MemorySource(doc, emptyBlocks(1, 6, T0))
    const real = source.blocks.bind(source)
    source.blocks = async function* (from, to) {
      for await (const raw of real(from, to)) {
        if (raw.height === 4 && failures > 0) {
          failures--
          throw error
        }
        yield raw
      }
    }
    const result = await makeApplier(t, source, {
      sleep: async (ms) => void waits.push(ms),
      prefetch: { windowSize: 1, concurrency: 1 },
    }).run()
    expect(result.status).toBe('done')
    expect(waits).toEqual([10000, 15000, 22500])
    expect(await state(t.db)).toMatchObject({
      processed_height: '6',
      is_crawling: true,
      stopped_reason: null,
      stopped_at: null,
    })
    const last = (await state(t.db)).last_error as { message: string; service: string; timestamp: string }
    expect(last.message).toBe('HTTP 503 from [address]')
    expect(last.service).toBe('apply')
    expect(last.message).not.toMatch(/10\.1\.2\.3/)
  })

  test('the backoff is capped at 300 s', async () => {
    const waits: number[] = []
    let failures = 12
    const source = new MemorySource(doc, emptyBlocks(1, 3, T0))
    const real = source.blocks.bind(source)
    source.blocks = async function* (from, to) {
      if (failures-- > 0) throw new RpcError('timeout', null, true)
      yield* real(from, to)
    }
    await makeApplier(t, source, { sleep: async (ms) => void waits.push(ms) }).run()
    expect(waits.slice(0, 3)).toEqual([10000, 15000, 22500])
    expect(Math.max(...waits)).toBe(300000)
    expect(waits).toHaveLength(12)
  })

  test('the backoff restarts at 10 s after a commit', async () => {
    const waits: number[] = []
    const failing = new Set([3, 5])
    const source = new MemorySource(doc, emptyBlocks(1, 6, T0))
    const real = source.blocks.bind(source)
    source.blocks = async function* (from, to) {
      for await (const raw of real(from, to)) {
        if (failing.delete(raw.height)) throw new RpcError('reset by peer', null, true)
        yield raw
      }
    }
    await makeApplier(t, source, {
      sleep: async (ms) => void waits.push(ms),
      prefetch: { windowSize: 1, concurrency: 1 },
    }).run()
    expect(waits).toEqual([10000, 10000])
  })

  test('a failure that is not a fetch failure stops crawling and says so', async () => {
    const source = new MemorySource(doc, emptyBlocks(1, 3, T0), {
      failAt: { height: 2, error: new Error('bad block data\n    at stack line') },
    })
    const result = await makeApplier(t, source, { prefetch: { windowSize: 1, concurrency: 1 } }).run()
    expect(result.status).toBe('stopped')
    const row = await state(t.db)
    expect(row).toMatchObject({ is_running: true, is_crawling: false, stopped_reason: 'fail-stop' })
    expect(row.stopped_at).not.toBeNull()
    expect((row.last_error as { message: string }).message).toBe('bad block data')
    // block 1 came before the failure and stays committed
    expect(row.processed_height).toBe('1')
  })

  test('stop() ends the loop with the committed blocks', async () => {
    const applier = makeApplier(t, new MemorySource(doc, emptyBlocks(1, 50, T0), { delayMs: 5 }), {
      prefetch: { windowSize: 1, concurrency: 1 },
    })
    const running = applier.run()
    await new Promise((r) => setTimeout(r, 120))
    applier.stop()
    const result = await running
    expect(result.status).toBe('aborted')
    expect(result.blocks).toBeGreaterThan(0)
    expect(result.blocks).toBeLessThan(50)
    expect(await state(t.db)).toMatchObject({ is_running: false, is_crawling: false })
  })

  test('a graceful stop says when and why crawling stopped', async () => {
    const applier: Applier = makeApplier(t, new MemorySource(doc, emptyBlocks(1, 3, T0)), {
      follow: true,
      sleep: async () => applier.stop(),
    })
    expect((await applier.run()).status).toBe('aborted')
    const row = await state(t.db)
    expect(row).toMatchObject({ is_running: false, is_crawling: false, stopped_reason: 'shutdown' })
    expect(row.stopped_at).not.toBeNull()
  })

  test('after the next start the status says crawling again before any new block is committed', async () => {
    const source = new MemorySource(doc, emptyBlocks(1, 3, T0))
    const first = makeApplier(t, source)
    await first.run()
    await markShutdown(t.db)
    expect(await state(t.db)).toMatchObject({ is_crawling: false, stopped_reason: 'shutdown' })

    const seen: Record<string, unknown>[] = []
    const second: Applier = makeApplier(t, source, {
      follow: true,
      sleep: async () => {
        seen.push(await state(t.db))
        second.stop()
      },
    })
    await second.run()
    expect(seen).toHaveLength(1)
    expect(seen[0]).toMatchObject({ is_running: true, is_crawling: true, stopped_at: null, stopped_reason: null })
    expect(seen[0].processed_height).toBe('3')
  })
})

describe('partition step', () => {
  test('a run with another step than the tables were laid out with is refused', async () => {
    const source = new MemorySource(doc, emptyBlocks(1, 3, T0))
    const result = await makeApplier(t, source, { partitionStep: 500 }).run()
    expect(result.status).toBe('stopped')
    expect(result.error?.message).toMatch(/partition step 500 differs from the 1000/)
    expect(await t.db('blocks').count()).toEqual([{ count: '0' }])
  })

  test('the first migration stores the step of the configuration', async () => {
    expect((await t.db('indexer_state').first('partition_step')).partition_step).not.toBeNull()
    expect(await makeApplier(t, new MemorySource(doc, emptyBlocks(1, 3, T0))).run()).toMatchObject({ status: 'done' })
  })
})
