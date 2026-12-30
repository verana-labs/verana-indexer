import { afterEach, beforeEach, expect, test } from '@jest/globals'
import type { Applier, RunResult } from '../../../../src/core/apply/applier'
import { defineModule, type Trx } from '../../../../src/core/types'
import { openState } from '../../../../src/resolver/state'
import { emptyBlocks, genesisDoc, MemorySource, SEC, T0 } from '../../../fixtures/core/apply/blocks'
import { control } from '../../../fixtures/modules_m1a/control'
import type { TestDb } from '../harness'
import { fxRegistry, makeApplier, openApplierDb, state } from './helpers'

let t: TestDb
beforeEach(async () => {
  control.reset()
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

const used = (): number => (t.db.client as unknown as { pool: { numUsed(): number } }).pool.numUsed()
const pause = () => new Promise((resolve) => setTimeout(resolve, 50))

// A first sync whose genesis takes a second to seed; `during` runs meanwhile
const slowSeed = (during: () => Promise<void>): Applier => {
  const slow = defineModule({
    name: 'slow',
    entities: [],
    handlers: {},
    skips: [],
    ticks: [],
    seedAfter: ['fx_core'],
    seed: async () => {
      await during()
      return []
    },
  })
  const source = new MemorySource(genesisDoc('test-1', 1, T0 - 5n * SEC, {}), emptyBlocks(1, 3, T0))
  return makeApplier(t, source, { registry: fxRegistry([slow]), blockIntervalMs: 20, now: Date.now })
}

test('the heartbeat goes on while the first genesis is seeded', async () => {
  const beats = new Set<unknown>()
  let most = 0
  const result = await slowSeed(async () => {
    for (let i = 0; i < 20; i++) {
      await pause()
      most = Math.max(most, used())
      // a full pool would never answer
      if (used() < 4) beats.add((await state(t.db)).heartbeat_at_ns)
    }
  }).run()
  expect(result.error).toBeNull()
  // the run, and a beat being written
  expect(most).toBeLessThanOrEqual(2)
  expect(beats.size).toBeGreaterThanOrEqual(3)
})

test('beats that cannot be written hold one connection, not one each', async () => {
  let most = 0
  const result = await slowSeed(async () => {
    const lock = await t.db.transaction()
    try {
      await lock.raw("SET LOCAL lock_timeout = '1s'")
      await lock('indexer_state').where('id', 1).forUpdate().first()
      for (let i = 0; i < 10; i++) {
        await pause()
        most = Math.max(most, used())
      }
    } finally {
      await lock.rollback()
    }
  }).run()
  expect(result.error).toBeNull()
  // the run, the lock and one beat
  expect(most).toBe(3)
})

// A first sync with the resolver; `during` runs in the stream of every commit
const withStream = (during: (trx: Trx, height: number) => Promise<void>): Promise<RunResult> => {
  const app = { fx: { numeric: [{ id: 1, name: 'one', amount: 5 }] } }
  const source = new MemorySource(genesisDoc('test-1', 1, T0 - 5n * SEC, app), emptyBlocks(1, 6, T0))
  return makeApplier(t, source, {
    phase2: {
      prepare: async () => undefined,
      commit: async () => undefined,
      recordStream: (trx, heights) => during(trx, heights[0]),
    },
    resolverWork: true,
    blockIntervalMs: 20,
    now: Date.now,
  }).run()
}

test('the heartbeat goes on while the stream of the first commit is recorded', async () => {
  const beats = new Set<unknown>()
  let first = true
  const result = await withStream(async () => {
    if (!first) return
    first = false
    for (let i = 0; i < 20; i++) {
      await pause()
      beats.add((await state(t.db)).heartbeat_at_ns)
    }
  })
  expect(result.error).toBeNull()
  expect(beats.size).toBeGreaterThanOrEqual(3)
})

test('the stream of the first commit knows the network and that its history is complete', async () => {
  const read: unknown[] = []
  const result = await withStream(async (trx, height) => {
    const { vprId, historyComplete } = (await openState(trx, height, { beyondProcessed: true })).context
    read.push({ vprId, historyComplete })
  })
  expect(result.error).toBeNull()
  expect(read[0]).toEqual({ vprId: 'test', historyComplete: true })
  expect(await state(t.db)).toMatchObject({ vpr_id: 'test', history_complete: true })
})
