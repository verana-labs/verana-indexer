import { describe, expect, test } from '@jest/globals'
import { genesisSource } from '../../../src/core/activity/item_writer'
import type { EntityDef, HandlerCtx, Trx } from '../../../src/core/types'
import { ALL_FIXTURE_ENTITIES, COMPOSITE_ENTITY, NUMERIC_ENTITY, TIME_ENDED_ENTITY } from '../../fixtures/entities'
import { blockCtx, chainEvent, dump, handlerCtx, openTestDb, type TestDb, txBatch } from './harness'

const T0 = 1764597200n * 1000000000n

// A fixed sequence over every fixture shape: creation, update, same-block rewrite, delete, replace, expiry
async function run(t: TestDb, afterCommit: () => void = () => {}): Promise<void> {
  const step = async (height: number, fn: (trx: Trx, ctx: ReturnType<typeof ctxOf>) => Promise<void>) => {
    await t.db.transaction(async (trx) => {
      await fn(trx, ctxOf(trx, height))
      await t.metrics.flush(trx, height)
      await t.items.flush(trx)
    })
    afterCommit()
  }
  const ctxOf = (trx: Trx, height: number) =>
    handlerCtx(t, trx, height, T0 + BigInt(height), txBatch(null), chainEvent('e', { k: String(height) }))
  const emitWrite = async (
    trx: Trx,
    ctx: HandlerCtx,
    def: EntityDef,
    id: number,
    key: string,
    fields: Record<string, unknown>
  ) => {
    await t.items.emit(ctx, def, id, key, fields)
    await t.store.write(trx, def, id, ctx.block.height, fields)
  }

  await step(1, async (trx, ctx) => {
    const g = genesisSource(blockCtx(t, trx, 1, T0 + 1n), 1, T0)
    await t.items.emit(g, NUMERIC_ENTITY, 1, '1', { name: 'seed', amount: 5 })
    await t.store.write(trx, NUMERIC_ENTITY, 1, 1, { name: 'seed', amount: 5 })
    t.metrics.add({ kind: 'GLOBAL', id: 0, metric: 'entities' }, 1)
    await emitWrite(trx, ctx, NUMERIC_ENTITY, 2, '2', { name: 'two', vs_id: 9 })
  })
  await step(2, async (trx, ctx) => {
    const id = await t.store.newEntry(trx, COMPOSITE_ENTITY, '1/verana1x')
    await emitWrite(trx, ctx, COMPOSITE_ENTITY, id, '1/verana1x', { limit: 5, msg_types: ['a', 'b'] })
    await emitWrite(trx, ctx, NUMERIC_ENTITY, 1, '1', { name: 'seed2' })
    await emitWrite(trx, ctx, NUMERIC_ENTITY, 1, '1', { amount: 6 })
    t.metrics.add({ kind: 'GLOBAL', id: 0, metric: 'entities' }, 2)
  })
  await step(3, async (trx, ctx) => {
    await emitWrite(trx, ctx, COMPOSITE_ENTITY, 1, '1/verana1x', {
      deleted: true,
      deleted_height: 3,
      end_reason: 'REPLACED',
    })
    const id = await t.store.newEntry(trx, COMPOSITE_ENTITY, '1/verana1x')
    await emitWrite(trx, ctx, COMPOSITE_ENTITY, id, '1/verana1x', { limit: 9 })
    await emitWrite(trx, ctx, TIME_ENDED_ENTITY, 4, '4', { effective_until: 5000000000, state: 'VALIDATED' })
  })
  await step(6, async (trx, ctx) => {
    await emitWrite(trx, ctx, TIME_ENDED_ENTITY, 4, '4', {
      deleted: true,
      deleted_at: 5000000000,
      deleted_height: 6,
      end_reason: 'EXPIRED',
    })
    await emitWrite(trx, ctx, NUMERIC_ENTITY, 2, '2', { deleted: true, deleted_height: 6, end_reason: 'REVOKED' })
    t.metrics.add({ kind: 'GLOBAL', id: 0, metric: 'entities' }, -1)
  })
}

const TABLES = [
  'fx_numeric_v',
  'fx_composite_v',
  'fx_composite_keys',
  'fx_time_v',
  'activity_items',
  'entity_metric_changes',
  'entity_metric_current',
]

describe('determinism (R90, A22)', () => {
  test('the same write sequence on two fresh schemas gives identical rows and ids', async () => {
    const dumps: Record<string, unknown[]>[] = []
    for (let pass = 0; pass < 2; pass++) {
      const t = await openTestDb({}, ALL_FIXTURE_ENTITIES)
      try {
        await run(t)
        dumps.push(await dump(t.db, TABLES))
      } finally {
        await t.close()
      }
    }

    expect(dumps[0].activity_items.length).toBeGreaterThan(8)
    expect(dumps[0].fx_composite_keys).toHaveLength(2)
    expect(dumps[1]).toEqual(dumps[0])
  })

  test('a restart in the middle gives the same rows as an uninterrupted run', async () => {
    const whole = await openTestDb()
    await run(whole)
    const expected = await dump(whole.db, TABLES)
    await whole.close()

    // same sequence, but the counters are dropped after every transaction as a restart does
    const split = await openTestDb()
    try {
      await run(split, () => {
        split.store.reset()
        split.items.reset()
      })
      expect(await dump(split.db, TABLES)).toEqual(expected)
    } finally {
      await split.close()
    }
  })
})
