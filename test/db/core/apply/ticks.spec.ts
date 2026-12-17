import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { tickSource } from '../../../../src/core/activity/item_writer'
import { defineModule } from '../../../../src/core/types'
import { blk, emptyBlocks, genesisDoc, MemorySource, SEC, T0, tx, vev } from '../../../fixtures/core/apply/blocks'
import { control } from '../../../fixtures/modules_m1a/control'
import { NUMERIC } from '../../../fixtures/modules_m1a/fx_core'
import type { TestDb } from '../harness'
import { fxRegistry, items, makeApplier, openApplierDb } from './helpers'

let t: TestDb

beforeEach(async () => {
  control.reset()
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

const G_TIME = T0 - 5n * SEC
const doc = (appState: unknown = {}) => genesisDoc('test-1', 1, G_TIME, appState)
const at = (n: number) => T0 + BigInt(n) * SEC

describe('time triggers', () => {
  test('L613 a due time equal to a block time runs in that block, window (previous time, time]', async () => {
    const blocks = emptyBlocks(1, 8, T0)
    blocks[1] = blk(2, at(1), { txs: [tx([vev('fx_timed', { id: '5', until: at(4).toString() })])] })
    await makeApplier(t, new MemorySource(doc(), blocks)).run()
    expect(control.ticks).toEqual([{ source: 'fx_expiry', height: 5, timeNs: at(4), afterNs: at(3) }])
    const row = await t.db('fx_time_v').where({ entry_id: 5, valid_to: null }).first()
    expect(row).toMatchObject({
      deleted: true,
      deleted_height: '5',
      end_reason: 'EXPIRED',
      deleted_at: at(4).toString(),
    })
    const item = (await items(t.db)).find((i) => i.entity_key === '5' && i.height === '5')
    expect(item).toMatchObject({ origin: 'END_BLOCK', event_type: null, tx_hash: null })
  })

  test('A11 the first block of a first segment uses the genesis time as the window start', async () => {
    const state = { fx: { timed: [{ id: 7, until: (T0 - 2n * SEC).toString() }] } }
    await makeApplier(t, new MemorySource(doc(state), emptyBlocks(1, 2, T0))).run()
    expect(control.ticks).toEqual([{ source: 'fx_expiry', height: 1, timeNs: T0, afterNs: G_TIME }])
    expect(await t.db('fx_time_v').where('entry_id', 7).first()).toMatchObject({ deleted: true, deleted_height: '1' })
  })

  test('two blocks with equal times: the second has an empty window and runs nothing', async () => {
    const state = { fx: { timed: [{ id: 7, until: T0.toString() }] } }
    const blocks = [blk(1, T0), blk(2, T0), blk(3, T0 + SEC)]
    await makeApplier(t, new MemorySource(doc(state), blocks)).run()
    expect(control.ticks.map((c) => c.height)).toEqual([1])
  })

  test('scheduleAt: an entry created already due ends in the block that created it', async () => {
    const blocks = [blk(1, T0), blk(2, at(1), { txs: [tx([vev('fx_timed', { id: '3', until: at(1).toString() })])] })]
    await makeApplier(t, new MemorySource(doc(), blocks)).run()
    expect(control.ticks).toEqual([{ source: 'fx_expiry', height: 2, timeNs: at(1), afterNs: T0 }])
    expect(await t.db('fx_time_v').where('entry_id', 3).orderBy('valid_from')).toHaveLength(1)
  })

  test('nothing due: no source runs', async () => {
    const state = { fx: { timed: [{ id: 7, until: at(100).toString() }] } }
    await makeApplier(t, new MemorySource(doc(state), emptyBlocks(1, 20, T0))).run()
    expect(control.ticks).toEqual([])
  })

  test('the schedule is rebuilt from the database after a restart of the process', async () => {
    const state = { fx: { timed: [{ id: 7, until: at(6).toString() }] } }
    const blocks = emptyBlocks(1, 10, T0)
    await makeApplier(t, new MemorySource(doc(state), blocks.slice(0, 4))).run()
    expect(control.ticks).toEqual([])
    await makeApplier(t, new MemorySource(doc(state), blocks)).run()
    expect(control.ticks.map((c) => [c.height, c.afterNs])).toEqual([[7, at(5)]])
  })
})

describe('block order of items (R40)', () => {
  // a source that is not an expiry one and writes an item once, when its time has come
  const late = (dueNs: bigint) => {
    let done = false
    return defineModule({
      name: 'fx_late',
      entities: [],
      handlers: {},
      skips: [],
      seedAfter: [],
      ticks: [
        {
          name: 'fx_late',
          nextDue: async () => (done ? null : dueNs),
          async run(ctx, height, timeNs) {
            done = true
            const id = await ctx.store.newEntry(ctx.trx, NUMERIC, '99')
            await ctx.items.emit(tickSource(ctx, height, timeNs), NUMERIC, id, '99', { name: 'late' })
            await ctx.store.write(ctx.trx, NUMERIC, id, height, { name: 'late' })
          },
        },
      ],
    })
  }

  test('R40 ids follow GENESIS, begin block, transactions, end block events, the xr expiry, then the other ticks', async () => {
    const state = { fx: { numeric: [{ id: 5, name: 'g' }], timed: [{ id: 7, until: at(1).toString() }] } }
    const block = blk(2, at(1), {
      beginBlock: [vev('fx_create', { id: '3', name: 'begin' }, null, { mode: 'BeginBlock' })],
      txs: [tx([vev('fx_create', { id: '1', name: 'tx' })])],
      endBlock: [vev('fx_create', { id: '2', name: 'end' }, null, { mode: 'EndBlock' })],
    })
    const source = new MemorySource(doc(state), [blk(1, T0), block])
    const result = await makeApplier(t, source, { registry: fxRegistry([late(at(1))]) }).run()
    expect(result.error).toBeNull()
    const all = await items(t.db)
    expect(all.map((i) => [Number(i.id), i.origin, i.entity_type, i.entity_key, i.height, i.event_type])).toEqual([
      [1, 'GENESIS', 'FX_NUMERIC', '5', '1', null],
      [2, 'GENESIS', 'FX_TIME', '7', '1', null],
      [3, 'END_BLOCK', 'FX_NUMERIC', '3', '2', 'fx_create'],
      [4, 'TX', 'FX_NUMERIC', '1', '2', 'fx_create'],
      [5, 'END_BLOCK', 'FX_NUMERIC', '2', '2', 'fx_create'],
      [6, 'END_BLOCK', 'FX_TIME', '7', '2', null],
      [7, 'END_BLOCK', 'FX_NUMERIC', '99', '2', null],
    ])
    expect(all[3].tx_hash).not.toBeNull()
    expect([all[2], all[4], all[5], all[6]].map((i) => i.tx_hash)).toEqual([null, null, null, null])
    expect(control.ticks.map((c) => c.source)).toEqual(['fx_expiry'])
  })
})
