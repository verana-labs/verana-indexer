import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { buildRegistry } from '../../../src/core/registry'
import { defineModule } from '../../../src/core/types'
import statsModule from '../../../src/modules/stats'
import { addCorporationCreated, addEcosystemCreated, moveEcosystem } from '../../../src/modules/stats/m7_metrics'
import { blk, emptyBlocks, genesisDoc, MemorySource, SEC, T0, tx, vev } from '../../fixtures/core/apply/blocks'
import fxCore from '../../fixtures/modules_m1a/fx_core'
import { statsRows } from '../../helper/stats_fixture'
import { makeApplier, openApplierDb } from '../core/apply/helpers'
import type { TestDb } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

const fx = defineModule({
  name: 'm7fx',
  entities: [],
  seedAfter: [],
  skips: [],
  ticks: [],
  handlers: {
    'vs/m7_corporation': (ctx) => addCorporationCreated(ctx, true),
    'vs/m7_ecosystem': (ctx) => addEcosystemCreated(ctx, Number(ctx.event.attrs.id)),
    'vs/m7_archive': (ctx) => moveEcosystem(ctx, Number(ctx.event.attrs.id), ctx.event.attrs.archive === 'true'),
  },
})

const options = { registry: buildRegistry([fxCore, statsModule, fx]) }
const G_TIME = T0 - 5n * SEC

const run = (blocks: ReturnType<typeof emptyBlocks>) =>
  makeApplier(t, new MemorySource(genesisDoc('test-1', 1, G_TIME, {}), blocks), options as never).run()

const at = (height: number, events: ReturnType<typeof vev>[], seconds = height) =>
  blk(height, T0 + BigInt(seconds) * SEC, { txs: events.length ? [tx(events)] : [] })

describe('the bucket writer in the applier', () => {
  test('rows follow the block time of the blocks with a change, none for the others', async () => {
    await run([
      at(1, []),
      at(2, [vev('m7_corporation')]),
      at(3, []),
      at(4, []),
      at(5, [vev('m7_ecosystem', { id: '7' })], 4000),
      at(6, [], 4001),
    ])
    const rows = await statsRows(t.db)
    expect(
      rows.map((r) => [
        r.granularity,
        r.entity_type,
        r.entity_id,
        r.first_height,
        r.last_change_height,
        r.c_corporations,
      ])
    ).toEqual([
      ['HOUR', 'GLOBAL', '0', '2', '2', '1'],
      ['DAY', 'GLOBAL', '0', '2', '5', '1'],
      ['MONTH', 'GLOBAL', '0', '2', '5', '1'],
      ['HOUR', 'GLOBAL', '0', '5', '5', '1'],
      ['HOUR', 'ECOSYSTEM', '7', '5', '5', '0'],
      ['DAY', 'ECOSYSTEM', '7', '5', '5', '0'],
      ['MONTH', 'ECOSYSTEM', '7', '5', '5', '0'],
    ])
    expect(rows[3].d_corporations).toBe('0')
    expect(BigInt(rows[3].bucket_ns) - BigInt(rows[0].bucket_ns)).toBe(BigInt(3600) * SEC)
  })

  test('a block with no change costs no statement on the statistics tables', async () => {
    await run([at(1, [vev('m7_corporation')]), at(2, [])])
    const queries: string[] = []
    t.db.on('query', (q: { sql: string }) => queries.push(q.sql))
    await run(emptyBlocks(3, 20, T0 + 10n * SEC))
    expect(queries.filter((q) => /stats_row|entity_metric|td_epoch_state/.test(q))).toEqual([])
  })

  test('the events of a block that cancel each other still leave a row', async () => {
    await run([
      at(1, [vev('m7_ecosystem', { id: '3' })]),
      at(2, [vev('m7_archive', { id: '3', archive: 'true' }), vev('m7_archive', { id: '3', archive: 'false' })]),
    ])
    expect(await t.db('entity_metric_changes').where('height', '2').count('* as n')).toEqual([{ n: '0' }])
    const eco = (await statsRows(t.db)).find((r) => r.granularity === 'HOUR' && r.entity_type === 'ECOSYSTEM')
    expect([eco?.first_height, eco?.last_change_height, eco?.d_active_ecosystems]).toEqual(['1', '2', '1'])
  })

  test('a reset drops the marks and the flags of a rolled-back block', async () => {
    t.metrics.touch({ kind: 'GLOBAL', id: 0 })
    t.metrics.flag('x')
    t.metrics.reset()
    await t.db.transaction(async (trx) => {
      await t.metrics.flush(trx, 1, T0)
    })
    expect(await statsRows(t.db)).toEqual([])
  })
})
