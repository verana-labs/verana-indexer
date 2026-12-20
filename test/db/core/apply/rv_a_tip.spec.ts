import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { defineModule, type EntityDef } from '../../../../src/core/types'
import { noHooks, ResolverRunner } from '../../../../src/resolver/runner'
import { blk, emptyBlocks, genesisDoc, MemorySource, SEC, T0, tx, vev } from '../../../fixtures/core/apply/blocks'
import { control } from '../../../fixtures/modules_m1a/control'
import { NUMERIC } from '../../../fixtures/modules_m1a/fx_core'
import type { TestDb } from '../harness'
import { fxRegistry, makeApplier, openApplierDb } from './helpers'

let t: TestDb

beforeEach(async () => {
  control.reset()
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

const resolverModule = defineModule({
  name: 'rz',
  entities: [],
  seedAfter: ['fx_core'],
  skips: [],
  ticks: [],
  handlers: {
    'co/update_corporation': async (
      ctx: Parameters<NonNullable<ReturnType<typeof defineModule>['handlers'][string]>>[0]
    ) => {
      const id = await ctx.store.newEntry(ctx.trx, NUMERIC as EntityDef, String(100 + ctx.block.height))
      await ctx.items.emit(ctx, NUMERIC, id, String(100 + ctx.block.height), { name: 'n' })
      await ctx.store.write(ctx.trx, NUMERIC, id, ctx.block.height, { name: 'n' })
    },
    'ac/trigger_resolver': async (
      ctx: Parameters<NonNullable<ReturnType<typeof defineModule>['handlers'][string]>>[0]
    ) => {
      const id = await ctx.store.newEntry(ctx.trx, NUMERIC as EntityDef, String(100 + ctx.block.height))
      await ctx.items.emit(ctx, NUMERIC, id, String(100 + ctx.block.height), { name: 'n' })
      await ctx.store.write(ctx.trx, NUMERIC, id, ctx.block.height, { name: 'n' })
    },
  },
})

const trigger = (vsId: string, vid: string) => vev('trigger_resolver', { vs_id: vsId, vid }, 0, { module: 'ac' })

describe('M8 review A: tip rule', () => {
  test('after the start bootstrap, a trigger in a block the indexer reaches a few blocks behind the node still fetches', async () => {
    const doc = genesisDoc('test-1', 1, T0 - 5n * SEC, {})
    const blocks = emptyBlocks(1, 10, T0)
    blocks[5] = blk(6, T0 + 5n * SEC, { txs: [tx([trigger('7', 'did:web:late')])] })
    // the node is at 4 on the first look, at 10 on the next: the indexer was busy with a slow fetch in between
    let looks = 0
    class Moving extends MemorySource {
      async latestHeight(): Promise<number> {
        looks++
        return looks === 1 ? 4 : 10
      }
    }
    let applier: ReturnType<typeof makeApplier>
    applier = makeApplier(t, new Moving(doc, blocks), {
      registry: fxRegistry([resolverModule]),
      phase2: new ResolverRunner(t.db, noHooks),
      resolverWork: true,
      follow: true,
      sleep: async () => applier.stop(),
    })
    await applier.run()
    const rows = await t.db('resolver_work').where('kind', 'FETCH_DID').orderBy('id')
    expect(rows.map((r) => [r.height, r.payload.fetch])).toEqual([['6', true]])
  })

  test('a first sync commits once per batch although every block carries an event that only the stream records', async () => {
    const doc = genesisDoc('test-1', 1, T0 - 5n * SEC, {})
    const blocks = emptyBlocks(1, 60, T0).map((b, i) =>
      i % 2 === 0
        ? blk(b.height, b.timeNs, {
            txs: [tx([vev('update_corporation', { corporation_id: '1' }, 0, { module: 'co' })])],
          })
        : b
    )
    const result = await makeApplier(t, new MemorySource(doc, blocks), {
      registry: fxRegistry([resolverModule]),
      phase2: new ResolverRunner(t.db, noHooks),
      resolverWork: true,
    }).run()
    expect(result.status).toBe('done')
    expect(result.commits).toBeLessThan(10)
  })
})
