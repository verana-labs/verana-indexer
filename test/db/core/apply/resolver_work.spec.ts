import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import knexFactory from 'knex'
import { defineModule, type EntityDef } from '../../../../src/core/types'
import { type FetchWave, noHooks, type ResolverHooks, ResolverRunner } from '../../../../src/resolver/runner'
import { recordEnvelopes } from '../../../../src/resolver/stream'
import type { EcsEntry } from '../../../../src/resolver/whitelist'
import { blk, emptyBlocks, genesisDoc, MemorySource, SEC, T0, tx, vev } from '../../../fixtures/core/apply/blocks'
import { control } from '../../../fixtures/modules_m1a/control'
import { NUMERIC } from '../../../fixtures/modules_m1a/fx_core'
import type { TestDb } from '../harness'
import { fxRegistry, makeApplier, openApplierDb, state } from './helpers'

interface Conn {
  query(sql: string, done: (error: Error | null) => void): void
}

let t: TestDb

beforeEach(async () => {
  control.reset()
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

// events of the resolver trigger table, each writing one item
const resolverModule = defineModule({
  name: 'rz',
  entities: [],
  seedAfter: ['fx_core'],
  skips: [],
  ticks: [],
  handlers: Object.fromEntries(
    ['ac/trigger_resolver', 'vs/register_verifiable_service', 'co/update_corporation', 'co/rename'].map((key) => [
      key,
      async (ctx: Parameters<NonNullable<ReturnType<typeof defineModule>['handlers'][string]>>[0]) => {
        const id = await ctx.store.newEntry(ctx.trx, NUMERIC as EntityDef, String(100 + ctx.block.height))
        await ctx.items.emit(ctx, NUMERIC, id, String(100 + ctx.block.height), { name: 'n' })
        await ctx.store.write(ctx.trx, NUMERIC, id, ctx.block.height, { name: 'n' })
      },
    ])
  ),
})

const trigger = (vsId: string, vid: string) => vev('trigger_resolver', { vs_id: vsId, vid }, 0, { module: 'ac' })

const G_TIME = T0 - 5n * SEC
const doc = genesisDoc('test-1', 1, G_TIME, {})

function chain(): ReturnType<typeof emptyBlocks> {
  const blocks = emptyBlocks(1, 6, T0)
  blocks[1] = blk(2, T0 + SEC, { txs: [tx([trigger('7', 'did:web:early')])] })
  blocks[4] = blk(5, T0 + 4n * SEC, { txs: [tx([trigger('7', 'did:web:late')])] })
  return blocks
}

const work = (db: TestDb['db']) => db('resolver_work').orderBy('id')

describe('resolver work in the applier', () => {
  test('without the option a block with trigger events has no work', async () => {
    const result = await makeApplier(t, new MemorySource(doc, chain()), {
      registry: fxRegistry([resolverModule]),
    }).run()
    expect(result).toMatchObject({ error: null })
    expect(result.commits).toBe(1)
    expect(await work(t.db)).toEqual([])
  })

  test('a replay writes done rows with fetch false, the tip commits phase 2 after phase 1', async () => {
    const seen: Record<string, unknown>[] = []
    const streamed: number[] = []
    const hooks: ResolverHooks = {
      ...noHooks,
      async stream(_trx, height) {
        streamed.push(height)
      },
      async fetchWave(db, ctx) {
        // outside any transaction: phase 1 is committed, processed_height has not moved
        const pool = (db.client as unknown as { pool: { numUsed(): number } }).pool
        seen.push({ at: 'prepare', height: ctx.height, used: pool.numUsed(), rows: ctx.work.map((w) => w.kind) })
        return { fetchedDids: 0 }
      },
    }
    const result = await makeApplier(t, new MemorySource(doc, chain()), {
      registry: fxRegistry([resolverModule]),
      phase2: new ResolverRunner(t.db, hooks),
      resolverWork: true,
      blockIntervalMs: 60_000,
    }).run()
    expect(result.status).toBe('done')
    expect(seen).toEqual([{ at: 'prepare', height: 5, used: 0, rows: ['BOOTSTRAP', 'FETCH_DID', 'REEVALUATE_ENTRY'] }])
    expect(streamed).toEqual([2])
    const rows = await work(t.db)
    expect(rows.map((r) => [r.height, r.kind, r.done, r.done_height])).toEqual([
      ['2', 'FETCH_DID', true, '2'],
      ['2', 'REEVALUATE_ENTRY', true, '2'],
      ['2', 'RECORD_STREAM', true, '2'],
      ['5', 'BOOTSTRAP', true, '5'],
      ['5', 'FETCH_DID', true, '5'],
      ['5', 'REEVALUATE_ENTRY', true, '5'],
    ])
    expect(rows.map((r) => r.payload.fetch)).toEqual([false, false, false, true, true, true])
    expect(await state(t.db)).toMatchObject({ chain_applied_height: '6', processed_height: '6' })
  })

  test('phase 2 can take long: no limit of idle time ends its transactions, and the heartbeat goes on', async () => {
    const limit = 'SET idle_in_transaction_session_timeout = 100'
    const db = knexFactory({
      ...t.db.client.config,
      pool: {
        min: 0,
        max: 4,
        afterCreate: (conn: Conn, done: (error: Error | null, conn: Conn) => void) =>
          conn.query(limit, (error) => done(error, conn)),
      },
    })
    const seen: string[] = []
    const work = async (at: string) => {
      seen.push(at)
      await new Promise((resolve) => setTimeout(resolve, 300))
      await t.db('indexer_state').where('id', 1).update({ heartbeat_at_ns: '1' }).timeout(2000, { cancel: true })
    }
    const hooks: ResolverHooks = {
      ...noHooks,
      stream: (_trx, height) => work(`stream ${height}`),
      envelopes: (_trx, ctx) => work(`envelopes ${ctx.height}`),
    }
    try {
      const result = await makeApplier({ ...t, db }, new MemorySource(doc, chain()), {
        registry: fxRegistry([resolverModule]),
        phase2: new ResolverRunner(db, hooks),
        resolverWork: true,
        blockIntervalMs: 60_000,
        // the first commit writes the state row of the new chain
        commitBlocks: 1,
      }).run()
      expect(result).toMatchObject({ status: 'done', error: null })
      expect(seen).toEqual(['stream 2', 'envelopes 5'])
    } finally {
      await db.destroy()
    }
  })

  test('a first genesis with seeded entities is a stream source of its block, a replay records it as a done row', async () => {
    const streamed: number[] = []
    const seeded = genesisDoc('test-1', 1, G_TIME, {
      fx: { numeric: [{ id: 1, name: 'one', amount: 1 }], timed: [], single: 'v1' },
    })
    const result = await makeApplier(t, new MemorySource(seeded, emptyBlocks(1, 4, T0)), {
      registry: fxRegistry([resolverModule]),
      phase2: new ResolverRunner(t.db, {
        ...noHooks,
        async stream(_trx, height) {
          streamed.push(height)
        },
      }),
      resolverWork: true,
      blockIntervalMs: 60_000,
    }).run()
    expect(result.status).toBe('done')
    expect(streamed).toEqual([1])
    expect((await work(t.db)).map((r) => [r.height, r.kind, r.done])).toEqual([
      ['1', 'RECORD_STREAM', true],
      ['3', 'BOOTSTRAP', true],
    ])
  })

  test('the bootstrap row is written once per start, at the first block at the tip', async () => {
    const blocks = emptyBlocks(1, 4, T0)
    const applier = makeApplier(t, new MemorySource(doc, blocks), {
      registry: fxRegistry([resolverModule]),
      phase2: new ResolverRunner(t.db, noHooks),
      resolverWork: true,
    })
    await applier.run()
    expect((await work(t.db)).map((r) => [r.kind, r.height])).toEqual([['BOOTSTRAP', '3']])
  })

  test('material_from_height is the bootstrap block after blocks indexed without material, null from the first block', async () => {
    const fetched: ResolverHooks<FetchWave> = { ...noHooks, fetchWave: async () => ({ fetchedDids: 1 }) }
    await makeApplier(t, new MemorySource(doc, emptyBlocks(1, 5, T0)), {
      registry: fxRegistry([resolverModule]),
      phase2: new ResolverRunner(t.db, fetched),
      resolverWork: true,
    }).run()
    expect(await state(t.db)).toMatchObject({ material_from_height: '4' })
  })

  test('material_from_height stays null when the indexer starts at the tip', async () => {
    const fetched: ResolverHooks<FetchWave> = { ...noHooks, fetchWave: async () => ({ fetchedDids: 1 }) }
    await makeApplier(t, new MemorySource(doc, emptyBlocks(1, 2, T0)), {
      registry: fxRegistry([resolverModule]),
      phase2: new ResolverRunner(t.db, fetched),
      resolverWork: true,
    }).run()
    expect(await state(t.db)).toMatchObject({ material_from_height: null })
  })

  test('a bootstrap that fetches nothing sets material_from_height after blocks indexed before it, not at the first block', async () => {
    const none: ResolverHooks<FetchWave> = { ...noHooks, fetchWave: async () => ({ fetchedDids: 0 }) }
    await makeApplier(t, new MemorySource(doc, emptyBlocks(1, 5, T0)), {
      registry: fxRegistry([resolverModule]),
      phase2: new ResolverRunner(t.db, none),
      resolverWork: true,
    }).run()
    expect(await state(t.db)).toMatchObject({ material_from_height: '4' })
  })

  test('a bootstrap at the first block of a caught-up start leaves material_from_height null', async () => {
    const none: ResolverHooks<FetchWave> = { ...noHooks, fetchWave: async () => ({ fetchedDids: 0 }) }
    await makeApplier(t, new MemorySource(doc, emptyBlocks(1, 4, T0)), {
      registry: fxRegistry([resolverModule]),
      phase2: new ResolverRunner(t.db, none),
      resolverWork: true,
    }).run()
    await t.db('indexer_state').update({ material_from_height: null })
    await makeApplier(t, new MemorySource(doc, emptyBlocks(1, 6, T0)), {
      registry: fxRegistry([resolverModule]),
      phase2: new ResolverRunner(t.db, none),
      resolverWork: true,
    }).run()
    expect(await state(t.db)).toMatchObject({ material_from_height: null })
  })

  test('a crash between prepare and commit of the bootstrap block leaves one bootstrap row after the restart', async () => {
    const dying: ResolverHooks = {
      ...noHooks,
      async fetchWave(_db, ctx) {
        if (ctx.work.some((w) => w.kind === 'BOOTSTRAP')) throw new Error('wave died')
        return { fetchedDids: 0 }
      },
    }
    const first = await makeApplier(t, new MemorySource(doc, emptyBlocks(1, 3, T0)), {
      registry: fxRegistry([resolverModule]),
      phase2: new ResolverRunner(t.db, dying),
      resolverWork: true,
    }).run()
    expect(first.status).toBe('stopped')
    expect(await state(t.db)).toMatchObject({ chain_applied_height: '2', processed_height: '0' })
    const second = await makeApplier(t, new MemorySource(doc, emptyBlocks(1, 6, T0)), {
      registry: fxRegistry([resolverModule]),
      phase2: new ResolverRunner(t.db, noHooks),
      resolverWork: true,
    }).run()
    expect(second.status).toBe('done')
    expect((await work(t.db)).map((r) => [r.kind, r.height, r.done])).toEqual([['BOOTSTRAP', '2', true]])
  })

  test('the hooks run in the commit in the order of the pairs, then the envelopes, then the rows are done', async () => {
    const order: string[] = []
    const hooks: ResolverHooks = {
      ...noHooks,
      async targets() {
        return [
          { did: 'did:b', vsId: 2 },
          { did: 'did:z', vsId: 1 },
          { did: 'did:a', vsId: 1 },
        ]
      },
      async reevaluate(trx, ctx, target) {
        const open = await trx('resolver_work').where('done', false).count('id as n').first()
        order.push(`${ctx.height}:${target.vsId}:${target.did}:pending=${open?.n}`)
        return { target, changed: false }
      },
      async envelopes(_trx, _ctx, outcomes) {
        order.push(`envelopes:${outcomes.length}`)
      },
    }
    await makeApplier(t, new MemorySource(doc, chain()), {
      registry: fxRegistry([resolverModule]),
      phase2: new ResolverRunner(t.db, hooks),
      resolverWork: true,
    }).run()
    expect(order).toEqual(['5:1:did:a:pending=3', '5:1:did:z:pending=3', '5:2:did:b:pending=3', 'envelopes:3'])
  })

  test('a failed fetch wave leaves the block unprocessed and the next start finishes it', async () => {
    const hooks: ResolverHooks = {
      ...noHooks,
      async fetchWave(_db, ctx) {
        if (ctx.work.some((w) => w.payload.fetch)) throw new Error('wave died')
        return { fetchedDids: 0 }
      },
    }
    const first = await makeApplier(t, new MemorySource(doc, chain()), {
      registry: fxRegistry([resolverModule]),
      phase2: new ResolverRunner(t.db, hooks),
      resolverWork: true,
    }).run()
    expect(first.status).toBe('stopped')
    expect(await state(t.db)).toMatchObject({ chain_applied_height: '5', processed_height: '0' })
    const second = await makeApplier(t, new MemorySource(doc, chain()), {
      registry: fxRegistry([resolverModule]),
      phase2: new ResolverRunner(t.db, noHooks),
      resolverWork: true,
    }).run()
    expect(second.status).toBe('done')
    expect(await state(t.db)).toMatchObject({ chain_applied_height: '6', processed_height: '6' })
    expect((await work(t.db)).every((r) => r.done)).toBe(true)
  })
})

describe('the change stream rows', () => {
  const corporationEvent = (type: string) => vev(type, { corporation_id: '1' }, 0, { module: 'co' })

  async function run(types: [number, string][]) {
    const blocks = emptyBlocks(1, 6, T0)
    for (const [height, type] of types) {
      blocks[height - 1] = blk(height, T0 + BigInt(height - 1) * SEC, { txs: [tx([corporationEvent(type)])] })
    }
    const recorded: { height: number; kinds: string[] }[] = []
    const hooks: ResolverHooks = {
      ...noHooks,
      async envelopes(_trx, ctx) {
        recorded.push({ height: ctx.height, kinds: ctx.work.map((w) => w.kind) })
      },
      async stream(_trx, height) {
        recorded.push({ height, kinds: ['RECORD_STREAM'] })
      },
    }
    await makeApplier(t, new MemorySource(doc, blocks), {
      registry: fxRegistry([resolverModule]),
      phase2: new ResolverRunner(t.db, hooks),
      resolverWork: true,
      blockIntervalMs: 60_000,
    }).run()
    return recorded
  }

  test('a block whose only event is a source of a channel records its envelopes, in a replay and at the tip', async () => {
    const recorded = await run([
      [2, 'update_corporation'],
      [5, 'update_corporation'],
    ])
    expect(recorded).toEqual([
      { height: 2, kinds: ['RECORD_STREAM'] },
      { height: 5, kinds: ['BOOTSTRAP'] },
    ])
    expect((await work(t.db)).every((r) => r.done)).toBe(true)
  })

  test('at the tip a block with a source event and no other work is recorded by the commit of its batch', async () => {
    const recorded = await run([
      [4, 'rename'],
      [5, 'update_corporation'],
      [6, 'update_corporation'],
    ])
    expect(recorded).toEqual([
      { height: 5, kinds: ['BOOTSTRAP'] },
      { height: 6, kinds: ['RECORD_STREAM'] },
    ])
  })

  test('the batch commit records the envelopes of its stream blocks, one commit for the batch', async () => {
    const blocks = emptyBlocks(1, 8, T0)
    for (const h of [2, 3, 6]) {
      blocks[h - 1] = blk(h, T0 + BigInt(h - 1) * SEC, { txs: [tx([corporationEvent('update_corporation')])] })
    }
    const at: [string, number][] = []
    const hooks: ResolverHooks = {
      ...noHooks,
      async stream(_trx, height) {
        at.push(['stream', height])
      },
      async envelopes(_trx, ctx) {
        at.push(['work', ctx.height])
      },
    }
    const result = await makeApplier(t, new MemorySource(doc, blocks), {
      registry: fxRegistry([resolverModule]),
      phase2: new ResolverRunner(t.db, hooks),
      resolverWork: true,
      blockIntervalMs: 60_000,
    }).run()
    expect(result.status).toBe('done')
    // one batch up to the bootstrap block 7, which phase 2 finishes; block 8 is the second commit
    expect(at).toEqual([
      ['stream', 2],
      ['stream', 3],
      ['stream', 6],
      ['work', 7],
    ])
    expect(result.commits).toBe(2)
    expect((await work(t.db)).filter((r) => r.kind === 'RECORD_STREAM').every((r) => r.done)).toBe(true)
  })

  test('the envelopes of a block at the tip compare it with the block before', async () => {
    const version = (height: number, types: string[]) => ({
      entry_id: '2',
      id: '2',
      corporation_id: '2',
      vid: 'did:web:a.test',
      vs_account: '',
      msg_types: types,
      spend_limit: '[]',
      fee_spend_limit: '[]',
      created: '1',
      modified: String(height),
      valid_from: String(height),
      valid_to: null,
    })
    const services = defineModule({
      name: 'sv',
      entities: [],
      seedAfter: ['fx_core'],
      skips: [],
      ticks: [],
      handlers: {
        'vs/update_verifiable_service': async (ctx) => {
          const height = ctx.block.height
          // the recorder finds the events of a block by its items
          const id = await ctx.store.newEntry(ctx.trx, NUMERIC as EntityDef, '100')
          await ctx.items.emit(ctx, NUMERIC, id, '100', { name: 'n' })
          await ctx
            .trx('verifiable_service_v')
            .whereNull('valid_to')
            .update({ valid_to: String(height) })
          await ctx.trx('verifiable_service_v').insert(version(height, ['MSG_TYPE_CREATE_ECOSYSTEM']))
        },
      },
    })
    await t.db('verifiable_service_v').insert(version(1, []))
    await t.db('vid_history').insert({ vs_id: '2', vid: 'did:web:a.test', acquired_at: '1', acquired_height: '1' })
    const blocks = emptyBlocks(1, 6, T0)
    const update = vev('update_verifiable_service', { vs_id: '2' }, 0, { module: 'vs' })
    blocks[5] = blk(6, T0 + 5n * SEC, { txs: [tx([update])] })
    const hooks: ResolverHooks = {
      ...noHooks,
      async stream(trx, height) {
        await recordEnvelopes(trx, height, [])
      },
    }
    const result = await makeApplier(t, new MemorySource(doc, blocks), {
      registry: fxRegistry([services]),
      phase2: new ResolverRunner(t.db, hooks),
      resolverWork: true,
      blockIntervalMs: 60_000,
    }).run()
    expect(result).toMatchObject({ status: 'done', error: null })
    expect(await t.db('resolver_envelope').select('height', 'did')).toEqual([{ height: '6', did: 'did:web:a.test' }])
  })

  test('a block whose events are no source of a channel has no row', async () => {
    const recorded = await run([[2, 'rename']])
    expect(recorded.flatMap((r) => r.kinds)).not.toContain('RECORD_STREAM')
    expect((await work(t.db)).map((r) => r.kind)).not.toContain('RECORD_STREAM')
  })
})

describe('the ECS whitelist versions', () => {
  const listed = (...ids: string[]): EcsEntry[] => ids.map((id) => ({ id, listed: '2026-01-01T00:00:00Z' }))
  const run = (list: EcsEntry[], blocks = emptyBlocks(1, 3, T0)) =>
    makeApplier(t, new MemorySource(doc, blocks), { ecsWhitelist: list }).run()
  const versions = () => t.db('ecs_whitelist_version').orderBy('from_height')

  test('the first start opens a version at the first block it processes', async () => {
    await run(listed('2', '1'))
    expect((await versions()).map((v) => [v.from_height, v.ecosystem_ids])).toEqual([['1', ['1', '2']]])
    expect((await versions())[0].entries).toEqual(listed('1', '2'))
  })

  test('a restart with the same ids and times opens nothing; another time opens a version', async () => {
    await run(listed('1'))
    await makeApplier(t, new MemorySource(doc, emptyBlocks(1, 6, T0)), { ecsWhitelist: listed('1') }).run()
    await makeApplier(t, new MemorySource(doc, emptyBlocks(1, 9, T0)), {
      ecsWhitelist: [{ id: '1', listed: '2026-02-01T00:00:00Z' }],
    }).run()
    expect((await versions()).map((v) => [v.from_height, v.entries[0].listed])).toEqual([
      ['1', '2026-01-01T00:00:00Z'],
      ['7', '2026-02-01T00:00:00Z'],
    ])
  })

  test('the same list opens nothing, another one opens a version at the next block', async () => {
    await run(listed('1'))
    await makeApplier(t, new MemorySource(doc, emptyBlocks(1, 6, T0)), { ecsWhitelist: listed('1') }).run()
    await makeApplier(t, new MemorySource(doc, emptyBlocks(1, 9, T0)), { ecsWhitelist: [] }).run()
    expect((await versions()).map((v) => [v.from_height, v.ecosystem_ids])).toEqual([
      ['1', ['1']],
      ['7', []],
    ])
  })
})
