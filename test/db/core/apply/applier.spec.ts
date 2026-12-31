import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { Applier } from '../../../../src/core/apply/applier'
import { type DecodedBlock, defineModule, type Mode } from '../../../../src/core/types'
import { blk, emptyBlocks, genesisDoc, MemorySource, SEC, sdk, T0, tx, vev } from '../../../fixtures/core/apply/blocks'
import { control } from '../../../fixtures/modules_m1a/control'
import { NUMERIC } from '../../../fixtures/modules_m1a/fx_core'
import type { TestDb } from '../harness'
import { fxRegistry, items, makeApplier, openApplierDb, snapshot, state } from './helpers'

let t: TestDb

beforeEach(async () => {
  control.reset()
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

const G_TIME = T0 - 5n * SEC
const seeded = { fx: { numeric: [{ id: 1, name: 'one', amount: 5 }], single: 'v1' } }

describe('genesis seeding', () => {
  test('R148 R155 seeds before block initial_height and its GENESIS items come first', async () => {
    const source = new MemorySource(genesisDoc('test-1', 3, G_TIME, seeded), [
      blk(3, T0, { txs: [tx([vev('fx_create', { id: '2', name: 'two' })])] }),
    ])
    const result = await makeApplier(t, source).run()
    expect(result.error).toBeNull()
    expect(result.status).toBe('done')
    const all = await items(t.db)
    expect(all.map((i) => [i.id, i.origin, i.entity_type, i.entity_key, i.height])).toEqual([
      ['1', 'GENESIS', 'FX_NUMERIC', '1', '3'],
      ['2', 'GENESIS', 'FX_SINGLETON', 'fx', '3'],
      ['3', 'TX', 'FX_NUMERIC', '2', '3'],
    ])
    expect(all[0]).toMatchObject({ previous: {}, event_type: null, time_ns: G_TIME.toString() })
    expect(all[0].changes).toEqual({ name: 'one', amount: '5' })
    const v = await t.db('fx_numeric_v').where('entry_id', 1).first()
    expect(v.valid_from).toBe('3')
  })

  test('R8 R150 R167 first segment: kind, vpr_id from the chain id, history_complete', async () => {
    const source = new MemorySource(genesisDoc('test-1', 1, G_TIME, seeded), emptyBlocks(1, 3, T0))
    await makeApplier(t, source).run()
    const segs = await t.db('segments')
    expect(segs).toHaveLength(1)
    expect(segs[0]).toMatchObject({
      seq: 1,
      chain_id: 'test-1',
      kind: 'FIRST',
      initial_height: '1',
      last_height: null,
      vpr_id: 'test',
    })
    expect(await state(t.db)).toMatchObject({
      vpr_id: 'test',
      history_complete: true,
      processed_height: '3',
      chain_applied_height: '3',
    })
  })

  test('R161 a first sync from an exported genesis reports history_complete false', async () => {
    const exported = {
      fx: { single: 'x' },
      td: { network_gas_price_native: '0.25' },
      gf: { network_governance: { vpr_id: 'vpr-a' } },
    }
    const source = new MemorySource(genesisDoc('test-2', 10, G_TIME, exported), emptyBlocks(10, 2, T0, 'test-2'))
    await makeApplier(t, source).run()
    expect(await t.db('segments').first()).toMatchObject({ kind: 'EXPORTED', vpr_id: 'vpr-a' })
    expect(await state(t.db)).toMatchObject({ history_complete: false, vpr_id: 'vpr-a' })
  })

  test('a second start with the same genesis continues from processed_height + 1', async () => {
    const blocks = emptyBlocks(1, 6, T0)
    await makeApplier(t, new MemorySource(genesisDoc('test-1', 1, G_TIME, seeded), blocks.slice(0, 3))).run()
    const result = await makeApplier(t, new MemorySource(genesisDoc('test-1', 1, G_TIME, seeded), blocks)).run()
    expect(result.blocks).toBe(3)
    expect(await t.db('segments')).toHaveLength(1)
    expect((await items(t.db)).filter((i) => i.origin === 'GENESIS')).toHaveLength(2)
    expect(await state(t.db)).toMatchObject({ processed_height: '6' })
  })
})

describe('dispatch', () => {
  const doc = genesisDoc('test-1', 1, G_TIME)

  test('R26 R39 batches run in the order the splitter returns and ids follow', async () => {
    const begin = vev('fx_log', {}, null, { mode: 'BeginBlock' })
    const end = vev('fx_log', {}, null, { mode: 'EndBlock' })
    const block = blk(1, T0, {
      beginBlock: [begin],
      txs: [
        tx([
          vev('fx_ante', {}, null),
          vev('fx_create', { id: '1', name: 'a' }, 0),
          vev('fx_create', { id: '2', name: 'b' }, 1),
        ]),
        tx([vev('fx_create', { id: '3', name: 'c' }, 0)]),
      ],
      endBlock: [end],
    })
    await makeApplier(t, new MemorySource(doc, [block])).run()
    expect(control.order).toEqual([
      '1:END_BLOCK:blk:fx_log',
      '1:TX:ante:fx_ante',
      '1:TX:0:fx_create',
      '1:TX:1:fx_create',
      '1:TX:0:fx_create',
      '1:END_BLOCK:blk:fx_log',
    ])
    const all = await items(t.db)
    expect(all.map((i) => i.id)).toEqual(['1', '2', '3'])
    expect(all.map((i) => i.entity_key)).toEqual(['1', '2', '3'])
  })

  test('R42 R43 A17 a failed tx reaches handlers with its ante batch only', async () => {
    const failed = tx([vev('fx_ante', {}, null), vev('fx_create', { id: '9', name: 'x' }, 0)], { code: 5 })
    await makeApplier(t, new MemorySource(doc, [blk(1, T0, { txs: [failed] })])).run()
    expect(control.order).toEqual(['1:TX:ante:fx_ante'])
    expect(await t.db('fx_numeric_v')).toHaveLength(0)
    const row = await t.db('txs').first()
    expect(row).toMatchObject({ code: 5, height: '1', idx: 0 })
  })

  test('A12 an unknown VPR event fails the block and the blocks of its run before it are committed', async () => {
    const blocks = [
      blk(1, T0, { txs: [tx([vev('fx_create', { id: '1', name: 'a' })])] }),
      blk(2, T0 + SEC, { txs: [tx([vev('fx_nope')])] }),
    ]
    const result = await makeApplier(t, new MemorySource(doc, blocks)).run()
    expect(result.status).toBe('stopped')
    expect(result.error?.message).toBe('block 2: unknown event vs/fx_nope')
    expect(result.error?.service).toBe('apply')
    expect(await t.db('activity_items')).toHaveLength(1)
    expect(await t.db('blocks')).toHaveLength(1)
    expect(await t.db('segments')).toHaveLength(1)
    expect(await state(t.db)).toMatchObject({
      processed_height: '1',
      is_crawling: false,
      is_running: true,
      stopped_reason: 'fail-stop',
    })
    expect((await state(t.db)).last_error).toMatchObject({
      message: 'block 2: unknown event vs/fx_nope',
      service: 'apply',
    })
  })

  test('A12 unknown SDK events are skipped and counted, a listed skip is counted apart', async () => {
    const block = blk(1, T0, {
      txs: [tx([sdk('transfer'), sdk('transfer'), vev('fx_skip'), sdk('tx', null)])],
      endBlock: [sdk('coin_spent', null)],
    })
    const result = await makeApplier(t, new MemorySource(doc, [block])).run()
    expect(result.status).toBe('done')
    const rows = await t.db('event_skips').orderBy(['event_module', 'event_type'])
    expect(rows.map((r) => [r.event_module, r.event_type, r.kind, r.count, r.first_height])).toEqual([
      ['bank', 'coin_spent', 'OTHER', '1', '1'],
      ['bank', 'transfer', 'OTHER', '2', '1'],
      ['sdk', 'tx', 'OTHER', '1', '1'],
      ['vs', 'fx_skip', 'LISTED', '1', '1'],
    ])
  })

  test('the message event of a VPR module is not an event of that module', async () => {
    const message = vev('message', { action: '/x' }, 0, { module: 'co' })
    await makeApplier(t, new MemorySource(doc, [blk(1, T0, { txs: [tx([message])] })])).run()
    expect((await t.db('event_skips').first()).event_module).toBe('sdk')
  })

  test('R38 a proposal run whose messages are unknown fails the block with a clear error', async () => {
    const exec = {
      type: 'cosmos.group.v1.EventExec',
      attrs: { proposal_id: '"7"', result: '"PROPOSAL_EXECUTOR_RESULT_SUCCESS"' },
      msgIndex: 0,
      mode: null,
      module: null,
      seq: 0,
    }
    const msg = { typeUrl: '/cosmos.group.v1.MsgExec', value: { proposal_id: '7', executor: 'x' }, inner: null }
    const block = blk(1, T0, { txs: [tx([exec], {}, [msg])] })
    const result = await makeApplier(t, new MemorySource(doc, [block])).run()
    expect(result.status).toBe('stopped')
    expect(result.error?.message).toContain('proposal 7 ran in block 1 but its messages are not known')
  })
})

describe('PreBlock and BeginBlock events', () => {
  const doc = genesisDoc('test-1', 1, G_TIME)
  const seen: Record<string, unknown>[] = []

  // handlers for the three kinds of VPR event the buckets can hold
  const buckets = defineModule({
    name: 'fx_buckets',
    entities: [],
    skips: ['vs/fx_listed'],
    seedAfter: [],
    ticks: [],
    handlers: {
      async 'vs/fx_seen'(ctx) {
        const { batch } = ctx
        seen.push({
          at: `${ctx.block.height}:${ctx.event.attrs.name}`,
          origin: batch.origin,
          txIndex: batch.txIndex,
          txHash: batch.txHash,
          msgIndex: batch.msgIndex,
          ante: batch.ante,
          failed: batch.failed,
          proposalId: batch.proposalId,
          signer: batch.signer,
          msg: batch.msg,
        })
        const key = ctx.event.attrs.id
        const id = await ctx.store.newEntry(ctx.trx, NUMERIC, key)
        await ctx.items.emit(ctx, NUMERIC, id, key, { name: ctx.event.attrs.name })
        await ctx.store.write(ctx.trx, NUMERIC, id, ctx.block.height, { name: ctx.event.attrs.name })
      },
    },
  })
  const run = (blocks: DecodedBlock[]) =>
    makeApplier(t, new MemorySource(doc, blocks), { registry: fxRegistry([buckets]) }).run()
  const named = (id: string, name: string, mode: Mode | null) => vev('fx_seen', { id, name }, null, { mode })

  beforeEach(() => {
    seen.length = 0
  })

  test('U3 A1 a registered handler runs for a PreBlock and a BeginBlock event, in that order, before the transactions', async () => {
    const block = blk(1, T0, {
      preBlock: [named('1', 'pre', null)],
      beginBlock: [named('2', 'begin', 'BeginBlock')],
      txs: [tx([vev('fx_seen', { id: '3', name: 'tx' })])],
      endBlock: [named('4', 'end', 'EndBlock')],
    })
    const result = await run([block])
    expect(result.status).toBe('done')
    expect(seen.map((x) => [x.at, x.origin, x.txIndex, x.msgIndex, x.ante, x.failed])).toEqual([
      ['1:pre', 'END_BLOCK', null, null, false, false],
      ['1:begin', 'END_BLOCK', null, null, false, false],
      ['1:tx', 'TX', 0, 0, false, false],
      ['1:end', 'END_BLOCK', null, null, false, false],
    ])
    for (const x of seen.filter((s) => s.origin === 'END_BLOCK'))
      expect(x).toMatchObject({ txHash: null, proposalId: null, signer: null, msg: null })
    const all = await items(t.db)
    expect(all.map((i) => [Number(i.id), i.origin, i.entity_key, i.tx_hash === null, i.msg_index])).toEqual([
      [1, 'END_BLOCK', '1', true, null],
      [2, 'END_BLOCK', '2', true, null],
      [3, 'TX', '3', false, 0],
      [4, 'END_BLOCK', '4', true, null],
    ])
  })

  test('U3 a PreBlock event alone, in a block with no transaction, is handled once with origin END_BLOCK', async () => {
    await run([blk(1, T0, { preBlock: [named('1', 'pre', null)] })])
    expect(seen).toHaveLength(1)
    expect(seen[0]).toMatchObject({ origin: 'END_BLOCK', txIndex: null })
  })

  test('A1 A12 a listed VPR event of either bucket is skipped and counted, an event of another module is counted apart', async () => {
    const block = blk(1, T0, {
      preBlock: [vev('fx_listed', {}, null, { mode: null }), sdk('some_pre_event', null)],
      beginBlock: [vev('fx_listed', {}, null, { mode: 'BeginBlock' }), sdk('some_begin_event', null)],
    })
    const result = await run([block])
    expect(result.status).toBe('done')
    expect(seen).toEqual([])
    const rows = await t.db('event_skips').orderBy(['event_module', 'event_type'])
    expect(rows.map((r) => [r.event_module, r.event_type, r.kind, r.count])).toEqual([
      ['sdk', 'some_begin_event', 'OTHER', '1'],
      ['sdk', 'some_pre_event', 'OTHER', '1'],
      ['vs', 'fx_listed', 'LISTED', '2'],
    ])
    expect(await items(t.db)).toEqual([])
  })

  test.each([
    ['PreBlock', { preBlock: [vev('fx_unknown', {}, null, { mode: null })] }],
    ['BeginBlock', { beginBlock: [vev('fx_unknown', {}, null, { mode: 'BeginBlock' })] }],
  ])('A12 an unknown VPR event of the %s bucket fails the block and commits the blocks of the run before it', async (_name, over) => {
    const blocks = [
      blk(1, T0, { txs: [tx([vev('fx_seen', { id: '1', name: 'ok' })])] }),
      blk(2, T0 + SEC, over as Partial<DecodedBlock>),
    ]
    const result = await run(blocks)
    expect(result.status).toBe('stopped')
    expect(result.error?.message).toBe('block 2: unknown event vs/fx_unknown')
    expect(await t.db('blocks')).toHaveLength(1)
    expect(await items(t.db)).toHaveLength(1)
    expect(await state(t.db)).toMatchObject({ processed_height: '1', stopped_reason: 'fail-stop' })
  })
})

describe('commits', () => {
  const doc = genesisDoc('test-1', 1, G_TIME)

  test('N blocks per commit', async () => {
    const result = await makeApplier(t, new MemorySource(doc, emptyBlocks(1, 10, T0)), { commitBlocks: 3 }).run()
    expect(result.commits).toBe(4)
    expect(await t.db('blocks')).toHaveLength(10)
  })

  test('M ms: a slow source commits what it has while it waits', async () => {
    const source = new MemorySource(doc, emptyBlocks(1, 3, T0), { delayMs: 120 })
    const result = await makeApplier(t, source, { commitMs: 40, prefetch: { windowSize: 1, concurrency: 1 } }).run()
    expect(result.commits).toBe(3)
  })

  test('D5 a block with resolver work commits early and phase 2 runs after phase 1', async () => {
    const seen: Record<string, unknown>[] = []
    const blocks = emptyBlocks(1, 6, T0)
    blocks[2] = blk(3, T0 + 2n * SEC, { txs: [tx([vev('fx_work', { id: '1' })])] })
    const result = await makeApplier(t, new MemorySource(doc, blocks), {
      commitBlocks: 100,
      phase2: {
        prepare: async () => undefined,
        commit: async (trx, height) => {
          seen.push({ height, ...(await trx('indexer_state').where('id', 1).first()) })
        },
      },
    }).run()
    expect(result.commits).toBe(2)
    expect(seen).toHaveLength(1)
    expect(seen[0]).toMatchObject({ height: 3, chain_applied_height: '3', processed_height: '0' })
    expect(await state(t.db)).toMatchObject({ chain_applied_height: '6', processed_height: '6' })
  })

  test('a crash between phase 1 and phase 2 is finished at the next start', async () => {
    const blocks = emptyBlocks(1, 4, T0)
    blocks[1] = blk(2, T0 + SEC, { txs: [tx([vev('fx_work', { id: '1' })])] })
    const phases: number[] = []
    const first = await makeApplier(t, new MemorySource(doc, blocks), {
      phase2: {
        prepare: async () => undefined,
        commit: async () => {
          throw new Error('phase 2 died')
        },
      },
    }).run()
    expect(first.status).toBe('stopped')
    expect(await state(t.db)).toMatchObject({ chain_applied_height: '2', processed_height: '0' })
    const second = await makeApplier(t, new MemorySource(doc, blocks), {
      phase2: { prepare: async () => undefined, commit: async (_trx, height) => void phases.push(height) },
    }).run()
    expect(second.status).toBe('done')
    expect(phases).toEqual([2])
    expect(await state(t.db)).toMatchObject({ chain_applied_height: '4', processed_height: '4' })
  })

  test('R6 processed_at_ns comes from the injected clock and is set with processed_height', async () => {
    await makeApplier(t, new MemorySource(doc, emptyBlocks(1, 2, T0)), { now: () => 1_700_000_000_123 }).run()
    expect(await state(t.db)).toMatchObject({
      processed_at_ns: '1700000000123000000',
      processed_time_ns: (T0 + SEC).toString(),
    })
  })

  test('the heartbeat is written with the start and with each commit, from the injected clock', async () => {
    let now = 1_700_000_000_000
    const seen: string[] = []
    t.db.on('query', (q: { sql: string; bindings?: unknown[] }) => {
      if (/heartbeat_at_ns/.test(q.sql)) seen.push(String(q.bindings?.[0]))
    })
    await makeApplier(t, new MemorySource(doc, emptyBlocks(1, 4, T0)), {
      commitBlocks: 2,
      now: () => (now += 1000),
    }).run()
    expect(seen.length).toBeGreaterThanOrEqual(3)
    expect((await state(t.db)).heartbeat_at_ns).toMatch(/^17000000\d{2}000000000$/)
  })

  test('the heartbeat keeps beating at the tip and while the applier waits for the node', async () => {
    const beats = async (applier: Applier, runFor: number): Promise<bigint[]> => {
      const done = applier.run()
      const values: bigint[] = []
      const until = Date.now() + runFor
      while (Date.now() < until) {
        await new Promise((r) => setTimeout(r, 15))
        values.push(BigInt(String((await state(t.db)).heartbeat_at_ns)))
      }
      applier.stop()
      await done
      return values
    }
    const distinct = (values: bigint[]) => new Set(values).size

    const tip = await beats(
      makeApplier(t, new MemorySource(doc, emptyBlocks(1, 2, T0)), {
        follow: true,
        blockIntervalMs: 20,
        sleep: (ms) => new Promise((r) => setTimeout(r, ms)),
        now: Date.now,
      }),
      400
    )
    expect(distinct(tip)).toBeGreaterThanOrEqual(5)

    // the node does not answer: the backoff sleep of 10 s does not stop the beat
    const source = new MemorySource(doc, emptyBlocks(1, 2, T0))
    source.latestHeight = async () => {
      throw Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' })
    }
    let wake: () => void = () => undefined
    const backoff = new Promise<void>((resolve) => {
      wake = resolve
    })
    const applier = makeApplier(t, source, { blockIntervalMs: 20, sleep: () => backoff, now: Date.now })
    const stop = applier.stop.bind(applier)
    applier.stop = () => {
      stop()
      wake()
    }
    const down = await beats(applier, 400)
    expect(distinct(down)).toBeGreaterThanOrEqual(5)
    expect(await state(t.db)).toMatchObject({
      is_crawling: false,
      node_latest_height: null,
      stopped_reason: 'shutdown',
    })
  })

  test('the latest height the node reported is stored with the heartbeat, and cleared when the node cannot be read', async () => {
    const reachable = new MemorySource(doc, emptyBlocks(1, 4, T0))
    await makeApplier(t, reachable, { now: () => 1_700_000_000_000 }).run()
    expect(await state(t.db)).toMatchObject({ node_latest_height: '4', heartbeat_at_ns: '1700000000000000000' })

    const down = new MemorySource(doc, emptyBlocks(1, 4, T0))
    down.latestHeight = async () => {
      throw Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' })
    }
    let waiting: Record<string, unknown> = {}
    const applier = makeApplier(t, down, {
      sleep: async () => {
        waiting = await state(t.db)
        applier.stop()
      },
    })
    await applier.run()
    expect(waiting).toMatchObject({ node_latest_height: null, stopped_reason: 'waiting for the node' })
  })

  test('the stored node height rises during a long sync pass, and the tip reads stay one per interval', async () => {
    let reads = 0
    const slow = new MemorySource(doc, emptyBlocks(1, 60, T0), { delayMs: 15 })
    slow.latestHeight = async () => (++reads === 1 ? 60 : 1000 + reads)
    const applier = makeApplier(t, slow, { blockIntervalMs: 20, now: Date.now })
    const done = applier.run()
    let stored = 0
    const until = Date.now() + 5000
    while (Date.now() < until && stored <= 1000) {
      await new Promise((r) => setTimeout(r, 10))
      stored = Number((await state(t.db)).node_latest_height)
    }
    const processed = Number((await state(t.db)).processed_height)
    applier.stop()
    await done
    expect(stored).toBeGreaterThan(1000)
    expect(processed).toBeLessThan(60)

    const tipDb = await openApplierDb()
    try {
      let tipReads = 0
      const source = new MemorySource(doc, emptyBlocks(1, 2, T0))
      source.latestHeight = async () => {
        tipReads++
        return 2
      }
      const tip = makeApplier(tipDb, source, {
        follow: true,
        blockIntervalMs: 20,
        sleep: (ms) => new Promise((r) => setTimeout(r, ms)),
        now: Date.now,
      })
      const running = tip.run()
      await new Promise((r) => setTimeout(r, 400))
      tip.stop()
      await running
      expect(tipReads).toBeLessThanOrEqual(22)
    } finally {
      await tipDb.close()
    }
  })

  test('empty blocks cost no statement beyond the buffered rows', async () => {
    const count = async (n: number): Promise<number> => {
      const local = await openApplierDb()
      let statements = 0
      local.db.on('query', () => void statements++)
      await makeApplier(local, new MemorySource(doc, emptyBlocks(1, n, T0)), { commitBlocks: 1000 }).run()
      await local.close()
      return statements
    }
    expect(await count(300)).toBe(await count(20))
  })
})

describe('crash and resume', () => {
  const doc = genesisDoc('test-1', 1, G_TIME, seeded)
  const script = (): ReturnType<typeof emptyBlocks> => {
    const blocks = emptyBlocks(1, 12, T0)
    blocks[1] = blk(2, T0 + SEC, {
      txs: [tx([vev('fx_create', { id: '2', name: 'two' }), vev('fx_metric', { delta: '3' })])],
    })
    blocks[4] = blk(5, T0 + 4n * SEC, {
      txs: [
        tx([vev('fx_rename', { id: '1', name: 'uno' }), vev('fx_grant', { corp: '1', delegate: 'a', limit: '5' }, 1)]),
      ],
    })
    blocks[6] = blk(7, T0 + 6n * SEC, { txs: [tx([vev('fx_boom')]), tx([vev('fx_delete', { id: '2' })])] })
    blocks[8] = blk(9, T0 + 8n * SEC, { txs: [tx([vev('fx_grant', { corp: '1', delegate: 'a', limit: '6' })])] })
    blocks[9] = blk(10, T0 + 9n * SEC, {
      txs: [tx([vev('fx_timed', { id: '5', until: (T0 + 11n * SEC).toString() })])],
    })
    return blocks
  }

  test('a handler failing at block k leaves nothing of its batch, and resume equals a clean run', async () => {
    control.failAt.add(7)
    const first = await makeApplier(t, new MemorySource(doc, script()), { commitBlocks: 5 }).run()
    expect(first.status).toBe('stopped')
    expect(await state(t.db)).toMatchObject({ processed_height: '6' })
    expect(await t.db('blocks')).toHaveLength(6)
    expect(Math.max(...(await items(t.db)).map((i) => Number(i.height)))).toBeLessThanOrEqual(6)

    control.failAt.clear()
    const second = await makeApplier(t, new MemorySource(doc, script()), { commitBlocks: 5 }).run()
    expect(second.status).toBe('done')

    const clean = await openApplierDb()
    try {
      await makeApplier(clean, new MemorySource(doc, script()), { commitBlocks: 5 }).run()
      expect(await snapshot(t.db)).toEqual(await snapshot(clean.db))
    } finally {
      await clean.close()
    }
  })

  test('a rolled back run is retried in the same process and ends equal to a clean run (writers are reset)', async () => {
    control.transientAt.add(7)
    const waits: number[] = []
    const result = await makeApplier(t, new MemorySource(doc, script()), {
      commitBlocks: 100,
      sleep: async (ms) => void waits.push(ms),
    }).run()
    expect(result.status).toBe('done')
    expect(waits).toEqual([10000])
    const clean = await openApplierDb()
    try {
      await makeApplier(clean, new MemorySource(doc, script()), { commitBlocks: 100 }).run()
      expect(await snapshot(t.db)).toEqual(await snapshot(clean.db))
    } finally {
      await clean.close()
    }
  })

  test('determinism: two runs and different commit sizes give identical tables, ids included', async () => {
    await makeApplier(t, new MemorySource(doc, script()), { commitBlocks: 1 }).run()
    const other = await openApplierDb()
    try {
      await makeApplier(other, new MemorySource(doc, script()), { commitBlocks: 500 }).run()
      const a = await snapshot(t.db)
      expect(a).toEqual(await snapshot(other.db))
      expect(a.activity_items.length).toBeGreaterThan(8)
    } finally {
      await other.close()
    }
  })
})
