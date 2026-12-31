import { spawn } from 'node:child_process'
import path from 'node:path'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { createApiServer } from '../../../../src/api/server'
import type { BlockSource, RawBlock } from '../../../../src/core/fetch/source'
import { defineModule, type HandlerCtx } from '../../../../src/core/types'
import {
  blk,
  emptyBlocks,
  genesisDoc,
  MemorySource,
  rawOf,
  SEC,
  sdk,
  T0,
  tx,
  vev,
} from '../../../fixtures/core/apply/blocks'
import { control } from '../../../fixtures/modules_m1a/control'
import { testConfig } from '../../api/harness'
import type { TestDb } from '../harness'
import { fxRegistry, items, makeApplier, openApplierDb, snapshot, state } from './helpers'
import { killSource } from './kill_script'

// Attacks on the applier with synthetic blocks, the real applier and a real database

let t: TestDb

beforeEach(async () => {
  control.reset()
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

const G_TIME = T0 - 5n * SEC
const doc = genesisDoc('test-1', 1, G_TIME)
const FFFD = String.fromCodePoint(0xfffd)
const at = (n: number) => T0 + BigInt(n) * SEC

describe('strings the database cannot hold', () => {
  const lone = 'a\ud800b'
  const loneLow = 'c\udc00d'
  const nul = 'e\u0000f'
  const fine = [
    '\u{1F600} emoji',
    'مرحبا עברית',
    'é combining',
    '​‮ zero width and override',
    '日本語',
    'quo\'te "dq" \\ back',
  ]

  test('X5 a lone surrogate in an attribute, a key, a name or a message does not stop the node', async () => {
    const message = { typeUrl: '/verana.x.v1.MsgDo', value: { memo: lone, [loneLow]: [nul] }, inner: null }
    const block = blk(1, T0, {
      txs: [
        tx([vev('fx_create', { id: '1', name: lone, [`k${lone}`]: loneLow })], { codespace: lone, feePayer: loneLow }, [
          message,
        ]),
      ],
    })

    const result = await makeApplier(t, new MemorySource(doc, [block])).run()

    expect(result.error).toBeNull()
    expect(result.status).toBe('done')
    const [item] = await items(t.db)
    expect(item.attributes).toEqual({ id: '1', name: `a${FFFD}b`, [`ka${FFFD}b`]: `c${FFFD}d` })
    expect(item.message).toEqual({ memo: `a${FFFD}b`, [`c${FFFD}d`]: [`e${FFFD}f`] })
    expect(await t.db('txs').first()).toMatchObject({ codespace: `a${FFFD}b`, fee_payer: `c${FFFD}d` })
    expect((await t.db('fx_numeric_v').first()).name).toBe(`a${FFFD}b`)
  })

  test('X5 a lone surrogate or a NUL in an event type or module is counted as a skip, not a halt', async () => {
    const block = blk(1, T0, { endBlock: [sdk(`weird${lone}`, null), sdk(`nul${nul}`, null)] })
    const result = await makeApplier(t, new MemorySource(doc, [block])).run()
    expect(result.status).toBe('done')
    const rows = await t.db('event_skips').orderBy('event_type')
    expect(rows.map((r) => r.event_type)).toEqual([`nule${FFFD}f`, `weirda${FFFD}b`])
  })

  test('X5 a lone surrogate in the genesis state is seeded as a replacement character', async () => {
    const withGenesis = genesisDoc('test-1', 1, G_TIME, { fx: { single: lone, numeric: [{ id: 1, name: nul }] } })
    const result = await makeApplier(t, new MemorySource(withGenesis, emptyBlocks(1, 1, T0))).run()
    expect(result.status).toBe('done')
    const all = await items(t.db)
    expect(all.map((i) => i.changes)).toEqual([{ name: `e${FFFD}f`, amount: '0' }, { value: `a${FFFD}b` }])
  })

  test('X5 valid unicode in every string field is stored and read back unchanged', async () => {
    const events = fine.map((s, i) => vev('fx_create', { id: String(i + 1), name: s, [s]: s }))
    const block = blk(1, T0, {
      txs: [
        tx(events, { codespace: fine[0], feePayer: fine[1] }, [{ typeUrl: '/x.Msg', value: { s: fine }, inner: null }]),
      ],
    })
    await makeApplier(t, new MemorySource(doc, [block])).run()
    const all = await items(t.db)
    expect(all.map((i) => (i.attributes as Record<string, string>).name)).toEqual(fine)
    for (const [i, s] of fine.entries()) expect((all[i].attributes as Record<string, string>)[s]).toBe(s)
    expect(await t.db('txs').first()).toMatchObject({ codespace: fine[0], fee_payer: fine[1] })
  })
})

describe('sizes', () => {
  test('X5 an event attribute of 1 MB is stored whole in the item and in the entity', async () => {
    const big = 'x'.repeat(1024 * 1024)
    const block = blk(1, T0, { txs: [tx([vev('fx_create', { id: '1', name: big })])] })
    const result = await makeApplier(t, new MemorySource(doc, [block])).run()
    expect(result.status).toBe('done')
    const [item] = await items(t.db)
    expect((item.attributes as Record<string, string>).name).toHaveLength(big.length)
    expect((await t.db('fx_numeric_v').first()).name).toHaveLength(big.length)
  })

  test('X5 a block of 10 000 events with no handler work is applied at once, in order', async () => {
    const end = Array.from({ length: 10_000 }, () => vev('fx_log', { a: 'x'.repeat(100) }, null, { mode: 'EndBlock' }))
    const inTx = Array.from({ length: 10_000 }, () => vev('fx_log', { a: 'y' }, 0))
    const started = Date.now()
    const result = await makeApplier(t, new MemorySource(doc, [blk(1, T0, { endBlock: end, txs: [tx(inTx)] })])).run()
    expect(result.status).toBe('done')
    expect(Date.now() - started).toBeLessThan(5000)
    expect(control.order).toHaveLength(20_000)
    expect(control.order.slice(0, 10_000).every((o) => o === '1:TX:0:fx_log')).toBe(true)
  })

  test('X5 2 000 events that each write an item get consecutive ids in event order', async () => {
    const end = Array.from({ length: 2000 }, (_, i) =>
      vev('fx_create', { id: String(i + 1), name: 'n' }, null, { mode: 'EndBlock' })
    )
    const result = await makeApplier(t, new MemorySource(doc, [blk(1, T0, { endBlock: end })])).run()
    expect(result.status).toBe('done')
    const all = await items(t.db)
    expect(all.map((i) => Number(i.id))).toEqual(Array.from({ length: 2000 }, (_, i) => i + 1))
    expect(all.map((i) => i.entity_key)).toEqual(end.map((e) => e.attrs.id))
  }, 60000)

  test('X5 a transaction of 200 messages: one handler run per message, ids follow the message index', async () => {
    const events = Array.from({ length: 200 }, (_, i) =>
      vev('fx_create', { id: String(i + 1), name: `m${i}` }, i)
    ).reverse()
    const messages = Array.from({ length: 200 }, () => ({ typeUrl: '/x.Msg', value: {}, inner: null }))
    const result = await makeApplier(t, new MemorySource(doc, [blk(1, T0, { txs: [tx(events, {}, messages)] })])).run()
    expect(result.status).toBe('done')
    expect((await items(t.db)).map((i) => [Number(i.id), i.msg_index, i.entity_key])).toEqual(
      Array.from({ length: 200 }, (_, i) => [i + 1, i, String(i + 1)])
    )
  })
})

describe('time and heights', () => {
  test('X5 a block whose time is before the previous block stops the run and the blocks before it are committed', async () => {
    const blocks = [blk(1, T0), blk(2, at(1)), blk(3, at(1) - SEC), blk(4, at(3))]
    const result = await makeApplier(t, new MemorySource(doc, blocks)).run()
    expect(result.status).toBe('stopped')
    expect(result.error?.message).toContain('block 3: block time')
    expect(result.processedHeight).toBe(2)
    expect(await t.db('blocks')).toHaveLength(2)
  })

  test('X5 a first block before the genesis time stops the run; one at the genesis time does not', async () => {
    const early = await makeApplier(t, new MemorySource(doc, [blk(1, G_TIME - SEC)])).run()
    expect(early.status).toBe('stopped')
    expect(await t.db('blocks')).toHaveLength(0)
    const equal = await openApplierDb()
    try {
      const ok = await makeApplier(equal, new MemorySource(doc, [blk(1, G_TIME)])).run()
      expect(ok.status).toBe('done')
    } finally {
      await equal.close()
    }
  })

  test('X5 two blocks of the same time are applied', async () => {
    const result = await makeApplier(t, new MemorySource(doc, [blk(1, T0), blk(2, T0)])).run()
    expect(result.status).toBe('done')
  })

  const gap = (order: number[]): BlockSource => ({
    genesis: async () => doc,
    latestHeight: async () => Math.max(...order),
    async *blocks(): AsyncGenerator<RawBlock> {
      for (const h of order) yield rawOf(blk(h, at(h)))
    },
  })

  test.each([
    ['a height skipped', [1, 2, 4, 5], 'height gap: expected 3, got 4', 2],
    ['a height served twice', [1, 2, 2, 3], 'height gap: expected 3, got 2', 2],
    ['heights out of order', [1, 3, 2], 'height gap: expected 2, got 3', 1],
    ['a first block above the initial height', [2, 3], 'height gap: expected 1, got 2', 0],
  ])('X5 %s: the run stops, the blocks before it are kept, the state agrees', async (_name, order, message, processed) => {
    const result = await makeApplier(t, gap(order)).run()
    expect(result.status).toBe('stopped')
    expect(result.error?.message).toBe(message)
    expect(await state(t.db)).toMatchObject({
      processed_height: String(processed),
      chain_applied_height: String(processed),
    })
    expect(await t.db('blocks')).toHaveLength(processed)
  })
})

describe('transactions', () => {
  test('X5 two transactions of one block with the same hash both keep their rows and items', async () => {
    const block = blk(1, T0, {
      txs: [tx([vev('fx_create', { id: '1', name: 'a' })]), tx([vev('fx_create', { id: '2', name: 'b' })])],
    })
    block.txs[1] = { ...block.txs[1], hash: block.txs[0].hash }
    const result = await makeApplier(t, new MemorySource(doc, [block])).run()
    expect(result.status).toBe('done')
    expect((await t.db('txs').orderBy('idx')).map((r) => [r.idx, r.hash === block.txs[0].hash])).toEqual([
      [0, true],
      [1, true],
    ])
    expect((await items(t.db)).map((i) => [i.msg_index, i.entity_key, i.tx_hash])).toEqual([
      [0, '1', block.txs[0].hash],
      [0, '2', block.txs[0].hash],
    ])
  })

  describe('a failed transaction that names a fee granter whose allowance ran out', () => {
    const seen: string[] = []
    const ante = defineModule({
      name: 'fx_ante',
      entities: [],
      seedAfter: [],
      ticks: [],
      skips: [],
      handlers: {
        'feegrant/revoke_feegrant': (ctx: HandlerCtx) => void seen.push(label(ctx)),
        'feegrant/use_feegrant': (ctx: HandlerCtx) => void seen.push(label(ctx)),
      },
    })
    const label = (ctx: HandlerCtx) =>
      `${ctx.event.type}:${ctx.batch.ante}:${ctx.batch.failed}:${ctx.batch.signer}:${ctx.batch.msg}`

    test('X5 the ante events reach their handlers once and in order, the message is not run, the fee is kept', async () => {
      seen.length = 0
      const failed = tx(
        [
          vev('revoke_feegrant', { granter: 'verana1g', grantee: 'verana1d' }, null, { module: null }),
          vev('use_feegrant', { granter: 'verana1g', grantee: 'verana1d' }, null, { module: null }),
          vev('fx_create', { id: '9', name: 'x' }, 0),
        ],
        {
          code: 5,
          codespace: 'feegrant',
          feeGranter: 'verana1g',
          declaredFeePayer: 'verana1g',
          fee: [{ denom: 'uvna', amount: '7' }],
        }
      )
      const result = await makeApplier(t, new MemorySource(doc, [blk(1, T0, { txs: [failed] })]), {
        registry: fxRegistry([ante]),
      }).run()
      expect(result.status).toBe('done')
      expect(seen).toEqual(['revoke_feegrant:true:true:null:null', 'use_feegrant:true:true:null:null'])
      expect(await t.db('fx_numeric_v')).toHaveLength(0)
      expect(await t.db('txs').first()).toMatchObject({
        code: 5,
        codespace: 'feegrant',
        fee_granter: 'verana1g',
        declared_fee_payer: 'verana1g',
        fee: [{ denom: 'uvna', amount: '7' }],
      })
    })
  })
})

describe('genesis', () => {
  test('X5 a genesis section no module owns is ignored: no item, no failure', async () => {
    const withUnknown = genesisDoc('test-1', 1, G_TIME, {
      fx: { single: 'a' },
      brand_new_module: { entries: [{ id: '1' }] },
      verana_future: null,
    })
    const result = await makeApplier(t, new MemorySource(withUnknown, emptyBlocks(1, 2, T0))).run()
    expect(result.status).toBe('done')
    expect((await items(t.db)).map((i) => i.entity_type)).toEqual(['FX_SINGLETON'])
  })
})

describe('kill -9 between phase 1 and phase 2 while the API reads', () => {
  test('X5 the API never serves the unfinished block, and the next start finishes it with no gap and no duplicate', async () => {
    const api = createApiServer({ db: t.db, routes: await loadRoutes(), config: testConfig({ stateCacheMs: 0 }) })
    const port = await api.listen(0, '127.0.0.1')
    const get = async (p: string) => {
      const r = await fetch(`http://127.0.0.1:${port}${p}`)
      // biome-ignore lint/suspicious/noExplicitAny: the body is read freely
      return { status: r.status, json: (await r.json()) as any }
    }
    const tsx = path.join(process.cwd(), 'node_modules', '.bin', 'tsx')
    // own process group: tsx starts the script in a child process, which a kill of the wrapper alone leaves running
    const child = spawn(tsx, [path.join(__dirname, 'kill_child.ts'), t.schema], {
      stdio: ['ignore', 'pipe', 'pipe'],
      detached: true,
    })
    const killGroup = () => {
      try {
        process.kill(-(child.pid as number), 'SIGKILL')
      } catch {
        // already gone
      }
    }
    let out = ''
    child.stdout.on('data', (d) => {
      out += d
    })
    const exited = new Promise<string | null>((resolve) => child.on('exit', (_code, signal) => resolve(signal)))
    let polls = 0
    try {
      const deadline = Date.now() + 40_000
      while (!out.includes('PHASE2') && Date.now() < deadline) {
        const [status, events] = await Promise.all([get('/v5/indexer/status'), get('/v5/indexer/events?limit=1024')])
        polls++
        if (events.status === 200) {
          const last = Number(events.json.last_processed_height)
          expect(events.json.events.filter((e: { height: string }) => Number(e.height) > last)).toEqual([])
          expect(Number(status.json?.last_processed_height ?? 0)).toBeGreaterThanOrEqual(0)
        }
        await new Promise((resolve) => setTimeout(resolve, 2))
      }
      expect(out).toContain('PHASE2 6')
    } finally {
      killGroup()
    }
    expect(await exited).toBe('SIGKILL')
    expect(polls).toBeGreaterThan(5)

    expect(await state(t.db)).toMatchObject({ chain_applied_height: '6', processed_height: '4' })
    expect(Math.max(...(await items(t.db)).map((i) => Number(i.height)))).toBe(6)
    const events = await get('/v5/indexer/events?limit=1024')
    expect(events.json.last_processed_height).toBe('4')
    expect(Math.max(...events.json.events.map((e: { height: string }) => Number(e.height)))).toBe(4)
    expect((await get('/v5/indexer/status')).json.last_processed_height).toBe('4')

    const phases: number[] = []
    const result = await makeApplier(t, killSource(), {
      commitBlocks: 2,
      phase2: {
        prepare: async () => undefined,
        commit: async (trx, height) => {
          phases.push(height)
          await trx('resolver_work').update({ done: true })
        },
      },
    }).run()
    expect(result.status).toBe('done')
    expect(phases).toEqual([6])
    expect(await state(t.db)).toMatchObject({ chain_applied_height: '12', processed_height: '12' })
    const ids = (await items(t.db)).map((i) => Number(i.id))
    expect(ids).toEqual(Array.from({ length: 12 }, (_, i) => i + 1))
    expect((await t.db('blocks').orderBy('height')).map((b) => Number(b.height))).toEqual(ids)
    const after = await get('/v5/indexer/events?limit=1024')
    expect(after.json.events).toHaveLength(12)

    const clean = await openApplierDb()
    try {
      await makeApplier(clean, killSource(), {
        commitBlocks: 2,
        phase2: {
          prepare: async () => undefined,
          commit: async (trx) => void (await trx('resolver_work').update({ done: true })),
        },
      }).run()
      expect(await snapshot(t.db)).toEqual(await snapshot(clean.db))
    } finally {
      await clean.close()
    }
    await api.close()
  }, 90000)
})
