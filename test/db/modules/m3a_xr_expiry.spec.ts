import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { defineModule, type Fields, type HandlerCtx, type SeedRecord } from '../../../src/core/types'
import { EXCHANGE_RATE } from '../../../src/modules/xr/entities'
import { markAtSeed, registerExpiry, xrExpiry } from '../../../src/modules/xr/expiry'
import { blk, emptyBlocks, genesisDoc, MemorySource, SEC, T0, tx, vev } from '../../fixtures/core/apply/blocks'
import { fxRegistry, items, makeApplier, openApplierDb } from '../core/apply/helpers'
import type { TestDb } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

const G_TIME = T0 - 5n * SEC
const at = (n: number) => T0 + BigInt(n) * SEC

const rateFields = (ctx: HandlerCtx, expires: bigint, state: boolean): Fields => ({
  id: Number(ctx.event.attrs.id),
  base_asset_type: 'COIN',
  base_asset: 'uvna',
  quote_asset_type: 'COIN',
  quote_asset: 'uusdc',
  rate: '1000000',
  rate_scale: 6,
  validity_duration: 3600,
  expires,
  state,
  updated: ctx.block.timeNs,
  last_feeder: null,
  created_at: ctx.block.timeNs,
  created_height: ctx.block.height,
})

// Stands in for the xr handlers: create, move `expires`, set the state
const xrFx = defineModule({
  name: 'xr_fx',
  entities: [EXCHANGE_RATE],
  seedAfter: [],
  skips: [],
  ticks: [xrExpiry],
  seed(appState): SeedRecord[] {
    const rates = (appState as { rates?: { id: number; expires: string; state: boolean }[] }).rates ?? []
    return rates.map((r) => ({
      entityType: 'EXCHANGE_RATE',
      key: String(r.id),
      fields: {
        ...rateFields(
          { event: { attrs: { id: String(r.id) } }, block: { timeNs: G_TIME, height: 1 } } as never,
          BigInt(r.expires),
          r.state
        ),
        expired_marked_for: markAtSeed(BigInt(r.expires), G_TIME),
      },
    }))
  },
  handlers: {
    async 'vs/xr_make'(ctx) {
      const expires = BigInt(ctx.event.attrs.expires)
      const id = await ctx.store.newEntry(ctx.trx, EXCHANGE_RATE, ctx.event.attrs.id)
      const fields = rateFields(ctx, expires, ctx.event.attrs.state === 'true')
      await ctx.items.emit(ctx, EXCHANGE_RATE, id, String(id), fields)
      await ctx.store.write(ctx.trx, EXCHANGE_RATE, id, ctx.block.height, fields)
      registerExpiry(ctx, expires)
    },
    async 'vs/xr_move'(ctx) {
      const expires = BigInt(ctx.event.attrs.expires)
      const id = Number(ctx.event.attrs.id)
      await ctx.items.emit(ctx, EXCHANGE_RATE, id, String(id), { expires })
      await ctx.store.write(ctx.trx, EXCHANGE_RATE, id, ctx.block.height, { expires })
      registerExpiry(ctx, expires)
    },
  },
})

const run = (blocks: ReturnType<typeof emptyBlocks>, appState: unknown = {}) =>
  makeApplier(t, new MemorySource(genesisDoc('test-1', 1, G_TIME, appState), blocks), {
    registry: fxRegistry([xrFx]),
  }).run()

const make = (id: number, expires: bigint, state: boolean) =>
  tx([vev('xr_make', { id: String(id), expires: expires.toString(), state: String(state) })])
const move = (id: number, expires: bigint) => tx([vev('xr_move', { id: String(id), expires: expires.toString() })])

const expiryItems = async () =>
  (await items(t.db)).filter((i) => i.entity_type === 'EXCHANGE_RATE' && i.origin === 'END_BLOCK')

describe('xr expiry source (X17, A18)', () => {
  test('an enabled rate gets one END_BLOCK item in the first block at or after expires, usable false', async () => {
    const blocks = emptyBlocks(1, 8, T0)
    blocks[1] = blk(2, at(1), { txs: [make(1, at(4), true)] })
    await run(blocks)
    const list = await expiryItems()
    expect(list).toHaveLength(1)
    expect(list[0]).toMatchObject({
      height: '5',
      time_ns: at(4).toString(),
      origin: 'END_BLOCK',
      entity_key: '1',
      event_module: null,
      event_type: null,
      tx_hash: null,
      msg: null,
      signer: null,
      corporation_id: null,
      changes: { expired: true, usable: false },
      previous: { expired: false, usable: true },
      network: true,
      vs_ids: [],
      corporation_ids: [],
      accounts: [],
    })
    expect(await t.db('exchange_rate_v').where({ entry_id: 1, valid_to: null }).first()).toMatchObject({
      expired_marked_for: at(4).toString(),
    })
  })

  test('a disabled rate has no usable key', async () => {
    const blocks = emptyBlocks(1, 6, T0)
    blocks[1] = blk(2, at(1), { txs: [make(1, at(3), false)] })
    await run(blocks)
    const [item] = await expiryItems()
    expect(item).toMatchObject({ height: '4', changes: { expired: true }, previous: { expired: false } })
  })

  test('the first block at or after expires, not an earlier one, even when blocks skip the exact time', async () => {
    const blocks = [
      blk(1, T0),
      blk(2, at(1), { txs: [make(1, at(2) + 500_000_000n, true)] }),
      blk(3, at(2)),
      blk(4, at(4)),
    ]
    await run(blocks)
    expect((await expiryItems()).map((i) => i.height)).toEqual(['4'])
  })

  test('one item per rate in id order, after the transactions of the block', async () => {
    const blocks = emptyBlocks(1, 6, T0)
    blocks[1] = blk(2, at(1), { txs: [make(2, at(3), true), make(1, at(3), true)] })
    await run(blocks)
    const list = await expiryItems()
    expect(list.map((i) => [i.height, i.entity_key])).toEqual([
      ['4', '1'],
      ['4', '2'],
    ])
    const all = await items(t.db)
    expect(Number(list[0].id)).toBeGreaterThan(Number(all.find((i) => i.entity_key === '2' && i.origin === 'TX')?.id))
  })

  test('A18 iii an update in the block where expires is reached moves it ahead: no item for the old value', async () => {
    const blocks = emptyBlocks(1, 9, T0)
    blocks[1] = blk(2, at(1), { txs: [make(1, at(3), true)] })
    blocks[3] = blk(4, at(3), { txs: [move(1, at(6))] })
    await run(blocks)
    expect((await expiryItems()).map((i) => i.height)).toEqual(['7'])
  })

  test('A18 v a revive after the expiry starts a new cycle with its own item', async () => {
    const blocks = emptyBlocks(1, 12, T0)
    blocks[1] = blk(2, at(1), { txs: [make(1, at(3), true)] })
    blocks[5] = blk(6, at(5), { txs: [move(1, at(8))] })
    await run(blocks)
    expect((await expiryItems()).map((i) => i.height)).toEqual(['4', '9'])
  })

  test('a value that was not moved gives no second item', async () => {
    const blocks = emptyBlocks(1, 10, T0)
    blocks[1] = blk(2, at(1), { txs: [make(1, at(3), true)] })
    await run(blocks)
    expect(await expiryItems()).toHaveLength(1)
  })

  test('a rate seeded with an expires already reached gives no item; one ahead does', async () => {
    const appState = {
      rates: [
        { id: 1, expires: (G_TIME - SEC).toString(), state: true },
        { id: 2, expires: G_TIME.toString(), state: true },
        { id: 3, expires: at(3).toString(), state: true },
      ],
    }
    await run(emptyBlocks(1, 6, T0), appState)
    expect((await expiryItems()).map((i) => [i.height, i.entity_key])).toEqual([['4', '3']])
  })

  test('nextDue is the earliest unfinished expires and null when none is', async () => {
    const blocks = emptyBlocks(1, 3, T0)
    blocks[0] = blk(1, T0, { txs: [make(1, at(9), true), make(2, at(5), false)] })
    await run(blocks)
    expect(await xrExpiry.nextDue(t.db as never)).toBe(at(5))
    await t.db('exchange_rate_v').update({ expired_marked_for: t.db.ref('expires') })
    expect(await xrExpiry.nextDue(t.db as never)).toBeNull()
  })

  test('the schedule is rebuilt from the table after the process restarts', async () => {
    const blocks = emptyBlocks(1, 8, T0)
    blocks[1] = blk(2, at(1), { txs: [make(1, at(5), true)] })
    await run(blocks.slice(0, 3))
    expect(await expiryItems()).toEqual([])
    await run(blocks)
    expect((await expiryItems()).map((i) => i.height)).toEqual(['6'])
  })

  test('markAtSeed marks a value at or before the time and leaves a later one', () => {
    expect(markAtSeed(5n, 5n)).toBe(5n)
    expect(markAtSeed(4n, 5n)).toBe(4n)
    expect(markAtSeed(6n, 5n)).toBeNull()
  })
})
