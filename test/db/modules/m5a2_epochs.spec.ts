import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { buildRegistry } from '../../../src/core/registry'
import { defineModule } from '../../../src/core/types'
import { decimalOf, scaledOf } from '../../../src/modules/td/decimal'
import { EPOCH } from '../../../src/modules/td/epoch'
import { epochStateAt } from '../../../src/modules/td/epoch_state'
import { epochUnit } from '../../../src/modules/td/epochs'
import { seedTdParams, TD_PARAMS_ENTITY } from '../../../src/modules/td/params'
import {
  blk,
  emptyBlocks,
  exportDoc,
  genesisDoc,
  isoOf,
  MemorySource,
  SEC,
  T0,
  vev,
} from '../../fixtures/core/apply/blocks'
import fxCore from '../../fixtures/modules_m1a/fx_core'
import { items, makeApplier, openApplierDb } from '../core/apply/helpers'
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
const PEG = '100.000000000000000000'

const exact = (v: unknown): string => decimalOf(scaledOf(v))
const GAS = '0.250000000000000000'

const tdFx = defineModule({
  name: 'td',
  entities: [TD_PARAMS_ENTITY, EPOCH],
  seedAfter: [],
  skips: [],
  ticks: [],
  handlers: epochUnit.handlers,
  seed: (appState) => seedTdParams(appState),
  seedEffects: epochUnit.seedEffects,
})

const params = (over: Record<string, unknown> = {}) => ({
  trust_deposit_rate: '0.05',
  main_fiat_currency: 'USD',
  tu_peg_value_genesis: PEG,
  tu_decay_rate: '0.001',
  epoch_length: '60s',
  vua_reward_rate: '0.05',
  vna_total_supply: '1000',
  network_gas_price: '0.00000025',
  max_gas_per_msg_type: [],
  ...over,
})

const xrEntry = (over: Record<string, unknown> = {}) => ({
  id: '1',
  base_asset_type: 'FIAT',
  base_asset: 'USD',
  quote_asset_type: 'COIN',
  quote_asset: 'uvna',
  rate: '1000000',
  rate_scale: 0,
  state: true,
  expires: '2100-01-01T00:00:00Z',
  ...over,
})

const first = (td: Record<string, unknown> = {}, xr: unknown[] = [xrEntry()]) => ({
  td: { params: params(), tu_peg_value: PEG, ...td },
  xr: { exchange_rates: xr },
})

const exported = (td: Record<string, unknown> = {}) =>
  first({
    epoch_origin: isoOf(G_TIME - 100n * SEC).replace(/\.\d+Z$/, 'Z'),
    last_closed_epoch: '4',
    tu_peg_value: '95.000000000000000000',
    network_gas_price_native: '0.125000000000000000',
    ...td,
  })

const registry = () => buildRegistry([fxCore, tdFx])
const run = (
  blocks: ReturnType<typeof emptyBlocks>,
  app: unknown = first(),
  chain = 'test-1',
  initial = 1,
  genesis = G_TIME
) => makeApplier(t, new MemorySource(genesisDoc(chain, initial, genesis, app), blocks), { registry: registry() }).run()

const close = (epoch: number, peg: string, extra: Record<string, string> = {}) =>
  vev(
    'close_epoch',
    {
      epoch: String(epoch),
      tu_peg_value: peg,
      tu_decay_rate: '0.001000000000000000',
      network_gas_price_native: GAS,
      ...extra,
    },
    null,
    { module: 'td', mode: 'EndBlock' }
  )

const endBlock = (height: number, time: bigint, events: ReturnType<typeof close>[]) =>
  blk(height, time, { endBlock: events })

const epochRows = async () => (await t.db('epoch_v').orderBy('entry_id')) as Record<string, unknown>[]
const epochItems = async () => (await items(t.db)).filter((i) => i.entity_type === 'EPOCH')
const states = async () => (await t.db('td_epoch_state').orderBy('height')) as Record<string, unknown>[]

describe('P9 P10 P13 P14 the state of a first genesis', () => {
  test('the peg of the params, the genesis time cut to seconds as the origin, the price at the first usable rate', async () => {
    await run(emptyBlocks(1, 2, T0))
    const [row, ...rest] = await states()
    expect(rest).toHaveLength(0)
    expect(row).toMatchObject({
      height: '1',
      kind: 'GENESIS',
      peg: PEG,
      epoch_origin: String(G_TIME / SEC),
      last_closed_epoch: null,
      peg_epoch: null,
      peg_height: '1',
      time_ns: G_TIME.toString(),
    })
    expect(exact(row.gas)).toBe('0.250000000000000000')
  })

  test('A14 the price is one multiplication and one cut down, not the nearest value', async () => {
    await run(emptyBlocks(1, 1, T0), first({}, [xrEntry({ rate: '3', rate_scale: 11 })]))
    const [row] = await states()
    expect(BigInt(String(row.gas).replace('.', '')) % 1n).toBe(0n)
    expect(String(row.gas).replace(/0+$/, '')).toBe('0.000000000000000007')
  })

  test('the first entry of the pair by id prices it, an entry of another pair does not', async () => {
    const rates = [
      xrEntry({ id: '3', rate: '2000000' }),
      xrEntry({ id: '2', rate: '1000000' }),
      xrEntry({ id: '1', base_asset: 'EUR', rate: '9' }),
    ]
    await run(emptyBlocks(1, 1, T0), first({}, rates))
    expect(exact((await states())[0].gas)).toBe('0.250000000000000000')
  })

  test.each([
    ['no entry', []],
    ['a disabled entry', [xrEntry({ state: false })]],
    ['an entry that expires at the genesis time', [xrEntry({ expires: isoOf(G_TIME).replace(/\.\d+Z$/, 'Z') })]],
  ])('%s: the index refuses the genesis the node refuses', async (_n, rates) => {
    const result = await run(emptyBlocks(1, 1, T0), first({}, rates as unknown[]))
    expect(result.status).not.toBe('done')
    expect(await states()).toHaveLength(0)
  })

  test('an origin the genesis names is used, and a carried price is not recomputed', async () => {
    await run(
      emptyBlocks(1, 1, T0),
      first({ epoch_origin: '2020-01-01T00:00:00Z', network_gas_price_native: '0.5' }, [])
    )
    const [row] = await states()
    expect(row.epoch_origin).toBe('1577836800')
    expect(exact(row.gas)).toBe('0.500000000000000000')
  })
})

describe('P1 P3 P4 P5 P7 a close', () => {
  test('the Epoch row and its item carry the event, the state moves, no other item is written', async () => {
    const blocks = emptyBlocks(1, 3, T0)
    blocks[1] = endBlock(2, at(1), [
      close(0, '99.900000000000000000', {
        applied_tu_decay_rate: '0.002000000000000000',
        network_gas_price_native_target: '0.300000000000000000',
        payout_error: 'no funds',
      }),
    ])
    await run(blocks)
    const [row, ...rest] = await epochRows()
    expect(rest).toHaveLength(0)
    expect(row).toMatchObject({
      entry_id: '0',
      epoch: '0',
      closed_height: '2',
      closed_at: at(1).toString(),
      applied_tu_decay_rate: '0.002000000000000000',
      network_gas_price_native_target: '0.300000000000000000',
      network_gas_price_error: null,
      payout_error: 'no funds',
      valid_from: '2',
      valid_to: null,
    })
    expect(exact(row.tu_peg_value)).toBe('99.900000000000000000')
    const list = await epochItems()
    expect(list).toHaveLength(1)
    expect(list[0]).toMatchObject({
      entity_key: '0',
      origin: 'END_BLOCK',
      msg: null,
      signer: null,
      corporation_id: null,
      network: true,
      previous: {},
      height: '2',
    })
    expect(list[0].changes).toEqual({
      epoch: '0',
      closed_height: '2',
      closed_at: '2027-01-15T08:00:01Z',
      tu_peg_value: '99.900000000000000000',
      tu_decay_rate: '0.001000000000000000',
      applied_tu_decay_rate: '0.002000000000000000',
      network_gas_price_native: GAS,
      network_gas_price_native_target: '0.300000000000000000',
      network_gas_price_error: null,
      payout_error: 'no funds',
    })
    const after = await epochStateAt(t.db, 2)
    expect(after).toMatchObject({
      kind: 'CLOSE',
      lastClosedEpoch: 0,
      pegEpoch: 0,
      pegHeight: 2,
      pegTimeNs: at(1),
      peg: '99.900000000000000000',
      gas: GAS,
      epochOrigin: G_TIME / SEC,
    })
    expect((await epochStateAt(t.db, 1))?.kind).toBe('GENESIS')
  })

  test('P7 an applied rate becomes the rate in force and clears the pending one; a close without one leaves them', async () => {
    const blocks = emptyBlocks(1, 4, T0)
    blocks[1] = endBlock(2, at(1), [close(0, '99.9', { applied_tu_decay_rate: '0.002000000000000000' })])
    blocks[2] = endBlock(3, at(2), [close(1, '99.7002')])
    await run(blocks)
    const p = (await t.db('module_params_td_v').whereNull('valid_to').first()) as Record<string, unknown>
    expect(exact(p.tu_decay_rate)).toBe('0.002000000000000000')
    expect(p.pending_tu_decay_rate).toBeNull()
    const paramsItems = (await items(t.db)).filter((i) => i.entity_type === 'MODULE_PARAMS')
    expect(paramsItems.filter((i) => i.height === '2' && i.event_type === 'close_epoch')).toHaveLength(1)
    expect(paramsItems.filter((i) => i.height === '3')).toHaveLength(0)
  })

  test('P5 an error attribute is stored, and an absent target is null', async () => {
    const blocks = emptyBlocks(1, 2, T0)
    blocks[1] = endBlock(2, at(1), [close(0, '99.9', { network_gas_price_error: 'rate expired' })])
    await run(blocks)
    const [row] = await epochRows()
    expect(row).toMatchObject({
      network_gas_price_error: 'rate expired',
      network_gas_price_native_target: null,
      applied_tu_decay_rate: null,
      payout_error: null,
    })
  })

  test('A5 several closes in one block give a row and an item each in event order, sharing height and time, and one state row', async () => {
    const blocks = emptyBlocks(1, 3, T0)
    blocks[1] = endBlock(2, at(100), [
      close(0, '99.900000000000000000', { applied_tu_decay_rate: '0.002000000000000000' }),
      close(1, '99.700200000000000000', { tu_decay_rate: '0.002000000000000000', network_gas_price_native: '0.5' }),
      close(2, '99.500799600000000000', { tu_decay_rate: '0.002000000000000000', network_gas_price_native: '0.75' }),
    ])
    blocks[2] = blk(3, at(101))
    const result = await run(blocks)
    expect(result.status).toBe('done')
    const rows = await epochRows()
    expect(rows.map((r) => r.epoch)).toEqual(['0', '1', '2'])
    expect(new Set(rows.map((r) => r.closed_height))).toEqual(new Set(['2']))
    expect(new Set(rows.map((r) => r.closed_at))).toEqual(new Set([at(100).toString()]))
    expect((await epochItems()).map((i) => i.entity_key)).toEqual(['0', '1', '2'])
    expect((await epochItems()).map((i) => Number(i.id))).toEqual(
      [...(await epochItems()).map((i) => Number(i.id))].sort((a, b) => a - b)
    )
    const stateRows = await states()
    expect(stateRows.map((r) => r.height)).toEqual(['1', '2'])
    expect(stateRows[1]).toMatchObject({ last_closed_epoch: '2', peg_epoch: '2', kind: 'CLOSE' })
    expect(exact(stateRows[1].gas)).toBe('0.750000000000000000')
    expect(exact(stateRows[1].peg)).toBe('99.500799600000000000')
    const p = (await t.db('module_params_td_v').whereNull('valid_to').first()) as Record<string, unknown>
    expect(exact(p.tu_decay_rate)).toBe('0.002000000000000000')
  })

  test('a close that skips an epoch stops the index', async () => {
    const blocks = emptyBlocks(1, 2, T0)
    blocks[1] = endBlock(2, at(1), [close(1, '99.9')])
    const result = await run(blocks)
    expect(result.status).not.toBe('done')
    expect(await epochRows()).toHaveLength(0)
  })

  test('a close with no state of the segment stops the index', async () => {
    const blocks = emptyBlocks(1, 2, T0)
    blocks[1] = endBlock(2, at(1), [close(0, '99.9')])
    await run(blocks)
    await t.db('td_epoch_state').delete()
    const again = emptyBlocks(3, 2, at(2))
    again[1] = endBlock(4, at(3), [close(1, '99.8')])
    const result = await makeApplier(
      t,
      new MemorySource(genesisDoc('test-1', 1, G_TIME, first()), [...blocks, ...again]),
      {
        registry: registry(),
      }
    ).run()
    expect(result.status).not.toBe('done')
  })
})

describe('A17 the state at a restart', () => {
  const restart = async (td: Record<string, unknown>, closeFirst = true, genesis = at(20)) => {
    const blocks = emptyBlocks(1, 9, T0)
    if (closeFirst)
      blocks[1] = endBlock(2, at(1), [close(0, '99.900000000000000000', { network_gas_price_native: GAS })])
    await run(blocks)
    const second = emptyBlocks(10, 2, at(30), 'test-2')
    return makeApplier(t, new MemorySource(exportDoc('test-2', 10, genesis, first(td)), second, {}), {
      registry: registry(),
    }).run()
  }

  test('an export that agrees with the state in force sets no row and writes no item', async () => {
    const result = await restart({
      tu_peg_value: '99.900000000000000000',
      epoch_origin: isoOf(G_TIME).replace(/\.\d+Z$/, 'Z'),
      last_closed_epoch: '0',
      network_gas_price_native: GAS,
    })
    expect(result.status).toBe('done')
    expect((await states()).map((r) => r.height)).toEqual(['1', '2'])
    expect(await epochItems()).toHaveLength(1)
  })

  test.each([
    ['peg', { tu_peg_value: '99.000000000000000000' }],
    ['gas price', { network_gas_price_native: '0.5' }],
    ['last closed epoch', { last_closed_epoch: '7' }],
    ['origin', { epoch_origin: '2020-01-01T00:00:00Z' }],
  ])('a different %s sets a GENESIS row at the initial height', async (_n, change) => {
    const base = {
      tu_peg_value: '99.900000000000000000',
      epoch_origin: isoOf(G_TIME).replace(/\.\d+Z$/, 'Z'),
      last_closed_epoch: '0',
      network_gas_price_native: GAS,
    }
    const result = await restart({ ...base, ...change })
    expect(result.status).toBe('done')
    const rows = await states()
    expect(rows.map((r) => r.height)).toEqual(['1', '2', '10'])
    expect(rows[2]).toMatchObject({ kind: 'GENESIS', peg_epoch: null, peg_height: '10', time_ns: at(20).toString() })
    expect(await epochItems()).toHaveLength(1)
  })

  test('P15 an export that names closed epochs creates no Epoch row', async () => {
    await run(emptyBlocks(1, 2, T0), exported())
    expect(await epochRows()).toHaveLength(0)
    const [row] = await states()
    expect(row).toMatchObject({
      last_closed_epoch: '4',
      peg_epoch: null,
      epoch_origin: String((G_TIME - 100n * SEC) / SEC),
    })
    expect(Number(row.peg)).toBe(95)
  })

  test('P15 the first close after such an export is the epoch after its last one', async () => {
    const blocks = emptyBlocks(1, 3, T0)
    blocks[1] = endBlock(2, at(1), [close(5, '94.9')])
    await run(blocks, exported())
    expect((await epochRows()).map((r) => r.epoch)).toEqual(['5'])
  })
})
