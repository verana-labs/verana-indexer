import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { buildRegistry } from '../../../src/core/registry'
import { defineModule } from '../../../src/core/types'
import { EPOCH_PAYOUT } from '../../../src/modules/ds/epoch_payout'
import { payoutUnit, seatOf } from '../../../src/modules/ds/payouts'
import { VALIDATOR, VALIDATOR_TYPE } from '../../../src/modules/poa/entities'
import { newSeat } from '../../../src/modules/poa/seats'
import { blk, emptyBlocks, genesisDoc, MemorySource, SEC, T0, vev } from '../../fixtures/core/apply/blocks'
import fxCore from '../../fixtures/modules_m1a/fx_core'
import { FX_DEFS, items, makeApplier, openStepDb } from '../core/apply/helpers'
import type { TestDb } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openStepDb([...FX_DEFS, EPOCH_PAYOUT, VALIDATOR])
})
afterEach(async () => {
  await t.close()
})

const G_TIME = T0 - 5n * SEC
const at = (n: number) => T0 + BigInt(n) * SEC
const V1 = 'verana1dlszg2sst9r69my4f84l3mj66zxcf3umcgujys30t84srg95dgvs9v9a3a'
const V2 = 'verana1c799jddmlz7segvg6jrw6w2k6svwafganjdznard3tc74n7td7rqn2lclw'

const ds = (type: string, attrs: Record<string, string>) => vev(type, attrs, null, { module: 'ds', mode: 'EndBlock' })
const td = (epoch: number) => vev('close_epoch', { epoch: String(epoch) }, null, { module: 'td', mode: 'EndBlock' })
const close = (epoch: number, over: Record<string, string> = {}) =>
  ds('close_epoch', {
    epoch: String(epoch),
    skipped: 'false',
    epoch_blocks: '100',
    council_payout: '10',
    foundation_payout: '5',
    burned: '1',
    ...over,
  })
const pay = (epoch: number, validator: string, amount: string, over: Record<string, string> = {}) =>
  ds('pay_validator', {
    epoch: String(epoch),
    validator,
    signed_blocks: '90',
    member_blocks: '100',
    validator_payout: amount,
    ...over,
  })

const handlers = defineModule({
  name: 'ds',
  entities: [],
  seedAfter: [],
  skips: [],
  ticks: [],
  seed: () => [],
  handlers: payoutUnit.handlers,
})

// The seats the payments name, as the genesis of the poa module gives them
const seats = defineModule({
  name: 'poa',
  entities: [VALIDATOR],
  seedAfter: [],
  skips: [],
  ticks: [],
  seed: () =>
    [V1, V2].map((account) => ({
      entityType: VALIDATOR_TYPE,
      key: account,
      fields: newSeat({
        valoper: 'veranavaloper1x',
        consensusAddress: null,
        tokens: { denom: 'uvna', amount: '1' },
        addedAt: G_TIME,
        addedHeight: 1,
        addProposalId: null,
      }),
    })),
  handlers: {},
})

const tdStandIn = defineModule({
  name: 'td',
  entities: [],
  seedAfter: [],
  skips: [],
  ticks: [],
  seed: () => [],
  handlers: { 'td/close_epoch': async () => {} },
})

const run = (blocks: ReturnType<typeof emptyBlocks>, withSeats = true) =>
  makeApplier(t, new MemorySource(genesisDoc('test-1', 1, G_TIME), blocks), {
    registry: buildRegistry([fxCore, handlers, tdStandIn, ...(withSeats ? [seats] : [])]),
  }).run()

const one = (endBlock: ReturnType<typeof ds>[], n = 4) => {
  const blocks = emptyBlocks(1, n, T0)
  blocks[1] = blk(2, at(1), { endBlock })
  return blocks
}

describe('ds close_epoch', () => {
  test('a paid epoch writes the amounts as the event gives them and an item with the same fields', async () => {
    const result = await run(one([close(5, { burned: '0', council_payout_error: 'no funds' })]))
    expect(result.status).toBe('done')
    const [row] = (await t.db('epoch_payout_v')) as Record<string, unknown>[]
    expect([row.entry_id, row.epoch, row.skipped, row.epoch_blocks, row.burned, row.valid_from]).toEqual([
      '5',
      '5',
      false,
      '100',
      '0',
      '2',
    ])
    expect([row.council_payout_error, row.foundation_payout_error, row.burn_error]).toEqual(['no funds', null, null])
    const [item] = (await items(t.db)).filter((i) => i.entity_type === 'EPOCH')
    expect(item.entity_key).toBe('5')
    expect(item.changes).toEqual({
      epoch: '5',
      epoch_blocks: '100',
      council_payout: { denom: 'uvna', amount: '10' },
      foundation_payout: { denom: 'uvna', amount: '5' },
      burned: { denom: 'uvna', amount: '0' },
      council_payout_error: 'no funds',
    })
    expect(item.previous).toEqual({})
    expect([item.origin, item.msg, item.network]).toEqual(['END_BLOCK', null, true])
  })

  test('a skipped epoch keeps the emitted epoch_blocks and has no amounts', async () => {
    await run(one([ds('close_epoch', { epoch: '6', skipped: 'true', epoch_blocks: '0' })]))
    const [row] = (await t.db('epoch_payout_v')) as Record<string, unknown>[]
    expect([row.skipped, row.epoch_blocks, row.council_payout, row.burned]).toEqual([true, '0', null, null])
    const [item] = (await items(t.db)).filter((i) => i.entity_type === 'EPOCH')
    expect(item.changes).toEqual({ epoch: '6', epoch_blocks: '0' })
  })

  test('epoch 0 is a valid epoch', async () => {
    await run(one([close(0)]))
    const [row] = (await t.db('epoch_payout_v')) as Record<string, unknown>[]
    expect([row.entry_id, row.epoch]).toEqual(['0', '0'])
  })

  test('several epochs of one block give one row and one item each, the ds events before their td close', async () => {
    await run(one([close(7), td(7), close(8, { skipped: 'true' }), td(8)]))
    expect((await t.db('epoch_payout_v').orderBy('entry_id')).map((r: Record<string, unknown>) => r.entry_id)).toEqual([
      '7',
      '8',
    ])
    const list = (await items(t.db)).filter((i) => i.entity_type === 'EPOCH')
    expect(list.map((i) => i.entity_key)).toEqual(['7', '8'])
  })

  test('an epoch closed twice in a block stops the sync', async () => {
    const result = await run(one([close(9), close(9)]))
    expect(result.status).not.toBe('done')
  })

  test('an amount that is not an integer stops the sync', async () => {
    const result = await run(one([close(9, { burned: '1.5' })]))
    expect(result.status).not.toBe('done')
  })
})

describe('ds pay_validator', () => {
  test('the account is stored in lower case, a missing seat_delay_blocks is 0 and the error is kept', async () => {
    await run(
      one([pay(5, V1.toUpperCase(), '40'), pay(5, V2, '0', { seat_delay_blocks: '3', payout_error: 'boom' }), close(5)])
    )
    const rows = (await t.db('validator_payout').orderBy('id')) as Record<string, unknown>[]
    expect(
      rows.map((r) => [r.id, r.epoch, r.validator, String(r.validator_payout), r.seat_delay_blocks, r.payout_error])
    ).toEqual([
      ['1', '5', V1, '40', '0', null],
      ['2', '5', V2, '0', '3', 'boom'],
    ])
    expect([rows[0].height, rows[0].time_ns]).toEqual(['2', at(1).toString()])
  })

  test('each event is an EPOCH item then a VALIDATOR item with no change, before the epoch close item', async () => {
    await run(one([pay(5, V1, '40'), pay(5, V2, '60'), close(5)]))
    const events = (await items(t.db)).filter((i) => i.origin !== 'GENESIS')
    const list = events.map((i) => [i.entity_type, i.entity_key, i.event_type])
    expect(list).toEqual([
      ['EPOCH', '5', 'pay_validator'],
      ['VALIDATOR', V1, 'pay_validator'],
      ['EPOCH', '5', 'pay_validator'],
      ['VALIDATOR', V2, 'pay_validator'],
      ['EPOCH', '5', 'close_epoch'],
    ])
    for (const i of events) {
      if (i.event_type !== 'pay_validator') continue
      expect([i.changes, i.previous, i.origin]).toEqual([{}, {}, 'END_BLOCK'])
    }
    // the pay events write no ds row: the close of the epoch does
    expect(await t.db('epoch_payout_v')).toHaveLength(1)
  })

  test('a payment to an account that never held a seat stops the sync and writes nothing', async () => {
    const result = await run(one([pay(5, V1, '1'), close(5)]), false)
    expect(result.status).not.toBe('done')
    expect(await t.db('validator_payout')).toHaveLength(0)
  })

  test('a validator address that is not an address stops the sync', async () => {
    const result = await run(one([pay(5, 'verana1aaa', '1')]))
    expect(result.status).not.toBe('done')
  })
})

describe('the seat a payment names', () => {
  const seat = (account: string) =>
    newSeat({
      valoper: 'veranavaloper1x',
      consensusAddress: null,
      tokens: { denom: 'uvna', amount: '1' },
      addedAt: T0,
      addedHeight: 1,
      addProposalId: null,
    })

  test('the open seat, else the latest one that ended, else none', async () => {
    const trx = await t.db.transaction()
    try {
      const ctx = { trx, store: t.store, block: { height: 5 } } as never
      expect(await seatOf(ctx, V1)).toBeNull()
      const first = await t.store.newEntry(trx, VALIDATOR, V1)
      await t.store.write(trx, VALIDATOR, first, 2, seat(V1))
      expect(await seatOf(ctx, V1)).toBe(first)
      await t.store.write(trx, VALIDATOR, first, 3, { deleted: true, deleted_height: 3, end_reason: 'UNBONDED' })
      const second = await t.store.newEntry(trx, VALIDATOR, V1)
      await t.store.write(trx, VALIDATOR, second, 4, seat(V1))
      await t.store.write(trx, VALIDATOR, second, 5, { deleted: true, deleted_height: 5, end_reason: 'UNBONDED' })
      expect(await seatOf(ctx, V1)).toBe(second)
    } finally {
      await trx.rollback()
    }
  })
})
