import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { ensureBlockPartitions } from '../../../../src/core/store/partitions'
import type { ChainEvent, DecodedMsg, Handler } from '../../../../src/core/types'
import { EXCHANGE_RATE, EXCHANGE_RATE_AUTHORIZATION } from '../../../../src/modules/xr/entities'
import {
  createExchangeRate,
  grantExchangeRateAuthorization,
  rescaleExchangeRate,
  revokeExchangeRateAuthorization,
  setExchangeRateState,
  updateExchangeRate,
} from '../../../../src/modules/xr/handlers'
import { chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from '../../core/harness'

let t: TestDb

const SEC = 1_000_000_000n
const T0 = 1_800_000_000n * SEC
const timeAt = (height: number): bigint => T0 + BigInt(height) * SEC
const iso = (ns: bigint): string => new Date(Number(ns / SEC) * 1000).toISOString().replace('.000Z', 'Z')
const COUNCIL = 'verana1afk9zr2hn2jsac63h4hm60vl9z3e5u69gndzf7c99cqge3vzwjzsh3z8fv'
const FEEDER = 'verana13tg96vg08trvqrr8mnpwuyk4sypechr594qas2'
const OTHER = 'verana1plny607y8yqxl743kx4442pkml8vk7ycs4m8q0'

beforeEach(async () => {
  t = await openTestDb({}, [EXCHANGE_RATE, EXCHANGE_RATE_AUTHORIZATION])
  await t.db.transaction((trx) => ensureBlockPartitions(trx, 1, 1000))
})
afterEach(async () => {
  await t.close()
})

const msg = (name: string, value: Record<string, unknown>): DecodedMsg => ({
  typeUrl: `/verana.xr.v1.${name}`,
  value,
  inner: null,
})

const scheduled: bigint[] = []

async function run(
  handler: Handler,
  height: number,
  type: string,
  attrs: Record<string, string>,
  decoded: DecodedMsg,
  over: { origin?: 'TX' | 'PROPOSAL'; txHash?: string } = {}
): Promise<void> {
  const event: ChainEvent = chainEvent(type, attrs, { module: 'xr' })
  await t.db.transaction(async (trx) => {
    const ctx = handlerCtx(
      t,
      trx,
      height,
      timeAt(height),
      txBatch(decoded, { events: [event], origin: over.origin ?? 'PROPOSAL', txHash: over.txHash ?? 'D3A1' }),
      event
    )
    ctx.scheduleAt = (ns) => scheduled.push(ns)
    await handler(ctx)
    await t.items.flush(trx)
  })
}

const create = (height: number, id: number, validity = 60, over: Record<string, unknown> = {}) =>
  run(
    createExchangeRate,
    height,
    'create_exchange_rate',
    {
      xr_id: String(id),
      updated: iso(timeAt(height)),
      expires: iso(timeAt(height) + BigInt(validity) * SEC),
      anchor_epoch: '5',
    },
    msg('MsgCreateExchangeRate', {
      signer: COUNCIL,
      baseAssetType: 'FIAT',
      baseAsset: 'EUR',
      quoteAssetType: 'COIN',
      quoteAsset: 'uvna',
      rate: '1100000',
      rateScale: 6,
      validityDuration: `${validity}s`,
      ...over,
    })
  )

const ANCHOR = { anchor_rate: '1100000', anchor_epoch: '5' }

const update = (height: number, id: number, rate: string, signer = FEEDER, validity = 60, anchor = ANCHOR) =>
  run(
    updateExchangeRate,
    height,
    'update_exchange_rate',
    {
      xr_id: String(id),
      updated: iso(timeAt(height)),
      expires: iso(timeAt(height) + BigInt(validity) * SEC),
      ...anchor,
    },
    msg('MsgUpdateExchangeRate', { signer, id: String(id), rate }),
    { origin: 'TX' }
  )

const setState = (height: number, id: number, state: boolean) =>
  run(
    setExchangeRateState,
    height,
    'set_exchange_rate_state',
    { xr_id: String(id) },
    msg('MsgSetExchangeRateState', { signer: COUNCIL, id: String(id), ...(state ? { state } : {}) })
  )

const grant = (height: number, id: number, feeder: string, over: Record<string, unknown> = {}, txHash = 'D3A1') =>
  run(
    grantExchangeRateAuthorization,
    height,
    'grant_exchange_rate_authorization',
    { xr_id: String(id), feeder },
    msg('MsgGrantExchangeRateAuthorization', {
      signer: COUNCIL,
      xrId: String(id),
      feeder,
      expiration: iso(timeAt(height) + 3600n * SEC),
      ...over,
    }),
    { txHash }
  )

const revoke = (height: number, id: number, feeder: string, txHash = 'D3A1') =>
  run(
    revokeExchangeRateAuthorization,
    height,
    'revoke_exchange_rate_authorization',
    { xr_id: String(id), feeder },
    msg('MsgRevokeExchangeRateAuthorization', { signer: COUNCIL, xrId: String(id), feeder }),
    { txHash }
  )

const items = (type: string) => t.db('activity_items').where('entity_type', type).orderBy('id')
const rowsOf = (id: number) => t.db('exchange_rate_authorization_v').where('entry_id', id).orderBy('valid_from')

describe('create_exchange_rate (X2, X13)', () => {
  test('the pair, rate, scale and duration come from the message, the times from the event, state false', async () => {
    scheduled.length = 0
    await create(10, 1)
    expect(await t.db('exchange_rate_v').where('entry_id', 1).whereNull('valid_to').first()).toMatchObject({
      base_asset_type: 'FIAT',
      base_asset: 'EUR',
      quote_asset_type: 'COIN',
      quote_asset: 'uvna',
      rate: '1100000',
      rate_scale: 6,
      validity_duration: '60',
      expires: (timeAt(10) + 60n * SEC).toString(),
      updated: timeAt(10).toString(),
      state: false,
      last_feeder: null,
      created_at: timeAt(10).toString(),
      created_height: '10',
      expired_marked_for: null,
    })
    expect(scheduled).toEqual([timeAt(10) + 60n * SEC])
  })

  test('X13 X26 the item is the full state without created_*, previous {}, network scope, the council as signer', async () => {
    await create(10, 1)
    const [item] = await items('EXCHANGE_RATE')
    expect(item).toMatchObject({
      origin: 'PROPOSAL',
      entity_key: '1',
      event_module: 'xr',
      event_type: 'create_exchange_rate',
      previous: {},
      network: true,
      vs_ids: [],
      corporation_ids: [],
    })
    expect(item.changes).toEqual({
      id: '1',
      base_asset_type: 'FIAT',
      base_asset: 'EUR',
      quote_asset_type: 'COIN',
      quote_asset: 'uvna',
      rate: '1100000',
      rate_scale: 6,
      anchor_rate: '1100000',
      anchor_epoch: '5',
      validity_duration: '60s',
      expires: iso(timeAt(10) + 60n * SEC),
      state: false,
      updated: iso(timeAt(10)),
      last_feeder: null,
    })
  })

  test('the asset types may come as the node numbers; a zero scale and a larger rate are kept', async () => {
    await create(10, 1, 60, { baseAssetType: 3, quoteAssetType: 2, rateScale: undefined, rate: '18446744073709551615' })
    expect(await t.db('exchange_rate_v').where('entry_id', 1).whereNull('valid_to').first()).toMatchObject({
      base_asset_type: 'FIAT',
      quote_asset_type: 'COIN',
      rate_scale: 0,
      rate: '18446744073709551615',
    })
  })
})

describe('update_exchange_rate (X3, X8, X14, X24, A4)', () => {
  test('rate and feeder from the message, updated and expires from the event; previous holds the old values', async () => {
    await create(10, 1)
    scheduled.length = 0
    await update(20, 1, '1200000')
    const [, item] = await items('EXCHANGE_RATE')
    expect(item).toMatchObject({
      origin: 'TX',
      event_type: 'update_exchange_rate',
      changes: {
        rate: '1200000',
        updated: iso(timeAt(20)),
        expires: iso(timeAt(20) + 60n * SEC),
        last_feeder: FEEDER,
      },
      previous: {
        rate: '1100000',
        updated: iso(timeAt(10)),
        expires: iso(timeAt(10) + 60n * SEC),
        last_feeder: null,
      },
    })
    expect(await t.db('exchange_rate_v').where({ entry_id: 1, valid_to: null }).first()).toMatchObject({
      rate: '1200000',
      last_feeder: FEEDER,
    })
    expect(scheduled).toEqual([timeAt(20) + 60n * SEC])
  })

  test('A4 an update at a block time past the old expires carries expired false and usable true, with the previous values', async () => {
    await create(10, 1)
    await setState(11, 1, true)
    await update(100, 1, '1300000')
    const rows = await items('EXCHANGE_RATE')
    expect(rows[2].changes).toMatchObject({ expired: false, usable: true })
    expect(rows[2].previous).toMatchObject({ expired: true, usable: false })
  })

  test('A4 an update inside the validity carries neither flag', async () => {
    await create(10, 1)
    await setState(11, 1, true)
    await update(20, 1, '1300000')
    const rows = await items('EXCHANGE_RATE')
    expect(Object.keys(rows[2].changes)).not.toContain('expired')
    expect(Object.keys(rows[2].changes)).not.toContain('usable')
  })

  test('X24 only the row of the signer under the live key records the update', async () => {
    await create(10, 1)
    await grant(11, 1, FEEDER)
    await grant(11, 1, OTHER)
    await update(20, 1, '1200000')
    const feeder = await t.db('exchange_rate_authorization_v').where('feeder', FEEDER).whereNull('valid_to').first()
    const other = await t.db('exchange_rate_authorization_v').where('feeder', OTHER).whereNull('valid_to').first()
    expect(feeder).toMatchObject({ last_update_at: timeAt(20).toString(), last_update_height: '20' })
    expect(other).toMatchObject({ last_update_at: null, last_update_height: null })
  })

  test('accounts are stored in lower case: an upper-case signer finds the row and is the last feeder', async () => {
    await create(10, 1)
    await grant(11, 1, FEEDER)
    await update(20, 1, '1200000', FEEDER.toUpperCase())
    const row = await t.db('exchange_rate_authorization_v').where('feeder', FEEDER).whereNull('valid_to').first()
    expect(row).toMatchObject({ last_update_height: '20' })
    expect(await t.db('exchange_rate_v').where('entry_id', 1).whereNull('valid_to').first()).toMatchObject({
      last_feeder: FEEDER,
    })
  })

  test('X24 a replacement starts with no update, the row before keeps its own', async () => {
    await create(10, 1)
    await grant(11, 1, FEEDER)
    await update(20, 1, '1200000')
    await grant(30, 1, FEEDER, { maxDeviationBps: 500 })
    const rows = await t
      .db('exchange_rate_authorization_v')
      .where('feeder', FEEDER)
      .whereNull('valid_to')
      .orderBy('entry_id')
    expect(rows).toMatchObject([
      { deleted: true, last_update_height: '20' },
      { deleted: false, last_update_height: null },
    ])
  })

  test('a batch without a message reads the proto JSON of the event msg attribute', async () => {
    await create(10, 1)
    await grant(11, 1, FEEDER)
    const event = chainEvent(
      'update_exchange_rate',
      {
        xr_id: '1',
        updated: iso(timeAt(20)),
        expires: iso(timeAt(80)),
        ...ANCHOR,
        msg: JSON.stringify({ signer: FEEDER, id: '1', rate: '1300000' }),
      },
      { module: 'xr' }
    )
    await t.db.transaction(async (trx) => {
      await updateExchangeRate(handlerCtx(t, trx, 20, timeAt(20), txBatch(null, { events: [event] }), event))
      await t.items.flush(trx)
    })
    expect(await t.db('exchange_rate_v').where('entry_id', 1).whereNull('valid_to').first()).toMatchObject({
      rate: '1300000',
      last_feeder: FEEDER,
    })
  })

  test('a message without a rate fails, as one without a signer does', async () => {
    await create(10, 1)
    const noRate = (name: string, fields: Record<string, unknown>) =>
      run(
        name === 'create' ? createExchangeRate : updateExchangeRate,
        20,
        name === 'create' ? 'create_exchange_rate' : 'update_exchange_rate',
        { xr_id: name === 'create' ? '2' : '1', updated: iso(timeAt(20)), expires: iso(timeAt(80)), ...ANCHOR },
        msg(name === 'create' ? 'MsgCreateExchangeRate' : 'MsgUpdateExchangeRate', fields),
        { origin: 'TX' }
      )
    await expect(noRate('update', { signer: FEEDER, id: '1' })).rejects.toThrow(/no rate/)
    await expect(create(30, 2, 60, { rate: undefined })).rejects.toThrow(/no rate/)
  })

  test('an update of a rate the index does not hold fails', async () => {
    await expect(update(20, 7, '1')).rejects.toThrow(/not indexed/)
  })
})

describe('the rate anchor and rescale_exchange_rate', () => {
  const current = () => t.db('exchange_rate_v').where({ entry_id: 1, valid_to: null }).first()
  const rescale = (height: number, attrs: Record<string, string>) =>
    run(rescaleExchangeRate, height, 'rescale_exchange_rate', { xr_id: '1', ...attrs }, msg('MsgNone', {}))

  test('create anchors the message rate at the event epoch', async () => {
    await create(10, 1)
    expect(await current()).toMatchObject({ anchor_rate: '1100000', anchor_epoch: '5' })
  })

  test('an update lists the anchor only when it moves', async () => {
    await create(10, 1)
    await update(20, 1, '1200000', FEEDER, 60, { anchor_rate: '1200000', anchor_epoch: '6' })
    const [, item] = await items('EXCHANGE_RATE')
    expect(item.changes).toMatchObject({ anchor_rate: '1200000', anchor_epoch: '6' })
    expect(item.previous).toMatchObject({ anchor_rate: '1100000', anchor_epoch: '5' })
    await update(21, 1, '1210000', FEEDER, 60, { anchor_rate: '1200000', anchor_epoch: '6' })
    const [, , next] = await items('EXCHANGE_RATE')
    expect(Object.keys(next.changes)).not.toContain('anchor_rate')
    expect(Object.keys(next.changes)).not.toContain('anchor_epoch')
    expect(await current()).toMatchObject({ rate: '1210000', anchor_rate: '1200000', anchor_epoch: '6' })
  })

  test('a rescale changes scale, rate and anchor, and leaves updated and expires', async () => {
    await create(10, 1)
    const before = await current()
    await rescale(20, { rate_scale: '8', rate: '110000000', anchor_rate: '110000000' })
    const [, item] = await items('EXCHANGE_RATE')
    expect(item.event_type).toBe('rescale_exchange_rate')
    expect(item.changes).toEqual({ rate_scale: 8, rate: '110000000', anchor_rate: '110000000' })
    expect(item.previous).toEqual({ rate_scale: 6, rate: '1100000', anchor_rate: '1100000' })
    expect(await current()).toMatchObject({
      rate_scale: 8,
      rate: '110000000',
      anchor_rate: '110000000',
      anchor_epoch: '5',
      updated: before.updated,
      expires: before.expires,
    })
  })

  test('a rescale lists only what changed', async () => {
    await create(10, 1)
    await rescale(20, { rate_scale: '8', rate: '110000000', anchor_rate: '1100000' })
    const [, item] = await items('EXCHANGE_RATE')
    expect(item.changes).toEqual({ rate_scale: 8, rate: '110000000' })
  })

  test('a rescale of a rate the index does not hold fails', async () => {
    await expect(rescale(20, { rate_scale: '8', rate: '1', anchor_rate: '1' })).rejects.toThrow(/not indexed/)
  })
})

describe('set_exchange_rate_state (X4, X15, A4)', () => {
  test('state from the message; usable changes with it while the rate is unexpired', async () => {
    await create(10, 1)
    await setState(11, 1, true)
    await setState(12, 1, false)
    const rows = await items('EXCHANGE_RATE')
    expect([rows[1].changes, rows[1].previous]).toEqual([
      { state: true, usable: true },
      { state: false, usable: false },
    ])
    expect([rows[2].changes, rows[2].previous]).toEqual([
      { state: false, usable: false },
      { state: true, usable: true },
    ])
    expect(await t.db('exchange_rate_v').where({ entry_id: 1, valid_to: null }).first()).toMatchObject({ state: false })
  })

  test('an expired rate keeps usable false: the item carries the state only', async () => {
    await create(10, 1)
    await setState(100, 1, true)
    const rows = await items('EXCHANGE_RATE')
    expect(rows[1].changes).toEqual({ state: true })
    expect(rows[1].previous).toEqual({ state: false })
  })
})

describe('grant_exchange_rate_authorization (X5, X22, X25)', () => {
  test('a new key: one row, the five fields in the item, previous {}, marker and history fields stored', async () => {
    await grant(10, 1, FEEDER, { minInterval: '5s', maxDeviationBps: 300 })
    const [item] = await items('EXCHANGE_RATE_AUTHORIZATION')
    expect(item).toMatchObject({
      entity_key: `1/${FEEDER}`,
      origin: 'PROPOSAL',
      previous: {},
      network: true,
      changes: {
        xr_id: '1',
        feeder: FEEDER,
        expiration: iso(timeAt(10) + 3600n * SEC),
        min_interval: '5s',
        max_deviation_bps: 300,
      },
    })
    expect(await rowsOf(1)).toMatchObject([
      { granted_at: timeAt(10).toString(), granted_height: '10', deleted: false, last_update_at: null },
    ])
  })

  test('absent min_interval is 0s and absent max_deviation_bps is 0', async () => {
    await grant(10, 1, FEEDER)
    const [item] = await items('EXCHANGE_RATE_AUTHORIZATION')
    expect(item.changes).toMatchObject({ min_interval: '0s', max_deviation_bps: 0 })
  })

  test('X22 the expiration is cut to whole seconds', async () => {
    await grant(10, 1, FEEDER, { expiration: '2030-01-01T00:00:00.987Z' })
    expect(await rowsOf(1)).toMatchObject([
      { expiration: (BigInt(Date.parse('2030-01-01T00:00:00Z')) * 1_000_000n).toString() },
    ])
  })

  test('X22 a grant over a live key ends the row REPLACED at the block and starts a new row', async () => {
    await grant(10, 1, FEEDER, {}, 'AAAA')
    await grant(20, 1, FEEDER, { maxDeviationBps: 9 }, 'BBBB')
    const old = await t.db('exchange_rate_authorization_v').where('entry_id', 1).whereNull('valid_to').first()
    expect(old).toMatchObject({
      deleted: true,
      end_reason: 'REPLACED',
      deleted_at: timeAt(20).toString(),
      deleted_height: '20',
      deleted_tx_hash: 'BBBB',
    })
    const fresh = await t.db('exchange_rate_authorization_v').where('entry_id', 2).whereNull('valid_to').first()
    expect(fresh).toMatchObject({ deleted: false, max_deviation_bps: 9, granted_height: '20' })
    const rows = await items('EXCHANGE_RATE_AUTHORIZATION')
    expect(rows).toHaveLength(2)
    expect(rows[1].previous).toEqual({})
  })

  test('X22 a grant on a key whose last row is revoked starts a row and ends nothing', async () => {
    await grant(10, 1, FEEDER)
    await revoke(11, 1, FEEDER)
    await grant(12, 1, FEEDER)
    expect(await t.db('exchange_rate_authorization_v').whereNull('valid_to').orderBy('entry_id')).toMatchObject([
      { entry_id: '1', end_reason: 'REVOKED' },
      { entry_id: '2', end_reason: null, deleted: false },
    ])
  })

  test('an expired live row is still replaced with REPLACED (A23)', async () => {
    await grant(10, 1, FEEDER, { expiration: iso(timeAt(11)) })
    await grant(500, 1, FEEDER)
    expect(
      await t.db('exchange_rate_authorization_v').where('entry_id', 1).whereNull('valid_to').first()
    ).toMatchObject({
      end_reason: 'REPLACED',
    })
  })
})

describe('revoke_exchange_rate_authorization (X6, X25)', () => {
  test('the item carries the DeletedMarker fields, the row stays with REVOKED and the tx hash', async () => {
    await grant(10, 1, FEEDER)
    await revoke(20, 1, FEEDER, 'CCCC')
    const rows = await items('EXCHANGE_RATE_AUTHORIZATION')
    expect(rows[1]).toMatchObject({
      event_type: 'revoke_exchange_rate_authorization',
      entity_key: `1/${FEEDER}`,
      changes: {
        deleted: true,
        deleted_at: iso(timeAt(20)),
        deleted_height: '20',
        end_reason: 'REVOKED',
        deleted_tx_hash: 'CCCC',
      },
      network: true,
    })
    expect(await rowsOf(1)).toMatchObject([
      { valid_from: '10', valid_to: '20', deleted: false },
      { valid_from: '20', valid_to: null, deleted: true, end_reason: 'REVOKED', expiration: expect.any(String) },
    ])
  })

  test('a key with no live row fails', async () => {
    await expect(revoke(20, 1, FEEDER)).rejects.toThrow(/no live authorization/)
  })
})
