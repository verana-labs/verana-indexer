import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { buildRegistry } from '../../../../src/core/registry'
import xr from '../../../../src/modules/xr'
import { EXCHANGE_RATE, EXCHANGE_RATE_AUTHORIZATION } from '../../../../src/modules/xr/entities'
import { XR_PARAMS_ENTITY } from '../../../../src/modules/xr/params'
import { emptyBlocks, genesisDoc, MemorySource, SEC, T0 } from '../../../fixtures/core/apply/blocks'
import { items, makeApplier, openStepDb } from '../../core/apply/helpers'
import type { TestDb } from '../../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openStepDb([EXCHANGE_RATE, EXCHANGE_RATE_AUTHORIZATION, XR_PARAMS_ENTITY])
})
afterEach(async () => {
  await t.close()
})

const at = (n: number) => T0 + BigInt(n) * SEC
const iso = (ns: bigint): string => new Date(Number(ns / SEC) * 1000).toISOString().replace('.000Z', 'Z')
const G1 = at(-5)
const FEEDER = 'verana13tg96vg08trvqrr8mnpwuyk4sypechr594qas2'
const OTHER = 'verana1plny607y8yqxl743kx4442pkml8vk7ycs4m8q0'

const rate = (id: number, over: Record<string, unknown> = {}) => ({
  id: String(id),
  base_asset_type: 'FIAT',
  base_asset: 'EUR',
  quote_asset_type: 'COIN',
  quote_asset: 'uvna',
  rate: '1670000',
  rate_scale: 6,
  anchor_rate: '1600000',
  anchor_epoch: '3',
  validity_duration: '60s',
  expires: iso(at(1000)),
  state: true,
  updated: iso(at(-60)),
  ...over,
})
const auth = (xrId: number, feeder: string, over: Record<string, unknown> = {}) => ({
  xr_id: String(xrId),
  feeder,
  expiration: iso(at(5000)),
  min_interval: '5s',
  max_deviation_bps: 1000,
  ...over,
})
const app = (rates: unknown[], auths: unknown[]) => ({
  gf: { network_governance: { vpr_id: 'test' } },
  xr: {
    params: { twap_window: '3600s' },
    exchange_rates: rates,
    next_exchange_rate_id: String(rates.length),
    exchange_rate_authorizations: auths,
  },
})

const registry = () => buildRegistry([xr])
const first = (state: unknown, blocks = emptyBlocks(1, 9, T0)) =>
  makeApplier(t, new MemorySource(genesisDoc('test-1', 1, G1, state), blocks), { registry: registry() }).run()
const restart = (state: unknown, time = at(60)) =>
  makeApplier(t, new MemorySource(genesisDoc('test-2', 10, time, state), emptyBlocks(10, 3, time + SEC, 'test-2')), {
    registry: registry(),
  }).run()
const itemsOf = async (type: string) => (await items(t.db)).filter((i) => i.entity_type === type)

describe('restart reads', () => {
  test('the held rates are read once per chunk, and not at a first genesis', async () => {
    const reads: string[] = []
    const listener = (q: { sql: string }) => {
      if (q.sql.startsWith('select') && q.sql.includes('"exchange_rate_v"') && /"entry_id" in \(/.test(q.sql))
        reads.push(q.sql)
    }
    const rates = Array.from({ length: 6 }, (_, i) => rate(i + 1))
    t.db.on('query', listener)
    try {
      await first(app(rates, []))
      expect(reads).toHaveLength(0)
      await restart(app(rates, []))
      expect(reads).toHaveLength(1)
    } finally {
      t.db.removeListener('query', listener)
    }
  })
})

describe('X11 X12 genesis seeding', () => {
  test('one GENESIS item per rate and per authorization, previous {}, the fields of the export only', async () => {
    const result = await first(
      app(
        [rate(1, { expires: `${iso(at(1000)).slice(0, 19)}.700Z`, updated: `${iso(at(-60)).slice(0, 19)}.400Z` })],
        [auth(1, FEEDER, { min_interval: undefined })]
      )
    )
    expect(result.error).toBeNull()
    const [r] = await itemsOf('EXCHANGE_RATE')
    expect(r).toMatchObject({
      origin: 'GENESIS',
      entity_key: '1',
      height: '1',
      time_ns: G1.toString(),
      event_type: null,
      attributes: {},
      previous: {},
    })
    expect(r.changes).toEqual({
      id: '1',
      base_asset_type: 'FIAT',
      base_asset: 'EUR',
      quote_asset_type: 'COIN',
      quote_asset: 'uvna',
      rate: '1670000',
      rate_scale: 6,
      anchor_rate: '1600000',
      anchor_epoch: '3',
      validity_duration: '60s',
      expires: iso(at(1000)),
      state: true,
      updated: iso(at(-60)),
      last_feeder: null,
    })
    const [a] = await itemsOf('EXCHANGE_RATE_AUTHORIZATION')
    expect(a).toMatchObject({ origin: 'GENESIS', entity_key: `1/${FEEDER}`, previous: {} })
    expect(a.changes).toEqual({
      xr_id: '1',
      feeder: FEEDER,
      expiration: iso(at(5000)),
      min_interval: '0s',
      max_deviation_bps: 1000,
    })
  })

  test('X10 A14 A19 created_at, created_height, granted_* are the genesis ones, last_feeder and last_update null', async () => {
    await first(app([rate(1)], [auth(1, FEEDER)]))
    expect(await t.db('exchange_rate_v').where('entry_id', 1).first()).toMatchObject({
      created_at: G1.toString(),
      created_height: '1',
      last_feeder: null,
      expired_marked_for: null,
    })
    expect(await t.db('exchange_rate_authorization_v').where('entry_id', 1).first()).toMatchObject({
      granted_at: G1.toString(),
      granted_height: '1',
      last_update_at: null,
      deleted: false,
    })
  })

  test('X17 a rate already expired at the genesis is marked: no expiry item; one reaching its expires later gets one', async () => {
    await first(app([rate(1, { expires: iso(at(-10)) }), rate(2, { base_asset: 'GBP', expires: iso(at(3)) })], []))
    const expiry = (await items(t.db)).filter((i) => i.origin === 'END_BLOCK')
    expect(expiry.map((i) => [i.entity_key, i.height])).toEqual([['2', '4']])
    expect(await t.db('exchange_rate_v').where({ entry_id: 1 }).first()).toMatchObject({
      expired_marked_for: at(-10).toString(),
    })
  })
})

describe('restart compare (X23, A24, A25)', () => {
  const base = app([rate(1), rate(2, { base_asset: 'GBP' })], [auth(1, FEEDER), auth(2, OTHER)])

  test('an equal export gives no item and no new version', async () => {
    await first(base)
    const before = (await items(t.db)).length
    expect((await restart(base)).error).toBeNull()
    expect((await items(t.db)).slice(before)).toEqual([])
    expect(await t.db('exchange_rate_v').where({ entry_id: 1 })).toHaveLength(1)
    expect(await t.db('exchange_rate_authorization_v').where({ entry_id: 1 })).toHaveLength(1)
  })

  test('a changed authorization ends the live row REPLACED at the genesis and starts a row with a GENESIS item', async () => {
    await first(base)
    const before = (await items(t.db)).length
    const changed = app(
      [rate(1), rate(2, { base_asset: 'GBP' })],
      [auth(1, FEEDER, { max_deviation_bps: 7 }), auth(2, OTHER)]
    )
    expect((await restart(changed)).error).toBeNull()
    const added = (await items(t.db)).slice(before)
    expect(added.map((i) => [i.origin, i.entity_type, i.entity_key])).toEqual([
      ['GENESIS', 'EXCHANGE_RATE_AUTHORIZATION', `1/${FEEDER}`],
    ])
    expect(added[0].changes).toMatchObject({ max_deviation_bps: 7 })
    expect(added[0].previous).toEqual({})
    expect(
      await t.db('exchange_rate_authorization_v').where({ entry_id: 1 }).whereNull('valid_to').first()
    ).toMatchObject({
      deleted: true,
      end_reason: 'REPLACED',
      deleted_at: at(60).toString(),
      deleted_height: '10',
      deleted_tx_hash: null,
    })
    expect(
      await t.db('exchange_rate_authorization_v').whereNull('valid_to').where('deleted', false).orderBy('entry_id')
    ).toMatchObject([
      { entry_id: '2', max_deviation_bps: 1000 },
      { entry_id: '3', xr_id: '1', max_deviation_bps: 7, granted_at: at(60).toString(), granted_height: '10' },
    ])
  })

  test('a live authorization absent from the export ends GENESIS_REMOVED', async () => {
    await first(base)
    const result = await restart(app([rate(1), rate(2, { base_asset: 'GBP' })], [auth(1, FEEDER)]))
    expect(result.error).toBeNull()
    expect(
      await t.db('exchange_rate_authorization_v').where({ entry_id: 2 }).whereNull('valid_to').first()
    ).toMatchObject({
      deleted: true,
      end_reason: 'GENESIS_REMOVED',
      deleted_height: '10',
      deleted_at: at(60).toString(),
    })
    const removed = (await itemsOf('EXCHANGE_RATE_AUTHORIZATION')).filter(
      (i) => i.origin === 'GENESIS' && i.height === '10'
    )
    expect(removed).toHaveLength(1)
    expect(removed[0].changes).toMatchObject({ deleted: true, end_reason: 'GENESIS_REMOVED' })
  })

  test('a changed rate keeps its creation and feeder and writes a GENESIS item; a rate expired meanwhile is marked', async () => {
    await first(base)
    await t.db('exchange_rate_v').where({ entry_id: 1 }).update({ last_feeder: FEEDER })
    const before = (await items(t.db)).length
    const changed = app(
      [rate(1, { rate: '1', expires: iso(at(20)) }), rate(2, { base_asset: 'GBP' })],
      [auth(1, FEEDER), auth(2, OTHER)]
    )
    expect((await restart(changed, at(60))).error).toBeNull()
    const added = (await items(t.db)).slice(before)
    expect(added.map((i) => [i.origin, i.entity_type, i.entity_key])).toEqual([['GENESIS', 'EXCHANGE_RATE', '1']])
    expect(added[0].changes).toMatchObject({ rate: '1', last_feeder: FEEDER })
    expect(await t.db('exchange_rate_v').where({ entry_id: 1 }).whereNull('valid_to').first()).toMatchObject({
      rate: '1',
      last_feeder: FEEDER,
      created_at: G1.toString(),
      created_height: '1',
      expired_marked_for: at(20).toString(),
    })
  })

  test('A25 a rate the index holds that the export lacks stops the restart', async () => {
    await first(base)
    const result = await restart(app([rate(1)], [auth(1, FEEDER)]))
    expect(result.status).not.toBe('done')
    expect(JSON.stringify(result.error)).toMatch(/lacks exchange rates/)
  })

  test('a rate new in the export is seeded with a GENESIS item', async () => {
    await first(app([rate(1)], []))
    const before = (await items(t.db)).length
    expect((await restart(app([rate(1), rate(2, { base_asset: 'GBP' })], []))).error).toBeNull()
    expect((await items(t.db)).slice(before).map((i) => [i.entity_type, i.entity_key])).toEqual([
      ['EXCHANGE_RATE', '2'],
    ])
  })
})
