import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { encodeTimeNs } from '../../../../src/core/encode'
import { loadRegistry } from '../../../../src/core/registry'
import type { Fields } from '../../../../src/core/types'
import { ECOSYSTEM_BAR } from '../../../../src/modules/td/bars'
import { EPOCH } from '../../../../src/modules/td/epoch'
import { type EpochState, setEpochState } from '../../../../src/modules/td/epoch_state'
import { insertMint } from '../../../../src/modules/td/mints'
import { insertSanction } from '../../../../src/modules/td/sanction_rows'
import { TRUST_DEPOSIT } from '../../../../src/modules/td/trust_deposit'
import { withoutM6 } from '../../../helper/m5a1_fields'
import { M0_DIR } from '../../../helper/recordings'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { chainEvent, handlerCtx, txBatch } from '../../core/harness'
import { type ApiFixture, openApiFixture } from '../harness'

// TD-QRY-1, -3, -7 to -13, ES-QRY-4 and the completions, on the m0 export with the td state written as the handlers do
const SHAPE = { milestone: 'M5a2', closed: true } as const
const NS = 1_000_000_000n
const SCALE = 10n ** 18n

// biome-ignore lint/suspicious/noExplicitAny: tests read the bodies freely
type Any = any

let fx: ApiFixture
let last = 0
// the participation deposit under test: entry 2 of the export, an ISSUER of schema 19 held by the service 103
let owner = ''
let eco = ''
let controller = ''
let tm: (h: number) => bigint

const at = (h: number) => ({ 'At-Block-Height': String(h) })
const ok = async (url: string, h?: number): Promise<Any> => {
  const r = await fx.get(url, h === undefined ? {} : at(h))
  expect({ url, status: r.status }).toEqual({ url, status: 200 })
  return r.json
}
const status = async (url: string, h?: number) => (await fx.get(url, h === undefined ? {} : at(h))).status

const scaled = (text: string): bigint => {
  const [whole, fraction = ''] = text.split('.')
  return BigInt(whole) * SCALE + BigInt(fraction.padEnd(18, '0'))
}
const text = (v: bigint): string => `${v / SCALE}.${(v % SCALE).toString().padStart(18, '0')}`
const decline = (peg: bigint, rate: bigint): bigint => (peg * (SCALE - rate)) / SCALE
const iso = (ns: bigint): string => {
  const base = new Date(Number(ns / NS) * 1000).toISOString().slice(0, 19)
  const frac = (ns % NS).toString().padStart(9, '0').replace(/0+$/, '')
  return `${base}${frac === '' ? '' : `.${frac}`}Z`
}

const RATE = scaled('0.001')
const PEG0 = scaled('100')
// closes: epoch 0 at 100, epochs 1 and 2 at 300 (one block), epoch 3 at 925
const PEG_E0 = decline(PEG0, RATE)
const PEG_E1 = decline(PEG_E0, RATE)
const PEG_E2 = decline(PEG_E1, RATE)
const PEG_E3 = decline(PEG_E2, RATE)

beforeAll(async () => {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(M0_DIR, f))
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
  const { db, store } = fx.t
  // the replay wrote the td state of the recording; the test writes its own, as the handlers do
  await db.raw(
    'TRUNCATE trust_deposit_v, ecosystem_bar_v, ecosystem_bar_keys, epoch_v, td_epoch_state, td_mint, td_sanction RESTART IDENTITY'
  )
  await db('activity_items').whereIn('entity_type', ['TRUST_DEPOSIT', 'ECOSYSTEM_BAR', 'EPOCH']).delete()
  last = Number((await db('indexer_state').first('processed_height')).processed_height)
  const times = new Map<number, bigint>(
    (await db('blocks').select('height', 'time_ns')).map((b: Any) => [Number(b.height), BigInt(b.time_ns)])
  )
  tm = (h) => times.get(h) as bigint
  const part = await db('participation_trust_deposit_v').where({ entry_id: '2' }).whereNull('valid_to').first()
  const service = await db('verifiable_service_v').where({ entry_id: part.vs_id }).whereNull('valid_to').first()
  owner = String(service.corporation_id)
  const schema = await db('credential_schema_v').where({ entry_id: part.schema_id }).whereNull('valid_to').first()
  eco = String(schema.ecosystem_id)
  const ecoRow = await db('ecosystem_v').where({ entry_id: eco }).whereNull('valid_to').first()
  controller = String(
    (await db('verifiable_service_v').where({ entry_id: ecoRow.vs_id }).whereNull('valid_to').first()).corporation_id
  )
  const segments = await db('segments').orderBy('seq')
  const origin = BigInt(segments[0].genesis_time_ns) / NS

  const state = (h: number, over: Partial<EpochState>): EpochState => ({
    height: h,
    timeNs: tm(h),
    kind: 'CLOSE',
    peg: text(PEG0),
    gas: '0.500000000000000000',
    epochOrigin: origin,
    lastClosedEpoch: null,
    pegEpoch: null,
    pegHeight: 1,
    pegTimeNs: BigInt(segments[0].genesis_time_ns),
    ...over,
  })
  const closes: [number, number, bigint][] = [
    [100, 0, PEG_E0],
    [300, 2, PEG_E2],
    [925, 3, PEG_E3],
  ]
  await db.transaction(async (trx) => {
    await setEpochState(trx, state(1, { kind: 'GENESIS', timeNs: BigInt(segments[0].genesis_time_ns) }))
    for (const [h, n, peg] of closes)
      await setEpochState(
        trx,
        state(h, {
          peg: text(peg),
          gas: `0.${String(500 + n).padStart(3, '0')}000000000000000`,
          lastClosedEpoch: n,
          pegEpoch: n,
          pegHeight: h,
          pegTimeNs: tm(h),
        })
      )
    // the restart genesis repeats the state in force
    await setEpochState(
      trx,
      state(919, {
        kind: 'GENESIS',
        timeNs: BigInt(segments[1].genesis_time_ns),
        peg: text(PEG_E2),
        gas: '0.502000000000000000',
        lastClosedEpoch: 2,
        pegEpoch: null,
        pegHeight: 919,
        pegTimeNs: BigInt(segments[1].genesis_time_ns),
      })
    )
    const epochs: [number, number, bigint][] = [
      [0, 100, PEG_E0],
      [1, 300, PEG_E1],
      [2, 300, PEG_E2],
      [3, 925, PEG_E3],
    ]
    for (const [n, h, peg] of epochs) {
      const fields: Fields = {
        epoch: n,
        closed_height: h,
        closed_at: tm(h),
        tu_peg_value: text(peg),
        tu_decay_rate: text(RATE),
        applied_tu_decay_rate: null,
        network_gas_price_native: `0.${String(500 + n).padStart(3, '0')}000000000000000`,
        network_gas_price_native_target: n === 1 ? null : '0.600000000000000000',
        network_gas_price_error: n === 1 ? 'no rate' : null,
        payout_error: null,
      }
      await store.write(trx, EPOCH, n, h, fields)
    }
    // trust deposits of the owner: a clean one, then slashed, then excluded and repaid
    const td = (over: Fields): Fields => ({
      corporation_id: Number(owner),
      tu: '5',
      fiat_cost: '2',
      unrepaid_slash: '0',
      unrepaid_fiat: '0',
      slash_count: 0,
      excluded: false,
      ...over,
    })
    await store.write(trx, TRUST_DEPOSIT, Number(owner), 370, td({}))
    await store.write(
      trx,
      TRUST_DEPOSIT,
      Number(owner),
      380,
      td({ tu: '3', unrepaid_slash: '2', unrepaid_fiat: '1.5', slash_count: 1 })
    )
    await store.write(trx, TRUST_DEPOSIT, Number(owner), 420, td({ tu: '3', excluded: true }))
    // the bar of the owner in the ecosystem, from 380 to 390 (cleared), again from 395
    const key = `${eco}/${owner}`
    const entry = await store.newEntry(trx, ECOSYSTEM_BAR, key)
    const entries = [{ vs_id: String(part.vs_id), schema_id: String(part.schema_id), role: 'ISSUER' }]
    await store.write(trx, ECOSYSTEM_BAR, entry, 380, {
      ecosystem_id: Number(eco),
      corporation_id: Number(owner),
      participations: entries,
    })
    await store.write(trx, ECOSYSTEM_BAR, entry, 390, {
      deleted: true,
      deleted_at: tm(390),
      deleted_height: 390,
      end_reason: 'CLEARED',
      deleted_tx_hash: 'AB'.repeat(32),
    })
    const again = await store.newEntry(trx, ECOSYSTEM_BAR, key)
    await store.write(trx, ECOSYSTEM_BAR, again, 395, {
      ecosystem_id: Number(eco),
      corporation_id: Number(owner),
      participations: entries,
    })
    const base = {
      origin: 'TX',
      txHash: 'CD'.repeat(32),
      msgIndex: 0,
      proposalId: null,
      msg: 'MsgSlashPtd',
      msgTypeUrl: '/verana.td.v1.MsgSlash',
      msgType: 'SLASH',
      signer: 'verana1signer',
      actingCorporationId: Number(controller),
      corporationId: Number(owner),
    }
    await insertSanction(trx, {
      ...base,
      kind: 'NETWORK_SLASH',
      height: 380,
      timeNs: tm(380),
      percent: '0.4',
      exclude: false,
      tuAmount: '2',
      slashedFiat: '1.5',
    })
    await insertSanction(trx, {
      ...base,
      kind: 'ECOSYSTEM_SLASH',
      height: 382,
      timeNs: tm(382),
      vsId: Number(part.vs_id),
      schemaId: Number(part.schema_id),
      role: 'ISSUER',
      ecosystemId: Number(eco),
      ptdEntryId: 2,
      barChange: 'added',
    })
    await insertSanction(trx, {
      ...base,
      kind: 'REPAYMENT',
      height: 385,
      timeNs: tm(385),
      debtTu: '1',
      debtFiat: '1',
      repayAmount: '7',
      fundingAccount: 'verana1funder',
    })
    await insertSanction(trx, { ...base, kind: 'CORPORATION_EXCLUSION', height: 420, timeNs: tm(420), excluded: true })
    const mint = {
      txHash: 'EF'.repeat(32),
      msgIndex: 1,
      msg: 'MsgValidateOnboarding',
      corporationId: Number(owner),
      vsId: Number(part.vs_id),
      schemaId: Number(part.schema_id),
      role: 'ISSUER',
      ecosystemId: Number(eco),
      amount: '1000',
      mintedTu: '4.000000000000000000',
      mintedFiat: '399.600000000000000000',
      tuPegValue: text(PEG_E0),
    }
    await insertMint(trx, { ...mint, height: 370, timeNs: tm(370), accreditationId: 5 })
    await insertMint(trx, {
      ...mint,
      height: 372,
      timeNs: tm(372),
      msg: 'MsgRecordCredentialIssuance',
      accreditationId: null,
    })
    await insertMint(trx, {
      ...mint,
      height: 400,
      timeNs: tm(400),
      corporationId: Number(controller),
      vsId: 9999,
      schemaId: 1,
      ecosystemId: 2,
    })
  })
}, 600000)

afterAll(async () => {
  await fx?.close()
})

// the owner's deposit: clean from 370, slashed from 380, excluded and no longer slashed from 420; the bar is live from
// 380 to 390 and again from 395; the peg is that of epoch 2 from 300 and of epoch 3 from 925
describe('TD-QRY-1 get', () => {
  test('X1 the object has the registry shape and the ledger of the block', async () => {
    const body = await ok(`/v5/trust-deposit/get/${owner}`, 386)
    expect(Object.keys(body).slice(0, 2)).toEqual(['block_height', 'trust_deposit'])
    const td = body.trust_deposit
    expectRegistryShape('TrustDeposit', td, SHAPE)
    expect(td).toMatchObject({
      corporation_id: owner,
      tu: '3.000000000000000000',
      fiat_cost: '2.000000000000000000',
      unrepaid_slash: '2.000000000000000000',
      unrepaid_fiat: '1.500000000000000000',
      slash_count: 1,
      excluded: false,
      barred: true,
      tu_peg_value: text(PEG_E2),
      last_slashed: iso(tm(380)),
      last_slashed_height: '380',
      last_repaid: iso(tm(385)),
      last_repaid_height: '385',
    })
  })

  test('X1 fiat_value is tu x the peg of the block, cut down to 18 digits', async () => {
    for (const [h, peg] of [
      [370, PEG_E2],
      [919, PEG_E2],
      [last, PEG_E3],
    ] as const) {
      const td = (await ok(`/v5/trust-deposit/get/${owner}`, h)).trust_deposit
      const tu = scaled(td.tu)
      expect({ h, v: td.fiat_value, peg: td.tu_peg_value }).toEqual({ h, v: text((tu * peg) / SCALE), peg: text(peg) })
    }
  })

  test('X1 the counts of participations, barred participations and bars', async () => {
    const at400 = await fx.t
      .db('participation_trust_deposit_v as p')
      .join('verifiable_service_v as s', 's.entry_id', 'p.vs_id')
      .where('p.valid_from', '<=', 400)
      .where((b) => b.whereNull('p.valid_to').orWhere('p.valid_to', '>', 400))
      .where('s.valid_from', '<=', 400)
      .where((b) => b.whereNull('s.valid_to').orWhere('s.valid_to', '>', 400))
      .where('p.deleted', false)
      .where('s.corporation_id', owner)
      .count('* as n')
    const td = (await ok(`/v5/trust-deposit/get/${owner}`, 400)).trust_deposit
    expect(Number(at400[0].n)).toBeGreaterThan(0)
    expect(td.participations).toBe(Number(at400[0].n))
    expect(td.barred_participations).toBe(0)
    expect(td.ecosystem_bars).toBe(1)
    expect((await ok(`/v5/trust-deposit/get/${owner}`, 392)).trust_deposit.ecosystem_bars).toBe(0)
  })

  test('X1 repay_amount is the unrepaid fiat over P of the first rate entry, rounded up, only while unrepaid', async () => {
    const params = await fx.t.db('module_params_td_v').whereNull('valid_to').first('main_fiat_currency')
    const rate = await fx.t
      .db('exchange_rate_v')
      .whereNull('valid_to')
      .where({
        base_asset_type: 'FIAT',
        base_asset: params.main_fiat_currency,
        quote_asset_type: 'COIN',
        quote_asset: 'uvna',
      })
      .orderBy('entry_id')
      .first()
    const price = (10n ** BigInt(rate.rate_scale) * SCALE) / BigInt(rate.rate)
    const debt = scaled('1.5')
    const units = debt % price === 0n ? debt / price : debt / price + 1n
    expect((await ok(`/v5/trust-deposit/get/${owner}`, 386)).trust_deposit.repay_amount).toEqual({
      denom: 'uvna',
      amount: units.toString(),
    })
    expect((await ok(`/v5/trust-deposit/get/${owner}`, 371)).trust_deposit.repay_amount).toBeNull()
    expect((await ok(`/v5/trust-deposit/get/${owner}`, 421)).trust_deposit.repay_amount).toBeNull()
  })

  test('X2 404 before the deposit, for a corporation without one and 400 for a bad id', async () => {
    expect(await status(`/v5/trust-deposit/get/${owner}`, 369)).toBe(404)
    expect(await status('/v5/trust-deposit/get/999999')).toBe(404)
    expect(await status('/v5/trust-deposit/get/abc')).toBe(400)
    expect(await status(`/v5/trust-deposit/get/${owner}`, last + 1)).toBe(400)
  })
})

describe('TD-QRY-3 history', () => {
  test('X3 404 before the deposit and the envelope after it', async () => {
    expect(await status(`/v5/trust-deposit/history/${owner}`, 369)).toBe(404)
    const body = await ok(`/v5/trust-deposit/history/${owner}?limit=5`)
    expect(body.entity_type).toBe('TRUST_DEPOSIT')
    expect(body.entity_key).toBe(owner)
    expect(body.activity).toEqual([])
    expect(await status(`/v5/trust-deposit/history/${owner}?limit=0`)).toBe(400)
  })
})

describe('TD-QRY-7 and -8 bars', () => {
  test('X5 the live bar of the pair, the registry shape and the list of participations', async () => {
    const body = await ok(`/v5/trust-deposit/bar?ecosystem_id=${eco}&corporation_id=${owner}`)
    expectRegistryShape('EcosystemBar', body.ecosystem_bar, SHAPE)
    expect(body.ecosystem_bar).toMatchObject({
      ecosystem_id: eco,
      corporation_id: owner,
      deleted: false,
      end_reason: null,
    })
    expect(body.ecosystem_bar.participations).toHaveLength(1)
    expect(Object.keys(body.ecosystem_bar.participations[0]).sort()).toEqual(['role', 'schema_id', 'vs_id'])
  })

  test('X5 between the bars the cleared one is answered, with the list as before the removal', async () => {
    const body = await ok(`/v5/trust-deposit/bar?ecosystem_id=${eco}&corporation_id=${owner}`, 392)
    expect(body.ecosystem_bar).toMatchObject({ deleted: true, end_reason: 'CLEARED', deleted_height: '390' })
    expect(body.ecosystem_bar.participations).toHaveLength(1)
    expect(await status(`/v5/trust-deposit/bar?ecosystem_id=${eco}&corporation_id=${owner}`, 379)).toBe(404)
  })

  test('X5 expand gives the participation summaries of the keys', async () => {
    const body = await ok(
      `/v5/trust-deposit/bar?ecosystem_id=${eco}&corporation_id=${owner}&expand=participations`,
      400
    )
    const [one] = body.ecosystem_bar.participations
    expectRegistryShape('ParticipationSummary', one, SHAPE)
    expect(one).toMatchObject({ vs_id: '103', schema_id: '19', role: 'ISSUER' })
  })

  test('X5 400 for a missing or malformed parameter', async () => {
    for (const q of [
      '',
      `ecosystem_id=${eco}`,
      `corporation_id=${owner}`,
      `ecosystem_id=${eco}&corporation_id=${owner}&expand=x`,
    ])
      expect({ q, s: await status(`/v5/trust-deposit/bar?${q}`) }).toEqual({ q, s: 400 })
  })

  test('X6 the list needs a filter, hides cleared rows unless asked, and pages by id', async () => {
    expect(await status('/v5/trust-deposit/bars')).toBe(400)
    const live = await ok(`/v5/trust-deposit/bars?corporation_id=${owner}`)
    expect(live.ecosystem_bars).toHaveLength(1)
    const all = await ok(`/v5/trust-deposit/bars?corporation_id=${owner}&include_deleted=true`)
    expect(all.ecosystem_bars.map((b: Any) => b.deleted)).toEqual([false, true])
    expect(Number(all.ecosystem_bars[0].id)).toBeGreaterThan(Number(all.ecosystem_bars[1].id))
    for (const b of all.ecosystem_bars) expectRegistryShape('EcosystemBar', b, SHAPE)
    const byEco = await ok(`/v5/trust-deposit/bars?ecosystem_id=${eco}&limit=1`)
    expect(byEco.ecosystem_bars).toHaveLength(1)
  })
})

describe('TD-QRY-9 gas price', () => {
  test('X7 the price of the epoch in progress and its end', async () => {
    const body = await ok('/v5/trust-deposit/gas-price', 310)
    expectRegistryShape('GasPrice', body, SHAPE)
    expect(Object.keys(body)).toEqual([
      'block_height',
      'network_gas_price',
      'network_gas_price_native',
      'epoch',
      'epoch_ends',
      'max_gas_per_msg_type',
    ])
    const origin = BigInt((await fx.t.db('segments').orderBy('seq').first()).genesis_time_ns) / NS
    expect(body).toMatchObject({ epoch: '3', network_gas_price_native: '0.502000000000000000' })
    expect(body.epoch_ends).toBe(iso((origin + 4n * 60n) * NS))
  })

  test('X7 epoch 0 before any close', async () => {
    const body = await ok('/v5/trust-deposit/gas-price', 50)
    expect(body.epoch).toBe('0')
    expect(body.network_gas_price_native).toBe('0.500000000000000000')
  })
})

describe('TD-QRY-10 epochs', () => {
  test('X8 the closed epochs newest first, one row each, in the registry shape', async () => {
    const body = await ok('/v5/trust-deposit/epochs')
    expect(Object.keys(body)).toEqual(['block_height', 'epoch_origin', 'epoch_length', 'epochs'])
    expectRegistryShape('ListEpochsResponse', body, { milestone: 'M5a2' })
    expect(body.epoch_length).toBe('60s')
    expect(body.epochs.map((e: Any) => e.epoch)).toEqual(['3', '2', '1', '0'])
    for (const e of body.epochs) expectRegistryShape('Epoch', e, { ...SHAPE, milestone: 'M6' })
    const origin = BigInt((await fx.t.db('segments').orderBy('seq').first()).genesis_time_ns) / NS
    const two = body.epochs[1]
    expect(two).toMatchObject({
      closed_height: '300',
      closed_at: iso(tm(300)),
      tu_peg_value: text(PEG_E2),
      applied_tu_decay_rate: null,
      starts: iso((origin + 120n) * NS),
      ends: iso((origin + 180n) * NS),
    })
    expect(body.epochs[2]).toMatchObject({ network_gas_price_native_target: null, network_gas_price_error: 'no rate' })
    // the ds closes of the recording are the payouts of the epochs
    expect(body.epochs.map((e: Any) => e.payout_status)).toEqual(['PAID', 'PAID', 'PAID', 'PAID'])
  })

  test('X8 the height bounds the rows and min_id and max_id bound the epoch number', async () => {
    expect((await ok('/v5/trust-deposit/epochs', 299)).epochs.map((e: Any) => e.epoch)).toEqual(['0'])
    expect((await ok('/v5/trust-deposit/epochs', 50)).epochs).toEqual([])
    expect((await ok('/v5/trust-deposit/epochs?min_id=1&max_id=3&sort=id')).epochs.map((e: Any) => e.epoch)).toEqual([
      '1',
      '2',
    ])
    expect((await ok('/v5/trust-deposit/epochs?limit=2')).epochs.map((e: Any) => e.epoch)).toEqual(['3', '2'])
  })

  test('X8 payout_status keeps the epochs with that status and refuses an unknown one', async () => {
    expect((await ok('/v5/trust-deposit/epochs?payout_status=PAID')).epochs.map((e: Any) => e.epoch)).toEqual([
      '3',
      '2',
      '1',
      '0',
    ])
    expect((await ok('/v5/trust-deposit/epochs?payout_status=FAILED')).epochs).toEqual([])
    expect(await status('/v5/trust-deposit/epochs?payout_status=paid')).toBe(400)
  })
})

describe('TD-QRY-11 tu peg value', () => {
  test('X9 the default instant is the response block time', async () => {
    const body = await ok('/v5/trust-deposit/tu-peg-value', 310)
    expectRegistryShape('TuPegValue', body, SHAPE)
    expect(Object.keys(body)).toEqual([
      'block_height',
      'at',
      'tu_peg_value',
      'last_closed_epoch',
      'updated_height',
      'updated_at',
      'next_tu_peg_value',
      'next_epoch_ends',
    ])
    expect(body).toMatchObject({
      at: iso(tm(310)),
      tu_peg_value: text(PEG_E2),
      last_closed_epoch: '2',
      updated_height: '300',
      updated_at: iso(tm(300)),
      next_tu_peg_value: text(decline(PEG_E2, RATE)),
    })
  })

  test('X9 the value at an instant is that of the last block at or before it, to the nanosecond', async () => {
    const url = (ns: bigint) => `/v5/trust-deposit/tu-peg-value?at=${encodeURIComponent(iso(ns))}`
    expect((await ok(url(tm(100)))).tu_peg_value).toBe(text(PEG_E0))
    expect((await ok(url(tm(100) - 1n))).tu_peg_value).toBe(text(PEG0))
    expect((await ok(url(tm(299)))).last_closed_epoch).toBe('0')
    expect((await ok(url(tm(300)))).last_closed_epoch).toBe('2')
  })

  test('X9 the genesis value stands before the first block with last_closed_epoch null', async () => {
    const t0 = BigInt((await fx.t.db('segments').orderBy('seq').first()).genesis_time_ns)
    const body = await ok(`/v5/trust-deposit/tu-peg-value?at=${encodeURIComponent(iso(t0))}`)
    expect(body).toMatchObject({ tu_peg_value: text(PEG0), last_closed_epoch: null, updated_height: '1' })
  })

  test('X9 400 before the genesis time, after the response block time and for a malformed time', async () => {
    const t0 = BigInt((await fx.t.db('segments').orderBy('seq').first()).genesis_time_ns)
    const q = (ns: bigint) => `/v5/trust-deposit/tu-peg-value?at=${encodeURIComponent(iso(ns))}`
    expect(await status(q(t0 - 1n))).toBe(400)
    expect(await status(q(tm(310) + 1n), 310)).toBe(400)
    expect(await status(q(tm(310)), 310)).toBe(200)
    for (const bad of ['nope', '2026-01-01', '2026-01-01T00:00:00%2B00:00'])
      expect(await status(`/v5/trust-deposit/tu-peg-value?at=${bad}`)).toBe(400)
  })
})

describe('TD-QRY-12 mints', () => {
  test('X10 every mint, newest first, with the vid and the registry shape', async () => {
    const body = await ok('/v5/trust-deposit/mints')
    expect(Object.keys(body)).toEqual(['block_height', 'mints'])
    expect(body.mints).toHaveLength(3)
    for (const m of body.mints) expectRegistryShape('Mint', withoutM6('Mint', m), SHAPE)
    const first = body.mints[2]
    expect(first).toMatchObject({
      height: '370',
      time: iso(tm(370)),
      msg: 'MsgValidateOnboarding',
      amount: { denom: 'uvna', amount: '1000' },
      minted_tu: '4.000000000000000000',
      accreditation_id: '5',
      vs_id: '103',
    })
    expect(first.vid).toBe(
      (await fx.t.db('verifiable_service_v').where({ entry_id: '103' }).whereNull('valid_to').first()).vid
    )
    expect(body.mints[1].accreditation_id).toBeNull()
    expect(first.exchange_id).toBeNull()
  })

  test('X10 the filters and the half-open time range', async () => {
    const n = async (q: string, h?: number) => (await ok(`/v5/trust-deposit/mints?${q}`, h)).mints.length
    expect(await n(`corporation_id=${owner}`)).toBe(2)
    expect(await n(`corporation_id=${controller}`)).toBe(1)
    expect(await n('role=ISSUER&schema_id=19')).toBe(2)
    expect(await n(`ecosystem_id=${eco}`)).toBe(2)
    expect(await n(`tx_hash=${'ef'.repeat(32)}`)).toBe(3)
    expect(await n(`tx_hash=${'00'.repeat(32)}`)).toBe(0)
    expect(await n('', 371)).toBe(1)
    const t = encodeURIComponent(iso(tm(372)))
    expect(await n(`min_time=${t}`)).toBe(2)
    expect(await n(`max_time=${t}`)).toBe(1)
    expect(await n(`min_time=${encodeURIComponent(iso(tm(400)))}&max_time=${encodeURIComponent(iso(tm(370)))}`)).toBe(0)
  })

  test('X10 times outside the stored range answer from the data, never 500', async () => {
    const q = (k: string, t: string) => `${k}=${encodeURIComponent(t)}`
    const all = (await ok('/v5/trust-deposit/mints')).mints.length
    expect(all).toBeGreaterThan(0)
    for (const t of ['0001-01-01T00:00:00Z', '1677-09-20T00:00:00Z']) {
      expect((await ok(`/v5/trust-deposit/mints?${q('min_time', t)}`)).mints).toHaveLength(all)
      expect((await ok(`/v5/trust-deposit/mints?${q('max_time', t)}`)).mints).toHaveLength(0)
    }
    for (const t of ['2263-01-01T00:00:00Z', '2999-01-01T00:00:00Z', '9999-12-31T23:59:59Z']) {
      expect((await ok(`/v5/trust-deposit/mints?${q('min_time', t)}`)).mints).toHaveLength(0)
      expect((await ok(`/v5/trust-deposit/mints?${q('max_time', t)}`)).mints).toHaveLength(all)
      expect((await ok(`/v5/trust-deposit/mints?${q('min_time', t)}&${q('max_time', t)}`)).mints).toHaveLength(0)
    }
  })

  test('X10 exchange_id filters, an unknown id keeps nothing, and a bad filter is 400', async () => {
    const r = await fx.get('/v5/trust-deposit/mints?exchange_id=5cdf83ed-ffd1-4109-9ee2-b3c87569b1cb')
    expect(r.status).toBe(200)
    expect(JSON.parse(r.text).mints).toEqual([])
    for (const q of ['role=nope', 'min_time=2026-01-01', 'corporation_id=x', 'tx_hash=', 'exchange_id='])
      expect({ q, s: await status(`/v5/trust-deposit/mints?${q}`) }).toEqual({ q, s: 400 })
  })
})

describe('TD-QRY-13 sanctions', () => {
  test('X11 one row per event, with the fields that apply to the kind', async () => {
    const body = await ok('/v5/trust-deposit/sanctions')
    expect(body.sanctions.map((s: Any) => s.kind)).toEqual([
      'CORPORATION_EXCLUSION',
      'REPAYMENT',
      'ECOSYSTEM_SLASH',
      'NETWORK_SLASH',
    ])
    for (const s of body.sanctions) expectRegistryShape('Sanction', s, SHAPE)
    const [exclusion, repayment, ecoSlash, networkSlash] = body.sanctions
    expect(networkSlash).toMatchObject({
      percent: '0.400000000000000000',
      exclude: false,
      tu_amount: '2.000000000000000000',
      slashed_fiat: '1.500000000000000000',
      repay_amount: null,
      vs_id: null,
      vid: null,
      ecosystem_id: null,
      acting_corporation_id: controller,
    })
    expect(ecoSlash).toMatchObject({ vs_id: '103', role: 'ISSUER', ecosystem_id: eco, bar_change: 'added' })
    expect(ecoSlash.vid).not.toBeNull()
    expect(repayment).toMatchObject({
      debt_tu: '1.000000000000000000',
      repay_amount: { denom: 'uvna', amount: '7' },
      funding_account: 'verana1funder',
    })
    expect(exclusion).toMatchObject({ excluded: true, repay_amount: null, percent: null })
  })

  test('X11 filters: kind, corporation, ecosystem (rows without a participation never match) and time', async () => {
    const kinds = async (q: string) => (await ok(`/v5/trust-deposit/sanctions?${q}`)).sanctions.map((s: Any) => s.kind)
    expect(await kinds('kind=REPAYMENT')).toEqual(['REPAYMENT'])
    expect(await kinds(`ecosystem_id=${eco}`)).toEqual(['ECOSYSTEM_SLASH'])
    expect(await kinds(`corporation_id=${owner}`)).toHaveLength(4)
    expect(await kinds(`corporation_id=${controller}`)).toEqual([])
    expect(await kinds(`max_time=${encodeURIComponent(iso(tm(382)))}`)).toEqual(['NETWORK_SLASH'])
    expect((await ok('/v5/trust-deposit/sanctions', 383)).sanctions).toHaveLength(2)
    expect(await status('/v5/trust-deposit/sanctions?kind=SLASH')).toBe(400)
  })

  test('X11 times outside the stored range answer from the data, never 500', async () => {
    const q = (k: string, t: string) => `${k}=${encodeURIComponent(t)}`
    const all = (await ok('/v5/trust-deposit/sanctions')).sanctions.length
    expect(all).toBeGreaterThan(0)
    for (const t of ['0001-01-01T00:00:00Z', '1677-09-20T00:00:00Z']) {
      expect((await ok(`/v5/trust-deposit/sanctions?${q('min_time', t)}`)).sanctions).toHaveLength(all)
      expect((await ok(`/v5/trust-deposit/sanctions?${q('max_time', t)}`)).sanctions).toHaveLength(0)
    }
    for (const t of ['2263-01-01T00:00:00Z', '2999-01-01T00:00:00Z', '9999-12-31T23:59:59Z']) {
      expect((await ok(`/v5/trust-deposit/sanctions?${q('min_time', t)}`)).sanctions).toHaveLength(0)
      expect((await ok(`/v5/trust-deposit/sanctions?${q('max_time', t)}`)).sanctions).toHaveLength(all)
      expect((await ok(`/v5/trust-deposit/sanctions?${q('min_time', t)}&${q('max_time', t)}`)).sanctions).toHaveLength(
        0
      )
    }
  })
})

describe('ES-QRY-4 participants', () => {
  test('X12 the parties, the registry shape and the key order', async () => {
    const body = await ok(`/v5/ecosystem/participants?ecosystem_id=${eco}`)
    expect(Object.keys(body)).toEqual(['participants', 'block_height'])
    expect(body.block_height).toBe(String(last))
    const ids = body.participants.map((p: Any) => p.corporation_id)
    expect(ids).toContain(owner)
    expect(ids).not.toContain(controller)
    expect(ids).toEqual([...ids].sort((a: string, b: string) => Number(b) - Number(a)))
    for (const p of body.participants) {
      expectRegistryShape('EcosystemParticipant', p, { milestone: 'M5a2', closed: true, optional: ['trust_data'] })
      for (const x of p.participations) expectRegistryShape('ParticipationSummary', x, SHAPE)
    }
  })

  test('X12 the party carries its deposit, bar and sums of its participations', async () => {
    const p = (await ok(`/v5/ecosystem/participants?ecosystem_id=${eco}`, 400)).participants.find(
      (x: Any) => x.corporation_id === owner
    )
    expect(p.trust_deposit).toMatchObject({ corporation_id: owner, excluded: false, barred: true })
    expect(p.ecosystem_bar).toMatchObject({ ecosystem_id: eco, corporation_id: owner, deleted: false })
    const tu = p.participations.reduce((s: bigint, x: Any) => s + scaled(x.tu), 0n)
    expect(p.tu).toBe(text(tu))
    expect(p.fiat_value).toBe(text((tu * PEG_E2) / SCALE))
    const orders = p.participations.map((x: Any) => [Number(x.schema_id), Number(x.vs_id)])
    expect(orders).toEqual([...orders].sort((a: number[], b: number[]) => a[0] - b[0] || a[1] - b[1]))
  })

  test('X12 barred, excluded, schema and role filters', async () => {
    const ids = async (q: string, h?: number) =>
      (await ok(`/v5/ecosystem/participants?ecosystem_id=${eco}&${q}`, h)).participants.map(
        (p: Any) => p.corporation_id
      )
    expect(await ids('barred=true', 400)).toEqual([owner])
    expect(await ids('barred=true', 392)).toEqual([])
    expect(await ids('barred=false', 400)).not.toContain(owner)
    expect(await ids('schema_id=999999')).toEqual([])
    expect(await ids('role=ISSUER')).toContain(owner)
    expect(await ids('schema_id=19&role=ISSUER')).toContain(owner)
    expect(await ids('excluded=false', 400)).toContain(owner)
    const pending = await ids('acceptance_pending=true')
    const settled = await ids('acceptance_pending=false')
    expect([...pending, ...settled].sort()).toEqual((await ids('')).sort())
    expect(pending.filter((c: string) => settled.includes(c))).toEqual([])
  })

  test('X12 404 for an ecosystem that does not exist, 400 for a missing parameter, trust_data is served', async () => {
    expect(await status('/v5/ecosystem/participants?ecosystem_id=999999')).toBe(404)
    expect(await status('/v5/ecosystem/participants')).toBe(400)
    expect((await fx.get(`/v5/ecosystem/participants?ecosystem_id=${eco}&trust_data=full`)).status).toBe(200)
    expect((await fx.get(`/v5/ecosystem/participants?ecosystem_id=${eco}&trust_sections=services`)).status).toBe(400)
  })
})

describe('completions', () => {
  test('Q1 the participation deposits carry the ledger fields, the peg and the filters', async () => {
    const body = await ok('/v5/trust-deposit/participations?include_deleted=true&limit=1024')
    expect(Object.keys(body)).toEqual(['block_height', 'participation_trust_deposits', 'tu_peg_value'])
    expect(body.tu_peg_value).toBe(text(PEG_E3))
    for (const d of body.participation_trust_deposits) expectRegistryShape('ParticipationTrustDeposit', d, SHAPE)
    const one = body.participation_trust_deposits.find((d: Any) => d.vs_id === '103' && d.schema_id === '19')
    expect(one.fiat_value).toBe(text((scaled(one.tu) * PEG_E3) / SCALE))
    const bounded = await ok(`/v5/trust-deposit/participations?min_tu=${one.tu}&max_tu=${one.tu}`)
    expect(bounded.participation_trust_deposits).toEqual([])
    const from = await ok(`/v5/trust-deposit/participations?min_tu=${one.tu}`)
    expect(from.participation_trust_deposits.some((d: Any) => d.vs_id === '103')).toBe(true)
    const barred = await ok('/v5/trust-deposit/participations?barred=true&limit=1024')
    const barredIds = body.participation_trust_deposits
      .filter((d: Any) => !d.deleted && d.barred)
      .map((d: Any) => d.id)
      .sort()
    expect(barred.participation_trust_deposits.map((d: Any) => d.id).sort()).toEqual(barredIds)
    expect(barredIds).not.toContain(one.id)
    const single = await ok('/v5/trust-deposit/participation?vs_id=103&schema_id=19&role=ISSUER')
    expect(single.tu_peg_value).toBe(text(PEG_E3))
    expectRegistryShape('GetParticipationTrustDepositResponse', single, SHAPE)
  })

  test('Q2 a deposit that is slashed is barred and the barred filter finds it', async () => {
    const db = fx.t.db
    const before = (await ok('/v5/trust-deposit/participations?barred=true&limit=1024')).participation_trust_deposits
      .length
    const row = () => db('participation_trust_deposit_v').where({ entry_id: '2' }).whereNull('valid_to')
    await row().update({ unrepaid_slash: '1', unrepaid_fiat: '1', slash_count: 1 })
    try {
      const list = await ok('/v5/trust-deposit/participations?barred=true&limit=1024')
      const mine = list.participation_trust_deposits.filter((d: Any) => d.vs_id === '103')
      expect(mine).toHaveLength(1)
      expect(mine[0]).toMatchObject({ barred: true, slash_count: 1 })
      expect(list.participation_trust_deposits.length).toBe(before + 1)
      const clean = await ok('/v5/trust-deposit/participations?barred=false&limit=1024')
      expect(clean.participation_trust_deposits.every((d: Any) => d.barred === false)).toBe(true)
      expect(clean.participation_trust_deposits.some((d: Any) => d.vs_id === '103')).toBe(false)
    } finally {
      await row().update({ unrepaid_slash: '0', unrepaid_fiat: '0', slash_count: 0 })
    }
  })

  test('AV19 for_corporation_id adds the deposit actions to the deposit and to each listed one, nothing without it', async () => {
    const key = 'vs_id=103&schema_id=19&role=ISSUER'
    const plain = (await ok(`/v5/trust-deposit/participation?${key}`)).participation_trust_deposit
    expect([Object.hasOwn(plain, 'available_actions'), Object.hasOwn(plain, 'unavailable_actions')]).toEqual([
      false,
      false,
    ])
    const exclusion = 'MSG_TYPE_SET_PARTICIPATION_EXCLUSION'
    const slash = 'MSG_TYPE_SLASH_PARTICIPATION_TRUST_DEPOSIT'
    for (const x of new Set([owner, controller])) {
      const one = (await ok(`/v5/trust-deposit/participation?${key}&for_corporation_id=${x}`))
        .participation_trust_deposit
      const listed = (
        await ok(`/v5/trust-deposit/participations?limit=1024&include_deleted=true&for_corporation_id=${x}`)
      ).participation_trust_deposits
      expect(listed.length).toBeGreaterThan(0)
      for (const d of [one, ...listed]) {
        expect(Array.isArray(d.available_actions)).toBe(true)
        for (const u of d.unavailable_actions) expect(Object.keys(u).sort()).toEqual(['msg_type', 'reasons'])
        for (const a of [...d.available_actions, ...d.unavailable_actions.map((u: Any) => u.msg_type)])
          expect(a).toMatch(/^MSG_TYPE_[A-Z_]+$/)
      }
      const here = listed.find(
        (d: Any) => `vs_id=${d.vs_id}&schema_id=${d.schema_id}&role=${d.role}` === key && !d.deleted
      )
      expect(here.available_actions).toEqual(one.available_actions)
      if (x === controller) {
        const all = [...one.available_actions, ...one.unavailable_actions.map((u: Any) => u.msg_type)]
        expect(all).toEqual(expect.arrayContaining([slash, exclusion]))
      }
    }
    const nobody = (await ok(`/v5/trust-deposit/participation?${key}&for_corporation_id=987654321`))
      .participation_trust_deposit
    expect([nobody.available_actions, nobody.unavailable_actions]).toEqual([[], []])
    for (const bad of ['abc', '-1', '1.5'])
      for (const route of [`participation?${key}&`, 'participations?'])
        expect(await status(`/v5/trust-deposit/${route}for_corporation_id=${bad}`)).toBe(400)
  })

  test('Q3 the accreditation participation summary carries the ledger fields', async () => {
    const accreditation = await fx.t.db('accreditation_v').whereNull('valid_to').where('deleted', false).first()
    const body = await ok(`/v5/accreditation/get/${accreditation.entry_id}`)
    expect(body.accreditation.participation).not.toBeNull()
    expectRegistryShape('ParticipationSummary', body.accreditation.participation, SHAPE)
  })

  test('Q4 Corporation trust_deposit is the summary or null, and barred and excluded filter on it', async () => {
    const c = (await ok(`/v5/corporation/get/${owner}`, 400)).corporation
    expect(c.trust_deposit).toMatchObject({ corporation_id: owner, barred: true })
    expectRegistryShape('TrustDepositSummary', c.trust_deposit, SHAPE)
    expect((await ok(`/v5/corporation/get/${controller}`, 400)).corporation.trust_deposit).toBeNull()
    const ids = async (q: string, h: number) =>
      (await ok(`/v5/corporation/list?${q}&limit=1024`, h)).corporations.map((x: Any) => x.id)
    expect(await ids('barred=true', 400)).toEqual([owner])
    expect(await ids('barred=true', 369)).toEqual([])
    expect(await ids('excluded=true', 430)).toEqual([owner])
    expect(await ids('excluded=true', 400)).toEqual([])
    expect(await ids('barred=false', 400)).not.toContain(owner)
    expect(await ids('excluded=false', 430)).not.toContain(owner)
    expect(await ids('excluded=false', 430)).toContain(controller)
    expect(await status('/v5/corporation/list?barred=maybe')).toBe(400)
  })

  test('Q5 Ecosystem barred_corporations counts the live bars', async () => {
    const n = async (h: number) => (await ok(`/v5/ecosystem/get/${eco}`, h)).ecosystem.barred_corporations
    expect(await n(379)).toBe(0)
    expect(await n(380)).toBe(1)
    expect(await n(392)).toBe(0)
    expect(await n(395)).toBe(1)
    const list = await ok('/v5/ecosystem/list?limit=1024', 400)
    expect(list.ecosystems.find((e: Any) => e.id === eco).barred_corporations).toBe(1)
  })

  test('Q6 Check Acceptance reports the bar at the evaluated block and may_act follows', async () => {
    const url = (c: string, extra = '') =>
      `/v5/governance-framework/check-acceptance?ecosystem_id=${eco}&corporation_id=${c}${extra}`
    const whole = (h: number) => encodeURIComponent(iso((tm(h) / NS) * NS))
    const barred = await ok(url(owner), 400)
    expect(barred.barred_in_ecosystem).toBe(true)
    expect(barred.may_act).toBe(barred.is_controller || (barred.passes && !barred.barred_in_ecosystem))
    expect(barred.may_act).toBe(false)
    expect((await ok(url(owner), 392)).barred_in_ecosystem).toBe(false)
    // the evaluation is that of the block H the time selects, not the response block
    expect((await ok(url(owner, `&at=${whole(383)}`), 400)).barred_in_ecosystem).toBe(true)
    expect((await ok(url(owner, `&at=${whole(375)}`), 400)).barred_in_ecosystem).toBe(false)
    const ctl = await ok(url(controller), 400)
    expect(ctl.is_controller).toBe(true)
    expect(ctl.may_act).toBe(true)
    expectRegistryShape('CheckAcceptance', barred, SHAPE)
  })
})

describe('a fractional epoch length', () => {
  test('the epoch ends are those of the node, with the exact length, while the served length is whole seconds', async () => {
    const registry = await loadRegistry()
    const handler = registry.handler('td/update_module_parameters')
    if (!handler) throw new Error('no handler')
    const batch = txBatch(
      {
        typeUrl: '/verana.td.v1.MsgUpdateParams',
        value: { signer: 'verana1council', params: { epochLength: '60.500s' }, keys: ['epoch_length'] },
        inner: null,
      },
      { origin: 'PROPOSAL', proposalId: '4', signer: 'verana1council' }
    )
    await fx.t.db.transaction(async (trx) => {
      const ctx = handlerCtx(
        fx.t,
        trx,
        700,
        tm(700),
        batch,
        chainEvent('update_module_parameters', {}, { module: 'td' })
      )
      await handler(ctx)
      await fx.t.items.flush(trx)
    })
    const origin = BigInt((await fx.t.db('segments').orderBy('seq').first()).genesis_time_ns) / NS
    const length = 60_500_000_000n
    const sub = (ns: bigint) => encodeTimeNs(ns, 'sub')
    const start = (n: bigint) => origin * NS + n * length

    const price = await ok('/v5/trust-deposit/gas-price', 930)
    expect(price.epoch_ends).toBe(sub(start(5n)))
    const epochs = await ok('/v5/trust-deposit/epochs')
    expect(epochs.epoch_length).toBe('60s')
    expect(epochs.epochs[0]).toMatchObject({ epoch: '3', starts: sub(start(3n)), ends: sub(start(4n)) })
    expect((await ok('/v5/trust-deposit/tu-peg-value', 930)).next_epoch_ends).toBe(sub(start(5n)))
  })
})
