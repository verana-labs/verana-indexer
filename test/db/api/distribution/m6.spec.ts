import path from 'node:path'
import { toBech32 } from '@cosmjs/encoding'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { loadRegistry } from '../../../../src/core/registry'
import type { Fields } from '../../../../src/core/types'
import { EPOCH_PAYOUT } from '../../../../src/modules/ds/epoch_payout'
import { insertValidatorPayout } from '../../../../src/modules/ds/validator_payout'
import { canonicalAccount, valoperOf } from '../../../../src/modules/poa/keys'
import { EPOCH } from '../../../../src/modules/td/epoch'
import { M0_DIR } from '../../../helper/recordings'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { type ApiFixture, openApiFixture } from '../harness'

// DS-QRY-2, DS-QRY-3 and the payout part of TD-QRY-10 on the m0 recording, plus a skipped and a failed epoch written
// as the handlers do
const SHAPE = { milestone: 'M6', closed: true } as const

// biome-ignore lint/suspicious/noExplicitAny: tests read the bodies freely
type Any = any

let fx: ApiFixture
let last = 0
let paid: string[] = []
const SKIPPED = 900
const FAILED = 901
const ACCOUNT = 'verana1dlszg2sst9r69my4f84l3mj66zxcf3umcgujys30t84srg95dgvs9v9a3a'

const at = (h: number) => ({ 'At-Block-Height': String(h) })
const ok = async (url: string, h?: number): Promise<Any> => {
  const r = await fx.get(url, h === undefined ? {} : at(h))
  expect({ url, status: r.status }).toEqual({ url, status: 200 })
  return r.json
}
const status = async (url: string) => (await fx.get(url)).status

const tdFields = (n: number, height: number, error: string | null): Fields => ({
  epoch: n,
  closed_height: height,
  closed_at: BigInt(height) * 1_000_000_000n,
  tu_peg_value: '90.000000000000000000',
  tu_decay_rate: '0.001000000000000000',
  applied_tu_decay_rate: null,
  network_gas_price_native: '0.250000000000000000',
  network_gas_price_native_target: '0.250000000000000000',
  network_gas_price_error: null,
  payout_error: error,
})

beforeAll(async () => {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(M0_DIR, f))
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
  const { db, store } = fx.t
  last = Number((await db('indexer_state').first('processed_height')).processed_height)
  paid = (await db('epoch_payout_v').orderBy('entry_id')).map((r: Any) => String(r.epoch))
  await db.transaction(async (trx) => {
    await store.write(trx, EPOCH, SKIPPED, last, tdFields(SKIPPED, last, null))
    await store.write(trx, EPOCH_PAYOUT, SKIPPED, last, { epoch: SKIPPED, skipped: true, epoch_blocks: 0 })
    await store.write(trx, EPOCH, FAILED, last, tdFields(FAILED, last, 'payout panicked: boom'))
    await insertValidatorPayout(trx, {
      epoch: SKIPPED,
      height: last,
      timeNs: BigInt(last) * 1_000_000_000n,
      validator: ACCOUNT,
      signedBlocks: 1,
      memberBlocks: 1,
      seatDelayBlocks: 2,
      validatorPayout: '5',
      payoutError: 'send failed',
    })
  })
}, 900000)

afterAll(async () => {
  await fx?.close()
})

describe('DS-QRY-2 epochs', () => {
  test('the rows have the shape of EpochPayout, newest first, with a skipped and a failed epoch', async () => {
    const body = await ok('/v5/distribution/epochs?limit=1024')
    expect(Object.keys(body)).toEqual(['block_height', 'epochs'])
    for (const r of body.epochs) expectRegistryShape('EpochPayout', r, SHAPE)
    const epochs = body.epochs.map((r: Any) => Number(r.epoch))
    expect(epochs).toEqual([...epochs].sort((a, b) => b - a))
    expect(epochs.slice(0, 2)).toEqual([FAILED, SKIPPED])
    expect(epochs).toHaveLength(paid.length + 2)
  })

  test('a paid epoch carries the amounts of its event, the validator count and the total', async () => {
    const { db } = fx.t
    const body = await ok('/v5/distribution/epochs?limit=1024&payout_status=PAID')
    expect(body.epochs.map((r: Any) => r.epoch).sort()).toEqual([...paid].sort())
    for (const r of body.epochs) {
      const ds = await db('epoch_payout_v').where('entry_id', r.epoch).first()
      const rows = await db('validator_payout').where('epoch', r.epoch)
      expect(r.payout_status).toBe('PAID')
      expect(r.payout_error).toBeNull()
      expect(r.epoch_blocks).toBe(String(ds.epoch_blocks))
      expect(r.burned).toEqual({ denom: 'uvna', amount: String(ds.burned) })
      expect(r.council_payout).toEqual({ denom: 'uvna', amount: String(ds.council_payout) })
      expect(r.validators).toBe(rows.length)
      expect(r.validator_payout_total).toEqual({
        denom: 'uvna',
        amount: String(rows.reduce((a: bigint, p: Any) => a + BigInt(p.validator_payout), 0n)),
      })
    }
  })

  test('a skipped epoch has no amounts and no validators, a failed one has the td error and no ds data', async () => {
    const skipped = (await ok('/v5/distribution/epochs?payout_status=SKIPPED')).epochs
    expect(skipped).toHaveLength(1)
    expect(skipped[0]).toMatchObject({
      epoch: String(SKIPPED),
      payout_status: 'SKIPPED',
      epoch_blocks: '0',
      council_payout: null,
      foundation_payout: null,
      burned: null,
      validators: 0,
      validator_payout_total: null,
      payout_error: null,
    })
    const failed = (await ok('/v5/distribution/epochs?payout_status=FAILED')).epochs
    expect(failed).toHaveLength(1)
    expect(failed[0]).toMatchObject({
      epoch: String(FAILED),
      payout_status: 'FAILED',
      payout_error: 'payout panicked: boom',
      epoch_blocks: null,
      council_payout: null,
      burned: null,
      council_payout_error: null,
      validators: 0,
      validator_payout_total: null,
    })
  })

  test('an epoch has no row before its block', async () => {
    const body = await ok('/v5/distribution/epochs?limit=1024', last - 1)
    expect(body.epochs.map((r: Any) => r.epoch)).not.toContain(String(SKIPPED))
  })

  test('min_id and max_id bound the epoch number, inclusive and exclusive', async () => {
    const mid = paid[Math.floor(paid.length / 2)]
    const from = (await ok(`/v5/distribution/epochs?limit=1024&min_id=${mid}`)).epochs.map((r: Any) => r.epoch)
    expect(from).toContain(mid)
    const below = (await ok(`/v5/distribution/epochs?limit=1024&max_id=${mid}`)).epochs.map((r: Any) => r.epoch)
    expect(below).not.toContain(mid)
    expect((await ok('/v5/distribution/epochs?limit=1&sort=id')).epochs[0].epoch).toBe(paid[0])
  })

  test.each(['paid', 'OTHER', '', 'PAID,SKIPPED', '1'])('400 for payout_status=%s', async (v) => {
    expect(await status(`/v5/distribution/epochs?payout_status=${encodeURIComponent(v)}`)).toBe(400)
  })
})

describe('TD-QRY-10 payout_status', () => {
  test('every epoch row carries the status and the filter keeps the epochs with it', async () => {
    const all = (await ok('/v5/trust-deposit/epochs?limit=1024')).epochs
    const byEpoch = new Map<string, string>(all.map((r: Any) => [r.epoch, r.payout_status]))
    expect(byEpoch.get(String(SKIPPED))).toBe('SKIPPED')
    expect(byEpoch.get(String(FAILED))).toBe('FAILED')
    for (const p of paid) expect(byEpoch.get(p)).toBe('PAID')
    for (const s of ['PAID', 'SKIPPED', 'FAILED']) {
      const got = (await ok(`/v5/trust-deposit/epochs?limit=1024&payout_status=${s}`)).epochs
      expect(got.map((r: Any) => r.epoch)).toEqual(
        all.filter((r: Any) => r.payout_status === s).map((r: Any) => r.epoch)
      )
    }
  })

  test('400 for an unknown status', async () => {
    for (const v of ['paid', 'X', ''])
      expect(await status(`/v5/trust-deposit/epochs?payout_status=${encodeURIComponent(v)}`)).toBe(400)
  })
})

describe('DS-QRY-3 validator payouts', () => {
  test('the rows have the shape of ValidatorPayout, newest first', async () => {
    const body = await ok('/v5/distribution/validator-payouts?limit=1024')
    expect(Object.keys(body)).toEqual(['block_height', 'validator_payouts'])
    for (const r of body.validator_payouts) expectRegistryShape('ValidatorPayout', r, SHAPE)
    const ids = body.validator_payouts.map((r: Any) => BigInt(r.id))
    expect(ids).toEqual([...ids].sort((a, b) => (a < b ? 1 : -1)))
    const injected = body.validator_payouts[0]
    expect(injected).toMatchObject({
      epoch: String(SKIPPED),
      height: String(last),
      signed_blocks: '1',
      member_blocks: '1',
      seat_delay_blocks: '2',
      validator_payout: { denom: 'uvna', amount: '5' },
      payout_error: 'send failed',
      validator: { account: ACCOUNT, valoper: valoperOf(ACCOUNT), corporation_id: '1' },
    })
  })

  test('validator takes the account or the operator address in any case', async () => {
    const all = (await ok('/v5/distribution/validator-payouts?limit=1024&sort=id')).validator_payouts
    const mine = all.filter((r: Any) => r.validator.account === ACCOUNT).map((r: Any) => r.id)
    expect(mine.length).toBeGreaterThan(1)
    for (const form of [ACCOUNT, ACCOUNT.toUpperCase(), valoperOf(ACCOUNT), valoperOf(ACCOUNT).toUpperCase()]) {
      const got = (await ok(`/v5/distribution/validator-payouts?limit=1024&sort=id&validator=${form}`))
        .validator_payouts
      expect(got.map((r: Any) => r.id)).toEqual(mine)
    }
    expect(canonicalAccount(valoperOf(ACCOUNT))).toBe(ACCOUNT)
  })

  test('min_epoch is inclusive and max_epoch exclusive, epoch 0 is a valid bound', async () => {
    const all = (await ok('/v5/distribution/validator-payouts?limit=1024&sort=id')).validator_payouts
    expect((await ok('/v5/distribution/validator-payouts?limit=1024&min_epoch=0')).validator_payouts).toHaveLength(
      all.length
    )
    expect((await ok('/v5/distribution/validator-payouts?max_epoch=0')).validator_payouts).toEqual([])
    const mid = all[Math.floor(all.length / 2)].epoch
    const from = (await ok(`/v5/distribution/validator-payouts?limit=1024&min_epoch=${mid}`)).validator_payouts
    expect(from.every((r: Any) => BigInt(r.epoch) >= BigInt(mid))).toBe(true)
    const below = (await ok(`/v5/distribution/validator-payouts?limit=1024&max_epoch=${mid}`)).validator_payouts
    expect(below.every((r: Any) => BigInt(r.epoch) < BigInt(mid))).toBe(true)
    expect(from.length + below.length).toBe(all.length)
  })

  test('corporation_id keeps the payouts whose account belonged to the corporation', async () => {
    expect((await ok('/v5/distribution/validator-payouts?corporation_id=999999')).validator_payouts).toEqual([])
  })

  test('the owner of the account is read at the response block, not at the block of the payout', async () => {
    const { db } = fx.t
    const other = toBech32('verana', new Uint8Array(32).fill(7))
    await db.transaction((trx) =>
      insertValidatorPayout(trx, {
        epoch: SKIPPED,
        height: last - 1,
        timeNs: BigInt(last - 1) * 1_000_000_000n,
        validator: other,
        signedBlocks: 1,
        memberBlocks: 1,
        seatDelayBlocks: 0,
        validatorPayout: '1',
        payoutError: null,
      })
    )
    await db('policy_map').insert({
      policy_address: other,
      group_id: '99999',
      corporation_id: '77777',
      council: false,
      created_height: String(last),
      anchored_height: String(last),
    })
    try {
      const rowOf = async (h?: number) =>
        (await ok('/v5/distribution/validator-payouts?limit=1024', h)).validator_payouts.find(
          (r: Any) => r.validator.account === other
        )
      expect((await rowOf())?.validator.corporation_id).toBe('77777')
      expect((await ok('/v5/distribution/validator-payouts?corporation_id=77777')).validator_payouts).toHaveLength(1)
      expect((await rowOf(last - 1))?.validator.corporation_id).toBeNull()
      expect((await ok('/v5/distribution/validator-payouts?corporation_id=77777', last - 1)).validator_payouts).toEqual(
        []
      )
    } finally {
      await db('policy_map').where({ policy_address: other }).delete()
      await db('validator_payout').where({ validator: other }).delete()
    }
  })

  test('a block before the payout holds no row of it', async () => {
    const body = await ok('/v5/distribution/validator-payouts?limit=1024', last - 1)
    expect(body.validator_payouts.map((r: Any) => r.epoch)).not.toContain(String(SKIPPED))
  })

  test.each([
    'validator=verana1abc',
    'validator=veranavaloper1abc',
    'validator=cosmos1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq',
    'validator=',
    'corporation_id=x',
    'corporation_id=-1',
    'min_epoch=x',
    'max_epoch=-2',
    'min_epoch=1.5',
  ])('400 for %s', async (q) => {
    expect(await status(`/v5/distribution/validator-payouts?${q}`)).toBe(400)
  })
})
