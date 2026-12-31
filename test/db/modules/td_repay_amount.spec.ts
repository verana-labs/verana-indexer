import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { persistedFields } from '../../../src/core/store/entity_table'
import type { EntityDef, Fields } from '../../../src/core/types'
import { type EpochState, setEpochState } from '../../../src/modules/td/epoch_state'
import { TD_PARAMS_ENTITY } from '../../../src/modules/td/params'
import { repayAmountAt } from '../../../src/modules/td/repay'
import { EXCHANGE_RATE } from '../../../src/modules/xr/entities'
import { SEC, T0 } from '../../fixtures/core/apply/blocks'
import { openTestDb, type TestDb } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openTestDb({}, [])
})
afterEach(async () => {
  await t.close()
})

const SCALE = BigInt(10) ** BigInt(18)
const NOW = T0 + BigInt(100) * SEC
const HEIGHT = 50

const scaled = (text: string): bigint => {
  const [whole, fraction = ''] = text.split('.')
  return BigInt(whole) * SCALE + BigInt(fraction.padEnd(18, '0'))
}

// The Repay Amount text: P = 10^scale / rate cut to 18 digits, repay = unrepaid_fiat / P rounded up
function expected(rate: number, scale: number, fiat: string): string {
  const price = (BigInt(10) ** BigInt(scale) * SCALE) / BigInt(rate)
  const debt = scaled(fiat)
  return (debt % price === 0n ? debt / price : debt / price + 1n).toString()
}

function blankRow(def: EntityDef, set: Fields): Fields {
  const blank: Record<string, unknown> = { int8: 0n, numeric: 0n, int4: 0, bool: false, text: '' }
  const out: Fields = {}
  for (const f of persistedFields(def)) if (f.kind === 'stored' && f.nullable !== true) out[f.name] = blank[f.sql] ?? ''
  return { ...out, ...set }
}

async function putRate(id: number, over: Fields): Promise<void> {
  await t.db.transaction(async (trx) => {
    await t.store.newEntry(trx, EXCHANGE_RATE, String(id))
    await t.store.write(
      trx,
      EXCHANGE_RATE,
      id,
      1,
      blankRow(EXCHANGE_RATE, {
        id,
        base_asset_type: 'FIAT',
        base_asset: 'USD',
        quote_asset_type: 'COIN',
        quote_asset: 'uvna',
        rate: 1000000,
        rate_scale: 0,
        state: true,
        expires: NOW + BigInt(3600) * SEC,
        ...over,
      })
    )
  })
}

async function putParams(peg = '1'): Promise<void> {
  await t.db.transaction(async (trx) => {
    await t.store.newEntry(trx, TD_PARAMS_ENTITY, 'td')
    await t.store.write(
      trx,
      TD_PARAMS_ENTITY,
      1,
      1,
      blankRow(TD_PARAMS_ENTITY, { main_fiat_currency: 'USD', tu_peg_value_genesis: peg, max_gas_per_msg_type: [] })
    )
  })
}

const repay = (fiat: string, slash = '1', deleted = false) =>
  repayAmountAt(t.db, { height: HEIGHT, timeNs: NOW, unrepaidSlash: slash, unrepaidFiat: fiat, deleted })

describe('Repay Amount (L2887-2894)', () => {
  test.each([
    [1000000, 0, '1.5'],
    [1000000, 0, '0.000000000000000001'],
    [3, 0, '1'],
    [3, 0, '0.999999999999999999'],
    [7, 3, '1000'],
    [7, 3, '100'],
    [7, 3, '142.857142857142857142'],
    [123456789, 6, '77.123456789012345678'],
    [1, 12, '5'],
  ])('rate %s at scale %s prices %s fiat as P rounded down and the units rounded up', async (rate, scale, fiat) => {
    await putParams()
    await putRate(1, { rate, rate_scale: scale })
    expect(await repay(fiat)).toEqual({ denom: 'uvna', amount: expected(rate, scale, fiat) })
  })

  test('a quotient with a remainder rounds up by one and an exact one does not', async () => {
    await putParams()
    await putRate(1, { rate: 3, rate_scale: 0 })
    expect((await repay('1'))?.amount).toBe('4')
    await t.db('exchange_rate_v').update({ rate: '4' })
    expect((await repay('1'))?.amount).toBe('4')
  })

  test('an unrepaid slash with no unrepaid fiat is 0 uvna', async () => {
    await putParams()
    await putRate(1, {})
    expect(await repay('0')).toEqual({ denom: 'uvna', amount: '0' })
  })

  test('the entry with the lowest id counts', async () => {
    await putParams()
    await putRate(2, { rate: 2000000 })
    await putRate(1, { rate: 1000000 })
    expect((await repay('1'))?.amount).toBe(expected(1000000, 0, '1'))
  })

  test('another pair is not the rate of the main fiat currency', async () => {
    await putParams()
    await putRate(1, { base_asset: 'EUR' })
    expect(await repay('1')).toBeNull()
  })

  test('null without an unrepaid slash and on a deleted deposit', async () => {
    await putParams()
    await putRate(1, {})
    expect(await repay('1', '0')).toBeNull()
    expect(await repay('1', '0.000000000000000000')).toBeNull()
    expect(await repay('1', '1', true)).toBeNull()
  })

  test('null when the rate entry is disabled, or expires at or before the block time', async () => {
    await putParams()
    await putRate(1, { state: false })
    expect(await repay('1')).toBeNull()
    await t.db('exchange_rate_v').update({ state: true, expires: NOW.toString() })
    expect(await repay('1')).toBeNull()
    await t.db('exchange_rate_v').update({ expires: (NOW + SEC).toString() })
    expect(await repay('1')).not.toBeNull()
  })

  test('null when the peg in force is 0, from the parameter and from an epoch state', async () => {
    await putParams('0')
    await putRate(1, {})
    expect(await repay('1')).toBeNull()
    await t.db('module_params_td_v').update({ tu_peg_value_genesis: '2' })
    expect(await repay('1')).not.toBeNull()
    const state: EpochState = {
      height: 10,
      timeNs: T0,
      kind: 'CLOSE',
      peg: '0',
      gas: '0',
      epochOrigin: 0n,
      lastClosedEpoch: 0,
      pegEpoch: 0,
      pegHeight: 10,
      pegTimeNs: T0,
    }
    await t.db.transaction((trx) => setEpochState(trx, state))
    expect(await repay('1')).toBeNull()
  })
})
