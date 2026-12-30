import { describe, expect, test } from '@jest/globals'
import {
  acceptsFee,
  covers,
  decimalText,
  Findings,
  floorMul,
  networkFee,
  REASONS,
  resolveFunding,
  scaledOf,
  settle,
} from '../../../../src/api/verifiable-service/check_calc'
import { ELIGIBILITY_REASONS, REASON_CODES } from '../../../../src/modules/ac/derived'

const dec = (s: string): bigint => scaledOf(s)
const coin = (denom: string, amount: number) => ({ denom, amount: BigInt(amount) })
const native = { type: 'COIN', asset: 'uvna' }

describe('reasons come in the order of the table, whatever the order they are found in', () => {
  test('the table has 19 codes in the specified order', () => {
    expect(REASONS).toEqual([
      'WRONG_STATE',
      'NGF_BLOCKED',
      'EGF_REQUIRED',
      'BARRED_IN_ECOSYSTEM',
      'PARTICIPATION_BARRED',
      'CORPORATION_BARRED',
      'VALIDATOR_NOT_ACTIVE',
      'COUNTERPARTY_BARRED',
      'NO_ACCREDITATION',
      'VS_ACCOUNT_NOT_AUTHORIZED',
      'BUDGET_EXCEEDED',
      'FEE_ALLOWANCE_EXHAUSTED',
      'GAS_LIMIT_EXCEEDED',
      'FEE_PAYER_INSUFFICIENT_FUNDS',
      'INSUFFICIENT_FUNDS',
      'NO_EXCHANGE_RATE',
      'PRESENTATION_DIGEST_REQUIRED',
      'REFERENCE_MISMATCH',
      'DIGEST_NOT_FOUND',
    ])
  })

  test('the codes shared by the three reason tables come in one order (L1887)', () => {
    const shared = (list: readonly string[], of: readonly string[]): string[] => list.filter((c) => of.includes(c))
    const tables = [REASONS, REASON_CODES, ELIGIBILITY_REASONS]
    for (const a of tables) for (const b of tables) expect(shared(a, b)).toEqual(shared(b, a))
    expect(shared(REASONS, REASON_CODES)).toEqual([
      'WRONG_STATE',
      'NGF_BLOCKED',
      'EGF_REQUIRED',
      'BARRED_IN_ECOSYSTEM',
      'VALIDATOR_NOT_ACTIVE',
      'COUNTERPARTY_BARRED',
    ])
    expect(shared(REASONS, ELIGIBILITY_REASONS)).toEqual([
      'NGF_BLOCKED',
      'EGF_REQUIRED',
      'BARRED_IN_ECOSYSTEM',
      'PARTICIPATION_BARRED',
      'CORPORATION_BARRED',
      'VALIDATOR_NOT_ACTIVE',
      'COUNTERPARTY_BARRED',
    ])
  })

  test('failures are sorted into the table order', () => {
    const f = new Findings()
    f.set('DIGEST_NOT_FOUND', true)
    f.set('NGF_BLOCKED', true)
    f.set('INSUFFICIENT_FUNDS', true)
    f.set('BUDGET_EXCEEDED', false)
    expect(f.reasons()).toEqual(['NGF_BLOCKED', 'INSUFFICIENT_FUNDS', 'DIGEST_NOT_FOUND'])
  })

  test('allowed is false with a reason, null with only unevaluated checks, else true', () => {
    const f = new Findings()
    expect(f.allowed()).toBe(true)
    f.set('INSUFFICIENT_FUNDS', null)
    f.set('BUDGET_EXCEEDED', null)
    expect(f.unevaluated()).toEqual(['BUDGET_EXCEEDED', 'INSUFFICIENT_FUNDS'])
    expect(f.allowed()).toBeNull()
    f.set('NO_ACCREDITATION', true)
    expect(f.allowed()).toBe(false)
  })
})

describe('decimals and the network fee', () => {
  test('scaledOf reads up to 18 digits and decimalText writes them back', () => {
    expect(scaledOf('0.25')).toBe(250000000000000000n)
    expect(scaledOf('3')).toBe(3000000000000000000n)
    expect(decimalText(scaledOf('12.5'))).toBe('12.500000000000000000')
    expect(() => scaledOf('x')).toThrow()
  })

  test('floorMul rounds down', () => {
    expect(floorMul(7n, dec('0.5'))).toBe(3n)
    expect(floorMul(1000000n, dec('0.2'))).toBe(200000n)
  })

  test('the network fee rounds the gas times the price up', () => {
    expect(networkFee(100000n, dec('0.25'))).toBe(25000n)
    expect(networkFee(3n, dec('0.25'))).toBe(1n)
    expect(networkFee(0n, dec('0.25'))).toBe(0n)
    expect(networkFee(5n, dec('0.2'))).toBe(1n)
    expect(networkFee(6n, dec('0.2'))).toBe(2n)
  })
})

describe('settlement of the fees of the beneficiaries', () => {
  const none = async () => null

  test('uvna pricing: each share is floored, the deposit is taken twice on top of the rest', async () => {
    const r = await settle({
      fees: [1000000n, 200000n],
      discount: 0n,
      pricing: native,
      depositRate: dec('0.1'),
      vua: null,
      convert: none,
    })
    // 900000 + 2 x 100000 and 180000 + 2 x 20000, 1320000 in all
    expect(r.debit).toEqual([coin('uvna', 1320000)])
    expect(r.trustFees).toBe(dec('1200000'))
    expect(r.mints).toBe(true)
  })

  test('a discount lowers trust_fees and the debit by the rounded share', async () => {
    const r = await settle({
      fees: [1001n],
      discount: dec('0.5'),
      pricing: native,
      depositRate: dec('0.2'),
      vua: null,
      convert: none,
    })
    expect(r.trustFees).toBe(dec('500'))
    // amount 500, deposit 100: 400 + 200
    expect(r.debit).toEqual([coin('uvna', 600)])
  })

  test('trust_fees is the sum of the shares, each rounded down', async () => {
    const r = await settle({
      fees: [3n, 3n],
      discount: dec('0.5'),
      pricing: native,
      depositRate: dec('0.2'),
      vua: null,
      convert: none,
    })
    expect(r.trustFees).toBe(dec('2'))
  })

  test('a fee of zero adds nothing and a zero total has no coins', async () => {
    const r = await settle({
      fees: [0n],
      discount: 0n,
      pricing: native,
      depositRate: dec('0.2'),
      vua: null,
      convert: none,
    })
    expect(r.debit).toEqual([])
    expect(r.mints).toBe(false)
  })

  test('a FIAT price is converted for the whole debit', async () => {
    const r = await settle({
      fees: [1000n],
      discount: 0n,
      pricing: { type: 'FIAT', asset: 'USD' },
      depositRate: dec('0.1'),
      vua: null,
      convert: async (n) => n * 100n,
    })
    // 100000 native, deposit 10000: only the two deposits are taken in uvna
    expect(r.debit).toEqual([coin('uvna', 20000)])
  })

  test('another COIN is paid to the account in its own denom net of the deposit', async () => {
    const r = await settle({
      fees: [1000n],
      discount: 0n,
      pricing: { type: 'COIN', asset: 'uatom' },
      depositRate: dec('0.1'),
      vua: null,
      convert: async (n) => n * 3n,
    })
    // 900 uatom to the account; the deposit is 300 uvna, twice
    expect(r.debit).toEqual([coin('uatom', 900), coin('uvna', 600)])
  })

  test('no rate gives a null debit', async () => {
    const r = await settle({
      fees: [1000n],
      discount: 0n,
      pricing: { type: 'FIAT', asset: 'USD' },
      depositRate: dec('0.1'),
      vua: null,
      convert: none,
    })
    expect(r.debit).toBeNull()
  })

  test('the reward of the vua entry is added unless it is barred', async () => {
    const base = { fees: [1000000n], discount: 0n, pricing: native, depositRate: dec('0.1'), convert: none }
    const paid = await settle({ ...base, vua: { rate: dec('0.05'), barred: false } })
    expect(paid.debit).toEqual([coin('uvna', 1000000 + 100000 + 50000)])
    const barred = await settle({ ...base, vua: { rate: dec('0.05'), barred: true } })
    expect(barred.debit).toEqual([coin('uvna', 1000000 + 100000)])
  })
})

describe('what a balance covers', () => {
  test('every denom must be covered, a missing denom is not', () => {
    expect(covers([coin('uvna', 10)], [coin('uvna', 10)])).toBe(true)
    expect(covers([coin('uvna', 9)], [coin('uvna', 10)])).toBe(false)
    expect(covers([coin('uvna', 10)], [coin('uatom', 1)])).toBe(false)
    expect(covers(null, [coin('uvna', 1)])).toBeNull()
  })

  test('the network fee is taken from the uvna first', () => {
    expect(covers([coin('uvna', 10)], [coin('uvna', 8)], [3n])).toBe(false)
    expect(covers([coin('uvna', 10)], [coin('uatom', 1)], [3n])).toBe(false)
    expect(covers([coin('uvna', 10), coin('uatom', 1)], [coin('uatom', 1)], [3n])).toBe(true)
  })

  test('when the fee payer is unknown the answer holds only if it holds for each fee', () => {
    expect(covers([coin('uvna', 10)], [coin('uvna', 8)], [0n, 3n])).toBeNull()
    expect(covers([coin('uvna', 10)], [coin('uvna', 5)], [0n, 3n])).toBe(true)
    expect(covers([coin('uvna', 10)], [coin('uvna', 20)], [0n, 3n])).toBe(false)
  })
})

describe('the funding account', () => {
  const debit = [coin('uvna', 10)]
  const rich = [coin('uvna', 100)]
  const poor = [coin('uvna', 1)]

  test('the sponsor is used when it qualifies and holds the funds', () => {
    const r = resolveFunding(debit, {
      sponsor: { applies: true, balance: rich, fees: [0n] },
      corporation: { balance: rich, fees: [0n] },
    })
    expect(r).toEqual({ kind: 'SPONSOR', fails: false })
  })

  test('a sponsor that cannot pay leaves the corporation', () => {
    expect(
      resolveFunding(debit, {
        sponsor: { applies: true, balance: poor, fees: [0n] },
        corporation: { balance: rich, fees: [0n] },
      })
    ).toEqual({ kind: 'CORPORATION', fails: false })
    expect(
      resolveFunding(debit, {
        sponsor: { applies: false, balance: null, fees: [0n] },
        corporation: { balance: poor, fees: [0n] },
      })
    ).toEqual({ kind: 'CORPORATION', fails: true })
  })

  test('with no sponsor only the corporation counts', () => {
    expect(resolveFunding(debit, { sponsor: null, corporation: { balance: poor, fees: [0n] } }).fails).toBe(true)
    expect(resolveFunding(debit, { sponsor: null, corporation: { balance: null, fees: [0n] } }).fails).toBeNull()
  })

  test('an unknown sponsor leaves the choice open unless the corporation is sure to pay', () => {
    const unknown = { applies: true, balance: null, fees: [0n] }
    expect(resolveFunding(debit, { sponsor: unknown, corporation: { balance: rich, fees: [0n] } }).fails).toBe(false)
    expect(resolveFunding(debit, { sponsor: unknown, corporation: { balance: poor, fees: [0n] } }).fails).toBeNull()
  })
})

describe('whether the allowance accepts the network fee', () => {
  const T = BigInt(Date.parse('2027-01-15T08:00:00Z')) * 1_000_000n
  const BASIC = '/cosmos.feegrant.v1beta1.BasicAllowance'
  const grant = (allowance: unknown) => ({ granter: 'g', grantee: 'e', allowance })

  test('a limited allowance accepts what is left', () => {
    const a = grant({ '@type': BASIC, spend_limit: [{ denom: 'uvna', amount: '100' }], expiration: null })
    expect(acceptsFee(a, 100n, T)).toBe(true)
    expect(acceptsFee(a, 101n, T)).toBe(false)
  })

  test('an unlimited allowance accepts until it expires', () => {
    expect(acceptsFee(grant({ '@type': BASIC, spend_limit: [], expiration: null }), 10n ** 12n, T)).toBe(true)
    expect(acceptsFee(grant({ '@type': BASIC, spend_limit: [], expiration: '2027-01-15T07:00:00Z' }), 1n, T)).toBe(
      false
    )
  })

  test('no allowance from the node is unknown', () => {
    expect(acceptsFee(null, 1n, T)).toBeNull()
  })
})
