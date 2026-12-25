import { describe, expect, test } from '@jest/globals'
import { availableFeeSpend } from '../../../../src/api/delegation/fee_allowance'

const T = Date.parse('2027-01-15T08:00:00Z') * 1_000_000
const iso = (deltaSeconds: number): string =>
  new Date(T / 1_000_000 + deltaSeconds * 1000).toISOString().replace('.000Z', 'Z')
const c = (...pairs: [string, number][]) => pairs.map(([denom, amount]) => ({ denom, amount: String(amount) }))
const BASIC = '/cosmos.feegrant.v1beta1.BasicAllowance'
const PERIODIC = '/cosmos.feegrant.v1beta1.PeriodicAllowance'
const ALLOWED = '/cosmos.feegrant.v1beta1.AllowedMsgAllowance'
const basic = (spend: unknown[], expiration: string | null = null) => ({
  '@type': BASIC,
  spend_limit: spend,
  expiration,
})
const periodic = (b: ReturnType<typeof basic>, can: unknown[], reset: string, perLimit: unknown[]) => ({
  '@type': PERIODIC,
  basic: { spend_limit: b.spend_limit, expiration: b.expiration },
  period: '86400s',
  period_spend_limit: perLimit,
  period_can_spend: can,
  period_reset: reset,
})
const grant = (allowance: unknown) => ({ granter: 'g', grantee: 'e', allowance })
const T_NS = BigInt(T)

describe('available_fee_spend (L3648-3659)', () => {
  test('rule 1 a basic allowance gives its spend_limit', () => {
    expect(availableFeeSpend(grant(basic(c(['uvna', 7]))), T_NS)).toEqual(c(['uvna', 7]))
  })

  test('null for a basic allowance with no limit, and for one expired before T', () => {
    expect(availableFeeSpend(grant(basic([])), T_NS)).toBeNull()
    expect(availableFeeSpend(grant(basic(c(['uvna', 7]), iso(-1))), T_NS)).toBeNull()
    expect(availableFeeSpend(grant(basic(c(['uvna', 7]), iso(0))), T_NS)).toEqual(c(['uvna', 7]))
  })

  test('rule 2 a periodic allowance gives period_can_spend before its reset', () => {
    const a = periodic(basic([]), c(['uvna', 3]), iso(60), c(['uvna', 5]))
    expect(availableFeeSpend(grant(a), T_NS)).toEqual(c(['uvna', 3]))
  })

  test('rule 2 at or after the reset the full period limit is available', () => {
    const past = periodic(basic([]), c(['uvna', 3]), iso(-60), c(['uvna', 5]))
    expect(availableFeeSpend(grant(past), T_NS)).toEqual(c(['uvna', 5]))
    const equal = periodic(basic([]), c(['uvna', 3]), iso(0), c(['uvna', 5]))
    expect(availableFeeSpend(grant(equal), T_NS)).toEqual(c(['uvna', 5]))
  })

  test('rule 2 after the reset a basic limit that does not cover the period limit replaces it', () => {
    const a = periodic(basic(c(['uvna', 2])), c(['uvna', 3]), iso(-60), c(['uvna', 5]))
    expect(availableFeeSpend(grant(a), T_NS)).toEqual(c(['uvna', 2]))
    const covers = periodic(basic(c(['uvna', 9])), c(['uvna', 3]), iso(-60), c(['uvna', 5]))
    expect(availableFeeSpend(grant(covers), T_NS)).toEqual(c(['uvna', 5]))
  })

  test('rule 2 a basic limit caps each amount per denom and drops the denoms it does not list', () => {
    const a = periodic(basic(c(['uvna', 4])), c(['uvna', 6], ['ufoo', 1]), iso(60), c(['uvna', 6]))
    expect(availableFeeSpend(grant(a), T_NS)).toEqual(c(['uvna', 4]))
  })

  test('rule 2 a periodic allowance whose basic part expired before T refuses every fee', () => {
    const a = periodic(basic(c(['uvna', 4]), iso(-5)), c(['uvna', 3]), iso(60), c(['uvna', 5]))
    expect(availableFeeSpend(grant(a), T_NS)).toBeNull()
  })

  test('rule 3 an allowed-message wrapper gives the value of what it holds', () => {
    const inner = periodic(basic([]), c(['uvna', 3]), iso(60), c(['uvna', 5]))
    expect(availableFeeSpend(grant({ '@type': ALLOWED, allowance: inner, allowed_messages: ['/x'] }), T_NS)).toEqual(
      c(['uvna', 3])
    )
    expect(availableFeeSpend(grant({ '@type': ALLOWED, allowance: basic([]) }), T_NS)).toBeNull()
  })

  test('null for no allowance, an unknown type and junk', () => {
    expect(availableFeeSpend(null, T_NS)).toBeNull()
    expect(availableFeeSpend({ granter: 'g' }, T_NS)).toBeNull()
    expect(availableFeeSpend(grant({ '@type': '/x.Unknown' }), T_NS)).toBeNull()
    expect(availableFeeSpend('x', T_NS)).toBeNull()
  })
})
