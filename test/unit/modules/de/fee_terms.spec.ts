import { describe, expect, test } from '@jest/globals'
import type { ChainEvent, DecodedMsg } from '../../../../src/core/types'
import { closingOf, eventTerms } from '../../../../src/modules/de/fee_terms'
import { coinsOf, periodOf } from '../../../../src/modules/de/values'

const SEC = 1_000_000_000n
const T = 1_800_000_000n * SEC + 250_000_000n

const ev = (type: string, attrs: Record<string, string> = {}, module: string | null = 'de'): ChainEvent => ({
  type,
  attrs,
  msgIndex: 0,
  mode: null,
  module,
  seq: 0,
})

const uvna = (n: string) => [{ denom: 'uvna', amount: n }]

describe('closingOf', () => {
  test('F1 the kind comes from the first de event after the grant that tells it', () => {
    const grant = ev('grant_fee_allowance')
    const events = [grant, ev('set_feegrant', {}, 'feegrant'), ev('grant_delegate_authorization')]
    expect(closingOf(events, grant).kind).toBe('DELEGATE')
    const vs = [grant, ev('set_vs_account_authorization')]
    expect(closingOf(vs, grant).kind).toBe('VS_ACCOUNT')
    const revoked = [grant, ev('revoke_vs_account_authorization')]
    expect(closingOf(revoked, grant).kind).toBe('VS_ACCOUNT')
  })

  test('F1 an event before the grant, another module and an unrelated de event do not decide', () => {
    const grant = ev('grant_fee_allowance')
    expect(closingOf([ev('grant_delegate_authorization'), grant], grant).kind).toBeNull()
    expect(closingOf([grant, ev('grant_delegate_authorization', {}, 'vs')], grant).kind).toBeNull()
    expect(closingOf([grant, ev('revoke_delegate_authorization')], grant).kind).toBeNull()
  })

  test('the nearest closing event wins', () => {
    const grant = ev('grant_fee_allowance')
    const events = [grant, ev('set_vs_account_authorization'), ev('grant_delegate_authorization')]
    expect(closingOf(events, grant).kind).toBe('VS_ACCOUNT')
  })
})

describe('eventTerms', () => {
  const attrs = {
    msg_types: 'MSG_TYPE_A,MSG_TYPE_B',
    spend_limit: '5000uvna',
    expiration: '2027-01-15T08:00:00Z',
    period: '3600',
  }

  test('F2 a delegate grant takes the expiration of its message, sub-second part kept', () => {
    const msg = { typeUrl: 'x', inner: null, value: { expiration: '2027-01-15T08:00:00.123456789Z' } } as DecodedMsg
    const t = eventTerms(ev('grant_fee_allowance', attrs), 'DELEGATE', T, msg)
    expect(t.expiration).toBe(1_800_000_000n * SEC + 123_456_789n)
    expect(t.msgTypes).toEqual(['MSG_TYPE_A', 'MSG_TYPE_B'])
    expect(t.spendLimit).toEqual(uvna('5000'))
    expect(t.period).toBe(3600n)
  })

  test('F3 a virtual service account grant expires one period after the block time, with its sub-second part', () => {
    const t = eventTerms(ev('grant_fee_allowance', attrs), 'VS_ACCOUNT', T, null)
    expect(t.expiration).toBe(T + 3600n * SEC)
  })

  test('F3 without an expiration or without a period the event value stays', () => {
    const { expiration: _e, ...noExp } = attrs
    expect(eventTerms(ev('grant_fee_allowance', noExp), 'VS_ACCOUNT', T, null).expiration).toBeNull()
    const { period: _p, ...noPeriod } = attrs
    const t = eventTerms(ev('grant_fee_allowance', noPeriod), 'VS_ACCOUNT', T, null)
    expect(t.period).toBeNull()
    expect(t.expiration).toBe(1_800_000_000n * SEC)
  })

  test('a sub-second period reaches the event as 0 and is null, as on a delegate authorization', () => {
    const t = eventTerms(ev('grant_fee_allowance', { ...attrs, period: '0' }), 'VS_ACCOUNT', T, null)
    expect(t.period).toBeNull()
    expect(t.expiration).toBe(1_800_000_000n * SEC)
  })

  test('absent msg_types and spend_limit are empty lists', () => {
    const t = eventTerms(ev('grant_fee_allowance', {}), 'DELEGATE', T, null)
    expect(t.msgTypes).toEqual([])
    expect(t.spendLimit).toEqual([])
    expect(t.expiration).toBeNull()
  })
})

describe('periodOf and coinsOf', () => {
  test('a zero or unset period is null, whole seconds are kept', () => {
    expect(periodOf(undefined)).toBeNull()
    expect(periodOf('0s')).toBeNull()
    expect(periodOf('90s')).toBe(90n)
  })

  test('coins are sorted and zero amounts dropped', () => {
    expect(
      coinsOf([
        { denom: 'zed', amount: '1' },
        { denom: 'uvna', amount: '0' },
        { denom: 'abc', amount: '2' },
      ])
    ).toEqual([
      { denom: 'abc', amount: '2' },
      { denom: 'zed', amount: '1' },
    ])
    expect(coinsOf(undefined)).toEqual([])
  })
})
