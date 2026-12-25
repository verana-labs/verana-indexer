import { describe, expect, test } from '@jest/globals'
import type { Batch, DecodedMsg } from '../../../../src/core/types'
import { allowanceExpiryNs, termsExpiryNs } from '../../../../src/modules/de/allowance_expiry'
import {
  MSG_GRANT_ALLOWANCE,
  MSG_GRANT_DELEGATE_AUTHORIZATION,
  MSG_GRANT_SPONSORSHIP,
  slotExpiryOfBatch,
} from '../../../../src/modules/de/slots'

const SEC = 1_000_000_000n
const ISO = '2027-01-15T08:00:00Z'
const ISO_NS = 1_800_000_000n * SEC

const basic = (expiration?: unknown) => ({ '@type': '/cosmos.feegrant.v1beta1.BasicAllowance', expiration })
const periodic = (expiration?: unknown) => ({
  '@type': '/cosmos.feegrant.v1beta1.PeriodicAllowance',
  basic: basic(expiration),
})
const allowed = (inner: unknown) => ({ '@type': '/cosmos.feegrant.v1beta1.AllowedMsgAllowance', allowance: inner })

describe('allowanceExpiryNs', () => {
  test('a basic allowance expires at its expiration', () => {
    expect(allowanceExpiryNs(basic(ISO))).toBe(ISO_NS)
  })

  test('a periodic allowance expires at the expiration of its basic part', () => {
    expect(allowanceExpiryNs(periodic(ISO))).toBe(ISO_NS)
  })

  test('an allowed-message wrapper takes the expiry of what it holds', () => {
    expect(allowanceExpiryNs(allowed(basic(ISO)))).toBe(ISO_NS)
    expect(allowanceExpiryNs(allowed(allowed(periodic(ISO))))).toBe(ISO_NS)
  })

  test('no expiration, the year 1, an unknown type and junk give null', () => {
    expect(allowanceExpiryNs(basic())).toBeNull()
    expect(allowanceExpiryNs(basic(null))).toBeNull()
    expect(allowanceExpiryNs(basic('0001-01-01T00:00:00Z'))).toBeNull()
    expect(allowanceExpiryNs({ '@type': '/x.Unknown', expiration: ISO })).toBeNull()
    expect(allowanceExpiryNs(null)).toBeNull()
    expect(allowanceExpiryNs('x')).toBeNull()
  })

  test('a decoded message spells its time as seconds and nanos and its keys in camel case', () => {
    expect(allowanceExpiryNs({ '@type': basic()['@type'], expiration: { seconds: '1800000000', nanos: 5 } })).toBe(
      ISO_NS + 5n
    )
  })

  test('a self-nested wrapper does not recurse without end', () => {
    const loop: Record<string, unknown> = { '@type': '/cosmos.feegrant.v1beta1.AllowedMsgAllowance' }
    loop.allowance = loop
    expect(allowanceExpiryNs(loop)).toBeNull()
  })
})

describe('termsExpiryNs', () => {
  test('a period makes the allowance periodic: it has no prune time', () => {
    expect(termsExpiryNs('3600s', ISO)).toBeNull()
    expect(termsExpiryNs(3600, ISO)).toBeNull()
  })

  test('no period, or a zero one, keeps the expiration', () => {
    expect(termsExpiryNs(null, ISO)).toBe(ISO_NS)
    expect(termsExpiryNs(undefined, ISO)).toBe(ISO_NS)
    expect(termsExpiryNs('', ISO)).toBe(ISO_NS)
    expect(termsExpiryNs('0s', ISO)).toBe(ISO_NS)
    expect(termsExpiryNs(null, null)).toBeNull()
  })
})

const batch = (typeUrl: string, value: unknown): Batch => ({
  origin: 'TX',
  txIndex: 0,
  txHash: 'AA',
  msgIndex: 0,
  msg: { typeUrl, value, inner: null } as DecodedMsg,
  proposalId: null,
  signer: null,
  failed: false,
  ante: false,
  events: [],
})

describe('slotExpiryOfBatch', () => {
  test('an own grant carries the expiry of its allowance', () => {
    expect(slotExpiryOfBatch(batch(MSG_GRANT_ALLOWANCE, { allowance: basic(ISO) }))).toBe(ISO_NS)
    expect(slotExpiryOfBatch(batch(MSG_GRANT_ALLOWANCE, { allowance: periodic() }))).toBeNull()
  })

  test('a delegate authorization builds the allowance from its own period and expiration', () => {
    expect(slotExpiryOfBatch(batch(MSG_GRANT_DELEGATE_AUTHORIZATION, { expiration: ISO }))).toBe(ISO_NS)
    expect(
      slotExpiryOfBatch(batch(MSG_GRANT_DELEGATE_AUTHORIZATION, { expiration: ISO, feegrantSpendLimitPeriod: '60s' }))
    ).toBeNull()
  })

  test('a sponsorship does the same', () => {
    expect(slotExpiryOfBatch(batch(MSG_GRANT_SPONSORSHIP, { expiration: ISO }))).toBe(ISO_NS)
    expect(slotExpiryOfBatch(batch(MSG_GRANT_SPONSORSHIP, { expiration: ISO, period: '60s' }))).toBeNull()
  })

  test('another message, and a batch with no message, carry none', () => {
    expect(slotExpiryOfBatch(batch('/verana.vs.v1.MsgCreateVerifiableService', { expiration: ISO }))).toBeNull()
    expect(slotExpiryOfBatch({ ...batch(MSG_GRANT_SPONSORSHIP, {}), msg: null })).toBeNull()
  })
})
