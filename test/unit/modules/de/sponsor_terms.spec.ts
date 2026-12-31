import { describe, expect, test } from '@jest/globals'
import { SPONSORSHIP } from '../../../../src/modules/de/entities'
import {
  changedFields,
  feeGrantTerms,
  type SponsorTerms,
  termsOfExport,
  termsOfMessage,
} from '../../../../src/modules/de/sponsor_terms'

const SEC = 1_000_000_000n
const uvna = (n: number) => [{ denom: 'uvna', amount: String(n) }]

const terms = (over: Partial<SponsorTerms> = {}): SponsorTerms => ({
  msg_types: [],
  spend_limit: [],
  expiration: null,
  period: null,
  covers_fees: false,
  fee_spend_limit: [],
  ...over,
})

describe('S1 S2 terms of a message and of the export', () => {
  test('a decoded message gives the stored terms, with the sub-second part of the expiration', () => {
    const t = termsOfMessage({
      typeUrl: '/verana.de.v1.MsgGrantSponsorship',
      inner: null,
      value: {
        sponsoredCorporationId: '8',
        msgTypes: ['MSG_TYPE_CREATE_ECOSYSTEM'],
        spendLimit: [{ denom: 'uvna', amount: '5' }],
        expiration: '2026-12-16T10:46:24.950424555Z',
        period: '60s',
        coversFees: true,
        feeSpendLimit: [{ denom: 'uvna', amount: '2' }],
      },
    })
    expect(t).toEqual({
      msg_types: ['MSG_TYPE_CREATE_ECOSYSTEM'],
      spend_limit: uvna(5),
      expiration: 1797417984n * SEC + 950424555n,
      period: 60n,
      covers_fees: true,
      fee_spend_limit: uvna(2),
    })
  })

  test('S1 an unset expiration and period are null, and fee_spend_limit is kept only when the sponsorship covers fees', () => {
    const t = termsOfMessage({
      typeUrl: '/verana.de.v1.MsgGrantSponsorship',
      inner: null,
      value: { sponsoredCorporationId: '8', expiration: null, period: '0s', coversFees: false, feeSpendLimit: uvna(9) },
    })
    expect(t).toEqual(terms())
  })

  test('S15 an export entry gives the same terms as a message', () => {
    const t = termsOfExport({
      msg_types: ['MSG_TYPE_REPAY_SLASH'],
      spend_limit: [],
      expiration: '0001-01-01T00:00:00Z',
      period: null,
      covers_fees: true,
      fee_spend_limit: uvna(500000),
    })
    expect(t).toEqual(terms({ msg_types: ['MSG_TYPE_REPAY_SLASH'], covers_fees: true, fee_spend_limit: uvna(500000) }))
  })
})

describe('S4 the terms of the SPONSORSHIP fee grant', () => {
  test('a fee limit with a period is a periodic allowance: the period and the expiration of the message', () => {
    const t = terms({ covers_fees: true, fee_spend_limit: uvna(3), period: 60n, expiration: 5n * SEC })
    expect(feeGrantTerms(t)).toEqual({ spend_limit: uvna(3), period: 60n, expiration: 5n * SEC })
  })

  test('without a period it is a basic allowance with the expiration of the sponsorship', () => {
    const t = terms({ covers_fees: true, fee_spend_limit: uvna(3), expiration: 5n * SEC })
    expect(feeGrantTerms(t)).toEqual({ spend_limit: uvna(3), period: null, expiration: 5n * SEC })
  })

  test('a period with no fee limit is a basic allowance with no expiration', () => {
    const t = terms({ covers_fees: true, period: 60n, expiration: 5n * SEC })
    expect(feeGrantTerms(t)).toEqual({ spend_limit: [], period: null, expiration: null })
  })
})

describe('S3 changes of a raise', () => {
  test('only the terms whose encoded value differs are changes', () => {
    const before = { ...terms({ msg_types: ['A'], spend_limit: uvna(1) }) }
    const after = { ...terms({ msg_types: ['A', 'B'], spend_limit: uvna(1), expiration: 7n * SEC }) }
    expect(changedFields(SPONSORSHIP, before, after)).toEqual({ msg_types: ['A', 'B'], expiration: 7n * SEC })
  })

  test('equal terms change nothing', () => {
    expect(changedFields(SPONSORSHIP, { ...terms() }, { ...terms() })).toEqual({})
  })

  test('a name the entity does not have is an error', () => {
    expect(() => changedFields(SPONSORSHIP, {}, { nope: 1 })).toThrow('unknown field')
  })
})
