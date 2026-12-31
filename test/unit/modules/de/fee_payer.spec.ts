import { describe, expect, test } from '@jest/globals'
import type { DecodedMsg } from '../../../../src/core/types'
import { feePayerGrantee, firstSignerOf, sponsorPaid } from '../../../../src/modules/de/fee_payer'
import { account } from './helpers'

const msg = (typeUrl: string, value: Record<string, unknown>): DecodedMsg => ({ typeUrl, value, inner: null })

describe('firstSignerOf', () => {
  test('a verana message names its signer, an authority message its authority', () => {
    expect(firstSignerOf([msg('/verana.td.v1.MsgRepaySlash', { signer: account(1) })])).toBe(account(1))
    expect(firstSignerOf([msg('/verana.poa.v1.MsgAddValidator', { authority: account(2) })])).toBe(account(2))
  })

  test('an x/group message names its first actor', () => {
    expect(firstSignerOf([msg('/cosmos.group.v1.MsgSubmitProposal', { proposers: [account(3), account(4)] })])).toBe(
      account(3)
    )
    expect(firstSignerOf([msg('/cosmos.group.v1.MsgVote', { voter: account(5) })])).toBe(account(5))
  })

  test('the x/feegrant, x/authz, x/bank and x/staking messages name theirs', () => {
    expect(firstSignerOf([msg('/cosmos.feegrant.v1beta1.MsgGrantAllowance', { granter: account(1) })])).toBe(account(1))
    expect(firstSignerOf([msg('/cosmos.feegrant.v1beta1.MsgPruneAllowances', { pruner: account(2) })])).toBe(account(2))
    expect(firstSignerOf([msg('/cosmos.authz.v1beta1.MsgExec', { grantee: account(3) })])).toBe(account(3))
    expect(firstSignerOf([msg('/cosmos.bank.v1beta1.MsgSend', { fromAddress: account(4) })])).toBe(account(4))
    expect(firstSignerOf([msg('/cosmos.staking.v1beta1.MsgDelegate', { delegator_address: account(5) })])).toBe(
      account(5)
    )
  })

  test('a multi-send is signed by its first input', () => {
    expect(
      firstSignerOf([
        msg('/cosmos.bank.v1beta1.MsgMultiSend', { inputs: [{ address: account(6) }, { address: account(7) }] }),
      ])
    ).toBe(account(6))
    expect(firstSignerOf([msg('/cosmos.bank.v1beta1.MsgMultiSend', { inputs: [] })])).toBeNull()
  })

  test('an unknown message has no signer', () => {
    expect(firstSignerOf([msg('/x.Unknown', { a: 1 })])).toBeNull()
  })

  test('the first signer of a transaction is that of its first message', () => {
    expect(firstSignerOf([])).toBeNull()
    expect(
      firstSignerOf([
        msg('/verana.td.v1.MsgRepaySlash', { signer: account(1) }),
        msg('/verana.td.v1.MsgRepaySlash', { signer: account(2) }),
      ])
    ).toBe(account(1))
  })
})

describe('feePayerGrantee', () => {
  const messages = [msg('/verana.td.v1.MsgRepaySlash', { signer: account(1) })]

  test('the declared fee payer wins, in lower case', () => {
    expect(feePayerGrantee({ declaredFeePayer: account(9).toUpperCase(), messages })).toBe(account(9))
  })

  test('without one, the first signer pays', () => {
    expect(feePayerGrantee({ declaredFeePayer: '', messages })).toBe(account(1))
  })

  test('with neither it is null', () => {
    expect(feePayerGrantee({ declaredFeePayer: '', messages: [] })).toBeNull()
    expect(feePayerGrantee({ declaredFeePayer: '', messages: [msg('/x.Unknown', {})] })).toBeNull()
  })

  test('a declared text that is no account is kept in lower case', () => {
    expect(feePayerGrantee({ declaredFeePayer: 'NotAnAccount', messages })).toBe('notanaccount')
  })
})

describe('sponsorPaid', () => {
  test('true only when the final fee payer is the sponsor policy, in any spelling', () => {
    expect(sponsorPaid(account(1), account(1).toUpperCase())).toBe(true)
    expect(sponsorPaid(account(1), account(2))).toBe(false)
    expect(sponsorPaid(account(1), null)).toBe(false)
    expect(sponsorPaid(null, account(1))).toBe(false)
  })
})
