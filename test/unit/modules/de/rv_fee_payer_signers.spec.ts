import { toBech32 } from '@cosmjs/encoding'
import { describe, expect, test } from '@jest/globals'
import { MsgWithdrawDelegatorReward } from 'cosmjs-types/cosmos/distribution/v1beta1/tx'
import { MsgVote } from 'cosmjs-types/cosmos/gov/v1/tx'
import { MsgUnjail } from 'cosmjs-types/cosmos/slashing/v1beta1/tx'
import { MsgDelegate } from 'cosmjs-types/cosmos/staking/v1beta1/tx'
import { createCodecs } from '../../../../src/core/decode/codecs'
import { feePayerGrantee } from '../../../../src/modules/de/fee_payer'

const addr = (n: number, prefix = 'verana'): string => toBech32(prefix, new Uint8Array(20).fill(n))
const codecs = createCodecs()
const granteeOf = (typeUrl: string, value: Uint8Array) =>
  feePayerGrantee({ declaredFeePayer: '', messages: [codecs.decode({ typeUrl, value }, 1)] })

// A fee granted through an own x/feegrant allowance can pay any message; the grantee is its first signer
describe('FeePayment grantee of messages outside the verana set', () => {
  test('MsgDelegate is signed by the delegator, not the validator it names', () => {
    const value = MsgDelegate.encode(
      MsgDelegate.fromPartial({
        delegatorAddress: addr(1),
        validatorAddress: addr(9, 'veranavaloper'),
        amount: { denom: 'uvna', amount: '1' },
      })
    ).finish()
    expect(granteeOf('/cosmos.staking.v1beta1.MsgDelegate', value)).toBe(addr(1))
  })

  test('MsgWithdrawDelegatorReward is signed by the delegator', () => {
    const value = MsgWithdrawDelegatorReward.encode(
      MsgWithdrawDelegatorReward.fromPartial({ delegatorAddress: addr(2), validatorAddress: addr(9, 'veranavaloper') })
    ).finish()
    expect(granteeOf('/cosmos.distribution.v1beta1.MsgWithdrawDelegatorReward', value)).toBe(addr(2))
  })

  test('a gov MsgVote is signed by its voter', () => {
    const value = MsgVote.encode(MsgVote.fromPartial({ proposalId: BigInt(1), voter: addr(3), option: 1 })).finish()
    expect(granteeOf('/cosmos.gov.v1.MsgVote', value)).toBe(addr(3))
  })

  test('MsgUnjail is signed by the account of its validator', () => {
    const value = MsgUnjail.encode(MsgUnjail.fromPartial({ validatorAddr: addr(4, 'veranavaloper') })).finish()
    expect(granteeOf('/cosmos.slashing.v1beta1.MsgUnjail', value)).toBe(addr(4))
  })
})
