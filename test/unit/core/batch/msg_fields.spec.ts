import { toBech32 } from '@cosmjs/encoding'
import { attrOf, signerOf, signersOf } from '../../../../src/core/batch/msg_fields'
import { fieldOf } from '../../../../src/core/encode'
import type { ChainEvent, DecodedMsg } from '../../../../src/core/types'

const ev = (type: string, attrs: Record<string, string>): ChainEvent => ({
  type,
  attrs,
  msgIndex: 0,
  mode: null,
  module: null,
  seq: 0,
})
const msg = (typeUrl: string, value: Record<string, unknown>): DecodedMsg => ({ typeUrl, value, inner: null })

describe('attrOf', () => {
  test('a typed SDK event carries JSON: its quotes are removed', () => {
    expect(attrOf(ev('cosmos.group.v1.EventExec', { proposal_id: '"5"' }), 'proposal_id')).toBe('5')
  })

  test('an attribute of a module event stays as emitted, quotes included', () => {
    expect(attrOf(ev('create_x', { name: '"quoted"' }), 'name')).toBe('"quoted"')
  })

  test('a missing attribute is null', () => {
    expect(attrOf(ev('create_x', {}), 'name')).toBeNull()
  })
})

const valoper = toBech32('veranavaloper', new Uint8Array(20).fill(7))
const account = toBech32('verana', new Uint8Array(20).fill(7))

describe('signerOf (R114)', () => {
  test('the field of the `cosmos.msg.v1.signer` option of the type, in either spelling', () => {
    expect(signerOf(msg('/verana.td.v1.MsgRepaySlash', { signer: 's' }))).toBe('s')
    expect(signerOf(msg('/cosmos.bank.v1beta1.MsgUpdateParams', { authority: 'a' }))).toBe('a')
    expect(signerOf(msg('/cosmos.bank.v1beta1.MsgSend', { fromAddress: 'f' }))).toBe('f')
    expect(
      signerOf(msg('/cosmos.staking.v1beta1.MsgDelegate', { delegator_address: 'd', validator_address: 'v' }))
    ).toBe('d')
  })

  test('fields that are not the signer option are ignored, unknown types and none have no signer', () => {
    expect(signerOf(msg('/verana.td.v1.MsgRepaySlash', { authority: 'a' }))).toBeNull()
    expect(signerOf(msg('/x.M', { signer: 's' }))).toBeNull()
    expect(signerOf(msg('/cosmos.gov.v1.MsgVote', { signer: 's' }))).toBeNull()
    expect(signerOf(null)).toBeNull()
  })

  test('a validator operator address names the account with the same bytes', () => {
    expect(signerOf(msg('/cosmos.slashing.v1beta1.MsgUnjail', { validatorAddr: valoper }))).toBe(account)
  })
})

describe('signersOf (S7)', () => {
  test('the proposers of a group proposal and the voter of a vote', () => {
    expect(signersOf(msg('/cosmos.group.v1.MsgSubmitProposal', { proposers: ['p1', 'p2'] }))).toEqual(['p1', 'p2'])
    expect(signersOf(msg('/cosmos.group.v1.MsgVote', { voter: 'v' }))).toEqual(['v'])
    expect(signersOf(msg('/cosmos.group.v1.MsgCreateGroup', { admin: 'a' }))).toEqual(['a'])
  })

  test('a multi-send is signed by every input', () => {
    expect(
      signersOf(msg('/cosmos.bank.v1beta1.MsgMultiSend', { inputs: [{ address: 'i1' }, { address: 'i2' }] }))
    ).toEqual(['i1', 'i2'])
    expect(signersOf(msg('/cosmos.bank.v1beta1.MsgMultiSend', { inputs: [] }))).toEqual([])
  })
})

describe('fieldOf', () => {
  test('snake_case first, then camelCase', () => {
    expect(fieldOf({ group_id: '1' }, 'group_id')).toBe('1')
    expect(fieldOf({ groupId: '2' }, 'group_id')).toBe('2')
    expect(fieldOf(null, 'x')).toBeUndefined()
  })
})
