import { attrOf, groupActorsOf, signerOf } from '../../../../src/core/batch/msg_fields'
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

describe('signerOf (R114)', () => {
  test('signer, authority and validator_address in this order, in either spelling', () => {
    expect(signerOf(msg('/x.M', { signer: 's', authority: 'a' }))).toBe('s')
    expect(signerOf(msg('/x.M', { authority: 'a' }))).toBe('a')
    expect(signerOf(msg('/x.M', { validatorAddress: 'v' }))).toBe('v')
  })

  test('x/group actor fields are not signers', () => {
    for (const field of ['admin', 'voter', 'executor', 'address', 'from_address']) {
      expect(signerOf(msg('/cosmos.group.v1.M', { [field]: 'x' }))).toBeNull()
    }
    expect(signerOf(msg('/cosmos.group.v1.MsgSubmitProposal', { proposers: ['p'] }))).toBeNull()
    expect(signerOf(null)).toBeNull()
  })
})

describe('groupActorsOf (S7)', () => {
  test('the accounts that sign an x/group message', () => {
    expect(groupActorsOf(msg('/cosmos.group.v1.MsgSubmitProposal', { proposers: ['p1', 'p2'] }))).toEqual(['p1', 'p2'])
    expect(groupActorsOf(msg('/cosmos.group.v1.MsgVote', { voter: 'v' }))).toEqual(['v'])
    expect(groupActorsOf(msg('/verana.vs.v1.M', { admin: 'a' }))).toEqual([])
  })
})

describe('fieldOf', () => {
  test('snake_case first, then camelCase', () => {
    expect(fieldOf({ group_id: '1' }, 'group_id')).toBe('1')
    expect(fieldOf({ groupId: '2' }, 'group_id')).toBe('2')
    expect(fieldOf(null, 'x')).toBeUndefined()
  })
})
