import { describe, expect, test } from '@jest/globals'
import { buildMsgTypeMap, msgTypeOf, shortMsgName } from '../../../../src/core/activity/msg_type'
import { MsgType } from '../../../../src/gen/verana/de/v1/msg_type'

describe('MsgType mapping (L956-959, R112)', () => {
  const named = Object.keys(MsgType).filter((n) => n.startsWith('MSG_TYPE_') && n !== 'MSG_TYPE_UNSPECIFIED')

  test('every MsgType value maps to exactly one type URL', () => {
    const map = buildMsgTypeMap()
    expect(map.size).toBe(named.length)
    expect([...map.values()].sort()).toEqual([...named].sort())
    expect(new Set(map.keys()).size).toBe(named.length)
  })

  test('the type URL names the message of the enum value', () => {
    expect(msgTypeOf('/verana.ac.v1.MsgSlashParticipationTrustDeposit')).toBe(
      'MSG_TYPE_SLASH_PARTICIPATION_TRUST_DEPOSIT'
    )
    expect(msgTypeOf('/verana.ac.v1.MsgStartOnboarding')).toBe('MSG_TYPE_START_ONBOARDING')
    expect(msgTypeOf('/verana.td.v1.MsgRepaySlash')).toBe('MSG_TYPE_REPAY_SLASH')
  })

  test('messages with no MsgType value map to null', () => {
    expect(msgTypeOf('/verana.co.v1.MsgCreateCorporation')).toBeNull()
    expect(msgTypeOf('/verana.vs.v1.MsgRotateVerifiableIdentifier')).toBeNull()
    expect(msgTypeOf('/cosmos.group.v1.MsgVote')).toBeNull()
    expect(msgTypeOf('/verana.ac.v1.MsgUpdateParams')).toBeNull()
  })

  test('short names drop the package', () => {
    expect(shortMsgName('/verana.ac.v1.MsgSlashParticipationTrustDeposit')).toBe('MsgSlashParticipationTrustDeposit')
  })
})
