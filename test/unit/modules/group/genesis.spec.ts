import { describe, expect, test } from '@jest/globals'
import { sameMessages } from '../../../../src/modules/group/genesis'

describe('proposal messages against the export', () => {
  const held = [{ '@type': '/verana.td.v1.MsgRepaySlash', signer: 'a', corporation: 'a' }]

  test('the defaults the export spells out do not differ, a bare UNSPECIFIED role included', () => {
    const exported = [{ ...held[0], vs_id: '0', schema_id: '0', role: 'UNSPECIFIED' }]
    expect(sameMessages(held, exported)).toBe(true)
    expect(sameMessages(held, [{ ...held[0], vote_option: 'VOTE_OPTION_UNSPECIFIED' }])).toBe(true)
  })

  test('a value that is set differs', () => {
    expect(sameMessages(held, [{ ...held[0], role: 'ISSUER' }])).toBe(false)
  })
})
