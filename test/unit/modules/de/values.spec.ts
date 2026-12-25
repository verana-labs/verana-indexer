import { describe, expect, test } from '@jest/globals'
import {
  canonicalAccount,
  compositeOf,
  MSG_TYPE_NAMES,
  msgTypeUrls,
  sameAccount,
  tryCanonicalAccount,
} from '../../../../src/modules/de/values'
import { account } from './helpers'

describe('de values', () => {
  test('a canonical account is lower case and the same for every spelling', () => {
    const a = account(7)
    expect(canonicalAccount(a.toUpperCase())).toBe(a)
    expect(canonicalAccount(a)).toBe(a)
  })

  test('another prefix, a bad checksum and junk are no account', () => {
    expect(() => canonicalAccount('cosmos1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq')).toThrow()
    expect(tryCanonicalAccount(`${account(7).slice(0, -1)}q`)).toBeNull()
    expect(tryCanonicalAccount('')).toBeNull()
    expect(tryCanonicalAccount(null)).toBeNull()
    expect(tryCanonicalAccount(undefined)).toBeNull()
  })

  test('sameAccount compares bytes, not text', () => {
    expect(sameAccount(account(1), account(1).toUpperCase())).toBe(true)
    expect(sameAccount(account(1), account(2))).toBe(false)
    expect(sameAccount(null, null)).toBe(false)
    expect(sameAccount('x', 'x')).toBe(false)
  })

  test('a composite key joins its parts with a slash', () => {
    expect(compositeOf(3, 'verana1abc')).toBe('3/verana1abc')
    expect(compositeOf(1n, 2)).toBe('1/2')
  })

  test('the MsgType names leave out the unspecified one', () => {
    expect(MSG_TYPE_NAMES).not.toContain('MSG_TYPE_UNSPECIFIED')
    expect(MSG_TYPE_NAMES.length).toBeGreaterThan(20)
  })

  test('the type urls of a MsgType name are those of its messages, sorted', () => {
    const urls = msgTypeUrls('MSG_TYPE_ACCEPT_CORPORATION_GOVERNANCE_FRAMEWORK')
    expect(urls).toEqual(['/verana.gf.v1.MsgAcceptCorporationGovernanceFramework'])
    expect(msgTypeUrls('MSG_TYPE_NOT_A_NAME')).toEqual([])
  })
})
