import { Buffer } from 'node:buffer'
import { toBech32 } from '@cosmjs/encoding'
import { describe, expect, test } from '@jest/globals'
import { ParseError } from '../../../../src/api/framework'
import { entityTypeParser, KEY_PARSERS, OWN_HISTORY_TYPES, SERVED_TYPES } from '../../../../src/api/indexer/entity_keys'

const account = toBech32('verana', new Uint8Array(20).fill(7))
const valoper = toBech32('veranavaloper', new Uint8Array(20).fill(7))
const module32 = toBech32('verana', new Uint8Array(32).fill(9))
const digest48 = Buffer.alloc(48, 1).toString('base64')
const digest64 = Buffer.alloc(64, 2).toString('base64')

const key = (type: (typeof SERVED_TYPES)[number], raw: string) => KEY_PARSERS[type](raw)
const refuses = (type: (typeof SERVED_TYPES)[number], raw: string) => expect(() => key(type, raw)).toThrow(ParseError)

describe('entity_type (B46)', () => {
  test('the eight types with their own history method are refused, the seventeen others are served', () => {
    expect(OWN_HISTORY_TYPES).toHaveLength(8)
    expect(SERVED_TYPES).toHaveLength(17)
    for (const type of OWN_HISTORY_TYPES) expect(() => entityTypeParser(type)).toThrow(/own history method/)
    for (const type of SERVED_TYPES) expect(entityTypeParser(type)).toBe(type)
  })

  test('an unknown name, lower case, a number and an empty value are refused', () => {
    for (const raw of ['', 'NOPE', 'fee_grant', 'FEE_GRANT ', '7', 'ACTIVITY']) {
      expect(() => entityTypeParser(raw)).toThrow(ParseError)
    }
  })

  test('every served type has a key parser', () => {
    expect(Object.keys(KEY_PARSERS).sort()).toEqual([...SERVED_TYPES].sort())
  })
})

describe('entity_key formats (A16)', () => {
  test('ids are decimal without sign or leading zero', () => {
    for (const type of [
      'GOVERNANCE_FRAMEWORK_VERSION',
      'GOVERNANCE_FRAMEWORK_DOCUMENT',
      'EXCHANGE_RECORD',
      'SPONSOR_FAILURE',
      'GROUP',
      'GROUP_PROPOSAL',
    ] as const) {
      expect(key(type, '12')).toBe('12')
      expect(key(type, '18446744073709551615')).toBe('18446744073709551615')
      for (const bad of ['0', '01', '-1', '+1', '1.5', 'a', '', '18446744073709551616', '1/2', ' 1']) refuses(type, bad)
    }
  })

  test('A16b an epoch starts at 0', () => {
    expect(key('EPOCH', '0')).toBe('0')
    expect(key('EPOCH', '41')).toBe('41')
    for (const bad of ['00', '-1', '1.0', '', 'x']) refuses('EPOCH', bad)
  })

  test('two ids joined by a slash', () => {
    for (const type of ['ECOSYSTEM_ACCEPTANCE', 'ECOSYSTEM_BAR', 'SPONSORSHIP'] as const) {
      expect(key(type, '3/4')).toBe('3/4')
      for (const bad of ['3', '3/', '/4', '3/4/5', '3/0', '0/4', 'a/b', '3-4', '']) refuses(type, bad)
    }
  })

  test('an id and an account; the account is compared on its bytes and echoed in lower case', () => {
    for (const type of ['DELEGATE_AUTHORIZATION', 'FEE_GRANT', 'EXCHANGE_RATE_AUTHORIZATION'] as const) {
      expect(key(type, `4/${account}`)).toBe(`4/${account}`)
      expect(key(type, `4/${account.toUpperCase()}`)).toBe(`4/${account}`)
      expect(key(type, `4/${module32}`)).toBe(`4/${module32}`)
      for (const bad of [
        account,
        `4/${valoper}`,
        `4/${account.slice(0, -1)}x`,
        `4/${toBech32('cosmos', new Uint8Array(20))}`,
        `4/${toBech32('verana', new Uint8Array(19))}`,
        `0/${account}`,
        `4/${account}/1`,
        `4/${account.slice(0, 10)}${account.slice(10).toUpperCase()}`,
        '4/',
      ]) {
        refuses(type, bad)
      }
    }
  })

  test('a validator is an account or the operator address of the same bytes, echoed as the account', () => {
    expect(key('VALIDATOR', account)).toBe(account)
    expect(key('VALIDATOR', account.toUpperCase())).toBe(account)
    expect(key('VALIDATOR', valoper)).toBe(account)
    for (const bad of ['', 'verana1', toBech32('cosmos', new Uint8Array(20)), `${account}/1`]) refuses('VALIDATOR', bad)
  })

  test('a digest is standard base64 with padding of 48 or 64 bytes', () => {
    expect(key('DIGEST', digest48)).toBe(digest48)
    expect(key('DIGEST', digest64)).toBe(digest64)
    for (const bad of [
      '',
      Buffer.alloc(32, 1).toString('base64'),
      Buffer.alloc(49, 1).toString('base64'),
      digest48.slice(0, -2),
      Buffer.alloc(48, 250).toString('base64url'),
      `${digest48} `,
    ]) {
      refuses('DIGEST', bad)
    }
  })

  test('MODULE_PARAMS names a module, NETWORK_GOVERNANCE is network', () => {
    for (const m of ['ac', 'co', 'cs', 'de', 'di', 'ds', 'ec', 'gf', 'td', 'vs', 'xr'])
      expect(key('MODULE_PARAMS', m)).toBe(m)
    for (const bad of ['', 'poa', 'VS', 'vs ', '1']) refuses('MODULE_PARAMS', bad)
    expect(key('NETWORK_GOVERNANCE', 'network')).toBe('network')
    for (const bad of ['', 'Network', 'net']) refuses('NETWORK_GOVERNANCE', bad)
  })
})
