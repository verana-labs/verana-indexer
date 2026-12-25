import { describe, expect, test } from '@jest/globals'
import { camel } from '../../../../src/core/encode'
import {
  durationNanos,
  durationSeconds,
  paramValue,
  pendingRate,
  readField,
  scaledToDec18,
} from '../../../../src/modules/_params/param_values'

describe('decimals (L36-100 Decimals)', () => {
  test('a wire LegacyDec is its scaled integer with 18 digits', () => {
    expect(scaledToDec18('50000000000000000')).toBe('0.050000000000000000')
    expect(scaledToDec18('1000000000000000000')).toBe('1.000000000000000000')
    expect(scaledToDec18('250000000000')).toBe('0.000000250000000000')
    expect(scaledToDec18('0')).toBe('0.000000000000000000')
    expect(scaledToDec18('1')).toBe('0.000000000000000001')
    expect(scaledToDec18('100000000000000000000')).toBe('100.000000000000000000')
  })

  test('a wire value with a point is a decimal already, a json "1" is one, not 1e-18', () => {
    expect(paramValue('dec', '0.05', 'wire')).toBe('0.050000000000000000')
    expect(paramValue('dec', '1', 'json')).toBe('1.000000000000000000')
    expect(paramValue('dec', '1000000000000000000', 'wire')).toBe('1.000000000000000000')
  })

  test('an absent decimal is zero', () => {
    expect(paramValue('dec', undefined, 'wire')).toBe('0.000000000000000000')
    expect(paramValue('dec', undefined, 'json')).toBe('0.000000000000000000')
  })
})

describe('durations (L58-100 Duration)', () => {
  test.each([
    ['86400s', '86400'],
    ['2419200s', '2419200'],
    ['1m', '60'],
    ['1h30m', '5400'],
    ['1m30s', '90'],
    ['0s', '0'],
    [undefined, '0'],
  ] as [unknown, string][])('%j is %s seconds', (raw, expected) => {
    expect(durationSeconds(raw)).toBe(expected)
  })

  test('a fraction of a second is cut to whole seconds', () => {
    expect(durationSeconds('3600.500s')).toBe('3600')
    expect(durationSeconds('1500ms')).toBe('1')
    expect(durationSeconds('0.999999999s')).toBe('0')
    expect(paramValue('duration', '3600.500s', 'wire')).toBe('3600s')
    expect(paramValue('duration', '60.5s', 'json')).toBe('60s')
  })

  test('the exact value is kept in nanoseconds', () => {
    expect(durationNanos('3600.500s')).toBe(3600500000000n)
    expect(durationNanos('1m')).toBe(60000000000n)
    expect(durationNanos(undefined)).toBe(0n)
  })

  test('a negative value or text that is no duration is refused', () => {
    expect(() => durationSeconds('-1s')).toThrow(/not a duration/)
    expect(() => durationSeconds('soon')).toThrow(/not a duration/)
  })

  test('the stored value is "<n>s"', () => {
    expect(paramValue('duration', '86400s', 'wire')).toBe('86400s')
    expect(paramValue('duration', undefined, 'wire')).toBe('0s')
    expect(paramValue('duration', '1m', 'json')).toBe('60s')
  })
})

describe('integers, booleans, strings, lists', () => {
  test('uint64 is a decimal string, uint32 a number', () => {
    expect(paramValue('uint64', '1000002000031000000', 'wire')).toBe('1000002000031000000')
    expect(paramValue('uint64', 5, 'json')).toBe('5')
    expect(paramValue('uint64', undefined, 'wire')).toBe('0')
    expect(paramValue('uint32', 3650, 'json')).toBe(3650)
    expect(paramValue('uint32', undefined, 'wire')).toBe(0)
  })

  test('an omitted bool is false, an omitted string is empty', () => {
    expect(paramValue('bool', undefined, 'wire')).toBe(false)
    expect(paramValue('bool', true, 'wire')).toBe(true)
    expect(paramValue('string', undefined, 'wire')).toBe('')
    expect(paramValue('string', 'USD', 'json')).toBe('USD')
  })

  test('max_gas_per_msg_type entries are { msg_type_url, max_gas } with a string gas, from either casing', () => {
    expect(paramValue('max_gas', [{ msgTypeUrl: '/a.MsgA', maxGas: '7' }], 'wire')).toEqual([
      { msg_type_url: '/a.MsgA', max_gas: '7' },
    ])
    expect(paramValue('max_gas', [{ msg_type_url: '/a.MsgA', max_gas: 7 }], 'json')).toEqual([
      { msg_type_url: '/a.MsgA', max_gas: '7' },
    ])
    expect(paramValue('max_gas', undefined, 'wire')).toEqual([])
  })

  test('a pending rate is a decimal or null', () => {
    expect(pendingRate(undefined)).toBeNull()
    expect(pendingRate(null)).toBeNull()
    expect(pendingRate('0.002')).toBe('0.002000000000000000')
  })

  test('field names read in either casing', () => {
    expect(camel('credential_schema_issuer_grantor_accreditation_validity_period_max_days')).toBe(
      'credentialSchemaIssuerGrantorAccreditationValidityPeriodMaxDays'
    )
    expect(readField({ vsAccountFeePeriod: 1 }, 'vs_account_fee_period')).toBe(1)
    expect(readField({ vs_account_fee_period: 2 }, 'vs_account_fee_period')).toBe(2)
    expect(readField(null, 'x')).toBeUndefined()
  })
})
