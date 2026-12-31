import { describe, expect, test } from '@jest/globals'
import { table } from './_fixtures'
import { under } from './_stubs'

const DATETIME = /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{3}|\.[0-9]{6}|\.[0-9]{9})?Z$/
const DURATION = /^[0-9]+s$/
const DECIMAL = /^[0-9]+\.[0-9]{18}$/
const SIGNED_DECIMAL = /^-?[0-9]+\.[0-9]{18}$/
const BASE = 1_700_000_000_000_000_000n // 2023-11-14T22:13:20Z

describe('Datetime (L41-57)', () => {
  test('L45 whole-second modules render the time with the Z designator and no fraction', () => {
    expect(under.encodeTimeNs(BASE, 'seconds')).toBe('2023-11-14T22:13:20Z')
  })

  test('L45 (ruling) a whole-second module truncates a sub-second part, as the events do', () => {
    expect(under.encodeTimeNs(BASE + 999_999_999n, 'seconds')).toBe('2023-11-14T22:13:20Z')
  })

  test('L46 a sub-second part renders 0, 3, 6 or 9 digits, trailing zero groups dropped', () => {
    table<bigint, string>(
      [
        [0n, '2023-11-14T22:13:20Z'],
        [500_000_000n, '2023-11-14T22:13:20.500Z'],
        [120_000_000n, '2023-11-14T22:13:20.120Z'],
        [1_000_000n, '2023-11-14T22:13:20.001Z'],
        [120_000n, '2023-11-14T22:13:20.000120Z'],
        [500_000n, '2023-11-14T22:13:20.000500Z'],
        [1_000n, '2023-11-14T22:13:20.000001Z'],
        [123_456_000n, '2023-11-14T22:13:20.123456Z'],
        [1n, '2023-11-14T22:13:20.000000001Z'],
        [123_456_789n, '2023-11-14T22:13:20.123456789Z'],
      ],
      (extra) => under.encodeTimeNs(BASE + extra, 'sub')
    )
  })

  test('L47 the rendering of a block time keeps its sub-second part', () => {
    const ns = (BigInt(Date.parse('2026-12-15T19:30:36Z')) / 1000n) * 1_000_000_000n + 907_034_800n

    expect(under.encodeTimeNs(ns, 'sub')).toBe('2026-12-15T19:30:36.907034800Z')
  })

  test('L51 datetimes reach year 9999', () => {
    expect(under.encodeTimeNs(253_402_300_799n * 1_000_000_000n, 'seconds')).toBe('9999-12-31T23:59:59Z')
  })

  test('L53 the epoch is zero padded', () => {
    expect(under.encodeTimeNs(0n, 'seconds')).toBe('1970-01-01T00:00:00Z')
  })

  test('L53 every rendering matches the normative regular expression', () => {
    const samples = [
      0n,
      BASE,
      BASE + 1n,
      BASE + 1_000n,
      BASE + 1_000_000n,
      253_402_300_799n * 1_000_000_000n + 999_999_999n,
    ]
    for (const ns of samples) {
      expect(under.encodeTimeNs(ns, 'sub')).toMatch(DATETIME)
      expect(under.encodeTimeNs(ns, 'seconds')).toMatch(DATETIME)
    }
  })
})

describe('Duration (L59-73)', () => {
  test('L61 seconds are the protobuf Duration with whole seconds', () => {
    table<bigint | number | string, string>(
      [
        [86400, '86400s'],
        [0, '0s'],
        [0n, '0s'],
        [3600n, '3600s'],
        ['86400', '86400s'],
        ['9223372036854775807', '9223372036854775807s'],
      ],
      (v) => under.encodeDuration(v)
    )
    expect(under.encodeDuration(86400)).toMatch(DURATION)
  })
})

describe('Integers (L75-84)', () => {
  test('L77 64-bit values are decimal strings, never numbers', () => {
    table<bigint | number | string, string>(
      [
        [4861, '4861'],
        [0, '0'],
        [4861n, '4861'],
        [BigInt('9223372036854775807'), '9223372036854775807'],
        ['18446744073709551615', '18446744073709551615'],
        ['4861', '4861'],
      ],
      (v) => under.encodeInt64(v)
    )
    expect(typeof under.encodeInt64(1)).toBe('string')
  })

  test('L77 no leading zero', () => {
    expect(under.encodeInt64('0042')).toBe('42')
    expect(under.encodeInt64('000')).toBe('0')
  })

  test('L77 a value above 2^53 keeps every digit', () => {
    expect(under.encodeInt64(9_007_199_254_740_993n)).toBe('9007199254740993')
    expect(under.encodeInt64('9007199254740993')).toBe('9007199254740993')
  })
})

describe('Coins (L86-88, L840-848)', () => {
  test('L840 a list of coins is sorted by denom', () => {
    expect(
      under.encodeCoins([
        { denom: 'uvna', amount: '5' },
        { denom: 'ibc/AB', amount: '7' },
        { denom: 'uatom', amount: '1' },
      ])
    ).toEqual([
      { denom: 'ibc/AB', amount: '7' },
      { denom: 'uatom', amount: '1' },
      { denom: 'uvna', amount: '5' },
    ])
  })

  test('L840 a zero entry is dropped', () => {
    expect(
      under.encodeCoins([
        { denom: 'uvna', amount: '5' },
        { denom: 'uusdc', amount: '0' },
      ])
    ).toEqual([{ denom: 'uvna', amount: '5' }])
  })

  test('L840 an empty list and a list of zeros are []', () => {
    expect(under.encodeCoins([])).toEqual([])
    expect(under.encodeCoins([{ denom: 'uvna', amount: '0' }])).toEqual([])
  })

  test('L88 the amount stays a decimal string', () => {
    const [c] = under.encodeCoins([{ denom: 'uvna', amount: '123456789012345678901234567890' }])

    expect(c).toEqual({ denom: 'uvna', amount: '123456789012345678901234567890' })
  })
})

describe('Decimals (L90-102)', () => {
  test('L92 a decimal has exactly 18 fractional digits', () => {
    table<string, string>(
      [
        ['0.05', '0.050000000000000000'],
        ['1', '1.000000000000000000'],
        ['0', '0.000000000000000000'],
        ['12.5', '12.500000000000000000'],
        ['0.050000000000000000', '0.050000000000000000'],
        ['123456789.123456789012345678', '123456789.123456789012345678'],
        ['0.000000000000000001', '0.000000000000000001'],
      ],
      (v) => under.encodeDec18(v)
    )
    expect(under.encodeDec18('0.05')).toMatch(DECIMAL)
    expect(typeof under.encodeDec18('0.5')).toBe('string')
  })

  test('L92 an input with 0 to 18 fractional digits keeps its value', () => {
    table<string, string>(
      [
        ['3.', '3.000000000000000000'],
        ['3.1', '3.100000000000000000'],
        ['3.12345', '3.123450000000000000'],
      ],
      (v) => under.encodeDec18(v)
    )
  })

  test('L98 a negative delta carries a leading minus', () => {
    const out = under.encodeDec18('-1.5')

    expect(out).toBe('-1.500000000000000000')
    expect(out).toMatch(SIGNED_DECIMAL)
  })

  test('L90 a fraction longer than 18 digits is accepted when the extra digits are zeros', () => {
    expect(under.encodeDec18('0.1234567890123456780')).toBe('0.123456789012345678')
    expect(under.encodeDec18('2.5000000000000000000000')).toBe('2.500000000000000000')
  })
})

describe('Bytes (L104-108)', () => {
  test('L106 standard base64 with padding', () => {
    expect(under.encodeBase64(new Uint8Array([0xff]))).toBe('/w==')
    expect(under.encodeBase64(new Uint8Array([0xfb, 0xff]))).toBe('+/8=')
    expect(under.encodeBase64(new Uint8Array([1, 2, 3]))).toBe('AQID')
    expect(under.encodeBase64(new Uint8Array([]))).toBe('')
  })

  test('L106 the standard alphabet, not the URL-safe one', () => {
    expect(under.encodeBase64(new Uint8Array([0xfb, 0xef, 0xbe]))).toBe('++++')
    expect(under.encodeBase64(new Uint8Array([0xff, 0xff, 0xff]))).toBe('////')
  })

  test('L106 a sha384 digest is 64 characters, a sha512 digest 88', () => {
    expect(under.encodeBase64(new Uint8Array(48).fill(7))).toHaveLength(64)
    expect(under.encodeBase64(new Uint8Array(64).fill(7))).toHaveLength(88)
    expect(under.encodeBase64(new Uint8Array(64).fill(7)).endsWith('=')).toBe(true)
  })
})

describe('Enums (L112-118)', () => {
  test('L116 a name passes through verbatim, prefixed or not', () => {
    const encode = under.enumEncoder(['A'])

    for (const name of ['ISSUER', 'PENDING', 'COIN', 'ISSUER_ONBOARDING_MODE_OPEN', 'MSG_TYPE_START_ONBOARDING'])
      expect(encode(name)).toBe(name)
  })

  test('L116 a code of the proto enum is rendered as its name from the table, an unknown code is refused', () => {
    const encode = under.enumEncoder({ 0: 'UNSPECIFIED', 1: 'ISSUER', 3: 'VERIFIER' })

    expect([encode(1), encode(3), encode(0)]).toEqual(['ISSUER', 'VERIFIER', 'UNSPECIFIED'])
    expect(() => encode(2)).toThrow(RangeError)
  })
})

describe('Absent ids (L77-83, L829)', () => {
  test('L80 an id the node renders as 0 is null', () => {
    table<string | number | bigint, string | null>(
      [
        ['0', null],
        [0, null],
        [0n, null],
        ['00', null],
      ],
      (v) => under.nullableId(v)
    )
  })

  test('L829 an id the event omits is null', () => {
    expect(under.nullableId(undefined)).toBeNull()
    expect(under.nullableId(null)).toBeNull()
    expect(under.nullableId('')).toBeNull()
  })

  test('L77 a present id is the decimal string, whole above 2^53', () => {
    expect(under.nullableId('4861')).toBe('4861')
    expect(under.nullableId(7)).toBe('7')
    expect(under.nullableId('18446744073709551615')).toBe('18446744073709551615')
  })
})

describe('Event coin forms (L838-848)', () => {
  test('L842 a coins string is one Coin per element, sorted, with no zero entry', () => {
    expect(under.eventCoins('100uvna,5uusdc')).toEqual([
      { denom: 'uusdc', amount: '5' },
      { denom: 'uvna', amount: '100' },
    ])
    expect(under.eventCoins('0uusdc,7uvna')).toEqual([{ denom: 'uvna', amount: '7' }])
    expect(under.eventCoins('')).toEqual([])
  })

  test('L843 a single coin string keeps a zero amount', () => {
    expect(under.eventCoin('0uvna')).toEqual({ denom: 'uvna', amount: '0' })
    expect(under.eventCoin('5000000uvna')).toEqual({ denom: 'uvna', amount: '5000000' })
    expect(under.eventCoin('12ibc/AB12')).toEqual({ denom: 'ibc/AB12', amount: '12' })
  })

  test('L844 a bare integer is a Coin of the native denom', () => {
    expect(under.nativeCoin('5000000')).toEqual({ denom: 'uvna', amount: '5000000' })
    expect(under.nativeCoin('0')).toEqual({ denom: 'uvna', amount: '0' })
    expect(under.nativeCoin('123456789012345678901234567890')).toEqual({
      denom: 'uvna',
      amount: '123456789012345678901234567890',
    })
  })

  test('L848 the literal 0 of fee_allowance_total is an empty list, any other value a coins string', () => {
    expect(under.feeAllowanceTotal('0')).toEqual([])
    expect(under.feeAllowanceTotal('5000000uvna')).toEqual([{ denom: 'uvna', amount: '5000000' }])
    expect(under.feeAllowanceTotal('0uvna')).toEqual([])
  })
})
