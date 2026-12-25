import { describe, expect, test } from '@jest/globals'
import { parseRequest } from '../../../../src/api/framework/route'
import { wholeSecondsNs } from '../../../../src/modules/_values'
import routes from '../../../../src/modules/xr/routes'
import { assetTypeOf, flagsOf, secondsOf, timeOfSeconds } from '../../../../src/modules/xr/values'

const SEC = 1_000_000_000n
const at = (n: number): bigint => BigInt(n) * SEC

const price = routes.find((r) => r.path === '/v5/exchange-rate/price')
const get = routes.find((r) => r.path === '/v5/exchange-rate/get')
if (!price || !get) throw new Error('routes')

const query = (text: string): Map<string, string> =>
  new Map(text === '' ? [] : text.split('&').map((p) => p.split('=') as [string, string]))
const PAIR = 'base_asset_type=FIAT&base_asset=USD&quote_asset_type=COIN&quote_asset=uvna'
const parse = (text: string) => parseRequest(price, query(text), null, ['', 'v5', 'exchange-rate', 'price']).params

describe('X16 expired and usable of an item', () => {
  test('an update past the old expires flips both, an update inside it flips none', () => {
    const before = { state: true, expires: at(10) }
    expect(flagsOf(before, { state: true, expires: at(70) }, at(20))).toEqual({
      changes: { expired: false, usable: true },
      previous: { expired: true, usable: false },
    })
    expect(flagsOf(before, { state: true, expires: at(70) }, at(5))).toEqual({ changes: {}, previous: {} })
  })

  test('a disabled rate never changes usable by time; set state changes it only while unexpired', () => {
    const off = { state: false, expires: at(10) }
    expect(flagsOf(off, { state: false, expires: at(70) }, at(20))).toEqual({
      changes: { expired: false },
      previous: { expired: true },
    })
    expect(flagsOf(off, { state: true, expires: at(10) }, at(20))).toEqual({ changes: {}, previous: {} })
    expect(flagsOf(off, { state: true, expires: at(10) }, at(5))).toEqual({
      changes: { usable: true },
      previous: { usable: false },
    })
  })

  test('X9 a rate whose expires equals the block time is expired', () => {
    const r = { state: true, expires: at(10) }
    expect(flagsOf(r, { state: false, expires: at(10) }, at(10))).toEqual({ changes: {}, previous: {} })
    expect(flagsOf(r, { state: false, expires: at(10) }, at(9))).toEqual({
      changes: { usable: false },
      previous: { usable: true },
    })
  })
})

describe('message and genesis values', () => {
  test('durations keep whole seconds, absent is 0', () => {
    expect(secondsOf('3600s')).toBe(3600n)
    expect(secondsOf('1.9s')).toBe(1n)
    expect(secondsOf(undefined)).toBe(0n)
    expect(secondsOf(null)).toBe(0n)
    expect(() => secondsOf('1h')).toThrow()
  })

  test('X11 times are cut to whole seconds', () => {
    expect(timeOfSeconds('2026-12-16T04:32:16.9Z')).toBe(wholeSecondsNs(timeOfSeconds('2026-12-16T04:32:16Z')))
    expect(wholeSecondsNs(at(5) + 999n)).toBe(at(5))
  })

  test('asset types come as names or as the node numbers', () => {
    expect(assetTypeOf('FIAT')).toBe('FIAT')
    expect(assetTypeOf(2)).toBe('COIN')
    expect(assetTypeOf(3)).toBe('FIAT')
    expect(() => assetTypeOf(1)).toThrow()
  })
})

describe('XR-QRY-3 amount (Q28)', () => {
  test('a non-negative integer of at most 256 bits', () => {
    expect(parse(`${PAIR}&amount=0`).amount).toBe(0n)
    expect(parse(`${PAIR}&amount=${2n ** 256n - 1n}`).amount).toBe(2n ** 256n - 1n)
    for (const bad of ['-1', '+1', '1.5', 'x', '', '1e3', `${2n ** 256n}`])
      expect(() => parse(`${PAIR}&amount=${bad}`)).toThrow(/amount/)
  })

  test('the four asset fields and the amount are required', () => {
    expect(() => parse(`${PAIR}`)).toThrow(/amount/)
    expect(() => parse('base_asset=USD&quote_asset_type=COIN&quote_asset=x&amount=1')).toThrow(/base_asset_type/)
  })

  test('the asset types are left to the handler, which checks them after the zero amount', () => {
    expect(parse('base_asset_type=OTHER&base_asset=USD&quote_asset_type=COIN&quote_asset=x&amount=1').amount).toBe(1n)
  })
})

describe('XR-QRY-1 parameters', () => {
  test('id is a positive uint64, state is true or false, expires is UTC', () => {
    const p = (q: string) => parseRequest(get, query(q), null, ['', 'v5', 'exchange-rate', 'get']).params
    expect(p('id=3&state=true&expires=2030-01-01T00:00:00Z').id).toBe(3n)
    for (const bad of ['id=0', 'state=1', 'expires=2030-01-01T00:00:00%2B01:00', 'nope=1'])
      expect(() => p(bad)).toThrow()
  })
})
