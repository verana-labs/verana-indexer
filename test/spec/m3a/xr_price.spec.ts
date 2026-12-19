// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-XR-QRY-3 Get Price (L4650-4678)
import '../m1b/_env'
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import { close, enc, type Fx, getAt, LAST, openFull, shape } from './_fixture'
import { priceOf } from './_model'

jest.setTimeout(240_000)

let fx: Fx

beforeAll(async () => {
  fx = await openFull('xr_price')
})
afterAll(async () => {
  await close(fx)
})

type Pair = [string, string, string, string]
const USD_UVNA: Pair = ['FIAT', 'USD', 'COIN', 'uvna']
const SYP_KHR: Pair = ['FIAT', 'SYP', 'FIAT', 'KHR']

const url = (p: Pair, amount: string, extra = ''): string =>
  `/v5/exchange-rate/price?base_asset_type=${enc(p[0])}&base_asset=${enc(p[1])}&quote_asset_type=${enc(p[2])}&quote_asset=${enc(p[3])}&amount=${enc(amount)}${extra}`
const price = (p: Pair, amount: string, h?: number) => getAt(fx, url(p, amount), h)
const ok = async () => expectOk(await price(USD_UVNA, '1'))

describe('XR-QRY-3 step 3: the rate of the pair (L4666-4670)', () => {
  it('converts with floor(amount * rate / 10^rate_scale) and answers the rate used', async () => {
    const body = expectOk(await price(USD_UVNA, '500'))
    expect(Object.keys(body).sort()).toEqual(['block_height', 'expires', 'price', 'rate', 'rate_scale', 'xr_id'])
    expect(body).toEqual({
      price: '500000000',
      xr_id: '1',
      rate: '1000000',
      rate_scale: 0,
      expires: '2100-01-01T00:00:00Z',
      block_height: String(LAST),
    })
    shape('GetPriceResponse', body)
  })

  it.each([
    '1',
    '2',
    '3',
    '999999',
    '1000000',
    '1000001',
    '123456789012345',
  ])('rate 2 (1234567 at scale 6) prices %s as the floor', async (amount) => {
    const body = expectOk(await price(SYP_KHR, amount, 510))
    expect(body.price).toBe(String(priceOf(BigInt(amount), '1234567', 6)))
    expect(body).toMatchObject({
      xr_id: '2',
      rate: '1234567',
      rate_scale: 6,
      expires: '2026-12-15T20:38:16Z',
      block_height: '510',
    })
  })

  it('price is a decimal string of an integer: floor, no fraction, no exponent', async () => {
    for (const a of ['1', '7', '1000', '3000001'])
      expect(expectOk(await price(SYP_KHR, a, 510)).price).toMatch(/^(0|[1-9]\d*)$/)
  })

  it('big amounts are exact, beyond the safe integer range (BigInt)', async () => {
    const a = (10n ** 30n + 7n).toString()
    expect(expectOk(await price(USD_UVNA, a)).price).toBe(String((10n ** 30n + 7n) * 1000000n))
    const b = '98765432109876543210987654321'
    expect(expectOk(await price(SYP_KHR, b, 510)).price).toBe(String(priceOf(BigInt(b), '1234567', 6)))
  })

  it('A17: an amount whose product overflows 256 bits is 400', async () => {
    expectOk(await price(USD_UVNA, '1'))
    expectProblem(await price(USD_UVNA, (10n ** 72n).toString()), 400)
    expectProblem(await price(USD_UVNA, (10n ** 90n).toString()), 400)
  })

  it('404 when no rate exists for the pair: the reverse pair, an unknown pair, a pair of another type', async () => {
    await ok()
    expectProblem(await price(['COIN', 'uvna', 'FIAT', 'USD'], '5'), 404)
    expectProblem(await price(['FIAT', 'KHR', 'FIAT', 'SYP'], '5', 510), 404)
    expectProblem(await price(['FIAT', 'USD', 'FIAT', 'KHR'], '5'), 404)
    expectProblem(await price(['FIAT', 'USD', 'COIN', 'uother'], '5'), 404)
    expectProblem(await price(['FIAT', 'USD', 'COIN', 'USD'], '5'), 404)
  })

  it('404 before the rate exists (rate 2 at 459), 410 from its creation while disabled', async () => {
    await ok()
    expectProblem(await price(SYP_KHR, '5', 459), 404)
    expectProblem(await price(SYP_KHR, '5', 460), 410)
  })

  it('410 while the rate is disabled (461-504 and from 518), 200 while it is enabled (505-517)', async () => {
    for (const h of [461, 480, 504, 518, 519, 700, 961]) expectProblem(await price(SYP_KHR, '5', h), 410)
    for (const h of [505, 506, 511, 517]) expect(expectOk(await price(SYP_KHR, '5', h)).xr_id).toBe('2')
  })

  it('the rate of another pair is unaffected by the state of rate 2', async () => {
    for (const h of [1, 460, 505, 518, 961]) expect(expectOk(await price(USD_UVNA, '2', h)).price).toBe('2000000')
  })
})

describe('XR-QRY-3 step 1: a zero amount (L4663)', () => {
  it('is "0" with the rate fields null, whatever the assets and whether a rate exists', async () => {
    for (const p of [
      USD_UVNA,
      SYP_KHR,
      ['COIN', 'uvna', 'FIAT', 'USD'],
      ['FIAT', 'EUR', 'FIAT', 'JPY'],
      ['COIN', 'uvna', 'COIN', 'uvna'],
    ] as Pair[]) {
      expect(expectOk(await price(p, '0'))).toEqual({
        price: '0',
        xr_id: null,
        rate: null,
        rate_scale: null,
        expires: null,
        block_height: String(LAST),
      })
    }
  })

  it('is served before the 410 of a disabled rate and before the 404 of a missing one', async () => {
    expect(expectOk(await price(SYP_KHR, '0', 470)).price).toBe('0')
    expect(expectOk(await price(SYP_KHR, '0', 459)).price).toBe('0')
  })

  it('comes before the validation of the asset strings (A17): invalid denom and ISO code still give 0', async () => {
    expect(expectOk(await price(['COIN', '1bad', 'COIN', 'x'], '0')).price).toBe('0')
    expect(expectOk(await price(['FIAT', 'ZZ', 'FIAT', 'toolong'], '0')).price).toBe('0')
  })

  it('comes before the validation of the asset types (L4672): an unknown type still gives 0', async () => {
    for (const p of [
      ['OTHER', 'USD', 'COIN', 'uvna'],
      ['XYZ', 'a', 'COIN', 'uvna'],
      ['COIN', 'uvna', 'coin', 'uvna'],
      ['', 'USD', 'COIN', 'uvna'],
    ] as Pair[])
      expect(expectOk(await price(p, '0')).price).toBe('0')
  })

  it('keeps the 400 for an unknown type once the amount is not 0, and for a missing or non-integer amount', async () => {
    await ok()
    expectProblem(await price(['OTHER', 'USD', 'COIN', 'uvna'], '1'), 400)
    expectProblem(await price(USD_UVNA, 'abc'), 400)
    expectProblem(
      await getAt(
        fx,
        '/v5/exchange-rate/price?base_asset_type=XYZ&base_asset=a&quote_asset_type=COIN&quote_asset=uvna'
      ),
      400
    )
  })
})

describe('XR-QRY-3 step 2: identical assets (L4664)', () => {
  it('price is the amount, the rate fields null', async () => {
    for (const p of [
      ['COIN', 'uvna', 'COIN', 'uvna'],
      ['FIAT', 'USD', 'FIAT', 'USD'],
      ['FIAT', 'SYP', 'FIAT', 'SYP'],
    ] as Pair[]) {
      expect(expectOk(await price(p, '77'))).toEqual({
        price: '77',
        xr_id: null,
        rate: null,
        rate_scale: null,
        expires: null,
        block_height: String(LAST),
      })
    }
  })

  it('is served although no rate exists for the pair, and exactly for big amounts', async () => {
    expect(expectOk(await price(['COIN', 'ufoo', 'COIN', 'ufoo'], '123456789012345678901234567890')).price).toBe(
      '123456789012345678901234567890'
    )
  })

  it('needs the same type and the same asset: COIN USD and FIAT USD are not identical', async () => {
    await ok()
    expectProblem(await price(['COIN', 'USD', 'FIAT', 'USD'], '5'), 404)
  })

  it('comes after the validation of the asset strings (L4676): identical invalid assets are 400', async () => {
    await ok()
    expectProblem(await price(['COIN', '1bad', 'COIN', '1bad'], '5'), 400)
    expectProblem(await price(['FIAT', 'ZZZZ', 'FIAT', 'ZZZZ'], '5'), 400)
  })
})

describe('XR-QRY-3 validation (L4676, A16, A17)', () => {
  it.each([
    ['not a number', 'abc'],
    ['negative', '-1'],
    ['signed', '+5'],
    ['decimal', '1.5'],
    ['hexadecimal', '0x10'],
    ['exponent', '1e3'],
    ['padded', ' 5'],
    ['empty', ''],
  ])('400 when amount is %s', async (_n, amount) => {
    await ok()
    expectProblem(await price(USD_UVNA, amount), 400)
  })

  it.each([
    ['base type', ['coin', 'USD', 'COIN', 'uvna']],
    ['quote type', ['FIAT', 'USD', 'OTHER', 'uvna']],
    ['empty base type', ['', 'USD', 'COIN', 'uvna']],
  ] as [string, Pair][])('400 for an unknown %s', async (_n, p) => {
    await ok()
    expectProblem(await price(p, '5'), 400)
  })

  it.each([
    ['a COIN base starting with a digit', ['COIN', '1abc', 'COIN', 'uvna']],
    ['a COIN base of two characters', ['COIN', 'ab', 'COIN', 'uvna']],
    ['a COIN base with a space', ['COIN', 'a b', 'COIN', 'uvna']],
    ['a COIN quote starting with a digit', ['FIAT', 'USD', 'COIN', '9uvna']],
    ['a COIN quote of 129 characters', ['FIAT', 'USD', 'COIN', `a${'b'.repeat(128)}`]],
    ['an unknown FIAT base', ['FIAT', 'ZZZ9', 'COIN', 'uvna']],
    ['a lower-case FIAT base', ['FIAT', 'usd', 'COIN', 'uvna']],
    ['a FIAT quote of two letters', ['COIN', 'uvna', 'FIAT', 'US']],
    ['a numeric FIAT quote', ['COIN', 'uvna', 'FIAT', '123']],
  ] as [string, Pair][])('400 for %s', async (_n, p) => {
    await ok()
    expectProblem(await price(p, '5'), 400)
  })

  it.each([
    'base_asset_type',
    'base_asset',
    'quote_asset_type',
    'quote_asset',
    'amount',
  ])('400 when %s is missing', async (drop) => {
    await ok()
    const u = url(USD_UVNA, '5')
    const [path, query] = u.split('?')
    const rest = query
      .split('&')
      .filter((p) => !p.startsWith(`${drop}=`))
      .join('&')
    expectProblem(await get(fx.api, `${path}?${rest}`), 400)
  })

  it('400 for an unknown parameter', async () => {
    await ok()
    expectProblem(await get(fx.api, url(USD_UVNA, '5', '&x=1')), 400)
  })
})

describe('XR-QRY-3 At-Block-Height (Q1, Q5)', () => {
  it('the block_height of the response is the requested one', async () => {
    for (const h of [1, 460, 505, 961]) expect(expectOk(await price(USD_UVNA, '1', h)).block_height).toBe(String(h))
  })

  it('400 above the last block and for height 0, 200 at the first block', async () => {
    expectProblem(await price(USD_UVNA, '1', LAST + 1), 400)
    expectProblem(await get(fx.api, url(USD_UVNA, '1'), at(0)), 400)
    expect(expectOk(await price(USD_UVNA, '1', 1)).price).toBe('1000000')
  })
})
