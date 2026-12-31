// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-XR-QRY-2 List Exchange Rates (L4630-4648)
import '../m1b/_env'
import { expectOk, expectProblem } from '../m1b/_http'
import { close, enc, type Fx, getAt, LAST, openFull, shape } from './_fixture'
import { rateJson } from './_model'

jest.setTimeout(240_000)

let fx: Fx

beforeAll(async () => {
  fx = await openFull('xr_list')
})
afterAll(async () => {
  await close(fx)
})

const list = (query = '', h?: number) => getAt(fx, `/v5/exchange-rate/list${query ? `?${query}` : ''}`, h)
const model = (h: number): any[] =>
  fx.w
    .rateIds()
    .filter((id) => fx.w.rateAt(id, h))
    .map((id) => rateJson(fx.w, id, h))
    .sort((a, b) => Number(b.id) - Number(a.id))
const ids = (rows: any[]): string[] => rows.map((r) => r.id)
const bad = async (query: string) => {
  expectOk(await list())
  return expectProblem(await list(query), 400)
}

describe('XR-QRY-2 response and pagination (Q27, Q2)', () => {
  it('answers {exchange_rates, block_height}, newest id first, each rate without authorizations', async () => {
    const body = expectOk(await list())
    expect(Object.keys(body).sort()).toEqual(['block_height', 'exchange_rates'])
    expect(body.block_height).toBe(String(LAST))
    expect(body.exchange_rates).toEqual(model(LAST))
    expect(ids(body.exchange_rates)).toEqual(['2', '1'])
    for (const r of body.exchange_rates) {
      expect(r.authorizations).toBeUndefined()
      shape('ExchangeRate', r)
    }
  })

  it('sort=id ascending, +id ascending, -id descending, other values 400', async () => {
    expect(ids(expectOk(await list('sort=id')).exchange_rates)).toEqual(['1', '2'])
    expect(ids(expectOk(await list('sort=%2Bid')).exchange_rates)).toEqual(['1', '2'])
    expect(ids(expectOk(await list('sort=-id')).exchange_rates)).toEqual(['2', '1'])
    await bad('sort=rate')
    await bad('sort=created')
  })

  it('limit, min_id inclusive and max_id exclusive', async () => {
    expect(ids(expectOk(await list('limit=1')).exchange_rates)).toEqual(['2'])
    expect(ids(expectOk(await list('limit=1&max_id=2')).exchange_rates)).toEqual(['1'])
    expect(ids(expectOk(await list('min_id=2')).exchange_rates)).toEqual(['2'])
    expect(expectOk(await list('max_id=1')).exchange_rates).toEqual([])
    expect(expectOk(await list('min_id=3')).exchange_rates).toEqual([])
    expect(expectOk(await list('limit=1024')).exchange_rates.length).toBe(2)
  })

  it.each(['limit=0', 'limit=1025', 'limit=x', 'min_id=x', 'max_id=-1', 'nope=1'])('400 for %s', async (p) => {
    await bad(p)
  })
})

describe('XR-QRY-2 filters', () => {
  it('base_asset_type, base_asset, quote_asset_type and quote_asset narrow to the pairs', async () => {
    expect(ids(expectOk(await list('base_asset_type=FIAT')).exchange_rates)).toEqual(['2', '1'])
    expect(ids(expectOk(await list('base_asset_type=COIN')).exchange_rates)).toEqual([])
    expect(ids(expectOk(await list('base_asset=USD')).exchange_rates)).toEqual(['1'])
    expect(ids(expectOk(await list('quote_asset_type=COIN')).exchange_rates)).toEqual(['1'])
    expect(ids(expectOk(await list('quote_asset_type=FIAT')).exchange_rates)).toEqual(['2'])
    expect(ids(expectOk(await list('quote_asset=KHR')).exchange_rates)).toEqual(['2'])
    expect(
      ids(
        expectOk(await list('base_asset=SYP&quote_asset=KHR&base_asset_type=FIAT&quote_asset_type=FIAT')).exchange_rates
      )
    ).toEqual(['2'])
    expect(expectOk(await list('base_asset=usd')).exchange_rates).toEqual([])
    expect(expectOk(await list('base_asset=USD&quote_asset=KHR')).exchange_rates).toEqual([])
  })

  it.each([
    'base_asset_type=coin',
    'quote_asset_type=OTHER',
    'base_asset_type=1',
    'quote_asset_type=',
  ])('400 for %s', async (p) => {
    await bad(p)
  })

  it('state=true keeps enabled rates, state=false disabled ones, at the response block', async () => {
    expect(ids(expectOk(await list('state=true', 505)).exchange_rates)).toEqual(['2', '1'])
    expect(ids(expectOk(await list('state=true', 504)).exchange_rates)).toEqual(['1'])
    expect(ids(expectOk(await list('state=false', 504)).exchange_rates)).toEqual(['2'])
    expect(expectOk(await list('state=false', 505)).exchange_rates).toEqual([])
    expect(ids(expectOk(await list('state=false')).exchange_rates)).toEqual(['2'])
    for (const v of ['1', 'TRUE', 'yes', '']) await bad(`state=${v}`)
  })

  it('expires keeps the rates whose expires is strictly later', async () => {
    expect(ids(expectOk(await list('expires=2026-12-15T20:38:15Z')).exchange_rates)).toEqual(['2', '1'])
    expect(ids(expectOk(await list('expires=2026-12-15T20:38:16Z')).exchange_rates)).toEqual(['1'])
    expect(ids(expectOk(await list('expires=2099-12-31T23:59:59Z')).exchange_rates)).toEqual(['1'])
    expect(expectOk(await list('expires=2100-01-01T00:00:00Z')).exchange_rates).toEqual([])
    for (const v of ['abc', '2026-12-15', '2026-12-15T20:38:16%2B01:00']) await bad(`expires=${v}`)
  })

  it('usable is state and not expired, evaluated at the response block', async () => {
    expect(ids(expectOk(await list('usable=true', 505)).exchange_rates)).toEqual(['2', '1'])
    expect(ids(expectOk(await list('usable=true', 504)).exchange_rates)).toEqual(['1'])
    expect(ids(expectOk(await list('usable=false', 504)).exchange_rates)).toEqual(['2'])
    expect(expectOk(await list('usable=false', 505)).exchange_rates).toEqual([])
    expect(ids(expectOk(await list('usable=false', 518)).exchange_rates)).toEqual(['2'])
    for (const v of ['1', 'TRUE', '']) await bad(`usable=${v}`)
  })

  it('filters combine with AND', async () => {
    expect(
      ids(expectOk(await list(`base_asset=SYP&state=true&expires=${enc('2026-01-01T00:00:00Z')}`, 510)).exchange_rates)
    ).toEqual(['2'])
    expect(expectOk(await list('base_asset=SYP&state=true', 504)).exchange_rates).toEqual([])
  })
})

describe('XR-QRY-2 At-Block-Height (Q1, Q5)', () => {
  it.each([
    1, 2, 459, 460, 461, 504, 505, 506, 517, 518, 519, 918, 919, 961,
  ])('the list at %i is the model of that height', async (h) => {
    const body = expectOk(await list('', h))
    expect(body.block_height).toBe(String(h))
    expect(body.exchange_rates).toEqual(model(h))
  })

  it('400 above the last block', async () => {
    expectOk(await list())
    expectProblem(await list('', LAST + 1), 400)
  })
})
