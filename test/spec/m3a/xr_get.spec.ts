// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-XR-QRY-1 Get Exchange Rate (L4542-4628)
import '../m1b/_env'
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import { close, enc, type Fx, getAt, LAST, openFull, openGenesis, shape } from './_fixture'
import { authJson, rateJson } from './_model'

jest.setTimeout(240_000)

let fx: Fx
let gx: Fx

beforeAll(async () => {
  fx = await openFull('xr_get')
  gx = await openGenesis('xr_get_g')
})
afterAll(async () => {
  await close(fx)
  await close(gx)
})

const q = (query: string, h?: number, f: Fx = fx) => getAt(f, `/v5/exchange-rate/get?${query}`, h)
const PAIR1 = 'base_asset_type=FIAT&base_asset=USD&quote_asset_type=COIN&quote_asset=uvna'
const PAIR2 = 'base_asset_type=FIAT&base_asset=SYP&quote_asset_type=FIAT&quote_asset=KHR'
const authsOf = (xrId: string, h: number): any[] =>
  fx.w
    .authRowsAt(h)
    .filter((a) => a.xr_id === xrId && !a.deleted)
    .sort((a, b) => Number(a.id) - Number(b.id))
    .map((a) => authJson(fx.w, a, h))
const stripId = (a: any): any => ({ ...a, id: undefined })

describe('XR-QRY-1 response (L4573-4590)', () => {
  it('answers {exchange_rate, authorizations, block_height} with the registry fields', async () => {
    const body = expectOk(await q('id=1'))
    expect(Object.keys(body).sort()).toEqual(['authorizations', 'block_height', 'exchange_rate'])
    expect(body.block_height).toBe(String(LAST))
    shape('GetExchangeRateResponse', body)
  })

  it('encodes id as string, rate as string, rate_scale as number, durations as "<n>s", times in whole seconds for updated and expires (X11)', async () => {
    const r = expectOk(await q('id=2')).exchange_rate
    expect(r).toMatchObject({
      id: '2',
      rate: '1234567',
      rate_scale: 6,
      validity_duration: '3600s',
      updated: '2026-12-15T19:38:16Z',
      expires: '2026-12-15T20:38:16Z',
      created_height: '460',
      last_feeder: null,
    })
    expect(typeof r.state).toBe('boolean')
    expect(typeof r.expired).toBe('boolean')
    expect(typeof r.usable).toBe('boolean')
  })

  it('by id and by the four asset fields answer the same rate', async () => {
    for (const [id, pair] of [
      ['1', PAIR1],
      ['2', PAIR2],
    ]) {
      const a = expectOk(await q(`id=${id}`))
      const b = expectOk(await q(pair))
      expect(b.exchange_rate).toEqual(a.exchange_rate)
      expect(b.authorizations).toEqual(a.authorizations)
    }
  })

  it('a pair is exact: the reverse pair and a pair that differs in type are 404', async () => {
    expectOk(await q(PAIR2))
    expectProblem(await q('base_asset_type=FIAT&base_asset=KHR&quote_asset_type=FIAT&quote_asset=SYP'), 404)
    expectProblem(await q('base_asset_type=COIN&base_asset=SYP&quote_asset_type=FIAT&quote_asset=KHR'), 404)
    expectProblem(await q('base_asset_type=FIAT&base_asset=syp&quote_asset_type=FIAT&quote_asset=KHR'), 404)
  })
})

describe('XR-QRY-1 the rates at the heights where they change (X9, X10, X13)', () => {
  const heights = [1, 2, 459, 460, 461, 504, 505, 506, 517, 518, 519, 918, 919, 920, 961]
  it.each(heights)('at %i: both rates equal the model, 404 before the creation', async (h) => {
    for (const id of fx.w.rateIds()) {
      const res = await q(`id=${id}`, h)
      if (!fx.w.rateAt(id, h)) {
        expectProblem(res, 404)
        continue
      }
      const body = expectOk(res)
      expect(body.block_height).toBe(String(h))
      expect(body.exchange_rate).toEqual(rateJson(fx.w, id, h))
      expect(body.authorizations.map(stripId)).toEqual(authsOf(id, h).map(stripId))
    }
  })

  it('state flips at the proposals: false from 460, true from 505, false again from 518', async () => {
    expectProblem(await q('id=2', 459), 404)
    for (const [h, want] of [
      [460, false],
      [504, false],
      [505, true],
      [517, true],
      [518, false],
    ] as const) {
      const r = expectOk(await q('id=2', h)).exchange_rate
      expect([h, r.state, r.usable]).toEqual([h, want, want])
    }
  })

  it('rate 1 is a genesis rate: created at the genesis block, no feeder, never expired', async () => {
    const r = expectOk(await q('id=1')).exchange_rate
    expect(r).toMatchObject({
      created_height: '1',
      last_feeder: null,
      state: true,
      expired: false,
      usable: true,
      expires: '2100-01-01T00:00:00Z',
      updated: '2024-01-01T00:00:00Z',
    })
    expect(r.created_at).toBe(fx.w.chains[0].genesisTime)
  })

  it('the second segment alone seeds the rates at its own genesis: created_height 919 and the genesis time (X10)', async () => {
    for (const id of ['1', '2']) {
      const r = expectOk(await q(`id=${id}`, 919, gx)).exchange_rate
      expect(r.created_height).toBe('919')
      expect(r.created_at).toBe(gx.w.chains[0].genesisTime)
      expect(r.last_feeder).toBeNull()
      expect(r).toEqual(rateJson(gx.w, id, 919))
    }
    expect(expectOk(await q('id=2', 919, gx)).exchange_rate.state).toBe(false)
  })
})

describe('XR-QRY-1 authorizations (X31, A15)', () => {
  it('lists the live authorizations of the rate, with the fields of XR-QRY-4', async () => {
    const body = expectOk(await q('id=1'))
    expect(body.authorizations.length).toBe(1)
    const a = body.authorizations[0]
    expect(a).toMatchObject({
      xr_id: '1',
      feeder: 'verana16mzeyu9l6kua2cdg9x0jk5g6e7h0kk8q6uadu4',
      expiration: '2100-01-01T00:00:00Z',
      min_interval: '0s',
      max_deviation_bps: 1000,
      expired: false,
      granted_height: '1',
      last_update_at: null,
      last_update_height: null,
      deleted: false,
      deleted_at: null,
      deleted_height: null,
      swept_height: null,
      end_reason: null,
      deleted_tx_hash: null,
    })
    shape('ExchangeRateAuthorization', a)
  })

  it('a rate without authorization has an empty list', async () => {
    expect(expectOk(await q('id=2')).authorizations).toEqual([])
  })
})

describe('XR-QRY-1 filters (L4558-4559, Q24)', () => {
  it('state=true keeps an enabled rate and rejects a disabled one with 404', async () => {
    expectOk(await q('id=2&state=true', 505))
    expectProblem(await q('id=2&state=true', 504), 404)
    expectProblem(await q('id=2&state=true', 518), 404)
    expectOk(await q('id=1&state=true'))
  })

  it('state=false keeps a disabled rate and rejects an enabled one', async () => {
    expectOk(await q('id=2&state=false', 461))
    expectProblem(await q('id=2&state=false', 505), 404)
    expectProblem(await q('id=1&state=false'), 404)
  })

  it('works through the pair as well as through the id', async () => {
    expectOk(await q(`${PAIR2}&state=false`, 518))
    expectProblem(await q(`${PAIR2}&state=true`, 518), 404)
  })

  it('expires keeps the rate only if its expires is strictly later', async () => {
    expectOk(await q('id=1&expires=2099-12-31T23:59:59Z'))
    expectProblem(await q('id=1&expires=2100-01-01T00:00:00Z'), 404)
    expectProblem(await q('id=1&expires=2100-01-01T00:00:01Z'), 404)
    expectOk(await q('id=2&expires=2026-12-15T20:38:15Z', 510))
    expectProblem(await q('id=2&expires=2026-12-15T20:38:16Z', 510), 404)
  })

  it('state and expires combine', async () => {
    expectOk(await q('id=2&state=true&expires=2026-01-01T00:00:00Z', 510))
    expectProblem(await q('id=2&state=true&expires=2027-01-01T00:00:00Z', 510), 404)
  })

  it('a filter that rejects the rate is 404 whereas the unknown id is 404 too', async () => {
    expectOk(await q('id=1'))
    expectProblem(await q('id=3'), 404)
    expectProblem(await q('id=9999'), 404)
  })
})

describe('XR-QRY-1 errors (L4558, Q24)', () => {
  it('400 when neither id nor the pair is given', async () => {
    expectOk(await q('id=1'))
    expectProblem(await getAt(fx, '/v5/exchange-rate/get'), 400)
    expectProblem(await q('state=true'), 400)
  })

  it('400 when both id and the pair are given', async () => {
    expectProblem(await q(`id=1&${PAIR1}`), 400)
  })

  it.each([
    ['base_asset_type', 'FIAT'],
    ['base_asset', 'USD'],
    ['quote_asset_type', 'COIN'],
    ['quote_asset', 'uvna'],
  ])('400 when the pair lacks %s', async (drop) => {
    expectOk(await q(PAIR1))
    const rest = PAIR1.split('&')
      .filter((p) => !p.startsWith(`${drop}=`))
      .join('&')
    expectProblem(await q(rest), 400)
  })

  it('400 when an asset type is not COIN or FIAT', async () => {
    expectOk(await q(PAIR1))
    for (const t of ['coin', 'OTHER', '1', '']) {
      expectProblem(await q(`base_asset_type=${enc(t)}&base_asset=USD&quote_asset_type=COIN&quote_asset=uvna`), 400)
      expectProblem(await q(`base_asset_type=FIAT&base_asset=USD&quote_asset_type=${enc(t)}&quote_asset=uvna`), 400)
    }
  })

  it.each(['state=1', 'state=TRUE', 'state=yes', 'state='])('400 for %s', async (s) => {
    expectOk(await q('id=1'))
    expectProblem(await q(`id=1&${s}`), 400)
  })

  it.each([
    'expires=abc',
    'expires=2026-12-15',
    'expires=2026-12-15T20:38:16+01:00',
    'expires=1',
  ])('400 for %s', async (e) => {
    expectOk(await q('id=1'))
    expectProblem(await q(`id=1&${e}`), 400)
  })

  it.each(['id=0', 'id=abc', 'id=-1', 'id=1.5', 'id='])('400 for %s', async (i) => {
    expectOk(await q('id=1'))
    expectProblem(await q(i), 400)
  })

  it('400 for an unknown parameter, above the last block and before the first', async () => {
    expectOk(await q('id=1'))
    expectProblem(await q('id=1&x=1'), 400)
    expectProblem(await q('id=1', LAST + 1), 400)
    expectProblem(await get(fx.api, '/v5/exchange-rate/get?id=1', at(0)), 400)
  })
})
