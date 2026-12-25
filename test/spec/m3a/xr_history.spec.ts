// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-XR-QRY-5 Get Exchange Rate History (L4714-4778)
import '../m1b/_env'
import { expectOk, expectProblem } from '../m1b/_http'
import { close, expectFeed, type Fx, getAt, LAST, NO_RESTART, openFull, openGenesis, wantOf, whole } from './_fixture'

jest.setTimeout(240_000)

let fx: Fx
let gx: Fx

beforeAll(async () => {
  fx = await openFull('xr_hist')
  gx = await openGenesis('xr_hist_g')
})
afterAll(async () => {
  await close(fx)
  await close(gx)
})

const FEEDER = 'verana16mzeyu9l6kua2cdg9x0jk5g6e7h0kk8q6uadu4'
const hist = (id: string | number, query = '', h?: number, f: Fx = fx) =>
  getAt(f, `/v5/exchange-rate/history/${id}${query ? `?${query}` : ''}`, h)
const rateKeys = (id: string): [string, string][] => [['EXCHANGE_RATE', id]]
const withAuth = (id: string): [string, string][] =>
  id === '1' ? [...rateKeys(id), ['EXCHANGE_RATE_AUTHORIZATION', `1/${FEEDER}`]] : rateKeys(id)

describe('XR-QRY-5 envelope (L4714-4737)', () => {
  it('answers the History Model envelope keyed on the rate, newest first', async () => {
    const body = expectOk(await hist(2))
    expect(Object.keys(body).sort()).toEqual(['activity', 'block_height', 'entity_key', 'entity_type'])
    expect(body.entity_type).toBe('EXCHANGE_RATE')
    expect(body.entity_key).toBe('2')
    expect(body.block_height).toBe(String(LAST))
    expect(body.activity.map((i: any) => i.height)).toEqual(['518', '505', '460'])
    expect(body.activity.every((i: any) => i.entity_type === 'EXCHANGE_RATE' && i.entity_key === '2')).toBe(true)
  })
})

describe('XR-QRY-5 the items (Q33, X12-X18)', () => {
  it.each(['1', '2'])('rate %s: the items, their routes and contents are the recording ones', async (id) => {
    const body = await whole(fx, `/v5/exchange-rate/history/${id}`)
    expectFeed(body.activity, wantOf(fx.w, rateKeys(id)), 919, `rate ${id}`)
  })

  it('the create item (460) is a council proposal with the pair, rate, scale and duration from msg, state false', async () => {
    const c = (await whole(fx, '/v5/exchange-rate/history/2')).activity[0]
    expect(c).toMatchObject({
      origin: 'PROPOSAL',
      height: '460',
      msg: 'MsgCreateExchangeRate',
      msg_type_url: '/verana.xr.v1.MsgCreateExchangeRate',
      event: { module: 'xr', type: 'create_exchange_rate' },
      previous: {},
    })
    expect(c.proposal_id).not.toBeNull()
    expect(c.message).toBeTruthy()
    expect(c.attributes).toMatchObject({ xr_id: '2', updated: '2026-12-15T19:38:16Z', expires: '2026-12-15T20:38:16Z' })
    expect(c.changes).toMatchObject({
      id: '2',
      base_asset_type: 'FIAT',
      base_asset: 'SYP',
      quote_asset_type: 'FIAT',
      quote_asset: 'KHR',
      rate: '1234567',
      rate_scale: 6,
      validity_duration: '3600s',
      updated: '2026-12-15T19:38:16Z',
      expires: '2026-12-15T20:38:16Z',
      state: false,
      last_feeder: null,
    })
  })

  it('the set-state items (505, 518) change state and usable, with the previous values', async () => {
    const s = (await whole(fx, '/v5/exchange-rate/history/2')).activity.filter(
      (i: any) => i.event?.type === 'set_exchange_rate_state'
    )
    expect(s.map((i: any) => [i.height, i.changes, i.previous])).toEqual([
      ['505', { state: true, usable: true }, { state: false, usable: false }],
      ['518', { state: false, usable: false }, { state: true, usable: true }],
    ])
    for (const i of s) {
      expect(i).toMatchObject({
        origin: 'PROPOSAL',
        msg: 'MsgSetExchangeRateState',
        msg_type_url: '/verana.xr.v1.MsgSetExchangeRateState',
      })
      expect(i.attributes).toMatchObject({ xr_id: '2' })
    }
  })

  it('no update, no expiry and no authorization item exists in the recording for rate 2', async () => {
    const types = (await whole(fx, '/v5/exchange-rate/history/2')).activity.map((i: any) => i.event?.type ?? i.origin)
    expect(types).toEqual(['create_exchange_rate', 'set_exchange_rate_state', 'set_exchange_rate_state'])
  })

  it('the history of rate 1 holds the genesis item of the first block only, a restart adds none', async () => {
    const act = (await whole(fx, '/v5/exchange-rate/history/1')).activity
    expect(act.length).toBe(1)
    expect(act[0]).toMatchObject({
      origin: 'GENESIS',
      height: '1',
      event: null,
      attributes: {},
      previous: {},
      tx_hash: null,
      msg: null,
    })
    expect(act[0].changes).toMatchObject({
      id: '1',
      rate: '1000000',
      rate_scale: 0,
      state: true,
      base_asset: 'USD',
      quote_asset: 'uvna',
    })
    expect(act[0].time).toBe(fx.w.chains[0].genesisTime)
  })
})

describe('XR-QRY-5 include_authorizations (Q32, X25)', () => {
  it('adds the items of the authorizations of the rate, none without the flag', async () => {
    const plain = (await whole(fx, '/v5/exchange-rate/history/1')).activity
    expect(plain.every((i: any) => i.entity_type === 'EXCHANGE_RATE')).toBe(true)
    const full = (await whole(fx, '/v5/exchange-rate/history/1', 'include_authorizations=true')).activity
    expectFeed(full, wantOf(fx.w, withAuth('1')), 919, 'rate 1 with authorizations')
    const a = full.find((i: any) => i.entity_type === 'EXCHANGE_RATE_AUTHORIZATION')
    expect(a).toMatchObject({ entity_key: `1/${FEEDER}`, origin: 'GENESIS', height: '1', previous: {} })
    expect(a.changes).toMatchObject({
      xr_id: '1',
      feeder: FEEDER,
      expiration: '2100-01-01T00:00:00Z',
      max_deviation_bps: 1000,
    })
  })

  it('include_authorizations=false is the default; rate 2 has no authorization items either way', async () => {
    const f = (await whole(fx, '/v5/exchange-rate/history/1', 'include_authorizations=false')).activity
    expect(f.every((i: any) => i.entity_type === 'EXCHANGE_RATE')).toBe(true)
    const two = (await whole(fx, '/v5/exchange-rate/history/2', 'include_authorizations=true')).activity
    expect(two.every((i: any) => i.entity_type === 'EXCHANGE_RATE')).toBe(true)
  })

  it.each([
    'include_authorizations=1',
    'include_authorizations=TRUE',
    'include_authorizations=',
  ])('400 for %s', async (p) => {
    expectOk(await hist(1))
    expectProblem(await hist(1, p), 400)
  })
})

describe('XR-QRY-5 the genesis items (X12)', () => {
  it.each(['1', '2'])('the second segment alone: rate %s has one GENESIS item with the seeded state', async (id) => {
    const body = await whole(gx, `/v5/exchange-rate/history/${id}`)
    expectFeed(body.activity, wantOf(gx.w, rateKeys(id)), NO_RESTART, `genesis rate ${id}`)
    expect(body.activity.length).toBe(1)
    expect(body.activity[0]).toMatchObject({ origin: 'GENESIS', height: '919', event: null, previous: {}, msg: null })
    expect(body.activity[0].time).toBe(gx.w.chains[0].genesisTime)
    expect(body.activity[0].changes).toMatchObject({ id, last_feeder: null })
  })

  it('with include_authorizations the genesis item of the authorization of rate 1 follows', async () => {
    const body = await whole(gx, '/v5/exchange-rate/history/1', 'include_authorizations=true')
    expectFeed(body.activity, wantOf(gx.w, withAuth('1')), NO_RESTART, 'genesis rate 1 with authorizations')
    expect(body.activity.filter((i: any) => i.entity_type === 'EXCHANGE_RATE_AUTHORIZATION').length).toBe(1)
  })
})

describe('XR-QRY-5 pagination, sort and At-Block-Height (Q2)', () => {
  it('sort=id oldest first, -id newest first, limit, min_id and max_id', async () => {
    const a = expectOk(await hist(2, 'sort=id')).activity.map((i: any) => i.id)
    const d = expectOk(await hist(2, 'sort=-id')).activity.map((i: any) => i.id)
    expect(a.length).toBe(3)
    expect(a).toEqual([...d].reverse())
    expect(expectOk(await hist(2, 'sort=id&limit=2')).activity.map((i: any) => i.id)).toEqual(a.slice(0, 2))
    expect(expectOk(await hist(2, `sort=id&min_id=${a[1]}`)).activity.map((i: any) => i.id)).toEqual(a.slice(1))
    expect(expectOk(await hist(2, `sort=id&max_id=${a[2]}`)).activity.map((i: any) => i.id)).toEqual(a.slice(0, 2))
    await bad(2, 'sort=tu')
  })

  it.each(['limit=0', 'limit=1025', 'limit=x', 'nope=1', 'entity_types=EXCHANGE_RATE'])('400 for %s', async (p) => {
    await bad(2, p)
  })

  it('At-Block-Height keeps the items of blocks at or before it and echoes it', async () => {
    const body = expectOk(await hist(2, 'sort=id', 506))
    expect(body.block_height).toBe('506')
    expect(body.activity.map((i: any) => i.height)).toEqual(['460', '505'])
    expectFeed(body.activity, wantOf(fx.w, rateKeys('2'), 506), 919)
  })

  it('404 when the rate does not exist at or before the block (rate 2 at 459), 200 at 460', async () => {
    expectOk(await hist(2, '', 460))
    expectProblem(await hist(2, '', 459), 404)
  })
})

describe('XR-QRY-5 errors (L4778)', () => {
  it('404 for an unknown rate', async () => {
    expectOk(await hist(1))
    expectProblem(await hist(3), 404)
    expectProblem(await hist(9999), 404)
  })

  it.each(['0', 'abc', '-1'])('400 for the id %s', async (id) => {
    expectOk(await hist(1))
    expectProblem(await hist(id), 400)
  })

  it('400 above the last block', async () => {
    expectOk(await hist(1))
    expectProblem(await hist(1, '', LAST + 1), 400)
  })
})

async function bad(id: number, query: string): Promise<void> {
  expectOk(await hist(id))
  expectProblem(await hist(id, query), 400)
}
