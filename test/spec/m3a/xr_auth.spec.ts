// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-XR-QRY-4 List Exchange Rate Authorizations (L4680-4712)
import '../m1b/_env'
import { expectOk, expectProblem } from '../m1b/_http'
import { close, type Fx, getAt, LAST, openFull, shape } from './_fixture'
import { authJson } from './_model'

jest.setTimeout(240_000)

let fx: Fx

beforeAll(async () => {
  fx = await openFull('xr_auth')
})
afterAll(async () => {
  await close(fx)
})

const FEEDER = 'verana16mzeyu9l6kua2cdg9x0jk5g6e7h0kk8q6uadu4'
const OTHER = 'verana12gcgak5qfgtr425z8cyhxqqj7cgzx9r0qunh9d'
const list = (query = '', h?: number) => getAt(fx, `/v5/exchange-rate/authorizations${query ? `?${query}` : ''}`, h)
const model = (h: number, live = true): any[] =>
  fx.w
    .authRowsAt(h)
    .filter((a) => !live || !a.deleted)
    .map((a) => authJson(fx.w, a, h))
    .sort((a, b) => Number(b.id) - Number(a.id))
const stripId = (a: any): any => ({ ...a, id: undefined })
const bad = async (query: string) => {
  expectOk(await list())
  return expectProblem(await list(query), 400)
}

describe('XR-QRY-4 response (L4696-4708)', () => {
  it('answers {authorizations, block_height} with the authorization of the genesis', async () => {
    const body = expectOk(await list())
    expect(Object.keys(body).sort()).toEqual(['authorizations', 'block_height'])
    expect(body.block_height).toBe(String(LAST))
    expect(body.authorizations.length).toBe(1)
    const a = body.authorizations[0]
    shape('ExchangeRateAuthorization', a)
    expect(a).toMatchObject({
      xr_id: '1',
      feeder: FEEDER,
      expiration: '2100-01-01T00:00:00Z',
      min_interval: '0s',
      max_deviation_bps: 1000,
      expired: false,
      granted_height: '1',
      last_update_at: null,
      last_update_height: null,
      deleted: false,
      end_reason: null,
    })
    expect(a.granted_at).toBe(fx.w.chains[0].genesisTime)
    expect(typeof a.id).toBe('string')
    expect(typeof a.max_deviation_bps).toBe('number')
  })

  it('equals the model at the heights of the recording', async () => {
    for (const h of [1, 2, 459, 460, 505, 518, 918, 919, 961]) {
      const body = expectOk(await list('', h))
      expect(body.block_height).toBe(String(h))
      expect(body.authorizations.map(stripId)).toEqual(model(h).map(stripId))
    }
  })
})

describe('XR-QRY-4 filters (Q30, Q31)', () => {
  it('xr_id keeps the authorizations of one rate; unknown or authorization-less rate is empty, not 404', async () => {
    expect(expectOk(await list('xr_id=1')).authorizations.length).toBe(1)
    expect(expectOk(await list('xr_id=2')).authorizations).toEqual([])
    expect(expectOk(await list('xr_id=9999')).authorizations).toEqual([])
  })

  it('feeder keeps the authorizations of one account; an unknown feeder is empty', async () => {
    expect(expectOk(await list(`feeder=${FEEDER}`)).authorizations.length).toBe(1)
    expect(expectOk(await list(`feeder=${OTHER}`)).authorizations).toEqual([])
    expect(expectOk(await list(`xr_id=1&feeder=${FEEDER}`)).authorizations.length).toBe(1)
    expect(expectOk(await list(`xr_id=2&feeder=${FEEDER}`)).authorizations).toEqual([])
  })

  it('only_active keeps the live authorizations that are not expired', async () => {
    expect(expectOk(await list('only_active=true')).authorizations.length).toBe(1)
    expect(expectOk(await list('only_active=false')).authorizations.length).toBe(1)
  })

  it('include_deleted adds the revoked and replaced rows (none in the recording)', async () => {
    expect(expectOk(await list('include_deleted=true')).authorizations.map(stripId)).toEqual(
      model(LAST, false).map(stripId)
    )
    expect(expectOk(await list('include_deleted=false')).authorizations.length).toBe(1)
  })

  it.each([
    'xr_id=0',
    'xr_id=abc',
    'xr_id=-1',
    'only_active=1',
    'only_active=TRUE',
    'include_deleted=yes',
    'include_deleted=',
    'nope=1',
  ])('400 for %s', async (p) => {
    await bad(p)
  })
})

describe('XR-QRY-4 pagination (Q2)', () => {
  it('sort=id and -id, limit, min_id inclusive, max_id exclusive', async () => {
    const id = expectOk(await list()).authorizations[0].id
    expect(expectOk(await list('sort=id')).authorizations.length).toBe(1)
    expect(expectOk(await list('sort=%2Bid')).authorizations.length).toBe(1)
    expect(expectOk(await list('sort=-id&limit=1')).authorizations.length).toBe(1)
    expect(expectOk(await list(`min_id=${id}`)).authorizations.length).toBe(1)
    expect(expectOk(await list(`max_id=${id}`)).authorizations).toEqual([])
    await bad('sort=expiration')
  })

  it.each(['limit=0', 'limit=1025', 'limit=x', 'min_id=x'])('400 for %s', async (p) => {
    await bad(p)
  })
})

describe('XR-QRY-4 At-Block-Height (Q1)', () => {
  it('400 above the last block', async () => {
    expectOk(await list())
    expectProblem(await list('', LAST + 1), 400)
  })
})
