import { describe, expect, test } from '@jest/globals'
import type { ApiError } from '../../../../src/api/framework/errors'
import { parseQuery } from '../../../../src/api/framework/params'
import { parseRequest, type Route } from '../../../../src/api/framework/route'
import ecRoutes from '../../../../src/modules/ec/routes'
import routes from '../../../../src/modules/td/routes'

const route = (list: Route[], path: string): Route => {
  const found = list.find((r) => r.path === path)
  if (!found) throw new Error(`no route ${path}`)
  return found
}
const td = (path: string) => route(routes as Route[], `/v5/trust-deposit/${path}`)

const failure = (r: Route, query: string, segments?: string[]): { status: number; detail: string } | null => {
  try {
    parseRequest(r, parseQuery(query), null, segments)
    return null
  } catch (e) {
    return { status: (e as ApiError).status, detail: (e as ApiError).detail }
  }
}
const notAvailable = (name: string) => ({ status: 400, detail: `parameter ${name} is not available in this version` })

describe('TD-QRY-1, -3 paths', () => {
  test('X1 the corporation id is a positive uint64 path parameter', () => {
    const get = td('get/{corporation_id}')
    expect(
      parseRequest(get, parseQuery(''), null, ['', 'v5', 'trust-deposit', 'get', '12']).params.corporation_id
    ).toBe(12n)
    expect(() => parseRequest(get, parseQuery(''), null, ['', 'v5', 'trust-deposit', 'get', '0'])).toThrow()
    expect(failure(get, 'x=1', ['', 'v5', 'trust-deposit', 'get', '1'])?.status).toBe(400)
  })

  test('X3 the history is paginated by id, newest first', () => {
    const history = td('history/{corporation_id}')
    const parsed = parseRequest(history, parseQuery('limit=5'), null, ['', 'v5', 'trust-deposit', 'history', '1'])
    expect(parsed.page).toMatchObject({ kind: 'id', limit: 5, descending: true })
  })
})

describe('TD-QRY-5 completions', () => {
  const list = td('participations')
  test('Q4 barred, excluded, min_tu and max_tu are typed filters', () => {
    expect(failure(list, 'barred=true&excluded=false&min_tu=1&max_tu=2.5')).toBeNull()
    for (const bad of ['barred=maybe', 'excluded=2', 'min_tu=abc', 'max_tu=-1', 'min_tu=1.0000000000000000001'])
      expect([bad, failure(list, bad)?.status]).toEqual([bad, 400])
  })

  test('Q4 the trust parameters stay held seams on the list', () => {
    for (const name of ['trust_data', 'trust_sections', 'trust_service_types'])
      expect(failure(list, `${name}=x`)).toEqual(notAvailable(name))
  })

  test('AV19 for_corporation_id is a uint64 on the list', () => {
    expect(failure(list, 'for_corporation_id=3')).toBeNull()
    for (const bad of ['x', '-1', '1.5', '', '18446744073709551616'])
      expect([bad, failure(list, `for_corporation_id=${bad}`)?.status]).toEqual([bad, 400])
  })
})

describe('TD-QRY-7 and -8 bars', () => {
  test('X5 the pair is required on one bar and expand is participations only', () => {
    const bar = td('bar')
    expect(failure(bar, 'ecosystem_id=1&corporation_id=2')).toBeNull()
    expect(failure(bar, 'ecosystem_id=1&corporation_id=2&expand=participations')).toBeNull()
    for (const bad of [
      '',
      'ecosystem_id=1',
      'corporation_id=2',
      'ecosystem_id=1&corporation_id=2&expand=other',
      'ecosystem_id=0&corporation_id=2',
    ])
      expect([bad, failure(bar, bad)?.status]).toEqual([bad, 400])
  })

  test('X6 the list takes the filters, include_deleted and the id pages', () => {
    const bars = td('bars')
    expect(failure(bars, 'ecosystem_id=1&include_deleted=true&expand=participations&limit=3')).toBeNull()
    expect(failure(bars, 'include_deleted=maybe')?.status).toBe(400)
    expect(parseRequest(bars, parseQuery(''), null).page).toMatchObject({ kind: 'id', descending: true })
  })
})

describe('TD-QRY-9 to -11', () => {
  test('X7 the gas price takes no parameter', () => {
    const gas = td('gas-price')
    expect(failure(gas, '')).toBeNull()
    for (const q of ['x=1', 'at=2026-01-01T00:00:00Z', 'limit=1']) expect(failure(gas, q)?.status).toBe(400)
  })

  test('X8 payout_status takes a payout status and nothing else', () => {
    const epochs = td('epochs')
    expect(failure(epochs, 'limit=5&min_id=0')).toBeNull()
    for (const v of ['PAID', 'SKIPPED', 'FAILED']) expect(failure(epochs, `payout_status=${v}`)).toBeNull()
    for (const v of ['paid', 'nope', '']) expect(failure(epochs, `payout_status=${v}`)?.status).toBe(400)
    expect(failure(epochs, 'sort=epoch')?.status).toBe(400)
    expect(failure(epochs, 'sort=id')).toBeNull()
  })

  test('X9 at is an RFC 3339 time in UTC with Z, to the nanosecond', () => {
    const peg = td('tu-peg-value')
    expect(parseRequest(peg, parseQuery('at=2026-01-01T00:00:00.000000001Z'), null).params.at).toBe(
      BigInt(Date.UTC(2026, 0, 1)) * 1_000_000n + 1n
    )
    for (const bad of [
      'at=',
      'at=nope',
      'at=2026-01-01',
      'at=2026-01-01T00:00:00',
      'at=2026-01-01T00:00:00%2B00:00',
      'at=1797363023',
    ])
      expect([bad, failure(peg, bad)?.status]).toEqual([bad, 400])
  })
})

describe('TD-QRY-12 and -13', () => {
  test('X10 mints: typed filters, exchange_id is any text, tx_hash 64 hex', () => {
    const mints = td('mints')
    expect(
      failure(
        mints,
        `corporation_id=1&vs_id=2&schema_id=3&ecosystem_id=4&role=ISSUER&tx_hash=${'ab'.repeat(32)}&min_time=2026-01-01T00:00:00Z&max_time=2026-01-02T00:00:00Z`
      )
    ).toBeNull()
    expect(failure(mints, 'exchange_id=5cdf83ed-ffd1-4109-9ee2-b3c87569b1cb')).toBeNull()
    for (const bad of [
      'role=issuer',
      'tx_hash=',
      'tx_hash=AB',
      'min_time=2026-12-15',
      'corporation_id=-1',
      'exchange_id=',
      'nope=1',
    ])
      expect([bad, failure(mints, bad)?.status]).toEqual([bad, 400])
  })

  test('X11 sanctions: kind is one of the five, the others are typed', () => {
    const sanctions = td('sanctions')
    for (const kind of [
      'ECOSYSTEM_SLASH',
      'PARTICIPATION_EXCLUSION',
      'NETWORK_SLASH',
      'CORPORATION_EXCLUSION',
      'REPAYMENT',
    ])
      expect(failure(sanctions, `kind=${kind}`)).toBeNull()
    for (const bad of ['kind=SLASH', 'kind=', 'ecosystem_id=x', 'max_time=nope', 'exchange_id=1'])
      expect([bad, failure(sanctions, bad)?.status]).toEqual([bad, 400])
  })
})

describe('ES-QRY-4 participants', () => {
  const participants = route(ecRoutes as Route[], '/v5/ecosystem/participants')
  test('X12 ecosystem_id is required, the filters are typed, trust parameters are held', () => {
    expect(
      failure(participants, 'ecosystem_id=1&schema_id=2&role=HOLDER&barred=true&excluded=false&acceptance_pending=true')
    ).toBeNull()
    for (const bad of [
      '',
      'ecosystem_id=0',
      'ecosystem_id=1&role=holder',
      'ecosystem_id=1&barred=x',
      'ecosystem_id=1&nope=1',
    ])
      expect([bad, failure(participants, bad)?.status]).toEqual([bad, 400])
    for (const name of ['trust_data', 'trust_sections', 'trust_service_types'])
      expect(failure(participants, `ecosystem_id=1&${name}=x`)).toEqual(notAvailable(name))
  })

  test('X12 the response is { participants, block_height } and pages on the corporation id, newest first', () => {
    expect(participants.echoBlockHeight).toBe(false)
    expect(parseRequest(participants, parseQuery('ecosystem_id=1'), null).page).toMatchObject({
      kind: 'id',
      descending: true,
    })
  })
})
