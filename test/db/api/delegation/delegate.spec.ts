import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { createApiServer } from '../../../../src/api/server'
import { DELEGATE_AUTHORIZATION } from '../../../../src/modules/de/entities'
import { account, CORPORATION, chainEvent, type GfWorld, iso, openGfWorld, sec } from '../../../helper/gf_world'
import { testConfig } from '../harness'

jest.setTimeout(120000)

let w: GfWorld
afterAll(async () => w?.close())

const at = (h: number): Record<string, string> => ({ 'at-block-height': String(h) })
const LIST = '/v5/delegation/delegate-authorizations'
const ONE = (c: number, d: string) => `/v5/delegation/delegate-authorization?corporation_id=${c}&delegate=${d}`
const ACC = '/v5/governance-framework/acceptances?kind=CORPORATION'
const A = account(11)
const B = account(12)
const C = account(13)
const SPEND = [{ denom: 'uvna', amount: '100' }]
const MSGS = ['MSG_TYPE_REGISTER_VERIFIABLE_SERVICE']

const corp = (id: number, active: number, deadline: bigint | null) => ({
  id,
  policy_address: account(100 + id),
  created: sec(1),
  language: 'en',
  vs_id: id,
  active_version: active,
  sponsor_corporation_id: null,
  accepted_ngf_version: 1,
  acceptance_deadline: deadline,
  modified: sec(1),
})

const da = (c: number, d: string, over: Record<string, unknown> = {}) => ({
  corporation_id: c,
  delegate: d,
  msg_types: MSGS,
  spend_limit: SPEND,
  expiration: null,
  period: null,
  accepted_cgf_version: 0,
  granted_at: 0n,
  granted_height: 0,
  ...over,
})

const grantEvent = (c: number, d: string) =>
  chainEvent('grant_delegate_authorization', { corporation_id: String(c), delegate: d }, { module: 'de' })
const acceptEvent = (c: number, d: string, version: number, h: number) =>
  chainEvent(
    'accept_corporation_governance_framework',
    { corporation_id: String(c), signer: d, version: String(version), now: iso(sec(h)) },
    { module: 'gf' }
  )

// a first grant: a new row; a grant over a live row: the old one is closed first
async function grant(h: number, c: number, d: string, over: Record<string, unknown> = {}, old?: number) {
  const key = `${c}/${d}`
  if (old !== undefined)
    await w.t.db.transaction((trx) =>
      w.t.store.write(trx, DELEGATE_AUTHORIZATION, old, h, {
        deleted: true,
        deleted_at: sec(h),
        deleted_height: h,
        end_reason: 'REPLACED',
      })
    )
  const id = await w.entry(DELEGATE_AUTHORIZATION, key)
  const fields = da(c, d, { ...over, granted_at: sec(h), granted_height: h })
  await w.write(DELEGATE_AUTHORIZATION, id, key, fields, h, grantEvent(c, d))
  return id
}
const accept = (h: number, id: number, c: number, d: string, version: number) =>
  w.write(DELEGATE_AUTHORIZATION, id, `${c}/${d}`, { accepted_cgf_version: version }, h, acceptEvent(c, d, version, h))
const revoke = (h: number, id: number, c: number, d: string) =>
  w.write(
    DELEGATE_AUTHORIZATION,
    id,
    `${c}/${d}`,
    { deleted: true, deleted_at: sec(h), deleted_height: h, end_reason: 'REVOKED' },
    h,
    chainEvent('revoke_delegate_authorization', { corporation_id: String(c), delegate: d }, { module: 'de' })
  )

type Row = Record<string, unknown>
const list = async (q: string, h: number): Promise<Row[]> =>
  (await w.get(`${LIST}${q ? `?${q}` : ''}`, at(h))).json.delegate_authorizations
const idsOf = async (q: string, h: number): Promise<string[]> => (await list(q, h)).map((r) => String(r.id))
const one = async (c: number, d: string, h: number): Promise<Row> =>
  (await w.get(ONE(c, d), at(h))).json.delegate_authorization
const acc = async (q: string, h: number): Promise<Row[]> => (await w.get(`${ACC}&${q}`, at(h))).json.acceptances

// Corporation 1 is at version 1 and moves to 2 at height 20 with a grace until second 280 (blocks up to 27).
// A (1): granted 3, accepts 1 at 5, replaced at 8 (4, the version is kept), accepts 2 at 24
// B (2): granted 3, expires at second 100 (reached by block 10)
// C (3): granted 3 with a period and a stored expiration in the past, accepts 1 at 7
// corporation 2, A: granted 4 (5), revoked 12, granted again 14 (6)
const ids = { a1: 0, b: 0, c: 0, a2: 0, x1: 0, x2: 0 }
beforeAll(async () => {
  w = await openGfWorld()
  const put = (id: number, h: number, active: number, deadline: bigint | null) =>
    w.write(CORPORATION, id, String(id), corp(id, active, deadline), h, 'genesis')
  await put(1, 1, 1, null)
  await put(2, 1, 1, null)
  ids.a1 = await grant(3, 1, A)
  ids.b = await grant(3, 1, B, { expiration: sec(10) })
  ids.c = await grant(3, 1, C, { period: 3600n, expiration: sec(2) })
  await accept(5, ids.a1, 1, A, 1)
  await accept(7, ids.c, 1, C, 1)
  ids.a2 = await grant(8, 1, A, { spend_limit: [{ denom: 'uvna', amount: '900' }], accepted_cgf_version: 1 }, ids.a1)
  ids.x1 = await grant(4, 2, A, { msg_types: ['MSG_TYPE_REVOKE_ACCREDITATION'] })
  await revoke(12, ids.x1, 2, A)
  ids.x2 = await grant(14, 2, A)
  await w.write(CORPORATION, 1, '1', corp(1, 2, sec(28)), 20, chainEvent('x', {}, { module: 'gf' }))
  await accept(24, ids.a2, 1, A, 2)
}, 180000)

const S = (...n: number[]) => n.map(String)

describe('DE-QRY-1 list', () => {
  test('D12 D13 live rows, newest first; replaced and revoked rows only with include_deleted', async () => {
    expect(await idsOf('', 13)).toEqual(S(ids.a2, ids.c, ids.b))
    expect(await idsOf('include_deleted=true', 13)).toEqual(S(ids.x1, ids.a2, ids.c, ids.b, ids.a1))
    expect(await idsOf('', 5)).toEqual(S(ids.x1, ids.c, ids.b, ids.a1))
  })

  test('D12 a closed row carries its marker; a live row has none set', async () => {
    const rows = await list('include_deleted=true', 13)
    const byId = new Map(rows.map((r) => [r.id, r]))
    expect(byId.get(String(ids.x1))).toMatchObject({
      deleted: true,
      end_reason: 'REVOKED',
      deleted_height: '12',
      delegate_status: null,
      remaining_spend: null,
      available_spend: null,
    })
    expect(byId.get(String(ids.a1))).toMatchObject({ deleted: true, end_reason: 'REPLACED', deleted_height: '8' })
    expect(byId.get(String(ids.a2))).toMatchObject({ deleted: false, end_reason: null })
  })

  test('D1 D25 D26 the stored fields; a regrant takes the block of the regrant and keeps the accepted version', async () => {
    const a = await one(1, A, 13)
    expect(a).toMatchObject({
      id: String(ids.a2),
      corporation_id: '1',
      delegate: A,
      msg_types: MSGS,
      spend_limit: [{ denom: 'uvna', amount: '900' }],
      expiration: null,
      period: null,
      accepted_cgf_version: 1,
      granted_at: iso(sec(8)),
      granted_height: '8',
    })
    expect((await one(1, B, 13)).accepted_cgf_version).toBeNull()
  })

  test('D11 a row with an expiration and no period is expired from that instant; one with a period never', async () => {
    expect(await one(1, B, 9)).toMatchObject({ expired: false, delegate_status: 'ACCEPTANCE_REQUIRED' })
    expect(await one(1, B, 13)).toMatchObject({ expired: true, delegate_status: 'EXPIRED' })
    expect(await one(1, C, 13)).toMatchObject({ expired: false, expiration: null })
  })

  test('D15 only_active leaves out the expired and the closed rows, judged at the response block', async () => {
    expect(await idsOf('only_active=true', 13)).toEqual(S(ids.a2, ids.c))
    expect(await idsOf('only_active=true', 9)).toEqual(S(ids.x1, ids.a2, ids.c, ids.b))
    expect(await idsOf('only_active=true&include_deleted=true', 13)).toEqual(S(ids.a2, ids.c))
  })

  test('D8 D15 cgf_accepted: the active version, or an older one inside the grace, at the response block', async () => {
    expect(await idsOf('cgf_accepted=true', 13)).toEqual(S(ids.a2, ids.c))
    expect(await idsOf('cgf_accepted=false', 13)).toEqual(S(ids.b))
    expect(await idsOf('cgf_accepted=true', 21)).toEqual(S(ids.a2, ids.c))
    expect(await idsOf('cgf_accepted=true', 27)).toEqual(S(ids.a2, ids.c))
    expect(await idsOf('cgf_accepted=true', 28)).toEqual(S(ids.a2))
    expect(await idsOf('cgf_accepted=false', 28)).toEqual(S(ids.x2, ids.c, ids.b))
  })

  test('D8 delegate_status and cgf_accepted follow the version, the grace and the expiration', async () => {
    const status = async (h: number) =>
      Object.fromEntries((await list('', h)).map((r) => [r.id, [r.cgf_accepted, r.delegate_status]]))
    expect(await status(13)).toMatchObject({
      [ids.a2]: [true, 'USABLE'],
      [ids.c]: [true, 'USABLE'],
      [ids.b]: [false, 'EXPIRED'],
    })
    expect(await status(21)).toMatchObject({
      [ids.a2]: [true, 'ACCEPTANCE_DUE'],
      [ids.c]: [true, 'ACCEPTANCE_DUE'],
      [ids.x2]: [false, 'ACCEPTANCE_REQUIRED'],
    })
    expect(await status(28)).toMatchObject({
      [ids.a2]: [true, 'USABLE'],
      [ids.c]: [false, 'ACCEPTANCE_REQUIRED'],
    })
  })

  test('D15 A6 modified_after: an item of the key after the instant, up to the response block', async () => {
    expect(await idsOf(`modified_after=${iso(sec(7))}`, 20)).toEqual(S(ids.x2, ids.a2, ids.c))
    expect(await idsOf(`modified_after=${iso(sec(7))}`, 8)).toEqual(S(ids.a2, ids.c))
    expect(await idsOf(`modified_after=${iso(sec(40))}`, 20)).toEqual([])
  })

  test('D14 D16 the msg_type, corporation and delegate filters; a bad value is a 400', async () => {
    expect(await idsOf('msg_type=MSG_TYPE_REVOKE_ACCREDITATION&include_deleted=true', 13)).toEqual(S(ids.x1))
    expect(await idsOf('msg_type=MSG_TYPE_REGISTER_VERIFIABLE_SERVICE', 13)).toEqual(S(ids.a2, ids.c, ids.b))
    expect(await idsOf('corporation_id=2', 20)).toEqual(S(ids.x2))
    expect(await idsOf(`delegate=${A.toUpperCase()}`, 20)).toEqual(S(ids.x2, ids.a2))
    for (const q of ['msg_type=NOPE', 'delegate=abc', 'corporation_id=x', 'only_active=maybe'])
      expect((await w.get(`${LIST}?${q}`)).status).toBe(400)
  })
})

describe('DE-QRY-2 get', () => {
  test('D12 the live row, else the latest closed one, and 404 when none exists at the block', async () => {
    expect((await one(2, A, 13)).id).toBe(String(ids.x1))
    expect((await one(2, A, 13)).deleted).toBe(true)
    expect((await one(2, A, 14)).id).toBe(String(ids.x2))
    expect((await one(1, A, 9)).id).toBe(String(ids.a2))
    expect((await w.get(ONE(2, A), at(3))).status).toBe(404)
    expect((await w.get(ONE(3, A), at(13))).status).toBe(404)
  })

  test('D16 both parameters are required and the delegate must be an account', async () => {
    for (const q of ['', 'corporation_id=1', `delegate=${A}`, `corporation_id=1&delegate=abc`])
      expect((await w.get(`/v5/delegation/delegate-authorization?${q}`)).status).toBe(400)
  })
})

describe('delegate_count of the corporation', () => {
  const count = async (id: number, h: number) =>
    (await w.get(`/v5/corporation/get/${id}`, at(h))).json.corporation.delegate_count
  test('D18 the live rows at the response block, expired ones included', async () => {
    expect(await count(1, 13)).toBe(3)
    expect(await count(1, 2)).toBe(0)
    expect(await count(2, 13)).toBe(0)
    expect(await count(2, 14)).toBe(1)
  })
})

describe('GF-QRY-4 kind CORPORATION', () => {
  test('D22 current state: one row per live entry, the id of the row, version null while none is accepted', async () => {
    const rows = await acc('corporation_id=1', 13)
    expect(rows.map((r) => r.id)).toEqual(S(ids.a2, ids.c, ids.b))
    expect(rows[0]).toMatchObject({
      kind: 'CORPORATION',
      ecosystem_id: null,
      corporation_id: '1',
      delegate: A,
      version: 1,
      accepted: iso(sec(5)),
      version_in_force: 1,
      current: true,
      in_grace: false,
    })
    expect(rows[2]).toMatchObject({ delegate: B, version: null, accepted: null, current: false, in_grace: false })
  })

  test('D22 an older version is in grace until the deadline of the corporation', async () => {
    const at21 = (await acc(`corporation_id=1&delegate=${A}`, 21))[0]
    expect(at21).toMatchObject({ version: 1, version_in_force: 2, current: false, in_grace: true })
    const at28 = (await acc(`corporation_id=1&delegate=${C}`, 28))[0]
    expect(at28).toMatchObject({ version: 1, version_in_force: 2, current: false, in_grace: false })
  })

  test('A7 pending keeps the entries that are not at the version in force, and needs the corporation', async () => {
    expect((await acc('corporation_id=1&pending=true', 13)).map((r) => r.delegate)).toEqual([B])
    expect((await acc('corporation_id=1&pending=true', 28)).map((r) => r.delegate)).toEqual([C, B])
    for (const q of [
      'pending=true',
      `delegate=${A}&pending=true`,
      'corporation_id=1&pending=true&history=true',
      'corporation_id=1&pending=true&version=1',
      '',
    ])
      expect((await w.get(`${ACC}${q ? `&${q}` : ''}`)).status).toBe(400)
  })

  test('D22 history: one row per acceptance item with its event time, height and transaction', async () => {
    const rows = await acc('corporation_id=1&history=true', 13)
    expect(rows.map((r) => [r.delegate, r.version, r.accepted, r.height])).toEqual([
      [C, 1, iso(sec(7)), '7'],
      [A, 1, iso(sec(5)), '5'],
    ])
    expect(rows[0]).toMatchObject({ version_in_force: null, current: null, in_grace: null })
    expect(rows[0].activity_id).toBe(rows[0].id)
    expect((await acc(`delegate=${A}&history=true`, 30)).map((r) => r.version)).toEqual([2, 1])
  })
})

describe('a finished cycle', () => {
  test('available_spend is the remaining_spend the node returns, never the spend_limit', async () => {
    const remaining = [{ denom: 'uvna', amount: '40' }]
    const proxy = {
      client: {
        earliestProxyHeight: async () => 1,
        get: async () => ({ delegate_authorization: { remaining_spend: remaining, expiration: iso(sec(5)) } }),
      },
      node: { nodeInfo: async () => null, nodeLatestHeight: async () => null },
    }
    const api = createApiServer({ db: w.t.db, routes: await loadRoutes(), proxy, config: testConfig() })
    try {
      const base = `http://127.0.0.1:${await api.listen(0, '127.0.0.1')}`
      const reply = await fetch(`${base}${ONE(1, C)}`, { headers: at(13) })
      const body = (await reply.json()) as { delegate_authorization: Row }
      expect(body.delegate_authorization).toMatchObject({ remaining_spend: remaining, available_spend: remaining })
    } finally {
      await api.close()
    }
  })
})
