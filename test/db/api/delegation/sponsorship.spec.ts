import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { createApiServer } from '../../../../src/api/server'
import { loadRegistry } from '../../../../src/core/registry'
import { CORPORATION } from '../../../../src/modules/co/entities'
import { SPONSOR_FAILURE, SPONSORSHIP } from '../../../../src/modules/de/entities'
import { openSlot } from '../../../../src/modules/de/slots'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { type ApiFixture, openApiFixture, testConfig } from '../harness'

const files = ['seg1-cut.jsonl.gz', 'seg1-gap.jsonl.gz', 'seg2.jsonl.gz'].map((f) =>
  path.join(__dirname, '..', '..', '..', 'fixtures', 'v5', f)
)

let fx: ApiFixture
let base: string
let closeNode: () => Promise<void>
const calls: { route: string; height: number }[] = []
// biome-ignore lint/suspicious/noExplicitAny: tests read the body freely
let answer: (route: string) => any = () => null
const policy: Record<string, string> = {}
const time: Record<number, bigint> = {}

const at = (h: number) => ({ 'At-Block-Height': String(h) })
const uvna = (n: number) => [{ denom: 'uvna', amount: String(n) }]
const iso = (ns: bigint): string => {
  const secs = ns / 1_000_000_000n
  const frac = (ns % 1_000_000_000n)
    .toString()
    .padStart(9, '0')
    .replace(/(000)+$/, '')
  return `${new Date(Number(secs) * 1000).toISOString().slice(0, 19)}${frac ? `.${frac}` : ''}Z`
}

async function get(p: string, headers: Record<string, string> = {}) {
  const res = await fetch(`${base}${p}`, { headers })
  // biome-ignore lint/suspicious/noExplicitAny: tests read the body freely
  return { status: res.status, json: (await res.json()) as any }
}

const base_ = {
  msg_types: ['MSG_TYPE_CREATE_ECOSYSTEM'],
  spend_limit: uvna(5),
  expiration: null as bigint | null,
  period: null as bigint | null,
  covers_fees: false,
  fee_spend_limit: [] as unknown[],
  last_raised_at: null,
  last_raised_height: null,
}

// Sponsorships (sponsor -> sponsored), written at height 100 unless said
async function sponsorship(
  id: number,
  sponsor: number,
  sponsored: number,
  h: number,
  over: Record<string, unknown> = {}
) {
  await fx.t.db.transaction(async (trx) => {
    const key = `${sponsor}/${sponsored}`
    const entry = await fx.t.store.newEntry(trx, SPONSORSHIP, key)
    expect(entry).toBe(id)
    await fx.t.store.write(trx, SPONSORSHIP, id, h, {
      ...base_,
      sponsor_corporation_id: String(sponsor),
      sponsored_corporation_id: String(sponsored),
      created: time[h],
      ...over,
    })
  })
}

async function elect(corporation: number, sponsor: number | null, h: number) {
  await fx.t.db.transaction((trx) =>
    fx.t.store.write(trx, CORPORATION, corporation, h, {
      sponsor_corporation_id: sponsor === null ? null : String(sponsor),
    })
  )
}

async function revoke(id: number, h: number) {
  await fx.t.db.transaction((trx) =>
    fx.t.store.write(trx, SPONSORSHIP, id, h, {
      deleted: true,
      deleted_at: time[h],
      deleted_height: h,
      end_reason: 'REVOKED',
      deleted_tx_hash: 'AB12',
    })
  )
}

beforeAll(async () => {
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
  for (const h of [100, 110, 120, 130, 150, 160, 170, 200])
    time[h] = BigInt((await fx.t.db('blocks').where('height', String(h)).first()).time_ns)
  for (const row of await fx.t.db('corporation_v').whereNull('valid_to').select('entry_id', 'policy_address'))
    policy[String(row.entry_id)] = String(row.policy_address).toLowerCase()

  // the recording holds its own sponsorships: the tables are emptied for the rows below
  for (const table of [
    'sponsorship_v',
    'sponsorship_keys',
    'sponsor_failure_v',
    'feegrant_slot',
    'fee_grant_v',
    'fee_grant_keys',
  ])
    await fx.t.db(table).delete()
  await fx.t.db('activity_items').whereIn('entity_type', ['SPONSORSHIP', 'SPONSOR_FAILURE', 'FEE_GRANT']).delete()
  await fx.t.db('corporation_v').update({ sponsor_corporation_id: null })
  // 1 -> 2 plain, elected; 1 -> 3 expires with block 120, elected; 4 -> 5 cycles, elected, covers fees;
  // 6 -> 7 revoked at 150, elected; 1 -> 8 not elected, no limit
  await sponsorship(1, 1, 2, 100)
  await sponsorship(2, 1, 3, 100, { expiration: time[120] })
  await sponsorship(3, 4, 5, 100, {
    period: 60n,
    expiration: time[110],
    covers_fees: true,
    fee_spend_limit: uvna(2),
    spend_limit: uvna(10),
  })
  await sponsorship(4, 6, 7, 100)
  await sponsorship(5, 1, 8, 100, { spend_limit: [], msg_types: [] })
  await revoke(4, 150)
  await sponsorship(6, 6, 7, 160, { spend_limit: uvna(9) })
  await elect(2, 1, 100)
  await elect(3, 1, 100)
  await elect(5, 4, 100)
  await elect(7, 6, 100)
  // the fee grant of 4 -> 5 holds an allowance in its slot from 110
  await fx.t.db.transaction((trx) => openSlot(trx, policy['4'], policy['5'], 110, null))
  // an item of 1/2 at height 130
  await fx.t.db('activity_items').insert({
    id: '9000001',
    height: '130',
    time_ns: String(time[130]),
    origin: 'TX',
    entity_type: 'SPONSORSHIP',
    entity_key: '1/2',
  })

  for (const [id, sponsor, sponsored, type, h, totals] of [
    [1, 1, 2, 'MSG_TYPE_REGISTER_VERIFIABLE_SERVICE', 110, uvna(1)],
    [2, 1, 3, 'MSG_TYPE_CREATE_ECOSYSTEM', 130, []],
    [3, 4, 5, 'MSG_TYPE_CREATE_ECOSYSTEM', 200, uvna(7)],
  ] as const) {
    await fx.t.db.transaction(async (trx) => {
      await fx.t.store.newEntry(trx, SPONSOR_FAILURE, String(id))
      await fx.t.store.write(trx, SPONSOR_FAILURE, id, h, {
        id: String(id),
        sponsor_corporation_id: String(sponsor),
        sponsored_corporation_id: String(sponsored),
        msg_type: type,
        totals,
        origin: 'TX',
        height: h,
        time: time[h],
        tx_hash: `AA0${id}`,
        msg_index: 0,
        proposal_id: null,
        msg: 'MsgX',
        msg_type_url: '/verana.x.v1.MsgX',
      })
    })
  }

  const proxy = {
    client: {
      earliestProxyHeight: async () => 1,
      get: async (route: string, height: number) => {
        calls.push({ route, height })
        return answer(route)
      },
    },
    node: { nodeInfo: async () => null, nodeLatestHeight: async () => null },
  }
  const api = createApiServer({ db: fx.t.db, routes: await loadRoutes(), proxy, config: testConfig() })
  base = `http://127.0.0.1:${await api.listen(0, '127.0.0.1')}`
  closeNode = () => api.close()
}, 300000)
afterAll(async () => {
  await closeNode?.()
  await fx?.close()
})

const G = '/v5/delegation/sponsorship'
const L = '/v5/delegation/sponsorships'
const node =
  (remaining = uvna(3), expiration: string | null = null) =>
  (route: string) => {
    if (route.startsWith('/cosmos/bank/v1beta1/spendable_balances/')) return { balances: [], pagination: {} }
    expect(route).toMatch(/^\/de\/v1\/sponsorship\/get\?sponsor_corporation_id=\d+&sponsored_corporation_id=\d+$/)
    return { sponsorship: { remaining_spend: remaining, ...(expiration === null ? {} : { expiration }) } }
  }
const one = async (sponsor: number, sponsored: number, h = 140) =>
  (await get(`${G}?sponsor_corporation_id=${sponsor}&sponsored_corporation_id=${sponsored}`, at(h))).json.sponsorship

describe('DE-QRY-4 Get Sponsorship', () => {
  test('S10 both parameters are required and not 0', async () => {
    for (const q of [
      '',
      'sponsor_corporation_id=1',
      'sponsored_corporation_id=2',
      'sponsor_corporation_id=0&sponsored_corporation_id=2',
    ])
      expect({ q, status: (await get(`${G}?${q}`)).status }).toEqual({ q, status: 400 })
  })

  test('S10 A15 404 when no row existed at the block, the live row, else the latest deleted one after', async () => {
    answer = node()
    expect((await get(`${G}?sponsor_corporation_id=1&sponsored_corporation_id=2`, at(99))).status).toBe(404)
    expect((await get(`${G}?sponsor_corporation_id=1&sponsored_corporation_id=9`, at(140))).status).toBe(404)
    const live = await one(6, 7, 140)
    expect(live).toMatchObject({ id: '4', deleted: false, end_reason: null })
    const gone = await one(6, 7, 150)
    expect(gone).toMatchObject({
      id: '4',
      deleted: true,
      end_reason: 'REVOKED',
      deleted_height: '150',
      deleted_tx_hash: 'AB12',
    })
  })

  test('A15 a pair granted again after its revocation answers the live row, and the revoked one before it', async () => {
    answer = node()
    expect(await one(6, 7, 155)).toMatchObject({ id: '4', deleted: true })
    expect(await one(6, 7, 160)).toMatchObject({
      id: '6',
      deleted: false,
      spend_limit: uvna(9),
      created: iso(time[160]),
    })
    expect(await one(6, 7, 170)).toMatchObject({ id: '6', deleted: false })
  })

  test('the object has the fields of the registry', async () => {
    answer = node()
    const reply = await get(`${G}?sponsor_corporation_id=1&sponsored_corporation_id=2`, at(140))
    expect(Object.keys(reply.json).sort()).toEqual(['block_height', 'sponsorship'])
    expectRegistryShape('Sponsorship', reply.json.sponsorship, { milestone: 'M4', closed: true })
    expect(reply.json.sponsorship).toMatchObject({
      id: '1',
      sponsor_corporation_id: '1',
      sponsored_corporation_id: '2',
      msg_types: ['MSG_TYPE_CREATE_ECOSYSTEM'],
      spend_limit: uvna(5),
      expiration: null,
      period: null,
      covers_fees: false,
      fee_spend_limit: [],
      created: iso(time[100]),
      fee_allowance_present: null,
      last_raised_at: null,
      last_raised_height: null,
    })
  })

  test('S8 remaining_spend is the node answer at the response block, available_spend the same, null when the node fails', async () => {
    calls.length = 0
    answer = node(uvna(3))
    const s = await one(1, 2, 140)
    expect(s.remaining_spend).toEqual(uvna(3))
    expect(s.available_spend).toEqual(uvna(3))
    expect(calls).toEqual([
      { route: '/de/v1/sponsorship/get?sponsor_corporation_id=1&sponsored_corporation_id=2', height: 140 },
    ])
    answer = () => null
    const down = await one(1, 2, 140)
    expect(down).toMatchObject({ remaining_spend: null, available_spend: null })
  })

  test('S8 a node answer without remaining_spend is an empty balance', async () => {
    answer = () => ({ sponsorship: {} })
    expect((await one(1, 2, 140)).remaining_spend).toEqual([])
  })

  test('A13 no spend_limit means no limit: available_spend null and the node is still asked for remaining_spend', async () => {
    answer = node([])
    expect(await one(1, 8, 140)).toMatchObject({ spend_limit: [], remaining_spend: [], available_spend: null })
  })

  test('S7 active needs the election, a live row and no passed expiration; expired is the expiration alone', async () => {
    answer = node()
    expect(await one(1, 3, 119)).toMatchObject({ elected: true, active: true, expired: false })
    expect(await one(1, 3, 120)).toMatchObject({ elected: true, active: false, expired: true })
    expect(await one(1, 8, 140)).toMatchObject({ elected: false, active: false, expired: false })
    expect(await one(6, 7, 140)).toMatchObject({ elected: true, active: true })
    expect(await one(6, 7, 150)).toMatchObject({ elected: true, active: false, expired: false, available_spend: null })
  })

  test('S8 a period shows the node expiration; available_spend is the remaining_spend the node returns', async () => {
    answer = node(uvna(4), '2026-12-16T10:46:24.500Z')
    const ahead = await one(4, 5, 140)
    expect(ahead).toMatchObject({
      period: '60s',
      expiration: '2026-12-16T10:46:24.500Z',
      remaining_spend: uvna(4),
      available_spend: uvna(4),
      active: true,
      expired: false,
    })
    // the node has already reset a finished cycle: nothing is recomputed here, an ended cycle included
    answer = node(uvna(4), iso(time[110]))
    expect((await one(4, 5, 140)).available_spend).toEqual(uvna(4))
    answer = node(uvna(4), iso(time[200] + 1_000_000_000n))
    expect((await one(4, 5, 200)).available_spend).toEqual(uvna(4))
    answer = () => null
    expect(await one(4, 5, 140)).toMatchObject({ expiration: null, remaining_spend: null, available_spend: null })
  })

  test('S9 fee_allowance_present follows the slot of the sponsor and sponsored policies', async () => {
    answer = node()
    expect((await one(4, 5, 109)).fee_allowance_present).toBe(false)
    expect((await one(4, 5, 110)).fee_allowance_present).toBe(true)
    expect((await one(1, 2, 140)).fee_allowance_present).toBeNull()
  })
})

describe('DE-QRY-5 List Sponsorships', () => {
  const ids = (r: { json: { sponsorships: { id: string }[] } }) => r.json.sponsorships.map((s) => s.id)

  test('the live rows, newest first, with the block height', async () => {
    answer = node()
    const reply = await get(L, at(140))
    expect(Object.keys(reply.json).sort()).toEqual(['block_height', 'sponsorships'])
    expect(ids(reply)).toEqual(['5', '4', '3', '2', '1'])
    for (const s of reply.json.sponsorships) expectRegistryShape('Sponsorship', s, { milestone: 'M4', closed: true })
    expect(ids(await get(`${L}?sort=id`, at(140)))).toEqual(['1', '2', '3', '4', '5'])
  })

  test('include_deleted adds the revoked ones, which a default list drops after the revocation', async () => {
    answer = node()
    expect(ids(await get(L, at(150)))).toEqual(['5', '3', '2', '1'])
    expect(ids(await get(`${L}?include_deleted=true`, at(150)))).toEqual(['5', '4', '3', '2', '1'])
    expect(ids(await get(L, at(99)))).toEqual([])
  })

  test('S11 filters on sponsor, sponsored and covers_fees', async () => {
    answer = node()
    expect(ids(await get(`${L}?sponsor_corporation_id=1`, at(140)))).toEqual(['5', '2', '1'])
    expect(ids(await get(`${L}?sponsored_corporation_id=5`, at(140)))).toEqual(['3'])
    expect(ids(await get(`${L}?covers_fees=true`, at(140)))).toEqual(['3'])
    expect(ids(await get(`${L}?covers_fees=false&sponsor_corporation_id=1`, at(140)))).toEqual(['5', '2', '1'])
  })

  test('S11 elected and active are read at the response block', async () => {
    answer = node()
    expect(ids(await get(`${L}?elected=false`, at(140)))).toEqual(['5'])
    expect(ids(await get(`${L}?elected=true`, at(140)))).toEqual(['4', '3', '2', '1'])
    expect(ids(await get(`${L}?active=true`, at(119)))).toEqual(['4', '3', '2', '1'])
    expect(ids(await get(`${L}?active=true`, at(120)))).toEqual(['4', '3', '1'])
    expect(ids(await get(`${L}?active=false`, at(120)))).toEqual(['5', '2'])
    expect(ids(await get(`${L}?active=true&include_deleted=true`, at(150)))).toEqual(['3', '1'])
  })

  test('S11 modified_after keeps the sponsorships with an item strictly after the time', async () => {
    answer = node()
    expect(ids(await get(`${L}?modified_after=${iso(time[130] - 1n)}`, at(140)))).toEqual(['1'])
    expect(ids(await get(`${L}?modified_after=${iso(time[130])}`, at(140)))).toEqual([])
    expect(ids(await get(`${L}?modified_after=${iso(time[130] - 1n)}`, at(129)))).toEqual([])
  })

  test('the list asks the node once for each live row', async () => {
    calls.length = 0
    answer = node()
    await get(`${L}?include_deleted=true`, at(150))
    expect(
      calls
        .map((c) =>
          c.route
            .match(/sponsor_corporation_id=(\d+)&sponsored_corporation_id=(\d+)/)
            ?.slice(1)
            .join('/')
        )
        .sort()
    ).toEqual(['1/2', '1/3', '1/8', '4/5'])
  })

  test('400 for a parameter that is not a boolean, a bound that is 0, and a later parameter', async () => {
    for (const q of ['active=maybe', 'sponsor_corporation_id=0', 'modified_after=yesterday', 'unknown=1'])
      expect({ q, status: (await get(`${L}?${q}`)).status }).toEqual({ q, status: 400 })
  })
})

describe('DE-QRY-6 List Sponsor Failures', () => {
  const ids = (r: { json: { sponsor_failures: { id: string }[] } }) => r.json.sponsor_failures.map((s) => s.id)
  const F = '/v5/delegation/sponsor-failures'

  test('S12 the rows with the event columns, newest first, up to the response block, no node call', async () => {
    calls.length = 0
    const reply = await get(F, at(200))
    expect(Object.keys(reply.json).sort()).toEqual(['block_height', 'sponsor_failures'])
    expect(ids(reply)).toEqual(['3', '2', '1'])
    expect(reply.json.sponsor_failures[2]).toEqual({
      id: '1',
      sponsor_corporation_id: '1',
      sponsored_corporation_id: '2',
      msg_type: 'MSG_TYPE_REGISTER_VERIFIABLE_SERVICE',
      totals: uvna(1),
      origin: 'TX',
      height: '110',
      time: iso(time[110]),
      tx_hash: 'AA01',
      msg_index: 0,
      proposal_id: null,
      msg: 'MsgX',
      msg_type_url: '/verana.x.v1.MsgX',
    })
    expect(reply.json.sponsor_failures[1].totals).toEqual([])
    for (const s of reply.json.sponsor_failures)
      expectRegistryShape('SponsorFailure', s, { milestone: 'M4', closed: true })
    expect(calls).toEqual([])
    expect(ids(await get(F, at(129)))).toEqual(['1'])
  })

  test('S13 filters on the corporations, the message type and the time, the lower bound inclusive, the upper exclusive', async () => {
    expect(ids(await get(`${F}?sponsor_corporation_id=1`, at(200)))).toEqual(['2', '1'])
    expect(ids(await get(`${F}?sponsored_corporation_id=5`, at(200)))).toEqual(['3'])
    expect(ids(await get(`${F}?msg_type=MSG_TYPE_CREATE_ECOSYSTEM`, at(200)))).toEqual(['3', '2'])
    expect(ids(await get(`${F}?min_time=${iso(time[130])}`, at(200)))).toEqual(['3', '2'])
    expect(ids(await get(`${F}?max_time=${iso(time[130])}`, at(200)))).toEqual(['1'])
    expect(ids(await get(`${F}?min_time=${iso(time[110])}&max_time=${iso(time[200])}`, at(200)))).toEqual(['2', '1'])
    expect(ids(await get(`${F}?min_time=9999-01-01T00:00:00Z`, at(200)))).toEqual([])
    expect(ids(await get(`${F}?max_time=9999-01-01T00:00:00Z`, at(200)))).toEqual(['3', '2', '1'])
  })

  test('400 for an unknown message type', async () => {
    expect((await get(`${F}?msg_type=MSG_TYPE_NOPE`)).status).toBe(400)
  })
})

describe('Corporation sponsor fields', () => {
  const corp = async (id: number, h: number) => (await get(`/v5/corporation/get/${id}`, at(h))).json.corporation

  test('S6 sponsor_corporation_id is the election, sponsorship_active the active sponsorship of the elected sponsor', async () => {
    answer = node()
    expect(await corp(2, 140)).toMatchObject({ sponsor_corporation_id: '1', sponsorship_active: true })
    expect(await corp(3, 119)).toMatchObject({ sponsor_corporation_id: '1', sponsorship_active: true })
    expect(await corp(3, 120)).toMatchObject({ sponsor_corporation_id: '1', sponsorship_active: false })
    expect(await corp(7, 150)).toMatchObject({ sponsor_corporation_id: '6', sponsorship_active: false })
    expect(await corp(4, 140)).toMatchObject({ sponsor_corporation_id: null, sponsorship_active: false })
  })

  test('the list filters by the elected sponsor', async () => {
    const reply = await get('/v5/corporation/list?sponsor_corporation_id=1&limit=1024', at(140))
    expect(reply.json.corporations.map((c: { id: string }) => c.id)).toEqual(['3', '2'])
    expect((await get('/v5/corporation/list?sponsor_corporation_id=0')).status).toBe(400)
  })
})
