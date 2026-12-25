import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { TD_PARAMS_ENTITY } from '../../../../src/modules/td/params'
import { type GfWorld, iso, openGfWorld, sec } from '../../../helper/gf_world'
import { buildScenario } from './scenario'
import { shape } from './shape'

jest.setTimeout(120000)

let w: GfWorld
beforeAll(async () => {
  w = await openGfWorld()
  await buildScenario(w)
  // the peg of the tu, which an ecosystem reads for its `fiat_value`
  await w.put(TD_PARAMS_ENTITY, await w.entry(TD_PARAMS_ENTITY, 'td'), 1, {
    trust_deposit_rate: '0.05',
    main_fiat_currency: 'USD',
    tu_peg_value_genesis: '1.000000000000000000',
    tu_decay_rate: '0.001',
    epoch_length: '60s',
    vua_reward_rate: '0.05',
    vna_total_supply: '1000',
    network_gas_price: '0.00000025',
    max_gas_per_msg_type: [],
  })
}, 180000)
afterAll(async () => w?.close())

const at = (h: number): Record<string, string> => ({ 'at-block-height': String(h) })
const CO = (id: number, q = '') => `/v5/corporation/get/${id}${q}`
const ES = (id: number, q = '') => `/v5/ecosystem/get/${id}${q}`
const gfv = async (q: string, h: number) => (await w.get(`/v5/governance-framework/list?${q}`, at(h))).json.versions
const idsOf = (versions: { id: string }[]): string[] => versions.map((v) => v.id)

describe('corporation governance framework fields', () => {
  test('Q11 gf_data defaults to ACTIVE_ONLY on get, NONE on list; NONE omits versions', async () => {
    const one = await w.get(CO(2), at(25))
    expect(one.status).toBe(200)
    expect(idsOf(one.json.corporation.versions)).toEqual(['20'])
    const none = await w.get(CO(2, '?gf_data=NONE'), at(25))
    expect('versions' in none.json.corporation).toBe(false)
    const list = await w.get('/v5/corporation/list', at(25))
    for (const c of list.json.corporations) expect('versions' in c).toBe(false)
  })

  test('G17 ALL lists every version in version order, as GF-QRY-2 does', async () => {
    const all = await w.get(CO(2, '?gf_data=ALL'), at(25))
    expect(idsOf(all.json.corporation.versions)).toEqual(['20', '21'])
    expect(all.json.corporation.versions).toEqual(await gfv('corporation_id=2&sort=id', 25))
    expect(idsOf((await w.get(CO(2, '?gf_data=ALL'), at(5))).json.corporation.versions)).toEqual(['20'])
    const list = await w.get('/v5/corporation/list?gf_data=ACTIVE_ONLY', at(25))
    expect(list.json.corporations.map((c: { id: string; versions: unknown[] }) => [c.id, c.versions.length])).toEqual([
      ['3', 1],
      ['2', 1],
      ['1', 0],
    ])
  })

  test('G16 preferred_language narrows the documents of every version', async () => {
    const docs = async (q: string) =>
      (await w.get(CO(3, `?${q}`), at(25))).json.corporation.versions[0].documents.map((d: { id: string }) => d.id)
    expect(await docs('')).toEqual(['21', '20', '22'])
    expect(await docs('preferred_language=DE')).toEqual(['21'])
    expect(await docs('preferred_language=xx')).toEqual(['22'])
    expect((await w.get(CO(3, '?preferred_language=de'), at(25))).json.corporation.versions).toEqual(
      (await w.get('/v5/governance-framework/list?corporation_id=3&preferred_language=de', at(25))).json.versions
    )
  })

  test('AC7 ngf_pending and ngf_in_grace follow the network version in force and its deadline', async () => {
    const state = async (id: number, h: number) => {
      const c = (await w.get(CO(id, '?gf_data=NONE'), at(h))).json.corporation
      return [c.accepted_ngf_version, c.ngf_pending, c.ngf_in_grace]
    }
    expect(await state(1, 19)).toEqual([1, false, false])
    expect(await state(1, 20)).toEqual([1, true, true])
    expect(await state(2, 21)).toEqual([1, true, true])
    expect(await state(2, 22)).toEqual([2, false, false])
    expect(await state(3, 29)).toEqual([1, true, true])
    expect(await state(3, 30)).toEqual([1, true, false])
    expect(await state(3, 50)).toEqual([1, true, false])
  })

  test('AC7 the ngf_pending filter on the list', async () => {
    const ids = async (q: string, h = 25) =>
      (await w.get(`/v5/corporation/list${q}`, at(h))).json.corporations.map((c: { id: string }) => c.id)
    expect(await ids('?ngf_pending=true')).toEqual(['3', '1'])
    expect(await ids('?ngf_pending=false')).toEqual(['2'])
    expect(await ids('?ngf_pending=false', 19)).toEqual(['3', '2', '1'])
    expect(await ids('?ngf_pending=true', 19)).toEqual([])
    expect((await w.get('/v5/corporation/list?ngf_pending=maybe', at(25))).status).toBe(400)
  })

  test('G9 active_version and acceptance_deadline of a corporation', async () => {
    const c = (await w.get(CO(2), at(25))).json.corporation
    expect(c.active_version).toBe(1)
    expect(c.acceptance_deadline).toBeNull()
    shape('Corporation', c, ['versions'])
  })

  test('Q7 a bad gf_data is 400', async () => {
    expect((await w.get(CO(2, '?gf_data=SOME'), at(25))).status).toBe(400)
    expect((await w.get('/v5/corporation/list?gf_data=', at(25))).status).toBe(400)
  })
})

describe('ecosystem governance framework fields', () => {
  test('Q11 gf_data defaults to ACTIVE_ONLY on get, NONE on list', async () => {
    const one = await w.get(ES(1), at(25))
    expect(one.status).toBe(200)
    expect(idsOf(one.json.ecosystem.versions)).toEqual(['11'])
    expect('versions' in (await w.get(ES(1, '?gf_data=NONE'), at(25))).json.ecosystem).toBe(false)
    for (const e of (await w.get('/v5/ecosystem/list', at(25))).json.ecosystems) expect('versions' in e).toBe(false)
  })

  test('G18 ALL, as GF-QRY-2 lists them, and the version in force follows the block', async () => {
    const all = await w.get(ES(1, '?gf_data=ALL'), at(25))
    expect(all.json.ecosystem.versions).toEqual(await gfv('ecosystem_id=1&sort=id', 25))
    expect(idsOf(all.json.ecosystem.versions)).toEqual(['10', '11'])
    expect(idsOf((await w.get(ES(1), at(14))).json.ecosystem.versions)).toEqual(['10'])
    expect(idsOf((await w.get(ES(1), at(15))).json.ecosystem.versions)).toEqual(['11'])
    expect(idsOf((await w.get(ES(1, '?gf_data=ALL'), at(5))).json.ecosystem.versions)).toEqual(['10'])
  })

  test('G18 an active version without a row gives no version', async () => {
    expect((await w.get(ES(2), at(25))).json.ecosystem.versions).toEqual([])
  })

  test('G16 preferred_language', async () => {
    const docs = async (q: string) =>
      (await w.get(ES(1, `?gf_data=ALL&${q}`), at(25))).json.ecosystem.versions[0].documents.map(
        (d: { id: string }) => d.id
      )
    expect(await docs('')).toEqual(['10', '11'])
    expect(await docs('preferred_language=fr')).toEqual(['11'])
    expect(await docs('preferred_language=zz')).toEqual(['10'])
  })

  test('G18 acceptances counts every entry, acceptances_current those at the version in force', async () => {
    const counts = async (h: number) => {
      const e = (await w.get(ES(1, '?gf_data=NONE'), at(h))).json.ecosystem
      return [e.active_version, e.acceptances, e.acceptances_current]
    }
    expect(await counts(7)).toEqual([1, 0, 0])
    expect(await counts(10)).toEqual([1, 1, 1])
    expect(await counts(16)).toEqual([2, 1, 0])
    expect(await counts(18)).toEqual([2, 2, 1])
    expect(await counts(25)).toEqual([2, 2, 2])
    expect(await counts(50)).toEqual([2, 2, 2])
    const none = (await w.get(ES(2, '?gf_data=NONE'), at(25))).json.ecosystem
    expect([none.active_version, none.acceptances, none.acceptances_current]).toEqual([3, 0, 0])
  })

  test('G5 acceptance_deadline of an ecosystem follows the increase', async () => {
    expect((await w.get(ES(1), at(14))).json.ecosystem.acceptance_deadline).toBeNull()
    expect((await w.get(ES(1), at(15))).json.ecosystem.acceptance_deadline).toBe(iso(sec(15) + 55n * 1_000_000_000n))
    shape('Ecosystem', (await w.get(ES(1), at(25))).json.ecosystem, ['versions'])
  })

  test('Q7 a bad gf_data is 400', async () => {
    expect((await w.get(ES(1, '?gf_data=SOME'), at(25))).status).toBe(400)
  })
})
