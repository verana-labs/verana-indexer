// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-CO-QRY-3 Get Corporation History (spec L1919-1952): Q22-Q25 of the digest
import { checkItem, checkOrder } from '../m1b/_expect'
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import { close, type Fx, open } from './_fixture'
import { expectItems, whole } from './_history'
import { corpItems } from './_items'
import type { CorpState } from './_model'
import { loadRecording, SEG1, SEG2 } from './_recording'

jest.setTimeout(180_000)

const recs = [loadRecording(SEG1), loadRecording(SEG2)]
let fx: Fx
const HIST = '/v5/corporation/history'

beforeAll(async () => {
  fx = await open('cohist')
}, 600_000)

afterAll(async () => {
  await close(fx)
})

const hist = (id: string | number, query = '', h?: number) =>
  get(fx.api, `${HIST}/${id}${query ? `?${query}` : ''}`, h === undefined ? {} : at(h))

describe('Q22 envelope and order', () => {
  it('{ block_height, entity_type, entity_key, activity } with entity_type CORPORATION; each item keeps its own', async () => {
    const body = expectOk(await hist(4))
    expect(Object.keys(body).sort()).toEqual(['activity', 'block_height', 'entity_key', 'entity_type'])
    expect(body.block_height).toBe('961')
    expect(body.entity_type).toBe('CORPORATION')
    expect(body.entity_key).toBe('4')
    const types = new Set(body.activity.map((i: any) => i.entity_type))
    expect(types).toContain('CORPORATION')
    expect(types).toContain('GROUP')
    expect(types).toContain('GOVERNANCE_FRAMEWORK_VERSION')
    expect(types).toContain('GOVERNANCE_FRAMEWORK_DOCUMENT')
    const ids = body.activity.map((i: any) => BigInt(i.id))
    expect([...ids].sort((a, b) => (a > b ? -1 : 1))).toEqual(ids)
  })

  it('Q24 every corporation holds the items of the recordings: seeded, create_corporation with its CGF and group events, update', async () => {
    for (const id of fx.m.corpIds(961)) {
      const body = await whole(fx, `${HIST}/${id}`)
      const got = expectItems(body.activity, corpItems(fx.m, id))
      for (const i of got) checkItem(i, recs)
      checkOrder(got, recs)
    }
  })

  it('Q25 L1948 the GROUP items of the create batch carry the group_id of EventCreateGroup and precede the corporation item', async () => {
    const body = await whole(fx, `${HIST}/4`)
    const at17 = body.activity.filter((i: any) => i.height === '17')
    const groupItems = at17.filter((i: any) => i.entity_type === 'GROUP')
    expect(groupItems).toHaveLength(4)
    for (const g of groupItems) {
      expect(g.entity_key).toBe('5')
      expect(g.event.module).toBe('group')
      expect(g.msg).toBe('MsgCreateCorporation')
      expect(g.msg_type_url).toBe('/verana.co.v1.MsgCreateCorporation')
      expect(g.msg_type).toBeNull()
    }
    expect(groupItems.map((g: any) => g.event.type)).toEqual([
      'cosmos.group.v1.EventCreateGroup',
      'cosmos.group.v1.EventCreateGroupPolicy',
      'cosmos.group.v1.EventUpdateGroup',
      'cosmos.group.v1.EventUpdateGroupPolicy',
    ])
    expect(groupItems[0].attributes).toEqual({ group_id: '"5"' })
    const idOf = (t: string) => BigInt(at17.find((i: any) => i.entity_type === t).id)
    for (const g of groupItems) expect(BigInt(g.id) < idOf('CORPORATION')).toBe(true)
  })
})

describe('items of the corporation', () => {
  it('C1 co/create_corporation: the CORPORATION item holds the stored state, previous {}', async () => {
    const body = await whole(fx, `${HIST}/4`)
    const item = body.activity.find(
      (i: any) => i.entity_type === 'CORPORATION' && i.event?.type === 'create_corporation'
    )
    expect(item.event).toEqual({ module: 'co', type: 'create_corporation' })
    expect(item.height).toBe('17')
    expect(item.msg).toBe('MsgCreateCorporation')
    expect(item.msg_type_url).toBe('/verana.co.v1.MsgCreateCorporation')
    expect(item.previous).toEqual({})
    const c = fx.m.corpAt('4', 17) as CorpState
    expect(item.changes).toMatchObject({
      id: '4',
      policy_address: c.policy_address,
      created: c.created,
      language: c.language,
      vs_id: c.vs_id,
      modified: fx.m.timeOf(17),
    })
    expect(item.attributes.corporation_id).toBe('4')
    expect(item.attributes.gfv_id).toBe('5')
    expect(item.attributes.gfd_id).toBe('5')
    for (const k of ['group', 'open_proposals', 'council_member', 'verifiable_service_count', 'vid']) {
      expect(Object.hasOwn(item.changes, k)).toBe(false)
    }
  })

  it('C12 the CGF items of create_corporation: version 1 and its document, keyed by gfv_id and gfd_id', async () => {
    const body = await whole(fx, `${HIST}/4`)
    const v = body.activity.find((i: any) => i.entity_type === 'GOVERNANCE_FRAMEWORK_VERSION')
    const d = body.activity.find((i: any) => i.entity_type === 'GOVERNANCE_FRAMEWORK_DOCUMENT')
    expect([v.entity_key, d.entity_key]).toEqual(['5', '5'])
    expect(v.event).toEqual({ module: 'co', type: 'create_corporation' })
    expect(d.event).toEqual({ module: 'co', type: 'create_corporation' })
    expect(v.height).toBe('17')
    expect(v.changes.version).toBe(1)
    expect(v.previous).toEqual({})
    expect(d.previous).toEqual({})
  })

  it('C3 co/update_corporation: changes { vs_id, modified }, previous the old vs_id and modified (corporation 9, blocks 68 and 71)', async () => {
    const body = await whole(fx, `${HIST}/9`)
    const items = body.activity.filter((i: any) => i.event?.type === 'update_corporation')
    expect(items.map((i: any) => i.height)).toEqual(['68', '71'])
    const [first, second] = items
    expect(first.msg).toBe('MsgUpdateCorporation')
    expect(first.msg_type_url).toBe('/verana.co.v1.MsgUpdateCorporation')
    expect(first.entity_type).toBe('CORPORATION')
    expect(first.changes).toEqual({ vs_id: '12', modified: fx.m.timeOf(68) })
    expect(first.previous.vs_id).toBe('9')
    expect(second.changes).toEqual({ vs_id: '9', modified: fx.m.timeOf(71) })
    expect(second.previous.vs_id).toBe('12')
    expect(second.previous.modified).toBe(fx.m.timeOf(68))
    expect(Object.keys(first.attributes).sort()).toEqual(['corporation_id', 'former_vs_id', 'vs_id'])
    expect(first.corporation_id).toBe('9')
  })

  it('seeded corporation 1: one GENESIS item of each of its CORPORATION, GFV, GFD and GROUP entities at the initial height', async () => {
    const body = await whole(fx, `${HIST}/1`)
    const genesis = body.activity.filter((i: any) => i.origin === 'GENESIS' && Number(i.height) === 1)
    expect(genesis.map((i: any) => `${i.entity_type}/${i.entity_key}`).sort()).toEqual([
      'CORPORATION/1',
      'GOVERNANCE_FRAMEWORK_DOCUMENT/2',
      'GOVERNANCE_FRAMEWORK_VERSION/2',
      'GROUP/2',
    ])
    const corp = genesis.find((i: any) => i.entity_type === 'CORPORATION')
    expect(corp.time).toBe(fx.m.timeOf(1))
    expect(corp.changes).toMatchObject({ id: '1', language: 'en', vs_id: '1' })
    expect(corp.previous).toEqual({})
    expect(corp.event).toBeNull()
  })

  it('the council group has no item in any corporation history', async () => {
    for (const id of ['1', '2', '3']) {
      const body = await whole(fx, `${HIST}/${id}`)
      expect(body.activity.filter((i: any) => i.entity_type === 'GROUP' && i.entity_key === '1')).toEqual([])
    }
  })
})

describe('L1926 entity_types', () => {
  const types = ['CORPORATION', 'GOVERNANCE_FRAMEWORK_VERSION', 'GOVERNANCE_FRAMEWORK_DOCUMENT', 'GROUP']

  it('each value keeps only the items of that entity_type', async () => {
    const all = await whole(fx, `${HIST}/9`)
    for (const t of types) {
      const body = await whole(fx, `${HIST}/9`, `entity_types=${t}`)
      const want = all.activity.filter((i: any) => i.entity_type === t).map((i: any) => i.id)
      expect(want.length).toBeGreaterThan(0)
      expect(body.activity.map((i: any) => i.id)).toEqual(want)
      expect(body.entity_type).toBe('CORPORATION')
    }
  })

  it('a comma-separated list keeps the union, the default is all', async () => {
    const all = await whole(fx, `${HIST}/9`)
    const both = await whole(fx, `${HIST}/9`, 'entity_types=GROUP,CORPORATION')
    expect(both.activity.map((i: any) => i.id)).toEqual(
      all.activity.filter((i: any) => ['GROUP', 'CORPORATION'].includes(i.entity_type)).map((i: any) => i.id)
    )
    const every = await whole(fx, `${HIST}/9`, `entity_types=${types.join(',')}`)
    expect(every.activity.map((i: any) => i.id)).toEqual(all.activity.map((i: any) => i.id))
  })

  it('ECOSYSTEM_ACCEPTANCE is a valid value and holds no item before M3b', async () => {
    expectOk(await hist(9, 'entity_types=GROUP'))
    expect(expectOk(await hist(9, 'entity_types=ECOSYSTEM_ACCEPTANCE')).activity).toEqual([])
  })

  it('400 for a value that is not an entity type of the history, lower case, or empty', async () => {
    expectOk(await hist(9, 'entity_types=GROUP'))
    for (const bad of ['VERIFIABLE_SERVICE', 'group', 'FOO', 'GROUP,FOO', 'ECOSYSTEM']) {
      expectProblem(await hist(9, `entity_types=${bad}`), 400)
    }
  })
})

describe('Q43 At-Block-Height and errors', () => {
  it('the history is cut at the response block: corporation 9 at 67, 68, 70, 71', async () => {
    const counts: number[] = []
    for (const h of [67, 68, 70, 71]) {
      const body = await whole(fx, `${HIST}/9`, '', h)
      expect(body.block_height).toBe(String(h))
      counts.push(expectItems(body.activity, corpItems(fx.m, '9'), h).length)
    }
    expect(counts[1]).toBe(counts[0] + 1)
    expect(counts[2]).toBe(counts[1])
    expect(counts[3]).toBe(counts[2] + 1)
  })

  it('404 when the corporation does not exist at the response block, 200 from its block', async () => {
    expectProblem(await hist(4, '', 16), 404)
    expect(expectOk(await hist(4, '', 17)).activity).not.toHaveLength(0)
    expectProblem(await hist(9999), 404)
  })

  it('400 for an id that is not a positive uint64, an unknown parameter, an At-Block-Height above the last block', async () => {
    expectOk(await hist(1))
    for (const bad of ['0', 'abc', '-1', '1.5']) expectProblem(await hist(bad), 400)
    expectProblem(await hist(1, 'foo=1'), 400)
    expectProblem(await hist(1, '', 962), 400)
  })

  it('pagination by ActivityItem.id: limit, max_id, min_id, sort', async () => {
    const all = await whole(fx, `${HIST}/1`)
    const ids: string[] = all.activity.map((i: any) => i.id)
    expect(ids.length).toBeGreaterThanOrEqual(4)
    const seen: string[] = []
    let page = expectOk(await hist(1, 'limit=2'))
    const pinned = Number(page.block_height)
    while (page.activity.length > 0) {
      seen.push(...page.activity.map((i: any) => i.id))
      page = expectOk(await hist(1, `limit=2&max_id=${page.activity.at(-1).id}`, pinned))
    }
    expect(seen).toEqual([...ids].reverse())
    expect(expectOk(await hist(1, `min_id=${ids[1]}&max_id=${ids[3]}&sort=id`)).activity.map((i: any) => i.id)).toEqual(
      ids.slice(1, 3)
    )
    expect(expectOk(await hist(1, `min_id=${ids[2]}&max_id=${ids[2]}`)).activity).toEqual([])
    for (const bad of ['limit=0', 'limit=1025', 'sort=height', 'min_id=x']) expectProblem(await hist(1, bad), 400)
  })
})
