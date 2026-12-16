// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-ES-QRY-3 Get Ecosystem History (L2044-2070)
import '../m1b/_env'
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import {
  close,
  ecoKeys,
  expectFeed,
  type Fx,
  getAt,
  LAST,
  lineOf,
  m3aItems,
  NO_RESTART,
  openFull,
  openGenesis,
  wantOf,
  whole,
} from './_fixture'

jest.setTimeout(240_000)

let fx: Fx
let gx: Fx

beforeAll(async () => {
  fx = await openFull('ec_hist')
  gx = await openGenesis('ec_hist_g')
})
afterAll(async () => {
  await close(fx)
  await close(gx)
})

const hist = (id: string | number, q = '', h?: number, f: Fx = fx) =>
  getAt(f, `/v5/ecosystem/history/${id}${q ? `?${q}` : ''}`, h)
const IDS = Array.from({ length: 19 }, (_, i) => String(i + 1))

describe('ES-QRY-3 envelope (L2044-2070, Q14)', () => {
  it('answers the History Model envelope keyed on the ecosystem, newest first', async () => {
    const body = expectOk(await hist(1))
    expect(Object.keys(body).sort()).toEqual(['activity', 'block_height', 'entity_key', 'entity_type'])
    expect(body.entity_type).toBe('ECOSYSTEM')
    expect(body.entity_key).toBe('1')
    expect(body.block_height).toBe(String(LAST))
    const ids = body.activity.map((i: any) => BigInt(i.id))
    expect(ids.length).toBeGreaterThan(3)
    for (let i = 1; i < ids.length; i++) expect(ids[i] < ids[i - 1]).toBe(true)
  })

  it('every item keeps its own entity_type and entity_key: the ecosystem, its governance framework version and document', async () => {
    const act = expectOk(await hist(1, 'limit=1024')).activity
    const types = new Set(act.map((i: any) => i.entity_type))
    expect(types.has('ECOSYSTEM')).toBe(true)
    expect(types.has('GOVERNANCE_FRAMEWORK_VERSION')).toBe(true)
    expect(types.has('GOVERNANCE_FRAMEWORK_DOCUMENT')).toBe(true)
  })
})

describe('ES-QRY-3 the items of every ecosystem (E18-E22, L2054-2066)', () => {
  it.each(IDS)('ecosystem %s: the items, their routes and contents are the recording ones', async (id) => {
    const body = await whole(fx, `/v5/ecosystem/history/${id}`)
    expectFeed(body.activity, wantOf(fx.w, ecoKeys(fx.w, id)), 919, `eco ${id}`)
  })

  it('the create item has previous {} and carries the stored state, with msg MsgCreateEcosystem and msg_type', async () => {
    const act = (await whole(fx, '/v5/ecosystem/history/2')).activity
    const c = act.find((i: any) => i.entity_type === 'ECOSYSTEM' && i.event?.type === 'create_ecosystem')
    expect(c.previous).toEqual({})
    expect(c.msg).toBe('MsgCreateEcosystem')
    expect(c.msg_type).toBe('MSG_TYPE_CREATE_ECOSYSTEM')
    expect(c.msg_type_url).toBe('/verana.ec.v1.MsgCreateEcosystem')
    expect(c.origin).toBe('TX')
    expect(c.changes).toMatchObject({
      id: '2',
      vs_id: '83',
      language: 'en',
      archived: false,
      active_version: 1,
      acceptance_deadline: null,
    })
  })

  it('E3: the create batch gives the governance framework version and document items with no gf event', async () => {
    const act = (await whole(fx, '/v5/ecosystem/history/2')).activity
    const create = act.find((i: any) => i.entity_type === 'ECOSYSTEM')
    const gfv = act.find((i: any) => i.entity_type === 'GOVERNANCE_FRAMEWORK_VERSION')
    const gfd = act.find((i: any) => i.entity_type === 'GOVERNANCE_FRAMEWORK_DOCUMENT')
    for (const i of [gfv, gfd]) {
      expect(i.event).toEqual({ module: 'ec', type: 'create_ecosystem' })
      expect(i.tx_hash).toBe(create.tx_hash)
      expect(i.previous).toEqual({})
    }
    expect(gfv.entity_key).toBe(create.attributes.gfv_id)
    expect(gfd.entity_key).toBe(create.attributes.gfd_id)
  })

  it('E20: update_ecosystem item changes vs_id and modified, previous the old ones (height 90)', async () => {
    const act = (await whole(fx, '/v5/ecosystem/history/1')).activity
    const u = act.find((i: any) => i.event?.type === 'update_ecosystem')
    expect(u.height).toBe('90')
    expect(u.changes.vs_id).toBe('14')
    expect(u.previous.vs_id).toBe('13')
    expect(u.changes.modified).toBe(fx.w.timeOf(90))
    expect(u.attributes).toMatchObject({
      ecosystem_id: '1',
      former_vs_id: '13',
      vs_id: '14',
      transition_until: '2027-06-13T19:31:55Z',
    })
    expect(u.msg).toBe('MsgUpdateEcosystem')
  })

  it('E21: archive then unarchive gives archived and archived_at flipping, the second with archived_at null (92, 94)', async () => {
    const act = (await whole(fx, '/v5/ecosystem/history/1')).activity.filter(
      (i: any) => i.event?.type === 'archive_ecosystem'
    )
    expect(act.map((i: any) => [i.height, i.changes.archived, i.changes.archived_at])).toEqual([
      ['92', true, fx.w.timeOf(92)],
      ['94', false, null],
    ])
    expect(act[1].previous.archived).toBe(true)
    expect(act[1].previous.archived_at).toBe(fx.w.timeOf(92))
  })

  it('the item of a proposal-path creation has origin PROPOSAL, the proposal id and the msg attribute as message (height 187)', async () => {
    const act = (await whole(fx, '/v5/ecosystem/history/5')).activity
    const c = act.find((i: any) => i.entity_type === 'ECOSYSTEM')
    expect(c.origin).toBe('PROPOSAL')
    expect(c.proposal_id).not.toBeNull()
    expect(c.message.vs_id).toBe('87')
    expect(c.msg).toBe('MsgCreateEcosystem')
    expect(c.signer).toBe(c.message.signer)
  })
})

describe('ES-QRY-3 the genesis items (Q49, E28)', () => {
  it.each([
    '1',
    '2',
    '14',
  ])('the second segment alone: ecosystem %s has GENESIS items for itself, its versions and documents', async (id) => {
    const body = await whole(gx, `/v5/ecosystem/history/${id}`)
    expectFeed(body.activity, wantOf(gx.w, ecoKeys(gx.w, id)), NO_RESTART, `genesis eco ${id}`)
    const eco = body.activity.find((i: any) => i.entity_type === 'ECOSYSTEM')
    expect(eco).toMatchObject({
      origin: 'GENESIS',
      height: '919',
      event: null,
      attributes: {},
      previous: {},
      tx_hash: null,
      msg: null,
    })
    expect(eco.time).toBe(gx.w.chains[0].genesisTime)
    expect(body.activity.some((i: any) => i.entity_type === 'GOVERNANCE_FRAMEWORK_VERSION')).toBe(true)
    expect(body.activity.some((i: any) => i.entity_type === 'GOVERNANCE_FRAMEWORK_DOCUMENT')).toBe(true)
  })

  it('a restart gives no GENESIS item for an ecosystem the export holds unchanged (ecosystem 2 across 918/919)', async () => {
    const act = (await whole(fx, '/v5/ecosystem/history/2')).activity
    expect(act.filter((i: any) => i.origin === 'GENESIS' && i.entity_type === 'ECOSYSTEM')).toEqual([])
  })

  // M3b obligation: the gf rows of ecosystem 2 were created by gf events M3a does not handle, so a restart seeds them as
  // GENESIS items. This fails once M3b handles those events: then the history holds no GENESIS item and the test goes
  it('M3b obligation: a restart seeds the gf rows of ecosystem 2 (version 26, documents 33 and 34) as GENESIS items', async () => {
    const act = (await whole(fx, '/v5/ecosystem/history/2')).activity
    const seeded = act.filter((i: any) => i.origin === 'GENESIS' && i.entity_type !== 'ECOSYSTEM')
    expect(seeded.map((i: any) => `${i.height}|${i.entity_type}|${i.entity_key}`).sort()).toEqual([
      '919|GOVERNANCE_FRAMEWORK_DOCUMENT|33',
      '919|GOVERNANCE_FRAMEWORK_DOCUMENT|34',
      '919|GOVERNANCE_FRAMEWORK_VERSION|26',
    ])
  })
})

describe('ES-QRY-3 entity_types (Q13, Q50)', () => {
  it('ECOSYSTEM keeps only the ecosystem items', async () => {
    const act = expectOk(await hist(1, 'entity_types=ECOSYSTEM&limit=1024')).activity
    expect(act.length).toBeGreaterThan(1)
    expect(new Set(act.map((i: any) => i.entity_type))).toEqual(new Set(['ECOSYSTEM']))
  })

  it('GOVERNANCE_FRAMEWORK_VERSION and a comma-separated list', async () => {
    const v = expectOk(await hist(1, 'entity_types=GOVERNANCE_FRAMEWORK_VERSION&limit=1024')).activity
    expect(new Set(v.map((i: any) => i.entity_type))).toEqual(new Set(['GOVERNANCE_FRAMEWORK_VERSION']))
    const both = expectOk(
      await hist(1, 'entity_types=GOVERNANCE_FRAMEWORK_VERSION,GOVERNANCE_FRAMEWORK_DOCUMENT&limit=1024')
    ).activity
    expect(new Set(both.map((i: any) => i.entity_type))).toEqual(
      new Set(['GOVERNANCE_FRAMEWORK_VERSION', 'GOVERNANCE_FRAMEWORK_DOCUMENT'])
    )
  })

  it('the envelope is unchanged by the filter', async () => {
    const body = expectOk(await hist(1, 'entity_types=GOVERNANCE_FRAMEWORK_DOCUMENT'))
    expect([body.entity_type, body.entity_key]).toEqual(['ECOSYSTEM', '1'])
  })

  it.each([
    'entity_types=VERIFIABLE_SERVICE',
    'entity_types=ECOSYSTEM,NOPE',
    'entity_types=ecosystem',
    'entity_types=1',
  ])('400 for %s', async (q) => {
    expectOk(await hist(1))
    expectProblem(await hist(1, q), 400)
  })

  it('a filter that matches no item is an empty page, not 404', async () => {
    expectOk(await hist(2))
    const act = expectOk(
      await hist(2, 'entity_types=GOVERNANCE_FRAMEWORK_VERSION,GOVERNANCE_FRAMEWORK_DOCUMENT&min_id=999999999')
    ).activity
    expect(act).toEqual([])
  })
})

describe('ES-QRY-3 pagination, sort and At-Block-Height (Q2, Q40)', () => {
  it('sort=id is oldest first, -id newest first, others 400', async () => {
    const a = expectOk(await hist(1, 'sort=id&limit=1024')).activity.map((i: any) => i.id)
    const d = expectOk(await hist(1, 'sort=-id&limit=1024')).activity.map((i: any) => i.id)
    expect(a).toEqual([...d].reverse())
    expect(expectOk(await hist(1, 'sort=%2Bid&limit=1024')).activity.map((i: any) => i.id)).toEqual(a)
    expectProblem(await hist(1, 'sort=tu'), 400)
    expectProblem(await hist(1, 'sort=name'), 400)
  })

  it('pages with limit and max_id read the whole history once', async () => {
    const all = expectOk(await hist(1, 'limit=1024')).activity.map((i: any) => i.id)
    const out: string[] = []
    let maxId: string | null = null
    for (;;) {
      const q: string = `limit=2${maxId ? `&max_id=${maxId}` : ''}`
      const page: any[] = expectOk(await hist(1, q, LAST)).activity
      out.push(...page.map((i: any) => i.id))
      if (page.length < 2) break
      maxId = page[page.length - 1].id
    }
    expect(out).toEqual(all)
  })

  it('min_id and max_id bound the item ids; max_id below min_id is empty', async () => {
    const all = expectOk(await hist(1, 'sort=id&limit=1024')).activity.map((i: any) => i.id)
    const mid = all[Math.floor(all.length / 2)]
    expect(expectOk(await hist(1, `sort=id&limit=1024&min_id=${mid}`)).activity[0].id).toBe(mid)
    expect(expectOk(await hist(1, `sort=id&limit=1024&max_id=${mid}`)).activity.map((i: any) => i.id)).not.toContain(
      mid
    )
    expect(expectOk(await hist(1, `min_id=${mid}&max_id=${mid}`)).activity).toEqual([])
  })

  it.each(['limit=0', 'limit=1025', 'limit=x'])('400 for %s', async (q) => {
    expectOk(await hist(1))
    expectProblem(await hist(1, q), 400)
  })

  it('At-Block-Height keeps the items of blocks at or before it and echoes it', async () => {
    const body = expectOk(await hist(1, 'sort=id&limit=1024', 91))
    expect(body.block_height).toBe('91')
    const heights = body.activity.map((i: any) => Number(i.height))
    expect(Math.max(...heights)).toBe(90)
    expectFeed(body.activity, wantOf(fx.w, ecoKeys(fx.w, '1'), 91), 919)
  })

  it('A3: the interim items of a restart do not enter the comparison of the full feed', async () => {
    const act = (await whole(fx, '/v5/ecosystem/history/1')).activity
    expect(m3aItems(act, 919).length).toBeGreaterThan(0)
    expect(act.map(lineOf).length).toBeGreaterThan(0)
  })
})

describe('ES-QRY-3 errors (L2070, Q51)', () => {
  it('404 for an ecosystem no block at or before the response block created', async () => {
    expectOk(await hist(1))
    expectProblem(await hist(999), 404)
    expectOk(await hist(1, '', 76))
    expectProblem(await hist(1, '', 75), 404)
  })

  it.each(['0', 'abc', '-1', '1.5'])('400 for the path id %s', async (id) => {
    expectOk(await hist(1))
    expectProblem(await hist(id), 400)
  })

  it('400 for an unknown parameter and for At-Block-Height above the last block', async () => {
    expectOk(await hist(1))
    expectProblem(await hist(1, 'nope=1'), 400)
    expectProblem(await get(fx.api, '/v5/ecosystem/history/1', at(LAST + 1)), 400)
  })

  it('INDEXER-QRY-7 answers 400 for ECOSYSTEM: it has this method (L5430-5441)', async () => {
    expectOk(await hist(1))
    expectProblem(await get(fx.api, '/v5/indexer/history?entity_type=ECOSYSTEM&entity_key=1'), 400)
  })
})
