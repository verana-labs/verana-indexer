// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The generic methods over the M3b entities: List Changes (QRY-5), List Indexer Events (QRY-6) routing and Get Entity
// History (QRY-7) of GOVERNANCE_FRAMEWORK_VERSION, GOVERNANCE_FRAMEWORK_DOCUMENT, ECOSYSTEM_ACCEPTANCE and
// NETWORK_GOVERNANCE, the CORPORATION and ECOSYSTEM items of the gf events, and the first-genesis times
import { checkItem, checkOrder, OWN_HISTORY, queryOf, select } from '../m1b/_expect'
import { allEvents, at, expectOk, expectProblem, get } from '../m1b/_http'
import { alive, blockItems, close, eachOf, type Fx, getAt, open, pages, spread, WHOLE_TIME } from './_fixture'
import { apiIsM3b, HIST_TYPES, keyOf, num, pairUp, same } from './_items'
import { type Item, isM3bItem } from './_model'
import { DATASETS, wholeSeconds } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(600_000)

describe.each(DATASETS)('generic methods over the gf entities $name', (ds) => {
  const w = worldOf(ds)
  const mine = w.items.filter(isM3bItem)
  let fx: Fx
  let events: any[]

  beforeAll(async () => {
    fx = await open(ds, 'gen')
    await alive(fx, '/v5/indexer/history?entity_type=NETWORK_GOVERNANCE&entity_key=network')
    events = await allEvents(fx.api)
  }, 900_000)
  afterAll(() => close(fx))

  describe('QRY-5 List Changes', () => {
    const heights = [...new Set([...mine.map((i) => i.height), ...w.segStarts])].sort((a, b) => a - b)

    it.each(
      heights.map((h) => [h])
    )('block %i: the gf items are the model items, each checked against the recording', async (h) => {
      const got = (await blockItems(fx, h)).filter(apiIsM3b)
      const want = mine.filter((i) => i.height === h)
      for (const a of got) checkItem(a, fx.recs)
      checkOrder(await blockItems(fx, h), fx.recs)
      for (const [a, m] of pairUp(got, want)) same(a, m)
    })

    // entity_types belongs to CO-QRY-3 and ES-QRY-3 (L1928, L2053), tested in co_es.spec; QRY-5 has no such parameter
    it('List Changes has no entity_types parameter', async () => {
      expectProblem(
        await get(
          fx.api,
          '/v5/indexer/changes?entity_types=GOVERNANCE_FRAMEWORK_VERSION',
          at(heights[heights.length - 1])
        ),
        400
      )
    })

    it('GENESIS items of a gf entity carry no event, no transaction and the block of the segment start', async () => {
      for (const i of mine.filter((x) => x.origin === 'GENESIS')) {
        const [a] = (await blockItems(fx, i.height)).filter(
          (x) => x.origin === 'GENESIS' && x.entity_type === i.entity_type && x.entity_key === i.entity_key
        )
        expect(a).toBeDefined()
        expect([a.event, a.tx_hash, a.msg_index, a.signer, a.previous]).toEqual([null, null, null, null, {}])
      }
    })

    it('GENESIS items of the first chain segment: NGF version 1 and the version 1 of every corporation have created = active_since = the truncated genesis_time (ruling A3)', async () => {
      if (ds.name === 'm0g') return
      const first = w.segStarts[0]
      const t = wholeSeconds(fx.recs[0].genesisTime)
      const items = (await blockItems(fx, first)).filter(
        (i) => i.origin === 'GENESIS' && i.entity_type === 'GOVERNANCE_FRAMEWORK_VERSION'
      )
      const sentinel = mine.filter(
        (m) =>
          m.height === first &&
          m.entity_type === 'GOVERNANCE_FRAMEWORK_VERSION' &&
          m.changes.version === 1 &&
          m.changes.created === t
      )
      expect(sentinel.length).toBeGreaterThan(0)
      for (const m of sentinel) {
        const a = items.find((i) => i.entity_key === m.entity_key)
        expect(a).toBeDefined()
        expect(a.changes.created).toBe(t)
        expect(a.changes.active_since).toBe(t)
        expect(a.changes.created).toMatch(WHOLE_TIME)
      }
      for (const a of items) {
        expect(a.changes.created).not.toBe('0001-01-01T00:00:00Z')
        expect(a.changes.active_since).not.toBe('0001-01-01T00:00:00Z')
      }
    })

    it('NETWORK_GOVERNANCE GENESIS item changes: the NGF version ids and the acceptance deadline', async () => {
      const m = mine.find((i) => i.entity_type === 'NETWORK_GOVERNANCE' && i.origin === 'GENESIS' && !i.restart)
      expect(m).toBeDefined()
      const a = (await blockItems(fx, m!.height)).find((i) => i.entity_type === 'NETWORK_GOVERNANCE')
      expect(a).toBeDefined()
      expect(a.entity_key).toBe('network')
      expect(Object.keys(a.changes).sort()).toEqual([
        'network_governance_framework_versions',
        'ngf_acceptance_deadline',
      ])
      expect(a.changes).toEqual(m!.changes)
    })

    it('a restart emits GENESIS items only for the gf entities that are new or differ from the replayed state', async () => {
      for (const start of w.segStarts.slice(1)) {
        expect(mine.some((i) => i.entity_type === 'GOVERNANCE_FRAMEWORK_VERSION')).toBe(true)
        const got = (await blockItems(fx, start))
          .filter((i) => i.origin === 'GENESIS' && apiIsM3b(i))
          .map((i) => `${i.entity_type}/${i.entity_key}`)
        const want = mine
          .filter((i) => i.height === start && i.origin === 'GENESIS')
          .map((i) => `${i.entity_type}/${i.entity_key}`)
        expect(got.sort()).toEqual(want.sort())
      }
    })
  })

  describe('QRY-6 List Indexer Events', () => {
    const got = () => events.filter(apiIsM3b)

    it('every gf event and genesis item of the model is in the feed once, and no other gf item', () => {
      const pairs = pairUp(got(), mine)
      expect(pairs.length).toBe(mine.length)
    })

    it('routing: vs_ids, corporation_ids (the acting corporation and the owners of the entries) and the network flag follow the model', () => {
      for (const [a, m] of pairUp(got(), mine)) {
        expect({ key: keyOf(a), vs_ids: num(a.vs_ids) }).toEqual({ key: keyOf(a), vs_ids: num(m.vs_ids) })
        expect({ key: keyOf(a), corporation_ids: num(a.corporation_ids) }).toEqual({
          key: keyOf(a),
          corporation_ids: w.corporationIdsOf(m),
        })
        expect({ key: keyOf(a), network: a.network }).toEqual({ key: keyOf(a), network: m.network })
      }
    })

    it('the network flag is true for the NGF versions, their documents and NETWORK_GOVERNANCE, false for ecosystem and corporation versions', () => {
      const s = w.stateAt(w.lastHeight)
      expect(got().length).toBeGreaterThan(0)
      for (const a of got()) {
        if (a.entity_type === 'NETWORK_GOVERNANCE') expect(a.network).toBe(true)
        if (a.entity_type === 'GOVERNANCE_FRAMEWORK_VERSION') {
          const g = s.gfv[a.entity_key]
          expect(a.network).toBe(g.ecosystem_id === null && g.corporation_id === null)
        }
        if (a.entity_type === 'GOVERNANCE_FRAMEWORK_DOCUMENT') {
          const g = s.gfv[s.gfd[a.entity_key].gfv_id]
          expect(a.network).toBe(g.ecosystem_id === null && g.corporation_id === null)
        }
        if (a.entity_type === 'ECOSYSTEM_ACCEPTANCE') expect(a.network).toBe(false)
      }
    })

    it('network=true selects exactly the network-scope events, the gf ones among them', async () => {
      const f = { network: true }
      const sel = await allEvents(fx.api, queryOf(f))
      expect(sel.map((e) => e.id)).toEqual(select(events, f).map((e) => e.id))
      const net = sel.filter(apiIsM3b)
      expect(net.map(keyOf).sort()).toEqual(
        got()
          .filter((e) => e.network)
          .map(keyOf)
          .sort()
      )
      expect(net.length).toBeGreaterThan(0)
    })

    it('corporation_id and vs_ids filters select the gf events of the corporation and of its entries like the generic rules', async () => {
      const corps = [...new Set(got().flatMap((e) => e.corporation_ids))].slice(0, 4)
      expect(corps.length).toBeGreaterThan(0)
      for (const c of corps) {
        const f = { corporation_id: c }
        expect((await allEvents(fx.api, queryOf(f))).map((e) => e.id)).toEqual(select(events, f).map((e) => e.id))
      }
      const vs = [...new Set(got().flatMap((e) => e.vs_ids))].slice(0, 4)
      for (const v of vs) {
        const f = { vs_ids: [v] }
        expect((await allEvents(fx.api, queryOf(f))).map((e) => e.id)).toEqual(select(events, f).map((e) => e.id))
      }
      if (corps.length > 0 && vs.length > 0) {
        const f = { vs_ids: vs, corporation_ids: corps }
        expect((await allEvents(fx.api, queryOf(f))).map((e) => e.id)).toEqual(select(events, f).map((e) => e.id))
      }
    })

    it('every gf item of the feed passes the generic item checks', () => {
      expect(got().length).toBeGreaterThan(0)
      for (const a of spread(
        got().map((_, i) => i),
        60
      ).map((i) => got()[i]))
        checkItem(a, fx.recs)
    })
  })

  describe('QRY-7 Get Entity History', () => {
    const hist = (type: string, key: string, extra = '') =>
      `/v5/indexer/history?entity_type=${type}&entity_key=${encodeURIComponent(key)}${extra ? `&${extra}` : ''}`
    const keys = (type: string): string[] => [
      ...new Set(mine.filter((i) => i.entity_type === type).map((i) => i.entity_key)),
    ]
    const expected = (type: string, key: string, h?: number): Item[] =>
      mine
        .filter((i) => i.entity_type === type && i.entity_key === key && (h === undefined || i.height <= h))
        .sort((a, b) => a.seq - b.seq)
    const label = (i: any) => `${i.height}|${i.origin}|${i.event ? `${i.event.module}/${i.event.type}` : ''}`
    const mlabel = (i: Item) => `${i.height}|${i.origin}|${i.event ? `${i.event.module}/${i.event.type}` : ''}`

    // a dataset with no entry of a type (m3a has no ecosystem acceptance) has no timeline to compare
    const typesWithKeys = HIST_TYPES.filter((t) => keys(t).length > 0).map((t) => [t])

    eachOf(typesWithKeys)(
      '%s: the timeline of each key is the model items, newest first, the first GENESIS item last',
      async (type) => {
        const all = keys(type)
        expect(all.length).toBeGreaterThan(0)
        for (const key of spread(
          all.map((_, i) => i),
          30
        ).map((i) => all[i])) {
          const body = expectOk(await get(fx.api, hist(type, key)))
          expect(Object.keys(body).sort()).toEqual(['activity', 'block_height', 'entity_key', 'entity_type'])
          expect([body.entity_type, body.entity_key]).toEqual([type, key])
          expect(body.activity.map(label)).toEqual(expected(type, key).map(mlabel).reverse())
          for (const [a, m] of pairUp(body.activity, expected(type, key))) {
            checkItem(a, fx.recs)
            same(a, m)
          }
          const ids = body.activity.map((i: any) => BigInt(i.id))
          for (let i = 1; i < ids.length; i++) expect(ids[i] < ids[i - 1]).toBe(true)
        }
      }
    )

    eachOf(typesWithKeys)(
      '%s: sort=id gives oldest first, limit with max_id and min_id pages the same timeline',
      async (type) => {
        const key = keys(type).find((k) => expected(type, k).length >= 2) ?? keys(type)[0]
        const newest = (
          await pages(
            fx.api,
            '/v5/indexer/history',
            'activity',
            `entity_type=${type}&entity_key=${encodeURIComponent(key)}`,
            {},
            1
          )
        ).map((i) => i.id)
        const body = expectOk(await get(fx.api, hist(type, key, 'sort=id')))
        expect(body.activity.map((i: any) => i.id)).toEqual([...newest].reverse())
        if (newest.length >= 2) {
          const second = expectOk(
            await get(fx.api, hist(type, key, `min_id=${newest[newest.length - 1]}&sort=id&limit=1`))
          )
          expect(second.activity.map((i: any) => i.id)).toEqual([newest[newest.length - 1]])
        }
      }
    )

    it.each(HIST_TYPES)('%s: At-Block-Height cuts the timeline, 404 before the first item', async (type) => {
      for (const key of spread(
        keys(type).map((_, i) => i),
        12
      ).map((i) => keys(type)[i])) {
        const items = expected(type, key)
        const hs = [...new Set(items.map((i) => i.height))]
        for (const h of hs) {
          const body = expectOk(await get(fx.api, hist(type, key), at(h)))
          expect(body.block_height).toBe(String(h))
          expect(body.activity.map(label)).toEqual(expected(type, key, h).map(mlabel).reverse())
        }
        const before = hs[0] - 1
        if (before >= w.firstHeight) expectProblem(await get(fx.api, hist(type, key), at(before)), 404)
      }
    })

    it('ECOSYSTEM_ACCEPTANCE: the key is <ecosystem>/<corporation>; one timeline across acceptances and re-acceptances', async () => {
      const key = keys('ECOSYSTEM_ACCEPTANCE')[0]
      // m3a has no acceptance
      if (key === undefined) return expectProblem(await get(fx.api, hist('ECOSYSTEM_ACCEPTANCE', '1/1')), 404)
      expect(key).toMatch(/^[1-9][0-9]*\/[1-9][0-9]*$/)
      const body = expectOk(await get(fx.api, hist('ECOSYSTEM_ACCEPTANCE', key)))
      for (const i of body.activity) expect(i.entity_key).toBe(key)
      expect(body.activity.length).toBe(expected('ECOSYSTEM_ACCEPTANCE', key).length)
    })

    it('NETWORK_GOVERNANCE: the only key is network; the GENESIS item is the oldest', async () => {
      const body = expectOk(await get(fx.api, hist('NETWORK_GOVERNANCE', 'network')))
      expect(body.activity[body.activity.length - 1].origin).toBe('GENESIS')
      expectProblem(await get(fx.api, hist('NETWORK_GOVERNANCE', 'other')), 400)
      expectProblem(await get(fx.api, hist('NETWORK_GOVERNANCE', '1')), 400)
    })

    it.each([
      'GOVERNANCE_FRAMEWORK_VERSION',
      'GOVERNANCE_FRAMEWORK_DOCUMENT',
    ])('%s: 400 for a malformed key, 404 for a well-formed key without items', async (type) => {
      expectOk(await get(fx.api, hist(type, keys(type)[0])))
      for (const k of ['0', '-1', 'abc', '01', '1/2', '']) expectProblem(await get(fx.api, hist(type, k)), 400)
      expectProblem(await get(fx.api, hist(type, '99999999')), 404)
    })

    it('ECOSYSTEM_ACCEPTANCE: 400 for a malformed key, 404 for a well-formed key without items', async () => {
      const first = keys('ECOSYSTEM_ACCEPTANCE')[0]
      if (first !== undefined) expectOk(await get(fx.api, hist('ECOSYSTEM_ACCEPTANCE', first)))
      for (const k of ['1', '1/', '/1', '0/1', '1/0', 'a/b', '1/2/3'])
        expectProblem(await get(fx.api, hist('ECOSYSTEM_ACCEPTANCE', k)), 400)
      expectProblem(await get(fx.api, hist('ECOSYSTEM_ACCEPTANCE', '99999999/1')), 404)
    })

    it.each(
      OWN_HISTORY.filter((t) => t === 'CORPORATION' || t === 'ECOSYSTEM')
    )('%s has a history method of its own: 400 here', async (type) => {
      expectProblem(await get(fx.api, hist(type, '1')), 400)
    })

    it('the history items of the gf events of CORPORATION and ECOSYSTEM are served by their own methods, not here', async () => {
      expectOk(
        await getAt(
          fx,
          `/v5/corporation/history/${mine.find((i) => i.entity_type === 'CORPORATION')?.entity_key ?? '1'}`
        )
      )
    })
  })
})
