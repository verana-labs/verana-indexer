// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The delegation items of the generic methods: IDX-INDEXER-QRY-5 changes, QRY-6 events (routing and filters), QRY-7 entity history
import { checkItem, checkOrder, type Filter, queryOf, select } from '../m1b/_expect'
import { allEvents, walkChanges } from '../m1b/_http'
import { loadRecording } from '../m1b/_recording'
import { alive, at, close, expectOk, expectProblem, type Fx, get, open, pages, vsEntries } from './_fixture'
import { apiKey, isM4Api, isM4Model, M4_TYPES, modelKey, numSort, replaced, SLOT_EVENTS, uniq } from './_items'
import { FORBIDDEN_IN_CHANGES, type Item } from './_model'
import { DATASETS } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(300_000)

describe.each(DATASETS)('generic methods with the delegation items $name', (ds) => {
  const w = worldOf(ds)
  const recs = ds.files.map((f) => loadRecording(f))
  let fx: Fx
  let feed: any[] = []
  let items: any[] = []
  let sfIds: string[] = []

  beforeAll(async () => {
    fx = await open(ds, 'gen')
    await alive(fx, '/v5/delegation/delegate-authorizations')
    feed = (await allEvents(fx.api)).filter(isM4Api)
    const pg = await walkChanges(fx.api, w.firstHeight, w.lastHeight)
    items = pg.flatMap((p) => p.body.activity).filter(isM4Api)
    sfIds = (await pages(fx, '/v5/delegation/sponsor-failures', 'sponsor_failures', 'sort=id')).map((r) => r.id)
  }, 600_000)
  afterAll(() => close(fx))

  const model = (): Item[] => w.items.filter(isM4Model)
  const sfModelKey = (i: Item, k: number): string =>
    i.entity_type === 'SPONSOR_FAILURE' ? String(sfIds[k]) : i.entity_key

  describe('QRY-5 changes', () => {
    // the model items with the sponsor failure keys set from the rows, in order
    const wanted = (): Item[] => {
      let k = 0
      return model().map((i) => (i.entity_type === 'SPONSOR_FAILURE' ? { ...i, entity_key: sfModelKey(i, k++) } : i))
    }

    it('the blocks of List Changes hold exactly the delegation items of the recordings, each once, in processing order', () => {
      const got = items.filter((i) => !replaced(i))
      expect(got.map(apiKey).sort()).toEqual(wanted().map(modelKey).sort())
      for (const i of items) checkItem(i, recs)
      checkOrder(items, recs)
    })

    it('each item holds the stored fields the event sets, with their values after it, and no derived or proxied field', () => {
      const byKey = new Map<string, any[]>()
      for (const i of items.filter((x) => !replaced(x))) byKey.set(apiKey(i), [...(byKey.get(apiKey(i)) ?? []), i])
      const seen = new Map<string, number>()
      for (const m of wanted()) {
        const k = modelKey(m)
        const n = seen.get(k) ?? 0
        seen.set(k, n + 1)
        const got = byKey.get(k)?.[n]
        expect(got).toBeDefined()
        for (const [name, v] of Object.entries(m.changes)) {
          if (!(name in got.changes)) {
            expect({ k, name, optional: m.optional.includes(name) }).toEqual({ k, name, optional: true })
            continue
          }
          if (name !== 'id') expect({ k, name, v: got.changes[name] }).toEqual({ k, name, v })
        }
        for (const name of Object.keys(got.changes)) {
          expect({ k, name, ok: name in m.changes || m.optional.includes(name) }).toEqual({ k, name, ok: true })
          expect(FORBIDDEN_IN_CHANGES).not.toContain(name)
        }
        if (m.previous)
          for (const [name, v] of Object.entries(m.previous))
            expect({ k, name, v: got.previous[name] }).toEqual({ k, name, v })
        if (m.entity_type === 'SPONSOR_FAILURE') expect(got.previous).toEqual({})
        expect(got.proposal_id).toBe(m.proposal_id)
        expect(got.origin).toBe(m.origin)
      }
    })

    it('a deletion item carries the DeletedMarker fields of the row it ends, with the end reason', () => {
      for (const i of items.filter((x) => x.changes.deleted === true && !replaced(x))) {
        for (const f of ['deleted_at', 'deleted_height', 'end_reason', 'deleted_tx_hash'])
          expect(i.changes).toHaveProperty(f)
        expect(['REVOKED', 'GENESIS_REMOVED']).toContain(i.changes.end_reason)
        expect(i.changes.deleted_height).toBe(i.height)
        if (i.origin === 'GENESIS') expect(i.changes.deleted_tx_hash).toBeNull()
        else expect(i.changes.deleted_tx_hash).toBe(i.tx_hash)
      }
    })

    it('the entity keys have the format of their type', () => {
      for (const i of items) {
        if (i.entity_type === 'DELEGATE_AUTHORIZATION' || i.entity_type === 'FEE_GRANT')
          expect(i.entity_key).toMatch(/^[1-9][0-9]*\/verana1[02-9ac-hj-np-z]+$/)
        if (i.entity_type === 'SPONSORSHIP') expect(i.entity_key).toMatch(/^[1-9][0-9]*\/[1-9][0-9]*$/)
        if (i.entity_type === 'SPONSOR_FAILURE') expect(i.entity_key).toMatch(/^[1-9][0-9]*$/)
      }
    })

    it('the x/feegrant events change no entity: set_feegrant, revoke_feegrant, update_feegrant and prune_feegrant have no item', async () => {
      const all = await allEvents(fx.api)
      expect(all.filter((e) => SLOT_EVENTS.includes(e.event?.type))).toEqual([])
    })

    it('SPONSOR_FAILURE items name the row id of the sponsor failure, and a sponsor failure has one item', () => {
      const own = items.filter((i) => i.entity_type === 'SPONSOR_FAILURE')
      expect(own.map((i) => i.entity_key)).toEqual(sfIds)
    })

    it('restart: an entity of the export the indexer holds unchanged has no GENESIS item, a new one has, a missing one is GENESIS_REMOVED', () => {
      const restart = w.restart.filter((r) => r.height !== w.firstHeight)
      for (const r of restart) {
        const got = items.filter((i) => i.origin === 'GENESIS' && i.height === String(r.height))
        const want = model().filter((i) => i.origin === 'GENESIS' && i.height === r.height)
        expect(got.map(apiKey).sort()).toEqual(want.map(modelKey).sort())
        expect(got.filter((i) => i.changes.end_reason === 'GENESIS_REMOVED').length).toBe(
          want.filter((i) => i.changes.end_reason === 'GENESIS_REMOVED').length
        )
      }
    })

    it('the GENESIS items of a segment come before the events of the block', () => {
      for (const c of w.segStarts) {
        const block = items.filter((i) => i.height === String(c))
        const firstEvent = block.findIndex((i) => i.origin !== 'GENESIS')
        if (firstEvent >= 0) expect(block.slice(firstEvent).every((i) => i.origin !== 'GENESIS')).toBe(true)
      }
    })
  })

  describe('QRY-6 events', () => {
    const entriesAt = (corps: string[], h: number): string[] => numSort(corps.flatMap((c) => w.entriesOf(c, h)))

    it('every delegation event is an IndexerEvent of the recording, in id order', () => {
      expect(
        feed
          .filter((e) => !replaced(e))
          .map(apiKey)
          .sort()
      ).toEqual(
        items
          .filter((e) => !replaced(e))
          .map(apiKey)
          .sort()
      )
      for (const e of feed) {
        expect(e.type).toBe('indexer-event')
        checkItem(e, recs)
      }
      checkOrder(feed, recs)
    })

    it('vs_ids and corporation_ids follow the membership table; network is false', async () => {
      const wantedByKey = new Map<string, Item[]>()
      for (const i of model()) wantedByKey.set(modelKey(i), [...(wantedByKey.get(modelKey(i)) ?? []), i])
      for (const e of feed.filter((x) => !replaced(x) && x.entity_type !== 'SPONSOR_FAILURE')) {
        const m = wantedByKey.get(apiKey(e))?.[0]
        expect(m).toBeDefined()
        if (!m) continue
        const h = Number(e.height)
        const owners = numSort([...m.corporations, ...(e.corporation_id ? [e.corporation_id] : [])])
        expect({ id: e.id, c: numSort(e.corporation_ids) }).toEqual({ id: e.id, c: owners })
        let want: string[]
        if (e.entity_type === 'VERIFIABLE_SERVICE') want = [e.entity_key]
        else want = entriesAt(m.corporations, h)
        if (e.entity_type === 'FEE_GRANT') {
          const grantee = e.entity_key.split('/')[1]
          const vs = (await vsEntries(fx, h)).filter((v) => v.vs_account === grantee).map((v) => v.id)
          const lo = numSort([...want, ...vs])
          const got = numSort(e.vs_ids)
          for (const v of lo) expect({ id: e.id, v, in: got.includes(v) }).toEqual({ id: e.id, v, in: true })
          // a sponsorship grant may also link the entries of the sponsored corporation
          if (w.fg.find((r) => `${r.grantor}/${r.grantee}` === e.entity_key)?.kind !== 'SPONSORSHIP')
            expect({ id: e.id, v: got }).toEqual({ id: e.id, v: lo })
        } else {
          expect({ id: e.id, v: numSort(e.vs_ids) }).toEqual({ id: e.id, v: numSort(want) })
        }
        expect(e.network).toBe(false)
        expect(e.exchange_id).toBeNull()
      }
    })

    it('the events of a sponsor failure are linked to every entry of the sponsor and of the sponsored corporation', () => {
      for (const e of feed.filter((x) => x.entity_type === 'SPONSOR_FAILURE')) {
        const row = w.sf.find(
          (r) => r.height === Number(e.height) && r.tx_hash === e.tx_hash && r.msg_index === e.msg_index
        )
        expect(row).toBeDefined()
        if (!row) continue
        expect(numSort(e.vs_ids)).toEqual(entriesAt([row.sponsor, row.sponsored], row.height))
        expect(numSort(e.corporation_ids)).toEqual(
          numSort([row.sponsor, row.sponsored, ...(e.corporation_id ? [e.corporation_id] : [])])
        )
      }
    })

    it('accounts: the signer, the delegate of a DelegateAuthorization key and the grantee of a FeeGrant key; lower case, sorted, once', () => {
      for (const e of feed) {
        const own =
          e.entity_type === 'DELEGATE_AUTHORIZATION' || e.entity_type === 'FEE_GRANT'
            ? [e.entity_key.split('/')[1]]
            : []
        const signer = e.signer ? [String(e.signer).toLowerCase()] : []
        expect({ id: e.id, a: e.accounts }).toEqual({ id: e.id, a: uniq([...signer, ...own]) })
      }
    })

    const run = (f: Filter, extra = '') => allEvents(fx.api, [queryOf(f), extra].filter(Boolean).join('&'))
    const ids = (xs: any[]) => xs.map((e) => e.id)

    it('accounts= a delegate keeps the events of its entries, accounts= a grantee those of its fee grants', async () => {
      const all = await allEvents(fx.api)
      const delegates = uniq(
        feed.filter((e) => e.entity_type === 'DELEGATE_AUTHORIZATION').map((e) => e.entity_key.split('/')[1])
      ).slice(0, 5)
      for (const d of delegates) {
        const got = await run({ accounts: [d] })
        expect(ids(got)).toEqual(ids(select(all, { accounts: [d] })))
        expect(
          got.filter((e) => e.entity_type === 'DELEGATE_AUTHORIZATION' && e.entity_key.endsWith(`/${d}`)).length
        ).toBe(feed.filter((e) => e.entity_type === 'DELEGATE_AUTHORIZATION' && e.entity_key.endsWith(`/${d}`)).length)
      }
      const grantees = uniq(
        feed.filter((e) => e.entity_type === 'FEE_GRANT').map((e) => e.entity_key.split('/')[1])
      ).slice(0, 5)
      for (const g of grantees) {
        const got = await run({ accounts: [g] })
        expect(ids(got)).toEqual(ids(select(all, { accounts: [g] })))
        expect(got.filter((e) => e.entity_type === 'FEE_GRANT' && e.entity_key.endsWith(`/${g}`)).length).toBe(
          feed.filter((e) => e.entity_type === 'FEE_GRANT' && e.entity_key.endsWith(`/${g}`)).length
        )
      }
    })

    it('corporation_id keeps the delegation events linked to an entry of the corporation, the sponsored one included', async () => {
      const all = await allEvents(fx.api)
      const corps = uniq(
        model()
          .flatMap((i) => i.corporations)
          .filter(Boolean)
      )
      for (const c of corps.slice(0, 8)) {
        const got = await run({ corporation_id: c })
        expect(ids(got)).toEqual(ids(select(all, { corporation_id: c })))
        const want = feed.filter((e) => e.corporation_ids.includes(c))
        expect(ids(got.filter(isM4Api))).toEqual(ids(want))
      }
    })

    it('vs_ids of an entry keeps the events of its corporation, and the fee grants of its vs_account', async () => {
      const all = await allEvents(fx.api)
      for (const e of feed.filter((x) => x.entity_type === 'DELEGATE_AUTHORIZATION').slice(0, 5)) {
        const v = e.vs_ids[0]
        if (!v) continue
        const got = await run({ vs_ids: [v] })
        expect(ids(got)).toEqual(ids(select(all, { vs_ids: [v] })))
        expect(ids(got)).toContain(e.id)
      }
      const vsGrants = feed.filter(
        (x) =>
          x.entity_type === 'FEE_GRANT' &&
          w.fg.some((r) => `${r.grantor}/${r.grantee}` === x.entity_key && r.kind === 'VS_ACCOUNT')
      )
      for (const e of vsGrants.slice(0, 5))
        for (const v of e.vs_ids) expect(ids(await run({ vs_ids: [v] }))).toContain(e.id)
    })

    it('network=true adds no delegation event, they are linked to entries', async () => {
      const net = await run({ network: true })
      expect(net.filter(isM4Api)).toEqual([])
    })
  })

  describe('QRY-7 entity history', () => {
    const H = '/v5/indexer/history'
    const hist = (type: string, key: string, extra = '', h?: number) =>
      get(fx.api, `${H}?entity_type=${type}&entity_key=${key}${extra ? `&${extra}` : ''}`, h === undefined ? {} : at(h))
    const keysOf = (type: string): string[] =>
      uniq(items.filter((i) => i.entity_type === type).map((i) => i.entity_key))

    it.each(
      M4_TYPES
    )('%s: one timeline per key, newest first, with the items of the key across every row', async (type) => {
      for (const key of keysOf(type).slice(0, 40)) {
        const body = expectOk(await hist(type, encodeURIComponent(key)))
        expect(Object.keys(body).sort()).toEqual(['activity', 'block_height', 'entity_key', 'entity_type'])
        expect(body.entity_type).toBe(type)
        expect(body.entity_key).toBe(key)
        const want = items.filter((i) => i.entity_type === type && i.entity_key === key)
        expect(body.activity.map((i: any) => i.id)).toEqual([...want].reverse().map((i) => i.id))
        for (const i of body.activity) checkItem(i, recs)
      }
    })

    it('the account of a key is matched on its decoded bytes: upper case answers the lower case key', async () => {
      const key = keysOf('DELEGATE_AUTHORIZATION')[0]
      if (!key) return
      const [c, d] = key.split('/')
      const body = expectOk(await hist('DELEGATE_AUTHORIZATION', `${c}/${d.toUpperCase()}`))
      expect(body.entity_key).toBe(key)
    })

    it('At-Block-Height cuts the timeline, and a key with no item at or before the block is 404', async () => {
      for (const type of M4_TYPES) {
        for (const key of keysOf(type).slice(0, 12)) {
          const own = items.filter((i) => i.entity_type === type && i.entity_key === key)
          const first = Number(own[0].height)
          if (first > w.firstHeight) expectProblem(await hist(type, encodeURIComponent(key), '', first - 1), 404)
          for (const i of own) {
            const body = expectOk(await hist(type, encodeURIComponent(key), 'sort=id', Number(i.height)))
            expect(body.activity.map((x: any) => x.id)).toEqual(
              own.filter((x) => Number(x.height) <= Number(i.height)).map((x) => x.id)
            )
          }
        }
      }
    })

    it('limit, min_id, max_id and sort apply to the timeline', async () => {
      const key = keysOf('DELEGATE_AUTHORIZATION').find(
        (k) => items.filter((i) => i.entity_key === k && i.entity_type === 'DELEGATE_AUTHORIZATION').length >= 3
      )
      if (!key) return
      const own = items.filter((i) => i.entity_type === 'DELEGATE_AUTHORIZATION' && i.entity_key === key)
      const up = expectOk(await hist('DELEGATE_AUTHORIZATION', encodeURIComponent(key), 'sort=id')).activity
      expect(up.map((i: any) => i.id)).toEqual(own.map((i) => i.id))
      expect(
        expectOk(await hist('DELEGATE_AUTHORIZATION', encodeURIComponent(key), 'sort=id&limit=1')).activity.map(
          (i: any) => i.id
        )
      ).toEqual([own[0].id])
      expect(
        expectOk(
          await hist('DELEGATE_AUTHORIZATION', encodeURIComponent(key), `sort=id&min_id=${own[1].id}`)
        ).activity.map((i: any) => i.id)
      ).toEqual(own.slice(1).map((i) => i.id))
      expect(
        expectOk(await hist('DELEGATE_AUTHORIZATION', encodeURIComponent(key), `max_id=${own[2].id}`)).activity.map(
          (i: any) => i.id
        )
      ).toEqual(
        own
          .slice(0, 2)
          .reverse()
          .map((i) => i.id)
      )
    })

    it('a replaced or revoked row and its successor are one timeline; a deletion item ends with the marker of its row', async () => {
      const key = keysOf('DELEGATE_AUTHORIZATION').find(
        (k) => w.da.filter((r) => `${r.corporation_id}/${r.delegate}` === k).length > 1
      )
      if (!key) return
      const body = expectOk(await hist('DELEGATE_AUTHORIZATION', encodeURIComponent(key)))
      expect(body.activity.length).toBeGreaterThan(1)
      for (const i of body.activity.filter((x: any) => x.changes.deleted === true))
        expect(i.changes.deleted_height).toBe(i.height)
    })

    it.each([
      ['DELEGATE_AUTHORIZATION', ''],
      ['DELEGATE_AUTHORIZATION', '1'],
      ['DELEGATE_AUTHORIZATION', '1/abc'],
      ['DELEGATE_AUTHORIZATION', '0/verana1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq'],
      ['FEE_GRANT', 'abc'],
      ['FEE_GRANT', '1'],
      ['SPONSORSHIP', '1'],
      ['SPONSORSHIP', '1/0'],
      ['SPONSORSHIP', 'a/b'],
      ['SPONSOR_FAILURE', 'abc'],
      ['SPONSOR_FAILURE', '0'],
      ['SPONSOR_FAILURE', '1/2'],
      ['OTHER', '1'],
      ['VERIFIABLE_SERVICE', '1'],
      ['CORPORATION', '1'],
    ])('400 for entity_type=%s entity_key=%s', async (type, key) => {
      expectProblem(await hist(type, encodeURIComponent(key)), 400)
    })

    it('404 for a well-formed key no item names', async () => {
      expectProblem(await hist('SPONSORSHIP', '999999/999998'), 404)
      expectProblem(await hist('SPONSOR_FAILURE', '999999999'), 404)
    })

    it('the history of a type with an own method answers 400, and an undeclared parameter does too', async () => {
      const key = keysOf('SPONSORSHIP')[0]
      if (!key) return
      expectProblem(await hist('SPONSORSHIP', encodeURIComponent(key), 'include_deleted=true'), 400)
      expectProblem(await hist('SPONSORSHIP', encodeURIComponent(key), 'trust_data=summary'), 400)
    })
  })
})
