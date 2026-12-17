// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The accreditation and participation items of the generic methods: IDX-INDEXER-QRY-5 changes, QRY-6 events
// (routing and filters), QRY-7 entity history (L5434-5443)
import { checkItem, checkOrder, type Filter, queryOf, select } from '../m1b/_expect'
import { allEvents, walkChanges } from '../m1b/_http'
import { loadRecording } from '../m1b/_recording'
import { alive, at, close, expectOk, expectProblem, type Fx, get, numSort, open, uniq } from './_fixture'
import { apiKey, expectItemLike, isM5Api, isM5Model, M5_TYPES, modelKey } from './_items'
import type { Item } from './_model'
import { DATASETS } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(300_000)

describe.each(
  DATASETS.filter((d) => worldOf(d).items.some(isM5Model))
)('generic methods with the accreditation items $name', (ds) => {
  const w = worldOf(ds)
  const recs = ds.files.map((f) => loadRecording(f))
  let fx: Fx
  let feed: any[] = []
  let items: any[] = []

  beforeAll(async () => {
    fx = await open(ds, 'gen')
    await alive(fx, '/v5/trust-deposit/participations')
    feed = (await allEvents(fx.api)).filter(isM5Api)
    items = (await walkChanges(fx.api, w.firstHeight, w.lastHeight)).flatMap((p) => p.body.activity).filter(isM5Api)
  }, 600_000)
  afterAll(() => close(fx))

  const model = (): Item[] => w.items.filter(isM5Model)

  describe('QRY-5 changes', () => {
    it('the blocks of List Changes hold exactly the accreditation, deposit, root-list and resolver items of the recordings, each once, in processing order', () => {
      expect(items.map(apiKey).sort()).toEqual(model().map(modelKey).sort())
      for (const i of items) checkItem(i, recs)
      checkOrder(items, recs)
    })

    it('each item holds the stored fields the event sets, with their values after it, and no derived or later field', () => {
      const byKey = new Map<string, any[]>()
      for (const i of items) byKey.set(apiKey(i), [...(byKey.get(apiKey(i)) ?? []), i])
      const seen = new Map<string, number>()
      for (const m of model()) {
        const k = modelKey(m)
        const n = seen.get(k) ?? 0
        seen.set(k, n + 1)
        const got = byKey.get(k)?.[n]
        expect(got).toBeDefined()
        const ended = m.origin === 'GENESIS' && w.ac.get(m.entity_key)?.end?.height === m.height
        expectItemLike(
          got,
          m,
          `${k}#${n}`,
          ended ? ['deleted', 'deleted_at', 'deleted_height', 'end_reason', 'deleted_tx_hash', 'swept_height'] : []
        )
      }
    })

    it('an item that ends an entry carries the marker fields with the end reason; the tx hash is that of the batch', () => {
      for (const i of items.filter((x) => x.changes.deleted === true)) {
        for (const f of ['deleted_at', 'deleted_height', 'end_reason', 'deleted_tx_hash'])
          expect(i.changes).toHaveProperty(f)
        expect(['REVOKED', 'SLASHED', 'WITHDRAWN', 'EXPIRED', 'EMPTIED', 'GENESIS_REMOVED']).toContain(
          i.changes.end_reason
        )
        if (i.origin === 'END_BLOCK' || i.origin === 'GENESIS') expect(i.changes.deleted_tx_hash).toBeNull()
        else expect(i.changes.deleted_tx_hash).toBe(i.tx_hash)
        if (i.changes.end_reason !== 'EXPIRED') expect(i.changes.deleted_height).toBe(i.height)
      }
    })

    it('a trigger_resolver item is a VERIFIABLE_SERVICE item with empty changes, no modified key, and no accreditation item', () => {
      const own = items.filter((i) => i.event?.type === 'trigger_resolver')
      expect(own.length).toBe(model().filter((m) => m.type === 'trigger_resolver').length)
      for (const i of own) {
        expect(i.entity_type).toBe('VERIFIABLE_SERVICE')
        expect(i.entity_key).toBe(i.attributes.vs_id)
        expect(i.changes).toEqual({})
        expect(i.previous).toEqual({})
        expect(i.attributes).toHaveProperty('vid')
      }
    })

    it('the entity keys have the format of their type', () => {
      for (const i of items) {
        if (i.entity_type === 'ACCREDITATION') expect(i.entity_key).toMatch(/^[1-9][0-9]*$/)
        if (i.entity_type === 'PARTICIPATION_TRUST_DEPOSIT')
          expect(i.entity_key).toMatch(
            /^[1-9][0-9]*\/[1-9][0-9]*\/(ISSUER|VERIFIER|ISSUER_GRANTOR|VERIFIER_GRANTOR|ECOSYSTEM|HOLDER)$/
          )
        if (i.entity_type === 'CREDENTIAL_SCHEMA') expect(i.entity_key).toMatch(/^[1-9][0-9]*$/)
      }
    })

    it('the schema root list item holds the full list and nothing else but modified', () => {
      for (const i of items.filter((x) => x.entity_type === 'CREDENTIAL_SCHEMA')) {
        expect(Object.keys(i.changes).filter((k) => k !== 'modified')).toEqual(['root_accreditation_ids'])
        expect(i.changes.root_accreditation_ids).toEqual(w.rootsOf(i.entity_key, Number(i.height)))
      }
    })

    it('the mint, slash, exclusion and repayment events change no item of this version', async () => {
      const all = await allEvents(fx.api)
      expect(
        all.filter(
          (e) =>
            [
              'mint_trust_units',
              'slash_participation_trust_deposit',
              'set_participation_exclusion',
              'repay_slash',
            ].includes(e.event?.type) && M5_TYPES.includes(e.entity_type)
        )
      ).toEqual([])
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
    it('every item is an IndexerEvent of the recording, in id order', () => {
      expect(feed.map(apiKey).sort()).toEqual(items.map(apiKey).sort())
      for (const e of feed) {
        expect(e.type).toBe('indexer-event')
        checkItem(e, recs)
      }
      checkOrder(feed, recs)
    })

    it('vs_ids follow the entries of the item: the entry and its validator entry for an accreditation, the entry for a deposit and a trigger', () => {
      const byKey = new Map<string, Item[]>()
      for (const m of model()) byKey.set(modelKey(m), [...(byKey.get(modelKey(m)) ?? []), m])
      const seen = new Map<string, number>()
      for (const e of feed) {
        const k = apiKey(e)
        const n = seen.get(k) ?? 0
        seen.set(k, n + 1)
        const m = byKey.get(k)?.[n]
        expect(m).toBeDefined()
        if (!m || m.vs_ids === null) continue
        expect({ id: e.id, v: numSort(e.vs_ids) }).toEqual({ id: e.id, v: numSort(m.vs_ids) })
        const owners = numSort(m.vs_ids.map((v) => w.ownerOf(v) as string).filter(Boolean))
        const want = numSort([...owners, ...(e.corporation_id ? [e.corporation_id] : [])])
        expect({ id: e.id, c: numSort(e.corporation_ids) }).toEqual({ id: e.id, c: want })
        expect(e.network).toBe(false)
        expect(e.exchange_id).toBeNull()
      }
    })

    it('a trigger_resolver event is also linked to the entry of the accreditation it names', () => {
      for (const e of feed.filter((x) => x.event?.type === 'trigger_resolver')) {
        const id = e.attributes.accreditation_id
        if (!id) continue
        const vs = w.ac.get(id)?.states.last.vs_id as string
        expect(e.vs_ids).toContain(vs)
        expect(e.vs_ids).toContain(e.attributes.vs_id)
      }
    })

    it('accounts: the signer of the transaction, lower case, once; none for an end-block item', () => {
      for (const e of feed) {
        const signer = e.signer ? [String(e.signer).toLowerCase()] : []
        expect({ id: e.id, a: e.accounts }).toEqual({ id: e.id, a: uniq(signer) })
      }
    })

    const run = (f: Filter) => allEvents(fx.api, queryOf(f))
    const ids = (xs: any[]) => xs.map((e) => e.id)

    it('vs_ids= an entry keeps the events linked to it', async () => {
      const all = await allEvents(fx.api)
      for (const v of uniq(feed.flatMap((e) => e.vs_ids)).slice(0, 8)) {
        const got = await run({ vs_ids: [v] })
        expect(ids(got)).toEqual(ids(select(all, { vs_ids: [v] })))
        expect(ids(got.filter(isM5Api))).toEqual(ids(feed.filter((e) => e.vs_ids.includes(v))))
      }
    })

    it('corporation_id keeps the events linked to an entry of the corporation or acted by it', async () => {
      const all = await allEvents(fx.api)
      for (const c of uniq(feed.flatMap((e) => e.corporation_ids)).slice(0, 8)) {
        const got = await run({ corporation_id: c })
        expect(ids(got)).toEqual(ids(select(all, { corporation_id: c })))
        expect(ids(got.filter(isM5Api))).toEqual(ids(feed.filter((e) => e.corporation_ids.includes(c))))
      }
    })

    it('accounts= a signer keeps its events', async () => {
      const all = await allEvents(fx.api)
      for (const a of uniq(feed.flatMap((e) => e.accounts)).slice(0, 5)) {
        const got = await run({ accounts: [a] })
        expect(ids(got)).toEqual(ids(select(all, { accounts: [a] })))
      }
    })

    it('network=true adds none of these items: they are linked to entries', async () => {
      expect((await run({ network: true })).filter(isM5Api)).toEqual([])
    })
  })

  describe('QRY-7 entity history', () => {
    const H = '/v5/indexer/history'
    it.each(['ACCREDITATION', 'PARTICIPATION_TRUST_DEPOSIT'])('%s has its own method: 400', async (type) => {
      const key = type === 'ACCREDITATION' ? '1' : '1/1/ISSUER'
      expectProblem(await get(fx.api, `${H}?entity_type=${type}&entity_key=${encodeURIComponent(key)}`), 400)
      expectProblem(
        await get(fx.api, `${H}?entity_type=${type}&entity_key=${encodeURIComponent(key)}`, at(w.lastHeight)),
        400
      )
    })

    it('a type that has none still answers: MODULE_PARAMS history is unchanged', async () => {
      expectOk(await get(fx.api, `${H}?entity_type=MODULE_PARAMS&entity_key=ac`))
    })
  })
})
