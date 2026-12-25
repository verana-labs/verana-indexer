// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The items of the generic methods for the deposit, bar and epoch entities: IDX-INDEXER-QRY-5 changes, QRY-6 events
// (routing and filters), QRY-7 entity history (L5425-5445)
import { checkItem, checkOrder, type Filter, queryOf, select } from '../m1b/_expect'
import { allEvents, walkChanges } from '../m1b/_http'
import { loadRecording } from '../m1b/_recording'
import { alive, at, close, expectOk, expectProblem, type Fx, get, numSort, open, uniq } from './_fixture'
import { apiKey, expectItemLike, expectItemsLike, isM5Api, isM5Model, modelKey } from './_items'
import type { Item } from './_model'
import { ecosAt } from './_parties'
import { DATASETS, dec, decOut } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(300_000)

describe.each(
  DATASETS.filter((d) => worldOf(d).items.some(isM5Model))
)('generic methods with the deposit, bar and epoch items $name', (ds) => {
  const w = worldOf(ds)
  const recs = ds.files.map((f) => loadRecording(f))
  let fx: Fx
  let feed: any[] = []
  let items: any[] = []

  beforeAll(async () => {
    fx = await open(ds, 'gen')
    await alive(fx, '/v5/trust-deposit/epochs')
    feed = (await allEvents(fx.api)).filter(isM5Api)
    items = (await walkChanges(fx.api, w.firstHeight, w.lastHeight)).flatMap((p) => p.body.activity).filter(isM5Api)
  }, 600_000)
  afterAll(() => close(fx))

  const model = (): Item[] => w.items.filter(isM5Model)
  const ofType = (t: string) => items.filter((i) => i.entity_type === t)

  describe('QRY-5 changes', () => {
    it('the blocks of List Changes hold exactly the items of the model for the four entity types, each once, in processing order', () => {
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
        expectItemLike(got, m, `${k}#${n}`)
      }
    })

    it('a TRUST_DEPOSIT item is keyed by the corporation, holds the ledger fields it changes and previous for them', () => {
      const own = ofType('TRUST_DEPOSIT')
      expect(own.length).toBe(model().filter((m) => m.entity_type === 'TRUST_DEPOSIT').length)
      for (const i of own) {
        expect(i.entity_key).toMatch(/^[1-9][0-9]*$/)
        if (i.origin === 'GENESIS') continue
        expect([
          'mint_trust_units',
          'slash_participation_trust_deposit',
          'slash_trust_deposit',
          'set_corporation_exclusion',
          'repay_slash',
        ]).toContain(i.event.type)
        for (const k of Object.keys(i.changes).filter((x) => x !== 'modified' && x !== 'corporation_id' && x !== 'id'))
          expect(['tu', 'fiat_cost', 'unrepaid_slash', 'unrepaid_fiat', 'slash_count', 'excluded']).toContain(k)
      }
    })

    it('the item that creates a deposit has empty previous; a later one has previous for the keys of changes', () => {
      const seen = new Set<string>()
      for (const i of ofType('TRUST_DEPOSIT')) {
        if (!seen.has(i.entity_key)) {
          expect(i.previous).toEqual({})
          seen.add(i.entity_key)
        } else {
          for (const k of Object.keys(i.changes).filter((x) => x !== 'modified')) expect(i.previous).toHaveProperty(k)
        }
      }
    })

    it('a mint item carries the amount of the event as attribute and the message that caused it', () => {
      for (const i of items.filter((x) => x.event?.type === 'mint_trust_units')) {
        expect(i.attributes).toHaveProperty('minted_tu')
        expect(['MsgValidateOnboarding', 'MsgRecordCredentialIssuance', 'MsgRecordCredentialPresentation']).toContain(
          i.msg
        )
        expect(i.msg_type_url).toMatch(/Msg/)
      }
    })

    it('a mint at the first block of a batch gets its msg from the event that closes the batch, not from the position', () => {
      const mints = items.filter((x) => x.event?.type === 'mint_trust_units' && x.entity_type === 'TRUST_DEPOSIT')
      const want = model().filter((m) => m.type === 'mint_trust_units' && m.entity_type === 'TRUST_DEPOSIT')
      expect(mints.map((m) => m.msg).sort()).toEqual(want.map((m) => m.msg).sort())
    })

    it('an ECOSYSTEM_BAR item is keyed <ecosystem_id>/<corporation_id> and follows the bar_change of its event', () => {
      for (const i of ofType('ECOSYSTEM_BAR')) {
        expect(i.entity_key).toMatch(/^[1-9][0-9]*\/[1-9][0-9]*$/)
        if (i.origin === 'GENESIS') continue
        expect(['added', 'removed']).toContain(i.attributes.bar_change)
        expect(i.event.type).toMatch(/^(slash_participation_trust_deposit|set_participation_exclusion|repay_slash)$/)
      }
    })

    it('the item that clears a bar carries the marker fields with CLEARED, the one that removes a key carries the list', () => {
      for (const i of ofType('ECOSYSTEM_BAR').filter((x) => x.changes.deleted === true && x.origin !== 'GENESIS')) {
        expect(i.changes.end_reason).toBe('CLEARED')
        expect(i.changes.deleted_tx_hash).toBe(i.tx_hash)
        expect(Object.hasOwn(i.changes, 'participations')).toBe(false)
      }
      for (const i of ofType('ECOSYSTEM_BAR').filter(
        (x) => x.attributes?.bar_change === 'removed' && !x.changes.deleted
      )) {
        expect(Array.isArray(i.changes.participations)).toBe(true)
        expect(i.changes.participations.length).toBeGreaterThan(0)
      }
    })

    it('an EPOCH item is an END_BLOCK item keyed by the epoch with the emitted fields, no payout status and no other entity', () => {
      const own = ofType('EPOCH')
      expect(own.length).toBe(w.epochs.length)
      for (const [n, i] of own.entries()) {
        expect(i.origin).toBe('END_BLOCK')
        expect(i.tx_hash).toBeNull()
        expect(i.msg_index).toBeNull()
        expect(i.msg).toBeNull()
        expect(i.signer).toBeNull()
        expect(i.corporation_id).toBeNull()
        expect(i.event).toEqual({ module: 'td', type: 'close_epoch' })
        expect(i.entity_key).toBe(w.epochs[n].epoch)
        expect(i.entity_key).toMatch(/^(0|[1-9][0-9]*)$/)
        expect(Object.hasOwn(i.changes, 'payout_status')).toBe(false)
        expect(i.previous).toEqual({})
        for (const k of [
          'epoch',
          'closed_height',
          'closed_at',
          'tu_peg_value',
          'tu_decay_rate',
          'network_gas_price_native',
        ])
          expect(i.changes).toHaveProperty(k)
      }
    })

    it('a block that closes several epochs holds one EPOCH item per epoch, in event order, with the same closed_height', () => {
      const byHeight = new Map<string, any[]>()
      for (const i of ofType('EPOCH')) byHeight.set(i.height, [...(byHeight.get(i.height) ?? []), i])
      for (const [h, list] of byHeight) {
        expect(list.map((i) => i.entity_key)).toEqual(
          w.epochs.filter((e) => String(e.height) === h).map((e) => e.epoch)
        )
        expect(new Set(list.map((i) => i.changes.closed_height)).size).toBe(1)
        expect(list[0].changes.closed_height).toBe(h)
      }
    })

    it('a close that carries applied_tu_decay_rate also changes MODULE_PARAMS td with that rate as the rate in force', async () => {
      const applied = w.epochs.filter((e) => e.attrs.applied_tu_decay_rate !== undefined)
      if (applied.length === 0) return
      const all = (await walkChanges(fx.api, w.firstHeight, w.lastHeight)).flatMap((p) => p.body.activity)
      for (const e of applied) {
        const m = all.find(
          (i: any) =>
            i.entity_type === 'MODULE_PARAMS' &&
            i.entity_key === 'td' &&
            i.height === String(e.height) &&
            i.event?.type === 'close_epoch'
        )
        expect(m).toBeDefined()
        expect(m.origin).toBe('END_BLOCK')
        expect(m.changes.tu_decay_rate).toBe(decOut(dec(e.attrs.applied_tu_decay_rate)))
      }
    })

    it('a close without applied_tu_decay_rate changes no MODULE_PARAMS', async () => {
      const all = (await walkChanges(fx.api, w.firstHeight, w.lastHeight)).flatMap((p) => p.body.activity)
      const plain = new Set(
        w.epochs.filter((e) => e.attrs.applied_tu_decay_rate === undefined).map((e) => String(e.height))
      )
      const applied = new Set(
        w.epochs.filter((e) => e.attrs.applied_tu_decay_rate !== undefined).map((e) => String(e.height))
      )
      for (const i of all.filter((x: any) => x.entity_type === 'MODULE_PARAMS' && x.event?.type === 'close_epoch')) {
        expect(applied.has(i.height) || !plain.has(i.height)).toBe(true)
      }
    })

    it('the GENESIS items of a segment come before the events of the block', () => {
      for (const c of w.segStarts) {
        const block = items.filter((i) => i.height === String(c))
        const firstEvent = block.findIndex((i) => i.origin !== 'GENESIS')
        if (firstEvent >= 0) expect(block.slice(firstEvent).every((i) => i.origin !== 'GENESIS')).toBe(true)
      }
    })

    it('the genesis peg, gas price and epoch origin are not items: the singletons change only with a close', () => {
      expect(items.filter((i) => i.origin === 'GENESIS' && i.entity_type === 'EPOCH')).toEqual([])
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

    it('routing: a deposit item is linked to every entry of the corporation, a deposit of a participation to its entry', () => {
      const byKey = new Map<string, Item[]>()
      for (const m of model()) byKey.set(modelKey(m), [...(byKey.get(modelKey(m)) ?? []), m])
      const seen = new Map<string, number>()
      for (const e of feed.filter((x) => x.entity_type !== 'EPOCH' && x.entity_type !== 'ECOSYSTEM_BAR')) {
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
      }
    })

    it('routing: a bar item is linked to the entry of the ecosystem and every entry of the corporation', async () => {
      for (const e of feed.filter((x) => x.entity_type === 'ECOSYSTEM_BAR' && x.origin !== 'GENESIS')) {
        const [eco, corp] = e.entity_key.split('/')
        const h = Number(e.height)
        const ecosystem = (await ecosAt(fx, h)).ecos.get(eco)
        const own = [...w.vsOwner].filter(([, o]) => o === corp).map(([v]) => v)
        expect(e.vs_ids).toContain(ecosystem.vs_id)
        for (const v of own) expect(e.vs_ids).toContain(v)
        expect(e.network).toBe(false)
      }
    })

    it('routing: an epoch item is network scope, linked to no entry and no corporation', () => {
      for (const e of feed.filter((x) => x.entity_type === 'EPOCH')) {
        expect(e.vs_ids).toEqual([])
        expect(e.corporation_ids).toEqual([])
        expect(e.network).toBe(true)
        expect(e.exchange_id).toBeNull()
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

    it('network=true keeps the epoch items, and only network-scope items of this version', async () => {
      const got = (await run({ network: true })).filter(isM5Api)
      expect(ids(got)).toEqual(ids(feed.filter((e) => e.network)))
      expect(new Set(got.map((e) => e.entity_type))).toEqual(new Set(w.epochs.length ? ['EPOCH'] : []))
    })

    it('a scoped subscription without network gets no epoch item', async () => {
      const v = uniq(feed.flatMap((e) => e.vs_ids))[0]
      if (v) expect((await run({ vs_ids: [v] })).filter((e) => e.entity_type === 'EPOCH')).toEqual([])
    })

    it('accounts= a signer keeps its events', async () => {
      const all = await allEvents(fx.api)
      for (const a of uniq(feed.flatMap((e) => e.accounts)).slice(0, 5)) {
        const got = await run({ accounts: [a] })
        expect(ids(got)).toEqual(ids(select(all, { accounts: [a] })))
      }
    })
  })

  describe('QRY-7 entity history', () => {
    const H = '/v5/indexer/history'
    const q = (type: string, key: string) => `${H}?entity_type=${type}&entity_key=${encodeURIComponent(key)}&limit=1024`

    it.each(['TRUST_DEPOSIT', 'PARTICIPATION_TRUST_DEPOSIT'])('%s has its own method: 400', async (type) => {
      const key = type === 'TRUST_DEPOSIT' ? '1' : '1/1/ISSUER'
      expectProblem(await get(fx.api, `${H}?entity_type=${type}&entity_key=${encodeURIComponent(key)}`), 400)
      expectProblem(
        await get(fx.api, `${H}?entity_type=${type}&entity_key=${encodeURIComponent(key)}`, at(w.lastHeight)),
        400
      )
    })

    it('ECOSYSTEM_BAR is served here: the timeline of a key is its items, across every row the key has had', async () => {
      const keys = uniq(w.items.filter((m) => m.entity_type === 'ECOSYSTEM_BAR').map((m) => m.entity_key))
      for (const key of keys) {
        const body = expectOk(await get(fx.api, q('ECOSYSTEM_BAR', key)))
        expect(body.entity_type).toBe('ECOSYSTEM_BAR')
        expect(body.entity_key).toBe(key)
        expectItemsLike(
          body.activity,
          model().filter((m) => m.entity_type === 'ECOSYSTEM_BAR' && m.entity_key === key),
          `bar ${key}`
        )
      }
    })

    it('ECOSYSTEM_BAR: 404 before the first item of the key, and an unknown key', async () => {
      const first = w.items.find((m) => m.entity_type === 'ECOSYSTEM_BAR')
      if (first && first.height > w.firstHeight)
        expectProblem(await get(fx.api, q('ECOSYSTEM_BAR', first.entity_key), at(first.height - 1)), 404)
      expectProblem(await get(fx.api, q('ECOSYSTEM_BAR', '999999/999999')), 404)
    })

    it.each(['abc', '1', '1/abc', '0/1', '1/2/3'])('ECOSYSTEM_BAR key %s is 400 when malformed', async (key) => {
      const res = await get(fx.api, q('ECOSYSTEM_BAR', key))
      if (/^[1-9][0-9]*\/[1-9][0-9]*$/.test(key)) expect([200, 404]).toContain(res.status)
      else expectProblem(res, 400)
    })

    it('EPOCH is served here: key "0" is valid; the timeline of an epoch is its td close_epoch item', async () => {
      for (const e of w.epochs) {
        const body = expectOk(await get(fx.api, q('EPOCH', e.epoch)))
        expectItemsLike(
          body.activity.filter((i: any) => i.event?.module !== 'ds'),
          model().filter((m) => m.entity_type === 'EPOCH' && m.entity_key === e.epoch),
          `epoch ${e.epoch}`
        )
      }
    })

    it('EPOCH: 404 before the close, 200 at its block', async () => {
      for (const e of w.epochs.slice(0, 6)) {
        if (e.height - 1 >= w.firstHeight) expectProblem(await get(fx.api, q('EPOCH', e.epoch), at(e.height - 1)), 404)
        expect(expectOk(await get(fx.api, q('EPOCH', e.epoch), at(e.height))).activity.length).toBeGreaterThan(0)
      }
    })

    it.each(['abc', '-1', '01', '1/2', '1.5'])('EPOCH key %s is 400', async (key) => {
      expectProblem(await get(fx.api, q('EPOCH', key)), 400)
    })

    it('an epoch the history does not hold is 404', async () => {
      expectProblem(await get(fx.api, q('EPOCH', '999999')), 404)
    })
  })
})
