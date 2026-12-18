// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
import { Buffer } from 'node:buffer'
// The digest, exchange record, payout and validator items of the generic methods: IDX-INDEXER-QRY-5 changes,
// QRY-6 events (routing and filters), QRY-7 entity history (L5434-5443)
import { checkItem, checkOrder, type Filter, queryOf, select } from '../m1b/_expect'
import { allEvents, walkChanges } from '../m1b/_http'
import { loadRecording } from '../m1b/_recording'
import { alive, at, close, enc, expectOk, expectProblem, type Fx, get, type Ids, idsOf, open, vsAt } from './_fixture'
import type { MItem } from './_model'
import { DATASETS, uvna } from './_recording'

jest.setTimeout(600_000)

const TYPES = ['DIGEST', 'EXCHANGE_RECORD', 'VALIDATOR']
// the ds items; the td items of an epoch and the poa items of a seat (genesis, add, remove, complete_unbonding) are
// not owned here
const isApi = (i: any): boolean =>
  i.entity_type === 'VALIDATOR'
    ? i.event?.module === 'ds'
    : TYPES.includes(i.entity_type) || (i.entity_type === 'EPOCH' && i.event?.module === 'ds')
const isModel = (i: MItem): boolean => i.type !== 'EPOCH' || i.module === 'ds'
const uniq = <T>(xs: T[]): T[] => [...new Set(xs)]
const numSort = (xs: string[]): string[] => [...xs].sort((a, b) => (BigInt(a) < BigInt(b) ? -1 : 1))

const DERIVED = [
  'id',
  'vid',
  'corporation_id',
  'ecosystem_id',
  'source',
  'created_height',
  'anchoring_record_id',
  'revoked_height',
  'revoked_tx_hash',
  'revoked_by_corporation_id',
  'payout_status',
  'validators',
  'validator_payout_total',
  'issuer',
  'verifier',
  'vua_issuer',
  'stored_digest',
  'duplicate',
  'digest_entry_id',
  'digest_revoked',
  'presentation_valid_until',
  'payer_vs_id',
]

describe.each(DATASETS)('generic methods with the M6 items $name', (ds) => {
  const recs = ds.files.map((f) => loadRecording(f))
  let fx: Fx
  let ids: Ids
  let feed: any[] = []
  let items: any[] = []
  let owner: (vs: string) => string | undefined

  beforeAll(async () => {
    fx = await open(ds, 'gen')
    await alive(fx, '/v5/digest/list')
    ids = await idsOf(fx)
    feed = (await allEvents(fx.api)).filter(isApi)
    items = (await walkChanges(fx.api, fx.m.firstHeight, fx.m.lastHeight)).flatMap((p) => p.body.activity).filter(isApi)
    const vs = await vsAt(fx, fx.m.lastHeight)
    owner = (v) => vs.get(v)?.corporation_id
  }, 600_000)
  afterAll(() => close(fx))

  const keyOf = (m: MItem): string => (m.type === 'EXCHANGE_RECORD' ? (ids.rec.get(Number(m.key)) as string) : m.key)
  const modelKey = (m: MItem): string =>
    [m.origin, String(m.height), m.tx, m.msgIndex, m.type, keyOf(m), m.module ? `${m.module}/${m.event}` : '-'].join(
      '|'
    )
  const apiKey = (i: any): string =>
    [
      i.origin,
      i.height,
      i.tx_hash,
      i.msg_index,
      i.entity_type,
      i.entity_key,
      i.event ? `${i.event.module}/${i.event.type}` : '-',
    ].join('|')
  const model = (): MItem[] => fx.m.items.filter(isModel)
  const forModel = (feedItems: any[]): [any, MItem][] => {
    const byKey = new Map<string, MItem[]>()
    for (const m of model()) byKey.set(modelKey(m), [...(byKey.get(modelKey(m)) ?? []), m])
    const seen = new Map<string, number>()
    return feedItems.map((i) => {
      const k = apiKey(i)
      const n = seen.get(k) ?? 0
      seen.set(k, n + 1)
      return [i, byKey.get(k)?.[n] as MItem]
    })
  }
  const coin = (amount: string) => uvna(amount)

  describe('QRY-5 changes', () => {
    it('the blocks of List Changes hold exactly the digest, record, payout and validator items of the recordings, each once, in processing order', () => {
      expect(items.map(apiKey).sort()).toEqual(model().map(modelKey).sort())
      for (const i of items) checkItem(i, recs)
      checkOrder(items, recs)
    })

    it('no item holds a derived field, a field outside its object, or the join of a response', () => {
      for (const i of items) {
        for (const f of DERIVED) expect({ id: i.id, f, has: f in i.changes }).toEqual({ id: i.id, f, has: false })
        for (const f of Object.keys(i.previous))
          expect({ id: i.id, f, in: f in i.changes }).toEqual({ id: i.id, f, in: true })
      }
    })

    it('the entity keys have the format of their type: base64 digest, row id, epoch number, lower-case account', () => {
      for (const i of items) {
        if (i.entity_type === 'DIGEST') expect(i.entity_key).toMatch(/^[A-Za-z0-9+/]+={0,2}$/)
        if (i.entity_type === 'EXCHANGE_RECORD') expect(i.entity_key).toMatch(/^[1-9][0-9]*$/)
        if (i.entity_type === 'EPOCH') expect(i.entity_key).toMatch(/^(0|[1-9][0-9]*)$/)
        if (i.entity_type === 'VALIDATOR') expect(i.entity_key).toMatch(/^verana1[02-9ac-hj-np-z]+$/)
      }
    })

    it('an item of an exchange record is the creation of the row the API serves under that id', async () => {
      for (const i of items.filter((x) => x.entity_type === 'EXCHANGE_RECORD')) {
        const body = expectOk(
          await get(fx.api, `/v5/exchange-record/list?min_id=${i.entity_key}&limit=1&sort=id`, at(Number(i.height)))
        )
        const r = body.exchange_records[0]
        expect(r.id).toBe(i.entity_key)
        expect(i.event.module).toBe('ac')
        expect(['credential_issuance', 'credential_presentation']).toContain(i.event.type)
        expect(i.origin === 'TX' || i.origin === 'PROPOSAL').toBe(true)
        expect(i.previous).toEqual({})
        expect(i.changes.tx_hash === undefined || i.changes.tx_hash === i.tx_hash).toBe(true)
        expect(i.changes.height === undefined || i.changes.height === i.height).toBe(true)
        expect(i.changes.kind).toBe(r.kind)
        expect(i.changes.schema_id).toBe(r.schema_id)
        expect(i.changes.exchange_id === undefined ? null : i.changes.exchange_id).toBe(r.exchange_id)
      }
    })

    it('a creation item of a digest holds the stored fields of the row and no marker', () => {
      for (const [i, m] of forModel(items.filter((x) => x.entity_type === 'DIGEST'))) {
        if (m.kind !== 'create' && m.kind !== 'seed') continue
        const row = fx.m.digests[m.row as number]
        expect(i.changes.digest).toBe(row.digest)
        expect(i.changes.vs_id).toBe(row.vs)
        expect(i.changes.schema_id ?? null).toBe(row.schema)
        expect(i.changes.created).toBe(row.created)
        expect(i.changes.expires ?? null).toBe(row.expires)
        expect(i.changes.deleted === undefined || i.changes.deleted === false).toBe(true)
        expect(i.previous).toEqual({})
        if (m.kind === 'seed') expect(i.origin).toBe('GENESIS')
      }
    })

    it('a revoke_digest item changes revoked from null to the block time', () => {
      for (const [i, m] of forModel(items.filter((x) => x.entity_type === 'DIGEST'))) {
        if (m.kind !== 'revoke') continue
        expect(i.event).toEqual({ module: 'di', type: 'revoke_digest' })
        expect(i.changes.revoked).toBe(fx.m.digests[m.row as number].revoked)
        expect(i.previous.revoked ?? null).toBeNull()
      }
    })

    it('an expiry item carries the deletion marker: the sweep block, end_reason EXPIRED, tx hash null, deleted_at the expiry time', () => {
      for (const [i, m] of forModel(items.filter((x) => x.entity_type === 'DIGEST'))) {
        if (m.kind !== 'delete') continue
        const row = fx.m.digests[m.row as number]
        expect(i.changes.deleted).toBe(true)
        if (row.end?.reason === 'GENESIS_REMOVED') {
          expect(i.origin).toBe('GENESIS')
          expect(i.changes.end_reason).toBe('GENESIS_REMOVED')
          expect(i.changes.deleted_tx_hash ?? null).toBeNull()
          continue
        }
        expect(i.event).toEqual({ module: 'di', type: 'expire_digest' })
        expect(i.changes.end_reason).toBe('EXPIRED')
        expect(i.changes.deleted_height).toBe(String(row.end?.height))
        expect(i.changes.swept_height).toBe(String(row.swept))
        expect(i.changes.deleted_at).toBe(row.expires)
        expect(i.changes.deleted_tx_hash ?? null).toBeNull()
        expect(i.previous.deleted ?? false).toBe(false)
      }
    })

    it('an expire_digest_skipped item does not mark the row swept', () => {
      for (const [i, m] of forModel(items.filter((x) => x.entity_type === 'DIGEST'))) {
        if (m.kind !== 'skip') continue
        expect(i.event).toEqual({ module: 'di', type: 'expire_digest_skipped' })
        expect(i.origin).toBe('END_BLOCK')
        expect(i.changes.swept_height ?? null).toBeNull()
        expect(i.changes.deleted === undefined || i.changes.deleted === false || i.changes.deleted === true).toBe(true)
      }
    })

    it('a ds close_epoch item changes the payout fields the event sets and never payout_status', () => {
      for (const [i, m] of forModel(items.filter((x) => x.entity_type === 'EPOCH'))) {
        if (m.kind !== 'payout') continue
        const a = (m.ev as NonNullable<MItem['ev']>).attrs
        expect(i.origin).toBe('END_BLOCK')
        expect([i.tx_hash, i.msg_index, i.msg]).toEqual([null, null, null])
        expect(i.entity_key).toBe(a.epoch)
        expect(i.event).toEqual({ module: 'ds', type: 'close_epoch' })
        const want: Record<string, unknown> = { epoch_blocks: a.epoch_blocks }
        if (a.skipped !== 'true') {
          want.council_payout = coin(a.council_payout)
          want.foundation_payout = coin(a.foundation_payout)
          want.burned = coin(a.burned)
        }
        for (const k of ['council_payout_error', 'foundation_payout_error', 'burn_error'])
          if (a[k] !== undefined) want[k] = a[k]
        for (const [k, v] of Object.entries(want)) expect({ k, v: i.changes[k] }).toEqual({ k, v })
        const extra = Object.keys(i.changes).filter((k) => !(k in want) && k !== 'modified' && k !== 'epoch')
        expect(extra).toEqual([])
        expect(i.changes).not.toHaveProperty('payout_status')
      }
    })

    it('a pay_validator event gives an EPOCH item and a VALIDATOR item, each with empty changes, in that order', () => {
      const byEvent = new Map<string, any[]>()
      for (const i of items) {
        if (i.event?.module !== 'ds' || i.event.type !== 'pay_validator') continue
        const k = `${i.height}|${i.attributes.epoch}|${i.attributes.validator}`
        byEvent.set(k, [...(byEvent.get(k) ?? []), i])
      }
      expect(byEvent.size).toBe(fx.m.pays.length)
      for (const pair of byEvent.values()) {
        expect(pair.map((i) => i.entity_type)).toEqual(['EPOCH', 'VALIDATOR'])
        expect(pair[0].entity_key).toBe(pair[0].attributes.epoch)
        expect(pair[1].entity_key).toBe(String(pair[1].attributes.validator).toLowerCase())
        for (const i of pair) {
          expect(i.origin).toBe('END_BLOCK')
          expect(i.changes).toEqual({})
          expect(i.previous).toEqual({})
        }
      }
    })

    it('in an epoch close the ds items come before the td items of the same epoch', async () => {
      const all: any[] = []
      for (const p of await walkChanges(fx.api, fx.m.firstHeight, fx.m.lastHeight))
        all.push(...p.body.activity.filter((i: any) => i.entity_type === 'EPOCH'))
      for (const e of fx.m.epochs) {
        const td = all.find(
          (i) => i.event?.module === 'td' && i.event.type === 'close_epoch' && i.entity_key === e.epoch
        )
        if (!td || !e.ds) continue
        for (const d of all.filter((i) => i.event?.module === 'ds' && i.entity_key === e.epoch))
          expect(BigInt(d.id) < BigInt(td.id)).toBe(true)
      }
    })

    it('a genesis item of a restart comes before every event of its block', () => {
      for (const c of fx.m.segStarts) {
        const block = items.filter((i) => i.height === String(c))
        const firstEvent = block.findIndex((i) => i.origin !== 'GENESIS')
        if (firstEvent >= 0) expect(block.slice(firstEvent).every((i) => i.origin !== 'GENESIS')).toBe(true)
      }
    })

    it('At-Block-Height cuts the items: the changes of a block are the model items of that block', async () => {
      for (const h of uniq(model().map((m) => m.height)).slice(0, 30)) {
        const body = expectOk(await get(fx.api, '/v5/indexer/changes?limit=1024', at(h)))
        const got = body.activity.filter(isApi).map(apiKey).sort()
        expect(got).toEqual(
          model()
            .filter((m) => m.height === h)
            .map(modelKey)
            .sort()
        )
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

    it('vs_ids of a digest item is its entry, of an exchange record item the payer, issuer, verifier and vua issuer entries', () => {
      for (const [e, m] of forModel(feed)) {
        if (!m) continue
        if (m.type === 'DIGEST') {
          expect(numSort(e.vs_ids)).toEqual([fx.m.digests[m.row as number].vs])
        } else if (m.type === 'EXCHANGE_RECORD') {
          const r = fx.m.recs[m.row as number]
          const want = uniq(
            [r.payerVs, r.issuerEntry, r.verifierEntry, r.vuaEntry].filter((x): x is string => x !== null)
          )
          expect({ id: e.id, v: numSort(e.vs_ids) }).toEqual({ id: e.id, v: numSort(want) })
        } else {
          expect(e.vs_ids).toEqual([])
        }
      }
    })

    it('corporation_ids holds the owners of the entries and the corporation of the message', () => {
      for (const [e, m] of forModel(feed)) {
        if (!m || m.type === 'EPOCH' || m.type === 'VALIDATOR') continue
        const owners = e.vs_ids.map((v: string) => owner(v)).filter((c: string | undefined): c is string => !!c)
        const want = numSort(uniq([...owners, ...(e.corporation_id ? [e.corporation_id] : [])]))
        expect({ id: e.id, c: numSort(e.corporation_ids) }).toEqual({ id: e.id, c: want })
      }
    })

    it('an epoch or validator item belongs to the network: network true, no entry, no account', () => {
      for (const e of feed.filter((x) => x.entity_type === 'EPOCH' || x.entity_type === 'VALIDATOR')) {
        expect(e.network).toBe(true)
        expect(e.vs_ids).toEqual([])
        expect(e.accounts).toEqual([])
        expect(e.exchange_id).toBeNull()
      }
    })

    it('a digest or record item is not a network item', () => {
      for (const e of feed.filter((x) => x.entity_type === 'DIGEST' || x.entity_type === 'EXCHANGE_RECORD'))
        expect(e.network).toBe(false)
    })

    it('accounts: the signer of the transaction, lower case, once; none for an end-block or genesis item', () => {
      for (const e of feed) {
        const signer = e.signer ? [String(e.signer).toLowerCase()] : []
        expect({ id: e.id, a: e.accounts }).toEqual({ id: e.id, a: uniq(signer) })
      }
    })

    it('exchange_id: the record items, a digest created by the issuance and a trailing expire_digest carry the id of their record, any other item null', () => {
      const byMsg = new Map<string, (typeof fx.m.recs)[number][]>()
      for (const r of fx.m.recs) {
        const k = `${r.txHash}|${r.msgIndex}`
        byMsg.set(k, [...(byMsg.get(k) ?? []), r])
      }
      for (const [e, m] of forModel(feed)) {
        if (!m) continue
        const rs = byMsg.get(`${e.tx_hash}|${e.msg_index}`) ?? []
        const exchange =
          m.type === 'EXCHANGE_RECORD' ||
          (m.type === 'DIGEST' &&
            m.kind !== 'revoke' &&
            m.kind !== 'seed' &&
            rs.length > 0 &&
            m.event !== 'store_digest')
        if (!exchange) {
          expect({ id: e.id, x: e.exchange_id }).toEqual({ id: e.id, x: null })
          continue
        }
        const wanted = uniq(rs.map((r) => r.exchange_id?.toLowerCase() ?? null))
        const got = e.exchange_id === null ? null : String(e.exchange_id).toLowerCase()
        expect({ id: e.id, ok: wanted.includes(got) }).toEqual({ id: e.id, ok: true })
        if (m.type === 'EXCHANGE_RECORD') {
          const r = fx.m.recs[m.row as number]
          expect(got).toBe(r.exchange_id?.toLowerCase() ?? null)
        }
      }
    })

    it('every event of an exchange batch carries the id of its record, whatever its entity', async () => {
      const all = await allEvents(fx.api)
      const byMsg = new Map<string, Set<string | null>>()
      for (const r of fx.m.recs) {
        const k = `${r.txHash}|${r.msgIndex}`
        byMsg.set(k, (byMsg.get(k) ?? new Set()).add(r.exchange_id?.toLowerCase() ?? null))
      }
      for (const e of all) {
        const ids = e.tx_hash === null ? undefined : byMsg.get(`${e.tx_hash}|${e.msg_index}`)
        const closing = ['credential_issuance', 'credential_presentation'].includes(e.event?.type)
        const batchType = closing || e.event?.type === 'mint_trust_units' || e.event?.type === 'expire_digest'
        if (e.exchange_id !== null) {
          expect({ id: e.id, ok: ids?.has(String(e.exchange_id).toLowerCase()) === true }).toEqual({
            id: e.id,
            ok: true,
          })
        } else if (ids && batchType && !ids.has(null)) {
          expect({ id: e.id, missing: true }).toEqual({ id: e.id, missing: false })
        }
      }
    })

    const run = (f: Filter) => allEvents(fx.api, queryOf(f))
    const idsOfEvents = (xs: any[]) => xs.map((e) => e.id)

    it('exchange_ids= an id keeps the events of that exchange, in any letter case; an unknown id keeps none', async () => {
      const all = await allEvents(fx.api)
      const xs = uniq(all.map((e) => e.exchange_id).filter((x): x is string => x !== null))
      for (const x of xs.slice(0, 6)) {
        for (const form of [x, x.toUpperCase()]) {
          const got = await run({ exchange_ids: [form] })
          expect(idsOfEvents(got)).toEqual(idsOfEvents(select(all, { exchange_ids: [form] })))
          expect(got.length).toBeGreaterThan(0)
        }
      }
      expect(await run({ exchange_ids: ['00000000-0000-4000-8000-000000000000'] })).toEqual([])
    })

    it('exchange_ids= several ids is the union, and it combines by OR with vs_ids', async () => {
      const all = await allEvents(fx.api)
      const xs = uniq(all.map((e) => e.exchange_id).filter((x): x is string => x !== null)).slice(0, 3)
      if (xs.length < 2) return
      expect(idsOfEvents(await run({ exchange_ids: xs }))).toEqual(idsOfEvents(select(all, { exchange_ids: xs })))
      const vs = uniq(feed.flatMap((e) => e.vs_ids))[0]
      if (vs)
        expect(idsOfEvents(await run({ exchange_ids: xs, vs_ids: [vs] }))).toEqual(
          idsOfEvents(select(all, { exchange_ids: xs, vs_ids: [vs] }))
        )
    })

    it('vs_ids= an entry keeps the events linked to it', async () => {
      const all = await allEvents(fx.api)
      for (const v of uniq(feed.flatMap((e) => e.vs_ids)).slice(0, 8)) {
        const got = await run({ vs_ids: [v] })
        expect(idsOfEvents(got)).toEqual(idsOfEvents(select(all, { vs_ids: [v] })))
        expect(idsOfEvents(got.filter(isApi))).toEqual(idsOfEvents(feed.filter((e) => e.vs_ids.includes(v))))
      }
    })

    it('corporation_id keeps the events linked to an entry of the corporation or acted by it', async () => {
      const all = await allEvents(fx.api)
      for (const c of uniq(feed.flatMap((e) => e.corporation_ids)).slice(0, 8)) {
        const got = await run({ corporation_id: c })
        expect(idsOfEvents(got)).toEqual(idsOfEvents(select(all, { corporation_id: c })))
        expect(idsOfEvents(got.filter(isApi))).toEqual(idsOfEvents(feed.filter((e) => e.corporation_ids.includes(c))))
      }
    })

    it('network=true adds the epoch and validator items and no digest or record item', async () => {
      const got = (await run({ network: true })).filter(isApi)
      expect(idsOfEvents(got)).toEqual(idsOfEvents(feed.filter((e) => e.network === true)))
      expect(got.every((e) => e.entity_type === 'EPOCH' || e.entity_type === 'VALIDATOR')).toBe(true)
      expect(got.length).toBe(model().filter((m) => m.type === 'EPOCH' || m.type === 'VALIDATOR').length)
    })

    it('accounts= a signer keeps its events', async () => {
      const all = await allEvents(fx.api)
      for (const a of uniq(feed.flatMap((e) => e.accounts)).slice(0, 5)) {
        const got = await run({ accounts: [a] })
        expect(idsOfEvents(got)).toEqual(idsOfEvents(select(all, { accounts: [a] })))
      }
    })

    it('At-Block-Height cuts the feed', async () => {
      const hs = uniq(feed.map((e) => Number(e.height)))
      for (const h of [hs[0], hs[Math.floor(hs.length / 2)], hs[hs.length - 1]].filter((x) => x !== undefined)) {
        const got = (await allEvents(fx.api, '', at(h))).filter(isApi)
        expect(idsOfEvents(got)).toEqual(idsOfEvents(feed.filter((e) => Number(e.height) <= h)))
      }
    })

    it('exchange_ids= with a malformed id is a 400 or an empty list, never a 500', async () => {
      const res = await get(fx.api, `/v5/indexer/events?exchange_ids=${enc('not a uuid')}`)
      expect([200, 400]).toContain(res.status)
    })
  })

  describe('QRY-7 entity history', () => {
    const H = '/v5/indexer/history'
    const hist = (type: string, key: string, extra = '', h?: number) =>
      get(
        fx.api,
        `${H}?entity_type=${type}&entity_key=${enc(key)}${extra ? `&${extra}` : ''}`,
        h === undefined ? {} : at(h)
      )
    const pagesOf = (xs: any[]): string[] => xs.map((i) => i.id)

    it('DIGEST: one timeline per digest across its rows, newest first, with the percent-encoded key', async () => {
      const keys = uniq(
        model()
          .filter((m) => m.type === 'DIGEST')
          .map((m) => m.key)
      )
      for (const key of keys) {
        const body = expectOk(await hist('DIGEST', key))
        expect(Object.keys(body).sort()).toEqual(['activity', 'block_height', 'entity_key', 'entity_type'])
        expect([body.entity_type, body.entity_key]).toEqual(['DIGEST', key])
        const want = model()
          .filter((m) => m.type === 'DIGEST' && m.key === key)
          .map(modelKey)
          .reverse()
        expect(body.activity.map(apiKey)).toEqual(want)
        for (const i of body.activity) checkItem(i, recs)
      }
    })

    it('DIGEST: At-Block-Height ends the timeline at that block, 404 before the first item', async () => {
      for (const key of uniq(
        model()
          .filter((m) => m.type === 'DIGEST')
          .map((m) => m.key)
      ).slice(0, 12)) {
        const mine = model().filter((m) => m.type === 'DIGEST' && m.key === key)
        for (const m of mine.slice(0, 6)) {
          const want = mine
            .filter((x) => x.height <= m.height)
            .map(modelKey)
            .reverse()
          expect(expectOk(await hist('DIGEST', key, '', m.height)).activity.map(apiKey)).toEqual(want)
        }
        if (mine[0].height - 1 >= fx.m.firstHeight)
          expectProblem(await hist('DIGEST', key, '', mine[0].height - 1), 404)
      }
    })

    it('DIGEST: limit, sort, min_id and max_id walk the timeline on the item id', async () => {
      const key = uniq(
        model()
          .filter((m) => m.type === 'DIGEST')
          .map((m) => m.key)
      ).find((k) => model().filter((m) => m.type === 'DIGEST' && m.key === k).length >= 2)
      if (!key) return
      const full = expectOk(await hist('DIGEST', key, 'limit=1024')).activity
      const asc = expectOk(await hist('DIGEST', key, 'limit=1024&sort=id')).activity
      expect(pagesOf(asc)).toEqual(pagesOf(full).reverse())
      expect(expectOk(await hist('DIGEST', key, 'limit=1')).activity).toHaveLength(1)
      expect(pagesOf(expectOk(await hist('DIGEST', key, `limit=1024&max_id=${full[0].id}`)).activity)).toEqual(
        pagesOf(full).slice(1)
      )
      expect(pagesOf(expectOk(await hist('DIGEST', key, `limit=1024&min_id=${full[0].id}`)).activity)).toEqual([
        full[0].id,
      ])
    })

    it('EXCHANGE_RECORD: the timeline of a row is its creation item', async () => {
      for (const r of fx.m.recs.slice(0, 40)) {
        const id = ids.rec.get(r.seq) as string
        const body = expectOk(await hist('EXCHANGE_RECORD', id))
        expect(body.activity.map(apiKey)).toEqual(
          model()
            .filter((m) => m.type === 'EXCHANGE_RECORD' && m.row === r.seq)
            .map(modelKey)
        )
        expectProblem(await hist('EXCHANGE_RECORD', id, '', r.height - 1), 404)
      }
    })

    it('EPOCH: the ds items of an epoch are in its timeline with the td items, newest first', async () => {
      for (const key of uniq(
        model()
          .filter((m) => m.type === 'EPOCH')
          .map((m) => m.key)
      ).slice(0, 25)) {
        const body = expectOk(await hist('EPOCH', key, 'limit=1024'))
        const got = body.activity.filter((i: any) => i.event?.module === 'ds').map(apiKey)
        expect(got).toEqual(
          model()
            .filter((m) => m.type === 'EPOCH' && m.key === key)
            .map(modelKey)
            .reverse()
        )
        for (const i of body.activity) expect(i.entity_key).toBe(key)
      }
    })

    it('VALIDATOR: the timeline of an account is its pay_validator items, the key in any letter case', async () => {
      for (const key of uniq(
        model()
          .filter((m) => m.type === 'VALIDATOR')
          .map((m) => m.key)
      ).slice(0, 8)) {
        const want = model()
          .filter((m) => m.type === 'VALIDATOR' && m.key === key)
          .map(modelKey)
          .reverse()
        for (const form of [key, key.toUpperCase()]) {
          const body = expectOk(await hist('VALIDATOR', form, 'limit=1024'))
          expect(body.activity.filter(isApi).map(apiKey)).toEqual(want)
        }
      }
    })

    it.each(['DIGEST', 'EXCHANGE_RECORD', 'EPOCH', 'VALIDATOR'])('%s: a key with no item is 404', async (type) => {
      const key = {
        DIGEST: Buffer.alloc(48, 7).toString('base64'),
        EXCHANGE_RECORD: '999999',
        EPOCH: '999999',
        VALIDATOR: 'verana1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq',
      }[type] as string
      const res = await hist(type, key)
      expect([404, 400]).toContain(res.status)
    })
  })
})
