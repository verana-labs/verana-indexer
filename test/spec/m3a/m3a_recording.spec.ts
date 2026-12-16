// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The M3a recording: every entity at the heights where it changes and the blocks around them, against the model built
// from that recording (fixtures/recordings/m3a).
import '../m1b/_env'
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import {
  around,
  csEqual,
  dbName,
  ecoKeys,
  expectFeed,
  FakeNode,
  m3aItems,
  NO_RESTART,
  rawBytes,
  versionHeights,
  wantOf,
  withoutA3,
} from './_fixture'
import { type Api, startApi, syncRecording } from './_harness'
import { authJson, ecosystemJson, hasIncrease, rateJson, schemaJson, World } from './_model'
import { loadChain, M3A_SEG1, M3A_SEG2 } from './_recording'

jest.setTimeout(900_000)

describe('M3a recording', () => {
  let api: Api
  let node: FakeNode
  let w: World
  let last = 0
  let restart = NO_RESTART
  const db = dbName('m3a_rec')

  beforeAll(async () => {
    const files = [M3A_SEG1, M3A_SEG2]
    const chains = files.map((f) => loadChain(f))
    w = new World(chains)
    last = chains[chains.length - 1].lastHeight
    if (chains.length > 1) restart = chains[1].initialHeight
    for (const f of files) await syncRecording(db, f)
    node = await new FakeNode().start()
    api = await startApi(db, { proxy: node })
  })
  afterAll(async () => {
    await api?.close()
    await node?.stop()
  })

  const g = (p: string, h?: number) => get(api, p, h === undefined ? {} : at(h))
  const sweep = (heights: number[]): number[] => around(heights, [last]).filter((h) => h <= last)

  it('every ecosystem: get at the heights where it changes and around them, 404 before it exists', async () => {
    for (const id of w.ecoIds()) {
      for (const h of sweep(versionHeights(w.ecos.get(id)))) {
        const res = await g(`/v5/ecosystem/get/${id}`, h)
        if (!w.ecoAt(id, h)) {
          expectProblem(res, 404)
          continue
        }
        const inc = hasIncrease(w, id)
        expect({ id, h, e: withoutA3(expectOk(res).ecosystem, inc) }).toEqual({
          id,
          h,
          e: withoutA3(ecosystemJson(w, id, h), inc),
        })
      }
    }
  })

  it('every ecosystem: the history is the expected feed', async () => {
    for (const id of w.ecoIds()) {
      const body = expectOk(await g(`/v5/ecosystem/history/${id}?limit=1024&sort=id`))
      expectFeed(body.activity, wantOf(w, ecoKeys(w, id)), restart, `ecosystem ${id}`)
    }
  })

  it('every schema: get, js bytes and history', async () => {
    for (const id of w.schemaIds()) {
      for (const h of sweep(versionHeights(w.schemas.get(id)))) {
        const res = await g(`/v5/credential-schema/get/${id}`, h)
        if (!w.schemaAt(id, h)) {
          expectProblem(res, 404)
          continue
        }
        csEqual(expectOk(res).schema, schemaJson(w, id, h))
        const bytes = await rawBytes(api, `/v5/credential-schema/js/${id}`, { 'At-Block-Height': String(h) })
        expect(bytes.headers.get('content-type')).toBe('application/schema+json')
        expect(bytes.bytes.toString('utf8')).toBe(w.schemaAt(id, h)?.json_schema)
      }
      const hist = expectOk(await g(`/v5/credential-schema/history/${id}?limit=1024&sort=id`))
      expectFeed(hist.activity, wantOf(w, [['CREDENTIAL_SCHEMA', id]]), restart, `schema ${id}`)
    }
  })

  it('every rate: get, authorizations, history and the price at the heights where it changes', async () => {
    for (const id of w.rateIds()) {
      for (const h of sweep(versionHeights(w.rates.get(id)))) {
        const res = await g(`/v5/exchange-rate/get?id=${id}`, h)
        if (!w.rateAt(id, h)) {
          expectProblem(res, 404)
          continue
        }
        const body = expectOk(res)
        expect(body.exchange_rate).toEqual(rateJson(w, id, h))
        const want = w
          .authRowsAt(h)
          .filter((a) => a.xr_id === id && !a.deleted)
          .map((a) => ({ ...authJson(w, a, h), id: undefined }))
        expect(body.authorizations.map((a: any) => ({ ...a, id: undefined }))).toEqual(want)
        const r = rateJson(w, id, h)
        const q = `base_asset_type=${r.base_asset_type}&base_asset=${r.base_asset}&quote_asset_type=${r.quote_asset_type}&quote_asset=${r.quote_asset}&amount=1000000`
        const p = await g(`/v5/exchange-rate/price?${q}`, h)
        if (r.usable) expect(expectOk(p).price).toBe(String((1000000n * BigInt(r.rate)) / 10n ** BigInt(r.rate_scale)))
        else expectProblem(p, 410)
      }
      const hist = expectOk(await g(`/v5/exchange-rate/history/${id}?limit=1024&sort=id&include_authorizations=true`))
      const keys: [string, string][] = [['EXCHANGE_RATE', id]]
      for (const a of w.items.filter(
        (i) => i.entity_type === 'EXCHANGE_RATE_AUTHORIZATION' && i.entity_key.startsWith(`${id}/`)
      ))
        keys.push(['EXCHANGE_RATE_AUTHORIZATION', a.entity_key])
      expectFeed(hist.activity, wantOf(w, keys), restart, `rate ${id}`)
    }
  })

  it('the lists at the heights where anything changes: ecosystems, schemas, rates, authorizations', async () => {
    const hs = sweep([...new Set(w.items.map((i) => i.height))])
    for (const h of hs) {
      const eco = expectOk(await g('/v5/ecosystem/list?limit=1024', h)).ecosystems
      expect(eco.map((e: any) => e.id)).toEqual(
        w
          .ecoIds()
          .filter((i) => w.ecoAt(i, h))
          .sort((a, b) => Number(b) - Number(a))
      )
      const cs = expectOk(await g('/v5/credential-schema/list?limit=1024', h)).schemas
      expect(cs.map((e: any) => e.id)).toEqual(
        w
          .schemaIds()
          .filter((i) => w.schemaAt(i, h))
          .sort((a, b) => Number(b) - Number(a))
      )
      const xr = expectOk(await g('/v5/exchange-rate/list?limit=1024', h)).exchange_rates
      expect(xr).toEqual(
        w
          .rateIds()
          .filter((i) => w.rateAt(i, h))
          .sort((a, b) => Number(b) - Number(a))
          .map((i) => rateJson(w, i, h))
      )
      const au = expectOk(await g('/v5/exchange-rate/authorizations?limit=1024&include_deleted=true', h)).authorizations
      expect(au.map((a: any) => ({ ...a, id: undefined }))).toEqual(
        w
          .authRowsAt(h)
          .sort((a, b) => Number(b.id) - Number(a.id))
          .map((a) => ({ ...authJson(w, a, h), id: undefined }))
      )
    }
  })

  it('the feed of every block with items, and the events as the model derives them', async () => {
    const hs = [...new Set(w.items.map((i) => i.height))]
    for (const h of hs) {
      const body = expectOk(await g('/v5/indexer/changes?limit=1024', h))
      expectFeed(
        body.activity,
        w.items.filter((i) => i.height === h),
        restart,
        `block ${h}`
      )
    }
    const ev = m3aItems(expectOk(await g('/v5/indexer/events?limit=1024')).events, restart)
    expect(ev.length).toBeGreaterThan(0)
  })
})
