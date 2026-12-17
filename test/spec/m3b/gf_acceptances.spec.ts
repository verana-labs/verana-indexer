// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-GF-QRY-4 List Acceptances (L2211-2257): kinds ECOSYSTEM and NETWORK as current state and as history,
// pagination on id, parameter rules; `pending` of NETWORK is served (L2250), that of ECOSYSTEM waits for M5a1,
// `kind=CORPORATION` is served with the delegation methods
import { makeAccount, RE } from '../m1b/_expect'
import { expectOk, expectProblem } from '../m1b/_http'
import { alive, blockItems, close, type Fx, getAt, interesting, open, pages, shape, spread } from './_fixture'
import type { HistRow } from './_model'
import { DATASETS, parseNs } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(300_000)

const P = '/v5/governance-framework/acceptances'
const DELEGATE = makeAccount(7)
const stripId = (rows: any[]) => rows.map(({ id: _id, ...rest }) => rest)

describe.each(DATASETS)('GF-QRY-4 $name', (ds) => {
  const w = worldOf(ds)
  const last = w.stateAt(w.lastHeight)
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'gfaccs')
    await alive(fx, `${P}?kind=NETWORK`)
  }, 600_000)
  afterAll(() => close(fx))

  const rows = async (q: string, h?: number): Promise<any[]> =>
    expectOk(await getAt(fx, `${P}?${q}&limit=1024`, h)).acceptances
  const filterEco = (list: any[], f: { ecosystem_id?: string; corporation_id?: string; version?: number }) =>
    list.filter(
      (r) =>
        (f.ecosystem_id === undefined || r.ecosystem_id === f.ecosystem_id) &&
        (f.corporation_id === undefined || r.corporation_id === f.corporation_id) &&
        (f.version === undefined || r.version === f.version)
    )

  // The expected history rows of a kind at a block, with the activity id found in the block feed
  async function history(
    kind: 'ECOSYSTEM' | 'NETWORK',
    h: number,
    f: { ecosystem_id?: string; corporation_id?: string; version?: number } = {}
  ) {
    const src: HistRow[] = kind === 'ECOSYSTEM' ? w.ecoHist : w.netHist
    const out: any[] = []
    for (const r of src.filter((x) => x.height <= h)) {
      if (f.ecosystem_id !== undefined && r.ecosystem_id !== f.ecosystem_id) continue
      if (f.corporation_id !== undefined && r.corporation_id !== f.corporation_id) continue
      if (f.version !== undefined && r.version !== f.version) continue
      const items = await blockItems(fx, r.height)
      const type = kind === 'ECOSYSTEM' ? 'ECOSYSTEM_ACCEPTANCE' : 'CORPORATION'
      const key = kind === 'ECOSYSTEM' ? `${r.ecosystem_id}/${r.corporation_id}` : r.corporation_id
      const item = items.find(
        (i) =>
          i.entity_type === type &&
          i.entity_key === key &&
          (r.origin === 'GENESIS' ? i.origin === 'GENESIS' : i.event?.type === r.event && i.tx_hash === r.tx_hash)
      )
      out.push({
        id: item?.id,
        kind,
        ecosystem_id: kind === 'ECOSYSTEM' ? r.ecosystem_id : null,
        corporation_id: r.corporation_id,
        delegate: null,
        version: r.version,
        accepted: r.accepted,
        version_in_force: null,
        current: null,
        in_grace: null,
        height: String(r.height),
        tx_hash: r.tx_hash,
        activity_id: item?.id,
      })
    }
    return out.sort((a, b) => (BigInt(a.id ?? 0) < BigInt(b.id ?? 0) ? 1 : -1))
  }

  describe('L2231-2241 the Acceptance row', () => {
    it.each([
      'ECOSYSTEM',
      'NETWORK',
    ])('kind=%s: rows have exactly the registry fields of Acceptance, in the response envelope', async (kind) => {
      const eco = w.ecoRows(w.lastHeight)[0]?.ecosystem_id ?? Object.keys(last.ecos)[0]
      const q = kind === 'ECOSYSTEM' ? `kind=ECOSYSTEM&ecosystem_id=${eco}` : 'kind=NETWORK'
      const body = expectOk(await getAt(fx, `${P}?${q}`))
      expect(Object.keys(body).sort()).toEqual(['acceptances', 'block_height'])
      expect(body.block_height).toBe(String(w.lastHeight))
      // a dataset with no ecosystem acceptance answers an empty list
      if (kind === 'ECOSYSTEM' && w.ecoRows(w.lastHeight).length === 0) expect(body.acceptances).toEqual([])
      else expect(body.acceptances.length).toBeGreaterThan(0)
      for (const r of body.acceptances) {
        shape('Acceptance', r)
        expect(r.kind).toBe(kind)
      }
    })

    it('history rows are Acceptance objects too, with height, tx_hash and activity_id set', async () => {
      for (const kind of ['ECOSYSTEM', 'NETWORK']) {
        const got = await rows(
          `kind=${kind}&history=true${kind === 'ECOSYSTEM' ? `&ecosystem_id=${Object.keys(last.ecos)[0]}` : ''}`
        )
        for (const r of got) {
          shape('Acceptance', r)
          expect(r.height).toMatch(RE.id)
          expect(r.activity_id).toMatch(RE.id)
          expect(r.id).toBe(r.activity_id)
        }
      }
    })
  })

  describe('L2243 ECOSYSTEM current state: the live EcosystemAcceptance entries', () => {
    it('ecosystem_id, corporation_id and both filter the rows; every row carries the derived fields of GF-QRY-3', async () => {
      const h = w.lastHeight
      const all = w.ecoRows(h)
      const want = (f: any) =>
        filterEco(all, f)
          .map(({ rank: _r, ...r }) => r)
          .reverse()
      const ecoIds = [...new Set(all.map((r) => r.ecosystem_id))]
      const corpIds = [...new Set(all.map((r) => r.corporation_id))]
      for (const e of ecoIds)
        expect(stripId(await rows(`kind=ECOSYSTEM&ecosystem_id=${e}`))).toEqual(want({ ecosystem_id: e }))
      for (const c of corpIds)
        expect(stripId(await rows(`kind=ECOSYSTEM&corporation_id=${c}`))).toEqual(want({ corporation_id: c }))
      for (const r of all.slice(0, 20)) {
        expect(
          stripId(await rows(`kind=ECOSYSTEM&ecosystem_id=${r.ecosystem_id}&corporation_id=${r.corporation_id}`))
        ).toEqual(want({ ecosystem_id: r.ecosystem_id, corporation_id: r.corporation_id }))
      }
    })

    it('version keeps the rows of that accepted version', async () => {
      const all = w.ecoRows(w.lastHeight)
      for (const v of [...new Set(all.map((r) => r.version)), 99]) {
        for (const e of [...new Set(all.map((r) => r.ecosystem_id))].slice(0, 6)) {
          expect(stripId(await rows(`kind=ECOSYSTEM&ecosystem_id=${e}&version=${v}`))).toEqual(
            filterEco(all, { ecosystem_id: e, version: v })
              .map(({ rank: _r, ...r }) => r)
              .reverse()
          )
        }
      }
    })

    it('L2231 id is the row id: unique, decimal, increasing with the creation of the row, kept by a re-acceptance (A4)', async () => {
      const seen = new Map<string, string>()
      for (const h of spread(interesting(w), 10)) {
        const all = w.ecoRows(h)
        if (all.length === 0) continue
        const ecoIds = [...new Set(all.map((r) => r.ecosystem_id))]
        const got: any[] = []
        for (const e of ecoIds) got.push(...(await rows(`kind=ECOSYSTEM&ecosystem_id=${e}`, h)))
        for (const r of got) {
          expect(r.id).toMatch(RE.id)
          const pair = `${r.ecosystem_id}/${r.corporation_id}`
          expect({ pair, id: seen.get(pair) ?? r.id }).toEqual({ pair, id: r.id })
          seen.set(pair, r.id)
        }
        const byRank = [...all].sort((a, b) => a.rank - b.rank).map((r) => `${r.ecosystem_id}/${r.corporation_id}`)
        const byId = [...got]
          .sort((a, b) => (BigInt(a.id) < BigInt(b.id) ? -1 : 1))
          .map((r) => `${r.ecosystem_id}/${r.corporation_id}`)
        expect(byId).toEqual(byRank)
      }
    })

    it.each(
      spread(interesting(w), 12).map((h) => [h])
    )('block %i: the rows of every ecosystem equal the model (accepted, version_in_force, current, in_grace)', async (h) => {
      const all = w.ecoRows(h)
      for (const e of Object.keys(w.stateAt(h).ecos).filter((x) => w.ecoExists(x, h))) {
        expect(stripId(await rows(`kind=ECOSYSTEM&ecosystem_id=${e}`, h))).toEqual(
          filterEco(all, { ecosystem_id: e })
            .map(({ rank: _r, ...r }) => r)
            .reverse()
        )
      }
    })

    it('an ecosystem without acceptance answers an empty list, not 404 (a list names no entity it requires)', async () => {
      const none = Object.keys(last.ecos).find((e) => !w.ecoRows(w.lastHeight).some((r) => r.ecosystem_id === e))
      if (none) expect(await rows(`kind=ECOSYSTEM&ecosystem_id=${none}`)).toEqual([])
      expect(await rows('kind=ECOSYSTEM&ecosystem_id=999999')).toEqual([])
      expect(await rows('kind=ECOSYSTEM&corporation_id=999999')).toEqual([])
    })
  })

  describe('L2243 NETWORK current state: one row per corporation', () => {
    it('every corporation has a row with its accepted NGF version and the NGF in force', async () => {
      const got = await rows('kind=NETWORK')
      expect(stripId(got)).toEqual(
        w
          .netRows(w.lastHeight)
          .map(({ id: _i, ...r }) => r)
          .reverse()
      )
      expect(got.map((r) => r.id)).toEqual(
        w
          .netRows(w.lastHeight)
          .map((r) => r.id)
          .reverse()
      )
      for (const r of got) {
        expect([r.kind, r.ecosystem_id, r.delegate]).toEqual(['NETWORK', null, null])
        expect(r.id).toBe(r.corporation_id)
      }
    })

    it('corporation_id and version filter the rows; an unknown corporation is an empty list', async () => {
      const all = w.netRows(w.lastHeight)
      for (const r of all.slice(0, 8)) {
        expect(stripId(await rows(`kind=NETWORK&corporation_id=${r.corporation_id}`))).toEqual(
          [{ ...r, id: undefined }].map(({ id: _i, ...x }) => x)
        )
      }
      const versions = [...new Set(all.map((r) => r.version))]
      for (const v of [...versions, 99]) {
        expect(stripId(await rows(`kind=NETWORK&version=${v}`))).toEqual(
          all
            .filter((r) => r.version === v)
            .map(({ id: _i, ...x }) => x)
            .reverse()
        )
      }
      expect(await rows('kind=NETWORK&corporation_id=999999')).toEqual([])
    })

    it.each(
      spread(interesting(w), 12).map((h) => [h])
    )('block %i: the rows equal the model (the corporations that exist then)', async (h) => {
      expect(stripId(await rows('kind=NETWORK', h))).toEqual(
        w
          .netRows(h)
          .map(({ id: _i, ...r }) => r)
          .reverse()
      )
    })

    it('L2240 current is version = the NGF version in force; in_grace needs a deadline in the future of the block (no accepted version needed)', async () => {
      const s = w.stateAt(w.lastHeight)
      for (const r of await rows('kind=NETWORK')) {
        expect(r.current).toBe(r.version === r.version_in_force)
        expect(r.in_grace).toBe(!r.current && s.ngfDeadline !== null && w.ns(w.lastHeight) < parseNs(s.ngfDeadline))
      }
    })

    it.each(
      spread(interesting(w), 12).map((h) => [h])
    )('L2250 block %i: pending=true lists the corporations whose accepted version is not the NGF in force, as ngf_pending=true; pending=false is the current state', async (h) => {
      const all = w
        .netRows(h)
        .map(({ id: _i, ...r }) => r)
        .reverse()
      const pending = all.filter((r) => !r.current)
      const got = await rows('kind=NETWORK&pending=true', h)
      expect(stripId(got)).toEqual(pending)
      for (const r of got) {
        expect(r.id).toBe(r.corporation_id)
        expect(r.current).toBe(false)
      }
      expect(stripId(await rows('kind=NETWORK&pending=false', h))).toEqual(all)
      const listed = await pages(fx.api, '/v5/corporation/list', 'corporations', 'ngf_pending=true', {
        'At-Block-Height': String(h),
      })
      expect(got.map((r) => r.corporation_id).sort()).toEqual(listed.map((c) => c.id).sort())
    })

    it('L2250 pending=true keeps the filters of the current state and the pagination', async () => {
      const pending = w.netRows(w.lastHeight).filter((r) => !r.current)
      for (const r of pending.slice(0, 5))
        expect(stripId(await rows(`kind=NETWORK&pending=true&corporation_id=${r.corporation_id}`))).toEqual(
          [r].map(({ id: _i, ...x }) => x)
        )
      const ids = pending.map((r: any) => r.id).reverse()
      const page = expectOk(await getAt(fx, `${P}?kind=NETWORK&pending=true&limit=2`)).acceptances
      expect(page.map((r: any) => r.id)).toEqual(ids.slice(0, 2))
    })

    it('the corporations created by an event carry accepted = the now of create_corporation, the genesis ones null (A9)', async () => {
      const got = await rows('kind=NETWORK')
      for (const r of got) {
        const c = last.corps[r.corporation_id]
        expect(r.accepted).toBe(c.accepted)
      }
    })
  })

  describe('L2243-2247 history: one row per acceptance event', () => {
    for (const kind of ['ECOSYSTEM', 'NETWORK'] as const) {
      it(`kind=${kind} history equals the events of the recordings, with the activity id of the item`, async () => {
        const eco = w.ecoHist[0]?.ecosystem_id ?? Object.keys(last.ecos)[0]
        const extra = kind === 'ECOSYSTEM' ? `&ecosystem_id=${eco}` : ''
        const f = kind === 'ECOSYSTEM' ? { ecosystem_id: eco } : {}
        const want = await history(kind, w.lastHeight, f)
        // a dataset with no ecosystem acceptance answers an empty history
        if (kind === 'ECOSYSTEM' && w.ecoHist.length === 0) expect(want).toEqual([])
        else expect(want.length).toBeGreaterThan(0)
        for (const r of want) expect(r.id).toMatch(RE.id)
        expect(await rows(`kind=${kind}&history=true${extra}`)).toEqual(want)
      })
    }

    it('ECOSYSTEM history of every ecosystem and corporation at the last block', async () => {
      const ecos = [...new Set(w.ecoHist.map((r) => r.ecosystem_id as string))]
      for (const e of ecos)
        expect(await rows(`kind=ECOSYSTEM&history=true&ecosystem_id=${e}`)).toEqual(
          await history('ECOSYSTEM', w.lastHeight, { ecosystem_id: e })
        )
      const corps = [...new Set(w.ecoHist.map((r) => r.corporation_id))]
      for (const c of corps)
        expect(await rows(`kind=ECOSYSTEM&history=true&corporation_id=${c}`)).toEqual(
          await history('ECOSYSTEM', w.lastHeight, { corporation_id: c })
        )
    })

    it('ECOSYSTEM history keeps every acceptance of a corporation that re-accepted: one row per event, current state keeps one', async () => {
      const grouped = new Map<string, number>()
      for (const r of w.ecoHist)
        grouped.set(
          `${r.ecosystem_id}/${r.corporation_id}`,
          (grouped.get(`${r.ecosystem_id}/${r.corporation_id}`) ?? 0) + 1
        )
      for (const [pair, n] of grouped) {
        const [e, c] = pair.split('/')
        const hist = await rows(`kind=ECOSYSTEM&history=true&ecosystem_id=${e}&corporation_id=${c}`)
        expect(hist).toHaveLength(n)
        expect(await rows(`kind=ECOSYSTEM&ecosystem_id=${e}&corporation_id=${c}`)).toHaveLength(1)
      }
    })

    it('NETWORK history of every corporation at the last block: its creation, its acceptances, its genesis row', async () => {
      for (const c of Object.keys(last.corps).slice(0, 30)) {
        expect(await rows(`kind=NETWORK&history=true&corporation_id=${c}`)).toEqual(
          await history('NETWORK', w.lastHeight, { corporation_id: c })
        )
      }
    })

    it('version filters history rows', async () => {
      for (const v of [1, 2, 99]) {
        expect(await rows(`kind=NETWORK&history=true&version=${v}`)).toEqual(
          await history('NETWORK', w.lastHeight, { version: v })
        )
        expect(
          await rows(`kind=ECOSYSTEM&history=true&corporation_id=${w.ecoHist[0]?.corporation_id ?? 1}&version=${v}`)
        ).toEqual(
          await history('ECOSYSTEM', w.lastHeight, { corporation_id: w.ecoHist[0]?.corporation_id ?? '1', version: v })
        )
      }
    })

    for (const h of spread(interesting(w), 10)) {
      it(`block ${h}: only the rows of events at or before the block`, async () => {
        expect(await rows('kind=NETWORK&history=true', h)).toEqual(await history('NETWORK', h))
        const ecos = [...new Set(w.ecoHist.filter((r) => r.height <= h).map((r) => r.ecosystem_id as string))].slice(
          0,
          6
        )
        for (const e of ecos)
          expect(await rows(`kind=ECOSYSTEM&history=true&ecosystem_id=${e}`, h)).toEqual(
            await history('ECOSYSTEM', h, { ecosystem_id: e })
          )
      })
    }

    it('L2243 the rows of an event carry the transaction of the event and the height; genesis rows have no transaction', async () => {
      for (const r of await rows('kind=NETWORK&history=true')) {
        if (r.tx_hash === null) expect(w.segStarts.map(String)).toContain(r.height)
        else expect(r.tx_hash).toMatch(RE.hash)
      }
    })
  })

  describe('L2255 pagination on id, in every mode', () => {
    // the ECOSYSTEM modes need a dataset with an ecosystem acceptance
    const ecoModes: [string, string][] =
      w.ecoHist.length === 0
        ? []
        : [
            ['ECOSYSTEM current', `kind=ECOSYSTEM&corporation_id=${w.ecoRows(w.lastHeight)[0]?.corporation_id ?? 1}`],
            ['ECOSYSTEM history', `kind=ECOSYSTEM&history=true&ecosystem_id=${w.ecoHist[0]?.ecosystem_id ?? 1}`],
          ]
    const modes: [string, string][] = [
      ...ecoModes.slice(0, 1),
      ['NETWORK current', 'kind=NETWORK'],
      ['NETWORK history', 'kind=NETWORK&history=true'],
      ...ecoModes.slice(1),
    ]

    it.each(
      modes
    )('%s: default order is id descending, sort=id and %%2Bid ascending, -id the default', async (_n, q) => {
      const dflt = await rows(q)
      expect(dflt.length).toBeGreaterThan(0)
      const ids = dflt.map((r) => BigInt(r.id))
      expect([...ids].sort((a, b) => (a < b ? 1 : -1))).toEqual(ids)
      expect(new Set(ids).size).toBe(ids.length)
      expect(await rows(`${q}&sort=-id`)).toEqual(dflt)
      expect(await rows(`${q}&sort=id`)).toEqual([...dflt].reverse())
      expect(await rows(`${q}&sort=%2Bid`)).toEqual([...dflt].reverse())
      for (const v of ['+id', 'ID', 'version', 'accepted', '', 'tu'])
        expectProblem(await getAt(fx, `${P}?${q}&sort=${v}`), 400)
    })

    it.each(modes)('%s: limit bounds the page (default 64, 1 to 1024); other values are 400', async (_n, q) => {
      const all = await rows(q)
      expect(expectOk(await getAt(fx, `${P}?${q}&limit=1`)).acceptances).toHaveLength(1)
      expect(expectOk(await getAt(fx, `${P}?${q}`)).acceptances).toHaveLength(Math.min(64, all.length))
      for (const v of ['0', '1025', '-1', 'abc', '1.5', '']) expectProblem(await getAt(fx, `${P}?${q}&limit=${v}`), 400)
    })

    it.each(
      modes
    )('%s: min_id inclusive, max_id exclusive; pages chained on max_id cover the list once', async (_n, q) => {
      const all = await rows(`${q}&sort=id`)
      if (all.length >= 2) {
        const mid = all[1].id
        expect((await rows(`${q}&sort=id&min_id=${mid}`)).map((r) => r.id)).toEqual(all.slice(1).map((r) => r.id))
        expect((await rows(`${q}&sort=id&max_id=${mid}`)).map((r) => r.id)).toEqual(all.slice(0, 1).map((r) => r.id))
        expect(await rows(`${q}&min_id=${mid}&max_id=${mid}`)).toEqual([])
      }
      expect(await rows(`${q}&min_id=99999999999999`)).toEqual([])
      const paged = await pages(fx.api, P, 'acceptances', q, {}, 3)
      expect(paged).toEqual([...all].reverse())
    })
  })

  describe('L2227-2257 parameters and errors', () => {
    const e = Object.keys(last.ecos)[0]
    const c = Object.keys(last.corps)[0]

    it('kind is required and an enum name: missing, unknown, numeric and lower-case values are 400', async () => {
      expectOk(await getAt(fx, `${P}?kind=NETWORK`))
      for (const q of ['', 'ecosystem_id=1', 'kind=', 'kind=BOGUS', 'kind=1', 'kind=network', 'kind=Ecosystem']) {
        expectProblem(await getAt(fx, q === '' ? P : `${P}?${q}`), 400)
      }
    })

    it('ECOSYSTEM needs ecosystem_id or corporation_id', async () => {
      expectProblem(await getAt(fx, `${P}?kind=ECOSYSTEM`), 400)
      expectProblem(await getAt(fx, `${P}?kind=ECOSYSTEM&history=true`), 400)
      expectProblem(await getAt(fx, `${P}?kind=ECOSYSTEM&version=1`), 400)
      expectOk(await getAt(fx, `${P}?kind=ECOSYSTEM&ecosystem_id=${e}`))
      expectOk(await getAt(fx, `${P}?kind=ECOSYSTEM&corporation_id=${c}`))
      expectOk(await getAt(fx, `${P}?kind=ECOSYSTEM&history=true&corporation_id=${c}`))
    })

    it('NETWORK needs no key', async () => {
      expectOk(await getAt(fx, `${P}?kind=NETWORK`))
      expectOk(await getAt(fx, `${P}?kind=NETWORK&history=true`))
    })

    it.each([
      'kind=NETWORK&corporation_id=abc',
      'kind=NETWORK&corporation_id=-1',
      'kind=NETWORK&corporation_id=',
      `kind=ECOSYSTEM&ecosystem_id=abc`,
      `kind=ECOSYSTEM&ecosystem_id=18446744073709551616`,
      'kind=NETWORK&version=abc',
      'kind=NETWORK&version=1.5',
      'kind=NETWORK&version=-1',
      'kind=NETWORK&version=',
      'kind=NETWORK&history=yes',
      'kind=NETWORK&history=1',
      'kind=NETWORK&history=',
      'kind=NETWORK&bogus=1',
      'kind=NETWORK&cursor=abc',
      'kind=NETWORK&min_id=abc',
      'kind=NETWORK&max_id=-1',
    ])('400 for %s', async (q) => {
      expectOk(await getAt(fx, `${P}?kind=NETWORK`))
      expectProblem(await getAt(fx, `${P}?${q}`), 400)
    })

    it('A9a parameters that do not belong to the kind are accepted and ignored: delegate with ECOSYSTEM or NETWORK, ecosystem_id with NETWORK', async () => {
      const plain = await rows('kind=NETWORK')
      expect(await rows(`kind=NETWORK&delegate=${DELEGATE}`)).toEqual(plain)
      expect(await rows(`kind=NETWORK&ecosystem_id=${e}`)).toEqual(plain)
      expect(await rows(`kind=ECOSYSTEM&ecosystem_id=${e}&delegate=${DELEGATE}`)).toEqual(
        await rows(`kind=ECOSYSTEM&ecosystem_id=${e}`)
      )
    })

    it('A9d pending of ECOSYSTEM belongs to a later milestone: every use of the parameter is 400 "not available in this version"', async () => {
      for (const q of [
        `kind=ECOSYSTEM&ecosystem_id=${e}&pending=true`,
        `kind=ECOSYSTEM&ecosystem_id=${e}&pending=false`,
      ]) {
        const res = await getAt(fx, `${P}?${q}`)
        expectProblem(res, 400)
        expect(res.json.detail).toMatch(/not available/i)
      }
    })

    it('L2223 pending with history or version is 400', async () => {
      for (const q of [
        'kind=NETWORK&pending=true&history=true',
        'kind=NETWORK&pending=true&version=1',
        `kind=ECOSYSTEM&ecosystem_id=${e}&pending=true&history=true`,
      ]) {
        expectProblem(await getAt(fx, `${P}?${q}`), 400)
      }
    })

    it('A9e kind=CORPORATION is served from its delegate authorizations: it needs corporation_id or delegate, else 400', async () => {
      for (const q of [`kind=CORPORATION&corporation_id=${c}`, `kind=CORPORATION&delegate=${DELEGATE}`]) {
        expectOk(await getAt(fx, `${P}?${q}`))
      }
      expectProblem(await getAt(fx, `${P}?kind=CORPORATION`), 400)
    })

    it('At-Block-Height outside the indexed range is 400', async () => {
      expectProblem(await getAt(fx, `${P}?kind=NETWORK`, w.lastHeight + 1), 400)
      expectProblem(await getAt(fx, `${P}?kind=NETWORK`, w.firstHeight - 1), 400)
    })

    it('block_height echoes the pinned block on every mode', async () => {
      const h = w.firstHeight
      for (const q of [
        'kind=NETWORK',
        'kind=NETWORK&history=true',
        `kind=ECOSYSTEM&ecosystem_id=${e}`,
        `kind=ECOSYSTEM&ecosystem_id=${e}&history=true`,
      ]) {
        expect(expectOk(await getAt(fx, `${P}?${q}`, h)).block_height).toBe(String(h))
      }
    })
  })
})
