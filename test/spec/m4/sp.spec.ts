// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-DE-QRY-4 Get Sponsorship and IDX-DE-QRY-5 List Sponsorships (spec L3663-3723)
import { expectLike, spJson } from './_expected'
import {
  alive,
  canon,
  close,
  eachOf,
  emptyIn,
  enc,
  expectOk,
  expectProblem,
  type Fx,
  getAt,
  itFake,
  open,
  probeHeights,
  shape,
} from './_fixture'
import { startApi } from './_harness'
import { paginationSuite } from './_listsuite'
import type { SpRow } from './_model'
import { DATASETS, parseNs, renderNs } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(300_000)

const L = '/v5/delegation/sponsorships'
const G = '/v5/delegation/sponsorship'
const mkey = (r: SpRow) => `${r.sponsor}/${r.sponsored}`
const akey = (r: any) => `${r.sponsor_corporation_id}/${r.sponsored_corporation_id}`

describe.each(DATASETS)('DE-QRY-4 and DE-QRY-5 $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'sp')
    await alive(fx, L)
  }, 600_000)
  afterAll(() => close(fx))

  const listAt = async (q: string, h?: number): Promise<any[]> =>
    expectOk(await getAt(fx, `${L}?${[q, 'limit=1024'].filter(Boolean).join('&')}`, h)).sponsorships
  const liveRows = (h: number) => w.spAt(h).filter((r) => w.liveAt(r.del, h))
  const allRows = (h: number) => w.spAt(h)
  const json = (r: SpRow, h: number, p = fx.proxy) => spJson(w, p, r, h)

  // The listed rows against the model rows, each in full. The id order is the creation order, the rows a genesis seeds
  // come first in no stated order.
  function expectList(api: any[], rows: SpRow[], h: number, p = fx.proxy): void {
    const byCreated = new Map(w.sp.map((r) => [`${mkey(r)}@${r.created}`, r]))
    const rank = (r: any) => byCreated.get(`${akey(r)}@${r.created}`)
    const a = canon(
      api,
      (r) => rank(r)?.created_height ?? Number.MAX_SAFE_INTEGER,
      (r) => rank(r)?.genesis === true,
      akey
    )
    const m = canon(
      rows,
      (r) => r.created_height,
      (r) => r.genesis,
      mkey
    )
    expect(a.map((r) => `${akey(r)}@${r.created}`)).toEqual(m.map((r) => `${mkey(r)}@${r.created}`))
    for (const [i, r] of a.entries()) expectLike(r, json(m[i], h, p), `${mkey(m[i])}@${h}`)
  }
  const sorted = (rows: any[]) => [...rows].sort((x, y) => (BigInt(x.id) < BigInt(y.id) ? -1 : 1))

  describe('L3705-3723 the list', () => {
    it('answers { sponsorships, block_height } with the response block', async () => {
      const body = expectOk(await getAt(fx, `${L}?limit=1`))
      expect(Object.keys(body).sort()).toEqual(['block_height', 'sponsorships'])
      expect(body.block_height).toBe(String(last))
      expect(expectOk(await getAt(fx, `${L}?limit=1`, w.firstHeight)).block_height).toBe(String(w.firstHeight))
    })

    it.each(
      probeHeights(w, 9).map((h) => [h])
    )('every live sponsorship at height %i has the model fields', async (h) => {
      expectList(await listAt('', h), liveRows(h), h)
    })

    it.each(
      probeHeights(w, 9).map((h) => [h])
    )('include_deleted=true adds the revoked sponsorships at height %i', async (h) => {
      expectList(await listAt('include_deleted=true', h), allRows(h), h)
    })

    it('the rows hold exactly the registry fields of the object', async () => {
      for (const r of await listAt('include_deleted=true')) shape('Sponsorship', r)
    })

    it('E1 E5 E7 times, durations and ids use their encodings; created keeps its sub-second part', async () => {
      const time = /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:]{8}(\.[0-9]{3}|\.[0-9]{6}|\.[0-9]{9})?Z$/
      for (const r of await listAt('include_deleted=true')) {
        expect(r.id).toMatch(/^[1-9][0-9]*$/)
        expect(r.sponsor_corporation_id).toMatch(/^[1-9][0-9]*$/)
        expect(r.sponsored_corporation_id).toMatch(/^[1-9][0-9]*$/)
        expect(r.created).toMatch(time)
        if (r.expiration !== null) expect(r.expiration).toMatch(time)
        if (r.period !== null) expect(r.period).toMatch(/^[0-9]+s$/)
        if (r.last_raised_height !== null) expect(r.last_raised_height).toMatch(/^[1-9][0-9]*$/)
        for (const c of [...r.spend_limit, ...r.fee_spend_limit]) expect(c.amount).toMatch(/^[1-9][0-9]*$/)
      }
    })

    it('L3693 fee_spend_limit is [] and fee_allowance_present null when covers_fees is false', async () => {
      for (const r of await listAt('include_deleted=true')) {
        if (r.covers_fees) expect(typeof r.fee_allowance_present === 'boolean' || r.deleted).toBe(true)
        else {
          expect(r.fee_spend_limit).toEqual([])
          expect(r.fee_allowance_present).toBeNull()
        }
      }
    })

    it('a pair holds at most one live sponsorship, and a re-grant after a revocation has a higher id', async () => {
      const rows = sorted(await listAt('include_deleted=true'))
      const byKey = new Map<string, any[]>()
      for (const r of rows) byKey.set(akey(r), [...(byKey.get(akey(r)) ?? []), r])
      for (const list of byKey.values()) {
        expect(list.filter((r) => !r.deleted).length).toBeLessThanOrEqual(1)
        for (let i = 1; i < list.length; i++) {
          expect(list[i - 1].deleted).toBe(true)
          expect(parseTime(list[i].created)).toBeGreaterThanOrEqual(parseTime(list[i - 1].created))
        }
      }
    })
  })

  describe('L3711-3719 filters', () => {
    const now = liveRows(last)
    const sponsors = [...new Set(w.sp.map((r) => r.sponsor))].slice(0, 4)
    const sponsoreds = [...new Set(w.sp.map((r) => r.sponsored))].slice(0, 4)

    eachOf(
      sponsors.map((s) => [s]),
      emptyIn(ds, ['m3a', 'm3b'], 'the recording holds no sponsorship')
    )('sponsor_corporation_id=%s keeps the sponsorships of that sponsor', async (s) => {
      expectList(
        await listAt(`sponsor_corporation_id=${s}`),
        now.filter((r) => r.sponsor === s),
        last
      )
      expectList(
        await listAt(`sponsor_corporation_id=${s}&include_deleted=true`),
        allRows(last).filter((r) => r.sponsor === s),
        last
      )
    })

    eachOf(
      sponsoreds.map((s) => [s]),
      emptyIn(ds, ['m3a', 'm3b'], 'the recording holds no sponsorship')
    )('sponsored_corporation_id=%s keeps the sponsorships of that corporation, elected or not', async (s) => {
      expectList(
        await listAt(`sponsored_corporation_id=${s}`),
        now.filter((r) => r.sponsored === s),
        last
      )
      expectList(
        await listAt(`sponsored_corporation_id=${s}&include_deleted=true`),
        allRows(last).filter((r) => r.sponsored === s),
        last
      )
    })

    it('active, elected and covers_fees filter on the fields', async () => {
      for (const h of probeHeights(w, 7)) {
        const rows = liveRows(h)
        for (const v of [true, false]) {
          expectList(
            await listAt(`active=${v}`, h),
            rows.filter((r) => json(r, h).active === v),
            h
          )
          expectList(
            await listAt(`elected=${v}`, h),
            rows.filter((r) => json(r, h).elected === v),
            h
          )
          expectList(
            await listAt(`covers_fees=${v}`, h),
            rows.filter((r) => (r.terms.at(h)?.covers_fees ?? false) === v),
            h
          )
        }
      }
      for (const v of [true, false]) {
        expectList(
          await listAt(`elected=${v}&include_deleted=true`),
          allRows(last).filter((r) => json(r, last).elected === v),
          last
        )
        expectList(
          await listAt(`active=${v}&include_deleted=true`),
          allRows(last).filter((r) => json(r, last).active === v),
          last
        )
      }
    })

    it('filters combine with AND, evaluated at the response block', async () => {
      for (const h of probeHeights(w, 5)) {
        const rows = liveRows(h)
        const r = rows[0]
        if (!r) continue
        expectList(
          await listAt(`sponsored_corporation_id=${r.sponsored}&elected=true&active=true`, h),
          rows.filter((x) => x.sponsored === r.sponsored && json(x, h).elected && json(x, h).active),
          h
        )
      }
    })

    it('modified_after keeps the sponsorships with an item of the key strictly after the instant', async () => {
      const times = new Set<bigint>()
      for (const it of w.items.filter((i) => i.entity_type === 'SPONSORSHIP' && i.origin !== 'GENESIS').slice(0, 6))
        times.add(w.timeNs(it.height))
      for (const t of [...times].slice(0, 4)) {
        for (const bump of [-1n, 0n]) {
          const keep = now.filter((r) => {
            const m = w.lastItemTime('SPONSORSHIP', mkey(r), last)
            return m !== null && m > t + bump
          })
          expectList(await listAt(`modified_after=${enc(renderNs(t + bump))}`), keep, last)
        }
      }
    })

    it.each([
      'sponsor_corporation_id=abc',
      'sponsor_corporation_id=-1',
      'sponsored_corporation_id=abc',
      'active=maybe',
      'elected=2',
      'covers_fees=yes',
      'include_deleted=yes',
      'modified_after=yesterday',
    ])('400 for %s', async (q) => {
      expectProblem(await getAt(fx, `${L}?${q}`), 400)
    })
  })

  describe('pagination', () => {
    paginationSuite(() => fx, L, 'sponsorships', 'include_deleted=true')
  })

  describe('L3663-3703 get', () => {
    const keys = [...new Set(w.sp.map(mkey))]

    it('returns { sponsorship, block_height }, the object holds the registry fields', async () => {
      const [s, d] = (keys[0] ?? '1/1').split('/')
      if (!keys[0]) return
      const body = expectOk(await getAt(fx, `${G}?sponsor_corporation_id=${s}&sponsored_corporation_id=${d}`))
      expect(Object.keys(body).sort()).toEqual(['block_height', 'sponsorship'])
      expect(body.block_height).toBe(String(last))
      shape('Sponsorship', body.sponsorship)
    })

    it('the live entry of the pair is returned, else the latest revoked one, at every probe height (A15)', async () => {
      for (const h of probeHeights(w, 8)) {
        for (const k of keys) {
          const [s, d] = k.split('/')
          const row = w.spOf(s, d, h)
          const res = await getAt(fx, `${G}?sponsor_corporation_id=${s}&sponsored_corporation_id=${d}`, h)
          if (!row) {
            expectProblem(res, 404)
            continue
          }
          expectLike(expectOk(res).sponsorship, json(row, h), `${k}@${h}`)
        }
      }
    })

    it('get equals the list entry of the same pair', async () => {
      for (const r of liveRows(last).slice(0, 10)) {
        const g = expectOk(
          await getAt(fx, `${G}?sponsor_corporation_id=${r.sponsor}&sponsored_corporation_id=${r.sponsored}`)
        ).sponsorship
        const l = (await listAt(`sponsor_corporation_id=${r.sponsor}&sponsored_corporation_id=${r.sponsored}`))[0]
        expect(g).toEqual(l)
      }
    })

    it('404 when no entry has the key at or before the requested block', async () => {
      expectProblem(await getAt(fx, `${G}?sponsor_corporation_id=999999&sponsored_corporation_id=999998`), 404)
      const later = w.sp.find(
        (r) =>
          r.created_height > w.firstHeight &&
          !w.sp.some((x) => mkey(x) === mkey(r) && x.created_height < r.created_height)
      )
      if (later) {
        const q = `sponsor_corporation_id=${later.sponsor}&sponsored_corporation_id=${later.sponsored}`
        expectProblem(await getAt(fx, `${G}?${q}`, later.created_height - 1), 404)
        expectOk(await getAt(fx, `${G}?${q}`, later.created_height))
      }
    })

    it.each([
      '',
      'sponsor_corporation_id=1',
      'sponsored_corporation_id=1',
      'sponsor_corporation_id=0&sponsored_corporation_id=1',
      'sponsor_corporation_id=1&sponsored_corporation_id=0',
      'sponsor_corporation_id=abc&sponsored_corporation_id=1',
      'sponsor_corporation_id=1&sponsored_corporation_id=-1',
      'sponsor_corporation_id=1&sponsored_corporation_id=1&include_deleted=true',
    ])('400 for the request "%s"', async (q) => {
      expectProblem(await getAt(fx, `${G}?${q}`), 400)
    })
  })

  describe('the derived fields', () => {
    it('L3694-3698 elected follows set_sponsor and revoke with sponsor_cleared, active needs election, a live row and no passed expiration', async () => {
      for (const h of probeHeights(w, 12)) {
        for (const r of await listAt('include_deleted=true', h)) {
          const row = allRows(h).find((x) => mkey(x) === akey(r) && x.created === r.created) as SpRow
          expect({ k: akey(r), h, e: r.elected }).toEqual({
            k: akey(r),
            h,
            e: w.sponsorOf(row.sponsored, h) === row.sponsor,
          })
          expect({ k: akey(r), h, a: r.active }).toEqual({ k: akey(r), h, a: json(row, h).active })
          if (r.deleted) expect(r.active).toBe(false)
        }
      }
    })

    it('expired is true from the block at or after expiration without a period, an expired sponsorship stays live and not active', async () => {
      for (const r of w.sp.filter((x) => x.terms.at(last)?.period === null && x.terms.at(last)?.expiration !== null)) {
        const exp = r.terms.at(last)?.expiration as string
        const ns = parseNs(exp)
        let edge: number | null = null
        for (let h = w.firstHeight; h <= last && edge === null; h++) if (w.timeNs(h) >= ns) edge = h
        if (edge === null) continue
        for (const h of [edge - 1, edge, edge + 1].filter(
          (x) => x >= Math.max(w.firstHeight, r.created_height) && x <= last
        )) {
          if (!w.liveAt(r.del, h)) continue
          const got = expectOk(
            await getAt(fx, `${G}?sponsor_corporation_id=${r.sponsor}&sponsored_corporation_id=${r.sponsored}`, h)
          ).sponsorship
          expectLike(got, json(r, h), `${mkey(r)}@${h}`)
          if (h >= edge) {
            expect(got.expired).toBe(true)
            expect(got.active).toBe(false)
            expect(got.deleted).toBe(false)
          }
        }
      }
    })

    it('with a period: never expired, active whatever the cycle, expiration is the node cycle end', async () => {
      for (const r of w.sp.filter((x) => x.terms.at(last)?.period !== null && w.liveAt(x.del, last))) {
        const got = expectOk(
          await getAt(fx, `${G}?sponsor_corporation_id=${r.sponsor}&sponsored_corporation_id=${r.sponsored}`)
        ).sponsorship
        expect(got.expired).toBe(false)
        expectLike(got, json(r, last), mkey(r))
      }
    })

    it('A8 a raise keeps the id and created and sets last_raised_at and last_raised_height; before it they are null', async () => {
      for (const r of w.sp.filter((x) => x.raised.at(last) !== null && x.raised.at(last) !== undefined)) {
        const raised = r.raised.at(last) as { at: string; height: number }
        const q = `sponsor_corporation_id=${r.sponsor}&sponsored_corporation_id=${r.sponsored}`
        const before = expectOk(await getAt(fx, `${G}?${q}`, raised.height - 1)).sponsorship
        const after = expectOk(await getAt(fx, `${G}?${q}`, raised.height)).sponsorship
        expect(after.id).toBe(before.id)
        expect(after.created).toBe(before.created)
        expect(after.last_raised_height).toBe(String(raised.height))
        expect(after.last_raised_at).toBe(raised.at)
        expectLike(after, json(r, raised.height), `${mkey(r)}@${raised.height}`)
        expectLike(before, json(r, raised.height - 1), `${mkey(r)}@${raised.height - 1}`)
      }
    })

    it('a revoked sponsorship is deleted with REVOKED at the block of the revoke', async () => {
      for (const r of w.sp.filter((x) => x.del)) {
        const d = r.del as NonNullable<SpRow['del']>
        const q = `sponsor_corporation_id=${r.sponsor}&sponsored_corporation_id=${r.sponsored}`
        if (r.created_height > d.height - 1) continue
        const before = expectOk(await getAt(fx, `${G}?${q}`, d.height - 1)).sponsorship
        expect(before.deleted).toBe(false)
        const after = expectOk(await getAt(fx, `${G}?${q}`, d.height)).sponsorship
        expect(after.deleted).toBe(true)
        expect(after.end_reason).toBe(d.reason)
        expect(after.deleted_height).toBe(String(d.height))
        expect(after.id).toBe(before.id)
        expectLike(after, json(r, d.height), `${mkey(r)}@${d.height}`)
      }
    })

    it('L3693 fee_allowance_present is the allowance_present of the SPONSORSHIP fee grant of the key', async () => {
      for (const h of probeHeights(w, 8)) {
        const fgs = expectOk(await getAt(fx, `/v5/delegation/fee-grants?kind=SPONSORSHIP&limit=1024`, h)).fee_grants
        for (const r of await listAt('', h)) {
          if (!r.covers_fees) continue
          const policy = w.policyOf(r.sponsored_corporation_id)
          const fg = fgs.find((x: any) => x.grantor_corporation_id === r.sponsor_corporation_id && x.grantee === policy)
          expect({ k: akey(r), h, p: r.fee_allowance_present }).toEqual({
            k: akey(r),
            h,
            p: fg ? fg.allowance_present : false,
          })
        }
      }
    })
  })

  describe('chain-proxied fields', () => {
    itFake(
      'remaining_spend and a period-bearing expiration are asked from the node at the response block, route sponsorship only',
      async () => {
        // a node answer of a past block is kept by the proxy, so the API under test starts with an empty cache
        const fresh = await startApi(fx.db, { proxy: fx.node })
        try {
          fx.node.reset()
          const h = last
          expectOk(await getAt({ api: fresh }, `${L}?limit=1024`, h))
          for (const c of fx.node.calls) {
            expect(c.route).toBe('sponsorship')
            expect(c.height).toBe(String(h))
          }
          if (liveRows(h).length > 0) expect(fx.node.calls.length).toBeGreaterThan(0)
        } finally {
          await fresh.close()
        }
      }
    )

    itFake.each(['error', 'none'] as const)(
      'a node answering %s leaves remaining_spend null with HTTP 200',
      async (mode) => {
        fx.node.reset()
        fx.node.modes.sponsorship = mode
        try {
          const api = await listAt('include_deleted=true')
          expectList(api, allRows(last), last, Object.assign(Object.create(fx.proxy), { sp: () => null }))
          for (const r of api) {
            expect(r.remaining_spend).toBeNull()
            if (r.period !== null) expect(r.expiration).toBeNull()
            if (r.spend_limit.length > 0) expect(r.available_spend).toBeNull()
          }
        } finally {
          fx.node.reset()
        }
      }
    )

    itFake('a node that does not answer in time leaves remaining_spend null with HTTP 200', async () => {
      const r = liveRows(last)[0]
      if (!r) return
      fx.node.reset()
      fx.node.modes.sponsorship = 'hang'
      try {
        const body = expectOk(
          await getAt(fx, `${G}?sponsor_corporation_id=${r.sponsor}&sponsored_corporation_id=${r.sponsored}`)
        )
        expect(body.sponsorship.remaining_spend).toBeNull()
      } finally {
        fx.node.reset()
      }
    })

    it('L3688 a revoked row has remaining_spend, available_spend null and expiration null when it has a period', async () => {
      for (const r of (await listAt('include_deleted=true')).filter((x) => x.deleted)) {
        expect(r.remaining_spend).toBeNull()
        expect(r.available_spend).toBeNull()
        if (r.period !== null) expect(r.expiration).toBeNull()
        expect(r.active).toBe(false)
      }
    })
  })
})

const parseTime = (t: string): bigint => parseNs(t)
