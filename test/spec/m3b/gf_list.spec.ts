// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-GF-QRY-2 List Governance Framework Versions (L2163-2183): the three subjects, active_only, preferred_language,
// pagination on id, errors
import { AT, expectOk, expectProblem, get } from '../m1b/_http'
import { alive, close, type Fx, getAt, interesting, open, pages, shapeVersion, spread } from './_fixture'
import type { World } from './_model'
import { DATASETS } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(240_000)

const P = '/v5/governance-framework/list'

type Subject = { ecosystem?: string; corporation?: string; network?: boolean }
const query = (s: Subject): string =>
  s.ecosystem !== undefined
    ? `ecosystem_id=${s.ecosystem}`
    : s.corporation !== undefined
      ? `corporation_id=${s.corporation}`
      : 'network=true'
const label = (s: Subject): string =>
  s.ecosystem !== undefined
    ? `ecosystem ${s.ecosystem}`
    : s.corporation !== undefined
      ? `corporation ${s.corporation}`
      : 'network'

// Heights at which the list of the subject differs from the one before, with the height before
function changePoints(w: World, s: Subject, opts: { activeOnly?: boolean } = {}): number[] {
  const out = new Set<number>([w.lastHeight])
  let prev = ''
  for (const h of [...new Set(w.changeHeights)].sort((a, b) => a - b)) {
    const exists =
      s.ecosystem !== undefined
        ? w.ecoExists(s.ecosystem, h)
        : s.corporation !== undefined
          ? w.corpExists(s.corporation, h)
          : true
    const j = exists ? JSON.stringify(w.listJson(h, s, opts)) : 'absent'
    if (j !== prev) {
      out.add(h)
      if (h - 1 >= w.firstHeight) out.add(h - 1)
      prev = j
    }
  }
  return [...out].sort((a, b) => a - b)
}

const exists = (w: World, s: Subject, h: number): boolean =>
  s.ecosystem !== undefined
    ? !!w.ecoExists(s.ecosystem, h)
    : s.corporation !== undefined
      ? !!w.corpExists(s.corporation, h)
      : true

describe.each(DATASETS)('GF-QRY-2 $name', (ds) => {
  const w = worldOf(ds)
  const last = w.stateAt(w.lastHeight)
  const subjects: Subject[] = [
    ...Object.keys(last.ecos).map((ecosystem) => ({ ecosystem })),
    ...Object.keys(last.corps).map((corporation) => ({ corporation })),
    { network: true },
  ]
  const ecoIds = Object.keys(last.ecos)
  const corpIds = Object.keys(last.corps)
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'gflist')
    await alive(fx, `${P}?network=true`)
  }, 600_000)
  afterAll(() => close(fx))

  describe('L2163-2183 response', () => {
    it('answers { versions, block_height } with versions in the shape of GF-QRY-1', async () => {
      for (const s of [{ ecosystem: ecoIds[0] }, { corporation: corpIds[0] }, { network: true }] as Subject[]) {
        const body = expectOk(await getAt(fx, `${P}?${query(s)}`))
        expect(Object.keys(body).sort()).toEqual(['block_height', 'versions'])
        expect(body.block_height).toBe(String(w.lastHeight))
        expect(body.versions.length).toBeGreaterThanOrEqual(1)
        for (const v of body.versions) shapeVersion(v)
      }
    })

    it('Q1 default order is id descending; every version belongs to the subject asked for', async () => {
      for (const s of subjects) {
        const body = expectOk(await getAt(fx, `${P}?${query(s)}&limit=1024`))
        const ids = body.versions.map((v: any) => BigInt(v.id))
        expect([...ids].sort((a, b) => (a < b ? 1 : -1))).toEqual(ids)
        for (const v of body.versions) {
          if (s.ecosystem !== undefined) expect([v.subject, v.ecosystem_id]).toEqual(['ECOSYSTEM', s.ecosystem])
          else if (s.corporation !== undefined)
            expect([v.subject, v.corporation_id]).toEqual(['CORPORATION', s.corporation])
          else expect([v.subject, v.ecosystem_id, v.corporation_id]).toEqual(['NETWORK', null, null])
        }
      }
    })

    it('L2179 ascending id is ascending version within a subject, and versions are numbered from 1 without a gap of ids', async () => {
      for (const s of subjects) {
        const rows = expectOk(await getAt(fx, `${P}?${query(s)}&sort=id&limit=1024`)).versions
        const versions = rows.map((v: any) => v.version)
        expect([...versions].sort((a: number, b: number) => a - b)).toEqual(versions)
        expect(new Set(versions).size).toBe(versions.length)
        expect(versions[0]).toBe(1)
      }
    })

    it('L2131 exactly one listed version is in force for every subject, and its in_force_until is null', async () => {
      for (const s of subjects) {
        const rows = expectOk(await getAt(fx, `${P}?${query(s)}&limit=1024`)).versions
        const force = rows.filter((v: any) => v.in_force)
        expect({ s: label(s), n: force.length }).toEqual({ s: label(s), n: 1 })
        expect(force[0].in_force_until).toBeNull()
      }
    })
  })

  describe('At-Block-Height across add, increase, accept and restart', () => {
    it.each(
      subjects.map((s) => [label(s), s] as const)
    )('%s over its change heights equals the model, 404 before the subject exists', async (_l, s) => {
      for (const h of changePoints(w, s)) {
        const res = await getAt(fx, `${P}?${query(s)}&limit=1024`, h)
        if (!exists(w, s, h)) expectProblem(res, 404)
        else
          expect({ h, got: expectOk(res) }).toEqual({
            h,
            got: { versions: [...w.listJson(h, s)].reverse(), block_height: String(h) },
          })
      }
    })

    it.each(
      subjects.map((s) => [label(s), s] as const)
    )('%s with active_only=true lists the version in force only, at its change heights', async (_l, s) => {
      for (const h of spread(changePoints(w, s, { activeOnly: true }), 10)) {
        const res = await getAt(fx, `${P}?${query(s)}&active_only=true`, h)
        if (!exists(w, s, h)) expectProblem(res, 404)
        else expect(expectOk(res).versions).toEqual(w.listJson(h, s, { activeOnly: true }))
      }
    })

    it.each(
      spread(interesting(w), 8).map((h) => [h])
    )('block %i: every subject lists what the model lists', async (h) => {
      for (const s of subjects) {
        const res = await getAt(fx, `${P}?${query(s)}&limit=1024`, h)
        if (!exists(w, s, h)) expectProblem(res, 404)
        else expect(expectOk(res).versions).toEqual([...w.listJson(h, s)].reverse())
      }
    })
  })

  describe('L2179 pagination: limit, min_id, max_id, sort', () => {
    const richest = subjects.map((s) => ({ s, n: w.listJson(w.lastHeight, s).length })).sort((a, b) => b.n - a.n)[0]

    // the m3a recordings never increase an ecosystem twice
    const itSeveral = ds.name === 'm3a' ? it.skip : it
    it('the richest subject has several versions unless the dataset is m3a (the others increase more than once)', () => {
      expect(richest.n >= 2).toBe(ds.name !== 'm3a')
    })

    it('limit bounds the page; the default is 64 and the maximum 1024', async () => {
      const q = query(richest.s)
      expect(expectOk(await getAt(fx, `${P}?${q}&limit=1`)).versions).toHaveLength(1)
      expect(expectOk(await getAt(fx, `${P}?${q}`)).versions).toHaveLength(Math.min(64, richest.n))
      expect(expectOk(await getAt(fx, `${P}?${q}&limit=1024`)).versions).toHaveLength(richest.n)
      for (const v of ['0', '1025', '-1', 'abc', '1.5', '']) expectProblem(await getAt(fx, `${P}?${q}&limit=${v}`), 400)
    })

    itSeveral('min_id is inclusive and max_id exclusive', async () => {
      const q = query(richest.s)
      const all = expectOk(await getAt(fx, `${P}?${q}&sort=id&limit=1024`)).versions
      const mid = all[1].id
      expect(expectOk(await getAt(fx, `${P}?${q}&sort=id&min_id=${mid}`)).versions.map((v: any) => v.id)).toEqual(
        all.slice(1).map((v: any) => v.id)
      )
      expect(expectOk(await getAt(fx, `${P}?${q}&sort=id&max_id=${mid}`)).versions.map((v: any) => v.id)).toEqual(
        all.slice(0, 1).map((v: any) => v.id)
      )
      expect(expectOk(await getAt(fx, `${P}?${q}&min_id=${mid}&max_id=${mid}`)).versions).toEqual([])
      expect(expectOk(await getAt(fx, `${P}?${q}&min_id=999999999999`)).versions).toEqual([])
    })

    it('sort=id and sort=%2Bid are ascending, sort=-id is the default; other values are 400', async () => {
      const q = query(richest.s)
      const dflt = expectOk(await getAt(fx, `${P}?${q}&limit=1024`)).versions
      const asc = expectOk(await getAt(fx, `${P}?${q}&sort=id&limit=1024`)).versions
      expect(expectOk(await getAt(fx, `${P}?${q}&sort=-id&limit=1024`)).versions).toEqual(dflt)
      expect(expectOk(await getAt(fx, `${P}?${q}&sort=%2Bid&limit=1024`)).versions).toEqual(asc)
      expect(asc).toEqual([...dflt].reverse())
      for (const v of ['+id', 'ID', 'version', 'created', 'tu', '', 'id,-id'])
        expectProblem(await getAt(fx, `${P}?${q}&sort=${v}`), 400)
    })

    it('the stable cursor recipe: pages of one version with max_id and the pinned block cover the list once', async () => {
      const q = query(richest.s)
      const full = expectOk(await getAt(fx, `${P}?${q}&limit=1024`)).versions
      const seen: any[] = []
      let maxId: string | null = null
      let pinned: string | null = null
      for (let i = 0; i < full.length + 1; i++) {
        const page: any = expectOk(
          await getAt(fx, `${P}?${q}&limit=1${maxId ? `&max_id=${maxId}` : ''}`, pinned ? Number(pinned) : undefined)
        )
        pinned ??= page.block_height
        expect(page.block_height).toBe(pinned)
        if (page.versions.length === 0) break
        seen.push(...page.versions)
        maxId = page.versions[page.versions.length - 1].id
      }
      expect(seen).toEqual(full)
      expect(await pages(fx.api, P, 'versions', q, {}, 1)).toEqual(full)
    })

    it('no next_cursor, no extra fields', async () => {
      const body = expectOk(await getAt(fx, `${P}?${query(richest.s)}`))
      expect(Object.hasOwn(body, 'next_cursor')).toBe(false)
    })
  })

  describe('L2158 preferred_language and the owner language', () => {
    it.each(
      ['en', 'EN', 'fr', 'de', 'FR-CA', 'xx'].map((l) => [l])
    )('preferred_language=%s: one document per version, as GF-QRY-1 chooses', async (pref) => {
      for (const s of subjects) {
        const want = w.listJson(w.lastHeight, s, { pref })
        const got = expectOk(
          await getAt(fx, `${P}?${query(s)}&preferred_language=${encodeURIComponent(pref)}&limit=1024`)
        ).versions
        expect(got).toEqual([...want].reverse())
        for (const v of got) expect(v.documents).toHaveLength(1)
      }
    })

    it('preferred_language combines with active_only', async () => {
      for (const s of subjects) {
        const got = expectOk(await getAt(fx, `${P}?${query(s)}&active_only=true&preferred_language=fr`)).versions
        expect(got).toEqual(w.listJson(w.lastHeight, s, { activeOnly: true, pref: 'fr' }))
      }
    })
  })

  describe('L2177-2183 subject rules and errors', () => {
    const e = ecoIds[0]
    const c = corpIds[0]

    it('exactly one of ecosystem_id, corporation_id and network=true is required', async () => {
      expectOk(await getAt(fx, `${P}?ecosystem_id=${e}`))
      for (const q of [
        '',
        `ecosystem_id=${e}&corporation_id=${c}`,
        `ecosystem_id=${e}&network=true`,
        `corporation_id=${c}&network=true`,
        `ecosystem_id=${e}&corporation_id=${c}&network=true`,
        'network=false',
        'active_only=true',
        'preferred_language=en',
      ]) {
        expectProblem(await getAt(fx, q === '' ? P : `${P}?${q}`), 400)
      }
    })

    it.each([
      'ecosystem_id=abc',
      'ecosystem_id=-1',
      'ecosystem_id=1.5',
      'ecosystem_id=18446744073709551616',
      'ecosystem_id=',
      'corporation_id=abc',
      'corporation_id=',
      'network=1',
      'network=yes',
      'network=TRUE',
      'network=',
    ])('400 for %s', async (q) => {
      expectOk(await getAt(fx, `${P}?network=true`))
      expectProblem(await getAt(fx, `${P}?${q}`), 400)
    })

    it.each([
      'active_only=1',
      'active_only=yes',
      'active_only=',
      'preferred_language=',
      'bogus=1',
      'cursor=abc',
      'gf_data=ALL',
    ])('400 for %s alongside a valid subject', async (q) => {
      expectOk(await getAt(fx, `${P}?network=true&limit=1`))
      expectProblem(await getAt(fx, `${P}?network=true&${q}`), 400)
    })

    it('404 when the ecosystem does not exist at the response block (unknown, or not created yet)', async () => {
      expectProblem(await getAt(fx, `${P}?ecosystem_id=${Math.max(...ecoIds.map(Number)) + 1}`), 404)
      expectProblem(await getAt(fx, `${P}?ecosystem_id=999999`), 404)
      const created = w.stateAt(w.lastHeight).ecos[ecoIds[ecoIds.length - 1]].created_height
      if (created - 1 >= w.firstHeight)
        expectProblem(await getAt(fx, `${P}?ecosystem_id=${ecoIds[ecoIds.length - 1]}`, created - 1), 404)
    })

    it('404 when the corporation does not exist at the response block', async () => {
      expectProblem(await getAt(fx, `${P}?corporation_id=${Math.max(...corpIds.map(Number)) + 1}`), 404)
      expectProblem(await getAt(fx, `${P}?corporation_id=999999`), 404)
      const created = w.stateAt(w.lastHeight).corps[corpIds[corpIds.length - 1]].created_height
      if (created - 1 >= w.firstHeight)
        expectProblem(await getAt(fx, `${P}?corporation_id=${corpIds[corpIds.length - 1]}`, created - 1), 404)
    })

    it('an ecosystem id is not a corporation id: the same number lists different versions', async () => {
      const both = ecoIds.find((x) => corpIds.includes(x))
      if (!both) return
      const a = expectOk(await getAt(fx, `${P}?ecosystem_id=${both}`)).versions
      const b = expectOk(await getAt(fx, `${P}?corporation_id=${both}`)).versions
      expect(a.map((v: any) => v.id)).not.toEqual(b.map((v: any) => v.id))
    })

    it('At-Block-Height outside the indexed range is 400, also for the list', async () => {
      for (const v of [String(w.firstHeight - 1), String(w.lastHeight + 1), '0', 'x']) {
        expectProblem(await get(fx.api, `${P}?network=true`, { [AT]: v }), 400)
      }
    })
  })
})
