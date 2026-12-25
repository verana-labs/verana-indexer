// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-GF-QRY-1 Get Governance Framework Version (L2111-2161): fields, nested documents, derived fields, language
// selection, At-Block-Height across add, increase and accept, first-genesis times (A3), errors
import { RE } from '../m1b/_expect'
import { AT, at, expectOk, expectProblem, get } from '../m1b/_http'
import {
  alive,
  close,
  eachOf,
  emptyIn,
  type Fx,
  getAt,
  interesting,
  open,
  shapeVersion,
  spread,
  WHOLE_TIME,
} from './_fixture'
import { fold, type World } from './_model'
import { DATASETS, loadChain, rawEvents, wholeSeconds, ZERO_TIME } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(240_000)

const P = (id: string | number) => `/v5/governance-framework/get/${id}`

// The heights at which the version differs from the one before, and the height before each
function changePoints(w: World, id: string): number[] {
  const out = new Set<number>([w.lastHeight])
  let prev = ''
  for (const h of [...new Set(w.changeHeights)].sort((a, b) => a - b)) {
    const j = JSON.stringify(w.gfvJson(h, id) ?? null)
    if (j !== prev) {
      out.add(h)
      if (h - 1 >= w.firstHeight) out.add(h - 1)
      prev = j
    }
  }
  return [...out].sort((a, b) => a - b)
}

describe.each(DATASETS)('GF-QRY-1 $name', (ds) => {
  const w = worldOf(ds)
  const eachGf = (rows: readonly (readonly any[])[]) =>
    eachOf(rows, emptyIn(ds, ['m0g', 'm2', 'm3a'], 'the recording holds no gf event of this kind'))
  const chains = ds.files.map((f) => loadChain(f))
  const ids = Object.keys(w.stateAt(w.lastHeight).gfv).sort((a, b) => Number(a) - Number(b))
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'gfget')
    await alive(fx, '/v5/governance-framework/get/1')
  }, 600_000)
  afterAll(() => close(fx))

  describe('L2146-2161 response', () => {
    it('answers { version, block_height } with the registry fields of M3b, nested documents and nothing else', async () => {
      const body = expectOk(await getAt(fx, P(ids[0])))
      expect(Object.keys(body).sort()).toEqual(['block_height', 'version'])
      expect(body.block_height).toBe(String(w.lastHeight))
      shapeVersion(body.version)
    })

    it('E1-E7 encodings of every version at the last block: ids, whole-second times, number version, enum subject', async () => {
      for (const id of ids) {
        const v = expectOk(await getAt(fx, P(id))).version
        expect(v.id).toMatch(RE.id)
        expect(v.id).toBe(id)
        for (const k of ['ecosystem_id', 'corporation_id']) {
          if (v[k] !== null) expect(v[k]).toMatch(RE.id)
        }
        expect(v.created).toMatch(WHOLE_TIME)
        if (v.active_since !== null) expect(v.active_since).toMatch(WHOLE_TIME)
        if (v.acceptance_deadline !== null) expect(v.acceptance_deadline).toMatch(WHOLE_TIME)
        if (v.in_force_until !== null) expect(v.in_force_until).toMatch(WHOLE_TIME)
        expect(Number.isInteger(v.version)).toBe(true)
        expect(v.version).toBeGreaterThanOrEqual(1)
        expect(['ECOSYSTEM', 'CORPORATION', 'NETWORK']).toContain(v.subject)
        expect(typeof v.in_force).toBe('boolean')
        expect(v.documents.length).toBeGreaterThanOrEqual(1)
        for (const d of v.documents) {
          expect(d.id).toMatch(RE.id)
          expect(d.gfv_id).toBe(id)
          expect(d.created).toMatch(WHOLE_TIME)
          expect(d.modified).toMatch(RE.time)
          expect(typeof d.language).toBe('string')
          expect(typeof d.url).toBe('string')
          expect(d.digest_sri).toMatch(/^sha(256|384|512)-[A-Za-z0-9+/]+={0,2}$/)
        }
      }
    })

    it('L2119-2121 the owner is exactly one of ecosystem, corporation, neither; the absent owner is null, never "0"', async () => {
      for (const id of ids) {
        const v = expectOk(await getAt(fx, P(id))).version
        expect(v.ecosystem_id === null || v.corporation_id === null).toBe(true)
        expect(v.subject).toBe(
          v.ecosystem_id !== null ? 'ECOSYSTEM' : v.corporation_id !== null ? 'CORPORATION' : 'NETWORK'
        )
        expect(v.ecosystem_id).not.toBe('0')
        expect(v.corporation_id).not.toBe('0')
      }
    })

    it('L2125 documents are ordered by language (ASCII case folded), ties by id', async () => {
      for (const id of ids) {
        const docs = expectOk(await getAt(fx, P(id))).version.documents
        const keys = docs.map((d: any) => `${fold(d.language)}\u0000${d.id.padStart(12, '0')}`)
        expect(keys).toEqual([...keys].sort())
      }
    })

    it('L2131, L2126 exactly one version of a subject is in force, and it is the active version (the last activated one for the NGF)', async () => {
      const s = w.stateAt(w.lastHeight)
      const inForce = new Map<string, string[]>()
      for (const id of ids) {
        const v = expectOk(await getAt(fx, P(id))).version
        const key = `${v.subject}/${v.ecosystem_id ?? v.corporation_id ?? 'network'}`
        if (v.in_force) inForce.set(key, [...(inForce.get(key) ?? []), id])
      }
      for (const [key, list] of inForce) expect({ key, list: list.length }).toEqual({ key, list: 1 })
      for (const e of Object.values(s.ecos)) {
        const got = inForce.get(`ECOSYSTEM/${e.id}`) ?? []
        const v = s.gfv[got[0]]
        expect(v?.version).toBe(e.active_version)
      }
      for (const c of Object.values(s.corps)) {
        const v = s.gfv[(inForce.get(`CORPORATION/${c.id}`) ?? [])[0]]
        expect(v?.version).toBe(c.active_version)
      }
    })
  })

  describe('L2111-2161 the version at each block (add, increase, accept, restart)', () => {
    it.each(ids.map((id) => [id]))('gfv %s over its change heights equals the model of the recordings', async (id) => {
      for (const h of changePoints(w, id)) {
        const want = w.gfvJson(h, id)
        const res = await getAt(fx, P(id), h)
        if (want === undefined) expectProblem(res, 404)
        else expect({ h, got: expectOk(res) }).toEqual({ h, got: { version: want, block_height: String(h) } })
      }
    })

    it.each(
      spread(interesting(w), 12).map((h) => [h])
    )('every version at block %i equals the model (existing ids 200, others 404)', async (h) => {
      for (const id of ids) {
        const want = w.gfvJson(h, id)
        const res = await getAt(fx, P(id), h)
        if (want === undefined) expectProblem(res, 404)
        else expect(expectOk(res)).toEqual({ version: want, block_height: String(h) })
      }
    })

    it('L296 without the header the view is the last processed block', async () => {
      const body = expectOk(await getAt(fx, P(ids[ids.length - 1])))
      expect(body.block_height).toBe(String(w.lastHeight))
      expect(body.version).toEqual(w.gfvJson(w.lastHeight, ids[ids.length - 1]))
    })
  })

  describe('L2133-2137 the increase events set active_since and the per-version deadline', () => {
    const increases = rawEvents(chains, 'gf', 'increase_active_governance_framework_version')
    const cases = increases.map(
      (e) =>
        [
          e.height,
          e.attrs.gfv_id,
          e.attrs.network === 'true'
            ? 'network'
            : e.attrs.ecosystem_id
              ? `ecosystem ${e.attrs.ecosystem_id}`
              : `corporation ${e.attrs.corporation_id}`,
        ] as const
    )

    eachGf(cases)('block %i: version %s (%s) is activated with the event values and is in force', async (h, gfv) => {
      const e = increases.find((x) => x.height === h && x.attrs.gfv_id === gfv)
      expect(e).toBeDefined()
      const after = expectOk(await getAt(fx, P(gfv), h)).version
      expect(after.active_since).toBe(e?.attrs.active_since)
      expect(after.acceptance_deadline).toBe(e?.attrs.acceptance_deadline ?? null)
      expect(after.version).toBe(Number(e?.attrs.version))
      expect(after.in_force).toBe(true)
      expect(after.in_force_until).toBeNull()
      // before the block it was a draft, or not there yet when the same block adds it
      if (h - 1 < w.firstHeight) return
      if (w.stateAt(h - 1).gfv[gfv] === undefined) {
        expectProblem(await getAt(fx, P(gfv), h - 1), 404)
        return
      }
      const before = expectOk(await getAt(fx, P(gfv), h - 1)).version
      expect(before.active_since).toBeNull()
      expect(before.in_force).toBe(false)
      expect(before.in_force_until).toBeNull()
      expect(before.acceptance_deadline).toBeNull()
    })

    eachGf(
      cases.filter(([h, gfv]) => {
        const s = w.stateAt(h)
        const g = s.gfv[gfv]
        return w
          .versionsOf(
            s,
            g.ecosystem_id !== null
              ? { ecosystem: g.ecosystem_id }
              : g.corporation_id !== null
                ? { corporation: g.corporation_id }
                : { network: true }
          )
          .some((x) => x.version < g.version)
      })
    )(
      'block %i: the earlier version of the subject of %s leaves force and keeps its own deadline (G11)',
      async (h, gfv) => {
        const e = increases.find((x) => x.height === h && x.attrs.gfv_id === gfv)
        const s = w.stateAt(h)
        const g = s.gfv[gfv]
        const sibs = w.versionsOf(
          s,
          g.ecosystem_id !== null
            ? { ecosystem: g.ecosystem_id }
            : g.corporation_id !== null
              ? { corporation: g.corporation_id }
              : { network: true }
        )
        const prev = [...sibs].reverse().find((x) => x.version < g.version && x.active_since !== null)
        if (!prev) return
        if (h - 1 < w.firstHeight) return
        const before = expectOk(await getAt(fx, P(prev.id), h - 1)).version
        const after = expectOk(await getAt(fx, P(prev.id), h)).version
        expect(before.in_force).toBe(true)
        expect(after.in_force).toBe(false)
        expect(after.in_force_until).toBe(e?.attrs.active_since)
        expect(after.acceptance_deadline).toBe(before.acceptance_deadline)
        expect(after.active_since).toBe(before.active_since)
      }
    )

    it('G3 the subject deadline is replaced by a later activation while the earlier version keeps its own (several increases in a row)', async () => {
      const bySubject = new Map<string, typeof increases>()
      for (const e of increases) {
        const k =
          e.attrs.network === 'true'
            ? 'n'
            : e.attrs.ecosystem_id
              ? `e${e.attrs.ecosystem_id}`
              : `c${e.attrs.corporation_id}`
        bySubject.set(k, [...(bySubject.get(k) ?? []), e])
      }
      for (const list of bySubject.values()) {
        if (list.length < 2) continue
        const last = list[list.length - 1]
        for (const e of list) {
          const v = expectOk(await getAt(fx, P(e.attrs.gfv_id), last.height)).version
          expect(v.acceptance_deadline).toBe(e.attrs.acceptance_deadline ?? null)
        }
      }
    })
  })

  describe('L2141 add_governance_framework_document: new version, new document, updated document', () => {
    const adds = rawEvents(chains, 'gf', 'add_governance_framework_document')
    const created = w.items.filter(
      (i) => i.entity_type === 'GOVERNANCE_FRAMEWORK_VERSION' && i.event?.type === 'add_governance_framework_document'
    )
    const updated = w.items.filter(
      (i) =>
        i.entity_type === 'GOVERNANCE_FRAMEWORK_DOCUMENT' &&
        i.event?.type === 'add_governance_framework_document' &&
        !('language' in i.changes)
    )
    const docs = w.items.filter(
      (i) =>
        i.entity_type === 'GOVERNANCE_FRAMEWORK_DOCUMENT' &&
        i.event?.type === 'add_governance_framework_document' &&
        'language' in i.changes
    )

    const incs = rawEvents(chains, 'gf', 'increase_active_governance_framework_version')
    const incSameBlock = (h: number, id: string) => incs.some((x) => x.height === h && x.attrs.gfv_id === id)

    // m0g (starts at the export) and m3a hold no add
    it('the recordings hold adds of every kind', () => {
      if (ds.name === 'm0g' || ds.name === 'm3a') expect(adds).toEqual([])
      else expect(adds.length).toBeGreaterThan(0)
    })

    eachGf(created.map((i) => [i.height, i.entity_key]))(
      'block %i: version %s is created as a draft owned by the message (created = block time, whole seconds)',
      async (h, id) => {
        const a = adds.find((x) => x.height === h && x.attrs.gfv_id === id) as NonNullable<ReturnType<typeof adds.find>>
        const v = expectOk(await getAt(fx, P(id), h)).version
        expect(v.created).toBe(wholeSeconds(a.timeRaw))
        expect(v.version).toBe(Number(a.body.version))
        // a draft, unless the same block also increases it
        if (!incSameBlock(h, id)) {
          expect(v.active_since).toBeNull()
          expect(v.in_force).toBe(false)
          expect(v.in_force_until).toBeNull()
          expect(v.acceptance_deadline).toBeNull()
        }
        const network = a.body.network === true || a.attrs.corporation_id === undefined
        const eco = a.body.ecosystem_id && a.body.ecosystem_id !== '0' ? a.body.ecosystem_id : null
        expect(v.ecosystem_id).toBe(network ? null : eco)
        expect(v.corporation_id).toBe(network || eco !== null ? null : a.attrs.corporation_id)
        expect(v.subject).toBe(network ? 'NETWORK' : eco !== null ? 'ECOSYSTEM' : 'CORPORATION')
        if (h - 1 >= w.firstHeight) expectProblem(await getAt(fx, P(id), h - 1), 404)
      }
    )

    eachGf(docs.map((i) => [i.height, i.entity_key, i.changes.gfv_id]))(
      'block %i: document %s of version %s is created with the message language, url and digest',
      async (h, gfd, gfv) => {
        // one block can add a document and update it again: the language is the first message's, url and digest the last's
        const same = adds.filter((x) => x.height === h && x.attrs.gfd_id === gfd)
        const a = same[0]
        const z = same[same.length - 1]
        const v = expectOk(await getAt(fx, P(gfv), h)).version
        const d = v.documents.find((x: any) => x.id === gfd)
        expect(d).toBeDefined()
        expect(d.language).toBe(a.body.doc_language)
        expect(d.url).toBe(z.body.doc_url)
        expect(d.digest_sri).toBe(z.body.doc_digest_sri)
        expect(d.created).toBe(wholeSeconds(a.timeRaw))
        // L2125 the last add that set url and digest_sri: this one
        expect(d.modified).toBe(a.time)
        expect(d.gfv_id).toBe(gfv)
      }
    )

    eachGf(updated.map((i) => [i.height, i.entity_key]))(
      'block %i: document %s is updated: new url and digest, language and created kept, modified = block time',
      async (h, gfd) => {
        // a block can update the same document twice: the last message wins
        const a = adds.filter((x) => x.height === h && x.attrs.gfd_id === gfd).pop() as NonNullable<
          ReturnType<typeof adds.find>
        >
        const gfv = w.stateAt(h).gfd[gfd].gfv_id
        if (h - 1 < w.firstHeight) return
        const before = expectOk(await getAt(fx, P(gfv), h - 1)).version.documents.find((x: any) => x.id === gfd)
        const after = expectOk(await getAt(fx, P(gfv), h)).version.documents.find((x: any) => x.id === gfd)
        expect(after.url).toBe(a.body.doc_url)
        expect(after.digest_sri).toBe(a.body.doc_digest_sri)
        expect(after.modified).toBe(a.time)
        // a document created by an earlier message of the same block has no earlier state
        if (before !== undefined) {
          expect(after.language).toBe(before.language)
          expect(after.created).toBe(before.created)
          expect(after.modified).not.toBe(before.modified)
        }
        // a version holds one document per language: the update added none (the block may add others)
        const docs = Object.values(w.stateAt(h).gfd).filter((d) => d.gfv_id === gfv)
        expect(expectOk(await getAt(fx, P(gfv), h)).version.documents).toHaveLength(docs.length)
      }
    )

    it('L2157 a tag in another ASCII case updates the document and the document keeps its first spelling', async () => {
      const cases = adds.filter((a) => {
        if (a.height - 1 < w.firstHeight) return false
        const s = w.stateAt(a.height - 1)
        return Object.values(s.gfd).some(
          (d) =>
            d.gfv_id === a.attrs.gfv_id &&
            d.language !== a.body.doc_language &&
            fold(d.language) === fold(a.body.doc_language)
        )
      })
      for (const a of cases) {
        const s = w.stateAt(a.height - 1)
        const old = Object.values(s.gfd).find(
          (d) => d.gfv_id === a.attrs.gfv_id && fold(d.language) === fold(a.body.doc_language)
        ) as any
        expect(a.attrs.gfd_id).toBe(old.id)
        const v = expectOk(await getAt(fx, P(a.attrs.gfv_id), a.height)).version
        const d = v.documents.find((x: any) => x.id === old.id)
        expect(d.language).toBe(old.language)
        expect(d.url).toBe(a.body.doc_url)
        expect(v.documents.filter((x: any) => fold(x.language) === fold(old.language))).toHaveLength(1)
      }
    })
  })

  describe('L2155 preferred_language: this language, else the owner language, else the earliest', () => {
    it.each(ids.map((id) => [id]))('gfv %s: one document per call, chosen as the spec says', async (id) => {
      const s = w.stateAt(w.lastHeight)
      const docs = w.docsOf(s, id)
      const owner = w.ownerLanguage(s, s.gfv[id], w.lastHeight)
      const prefs = new Set<string>(['en', 'EN', 'fr', 'FR-CA', 'de', 'xx-YY', 'zz'])
      for (const d of docs) {
        prefs.add(d.language)
        prefs.add(d.language.toUpperCase())
        prefs.add(d.language.toLowerCase())
      }
      if (owner) prefs.add(owner)
      for (const pref of prefs) {
        const want = w.gfvJson(w.lastHeight, id, pref)
        expect(want.documents).toHaveLength(1)
        const got = expectOk(await getAt(fx, `${P(id)}?preferred_language=${encodeURIComponent(pref)}`)).version
        expect({ pref, got }).toEqual({ pref, got: want })
      }
    })

    it('the response keeps every other field when a language is chosen', async () => {
      const id = ids[ids.length - 1]
      const all = expectOk(await getAt(fx, P(id))).version
      const one = expectOk(await getAt(fx, `${P(id)}?preferred_language=en`)).version
      const { documents: _a, ...restAll } = all
      const { documents: _b, ...restOne } = one
      expect(restOne).toEqual(restAll)
    })

    it('without preferred_language every document is returned, with it exactly one', async () => {
      for (const id of ids) {
        const n = w.docsOf(w.stateAt(w.lastHeight), id).length
        expect(expectOk(await getAt(fx, P(id))).version.documents).toHaveLength(n)
        expect(expectOk(await getAt(fx, `${P(id)}?preferred_language=en`)).version.documents).toHaveLength(1)
      }
    })

    it('the owner language is read at the response block', async () => {
      for (const h of spread(interesting(w), 6)) {
        for (const id of ids.slice(0, 40)) {
          const want = w.gfvJson(h, id, 'qq')
          if (!want) continue
          const got = expectOk(await getAt(fx, `${P(id)}?preferred_language=qq`, h)).version
          expect(got).toEqual(want)
        }
      }
    })
  })

  describe('L2111-2129 the first genesis (A3): NGF version 1 and the corporation versions 1 carry the genesis time', () => {
    const g = chains[0].appState.gf
    const zero = (g.versions as any[]).filter((v) => v.created === ZERO_TIME)
    const first = chains[0].initialHeight
    const t = wholeSeconds(chains[0].genesisTimeRaw)
    // m0g starts from an export, which carries no zero date
    if (zero.length === 0 && ds.name !== 'm0g')
      it('the export holds versions with the zero date', () => expect(zero.length).toBeGreaterThan(0))
    const run = zero.length > 0 ? it : it.skip

    run(
      'every version exported with the zero date is created at the truncated genesis time and active from it',
      async () => {
        for (const v of zero) {
          const got = expectOk(await getAt(fx, P(v.id), first)).version
          expect([got.created, got.active_since]).toEqual([t, t])
          expect(got.created).not.toBe(ZERO_TIME)
          expect(got.in_force).toBe(true)
          expect(got.acceptance_deadline).toBeNull()
          expect(got.in_force_until).toBeNull()
          expect(got.version).toBe(1)
        }
      }
    )

    run('their documents are created at the same time and have no add: modified = created', async () => {
      for (const v of zero) {
        const got = expectOk(await getAt(fx, P(v.id), first)).version
        const mine = (g.documents as any[]).filter((d) => String(d.gfv_id) === String(v.id))
        expect(got.documents.map((d: any) => d.id)).toEqual(mine.map((d) => String(d.id)))
        for (const d of got.documents) {
          expect(d.created).toBe(t)
          expect(d.modified).toBe(t)
        }
      }
    })

    run(
      'the network version has no owner and is in force at the first block; the corporations versions belong to their corporation',
      async () => {
        const ngf = g.network_governance.network_governance_framework_versions[0]
        const v = expectOk(await getAt(fx, P(ngf), first)).version
        expect([v.subject, v.ecosystem_id, v.corporation_id, v.version]).toEqual(['NETWORK', null, null, 1])
        for (const z of zero.filter((x) => String(x.id) !== ngf)) {
          const c = expectOk(await getAt(fx, P(z.id), first)).version
          expect(c.subject).toBe('CORPORATION')
          expect(c.corporation_id).toBe(String(z.corporation_id))
        }
      }
    )
  })

  describe('L2139 versions created with a corporation or an ecosystem: version 1, active from creation, no deadline', () => {
    const creates = [...rawEvents(chains, 'co', 'create_corporation'), ...rawEvents(chains, 'ec', 'create_ecosystem')]

    it.each(
      spread(
        creates.map((_e, i) => i),
        14
      ).map((i) => [i])
    )('create event #%i: gfv and gfd of the event are served at its block', async (i) => {
      const e = creates[i]
      const v = expectOk(await getAt(fx, P(e.attrs.gfv_id), e.height)).version
      const t = wholeSeconds(e.timeRaw)
      expect([v.version, v.created, v.active_since, v.acceptance_deadline, v.in_force]).toEqual([1, t, t, null, true])
      if (e.attrs.ecosystem_id) expect([v.ecosystem_id, v.corporation_id]).toEqual([e.attrs.ecosystem_id, null])
      else expect([v.ecosystem_id, v.corporation_id]).toEqual([null, e.attrs.corporation_id])
      expect(v.documents).toHaveLength(1)
      const d = v.documents[0]
      expect(d.id).toBe(e.attrs.gfd_id)
      expect([d.created, d.language, d.url, d.digest_sri]).toEqual([
        t,
        e.body.language,
        e.body.doc_url,
        e.body.doc_digest_sri,
      ])
      expect(d.modified).toBe(t)
      if (e.height - 1 >= w.firstHeight) expectProblem(await getAt(fx, P(e.attrs.gfv_id), e.height - 1), 404)
    })
  })

  describe('L2161, Q7 errors and parameters', () => {
    it('404 when no version has that id at the response block', async () => {
      const max = Math.max(...ids.map(Number))
      expectProblem(await getAt(fx, P(max + 1)), 404)
      expectProblem(await getAt(fx, P(1000000)), 404)
    })

    it('404 for a version created later when the header points before its creation', async () => {
      const id = ids[ids.length - 1]
      const h = changePoints(w, id)[0]
      if (h - 1 >= w.firstHeight) expectProblem(await getAt(fx, P(id), h - 1), 404)
    })

    it.each(['abc', '-1', '1.5', '1e3', '0x10', '18446744073709551616', '%20'])('400 for the path id %j', async (v) => {
      expect(expectOk(await getAt(fx, P(ids[0]))).version.id).toBe(ids[0])
      expectProblem(await getAt(fx, P(v)), 400)
    })

    it.each([
      'bogus=1',
      'limit=1',
      'min_id=1',
      'sort=id',
      'gf_data=ALL',
      'at=2026-12-15T00:00:00Z',
    ])('400 for the parameter %s', async (q) => {
      expect(expectOk(await getAt(fx, P(ids[0]))).version.id).toBe(ids[0])
      expectProblem(await getAt(fx, `${P(ids[0])}?${q}`), 400)
    })

    it('At-Block-Height below the first block, above the last, zero and non-numeric are 400', async () => {
      expect(expectOk(await getAt(fx, P(ids[0]))).block_height).toBe(String(w.lastHeight))
      for (const v of [String(w.firstHeight - 1), String(w.lastHeight + 1), '0', 'abc', '-1']) {
        expectProblem(await get(fx.api, P(ids[0]), { [AT]: v }), 400)
      }
    })

    it('At-Block-Height at the first block serves the seeded state', async () => {
      const first = ids.find((id) => w.gfvJson(w.firstHeight, id))
      expect(first).toBeDefined()
      const body = expectOk(await get(fx.api, P(first as string), at(w.firstHeight)))
      expect(body.block_height).toBe(String(w.firstHeight))
    })
  })
})
