// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-AC-QRY-2 List Accreditations (L2661-2700): every filter against the model, the Standard List Filters on the
// counters, onboarding eligibility, the held and refused parameters, pagination, At-Block-Height.
import { ROLE_FIELD, ROLE_ORDER, type View } from './_derived'
import {
  alive,
  close,
  corporationsFor,
  envAt,
  expectAcLike,
  expectOk,
  expectProblem,
  type Fx,
  getAt,
  ids,
  open,
  probeHeights,
  sampleViews,
  shape,
  WITH_AC,
  worldsOf,
} from './_fixture'
import { expectedList, type Filter, paginationSuite, query } from './_list'

jest.setTimeout(900_000)

const P = '/v5/accreditation/list'
const OPTIONAL = ['onboarding_eligibility', 'available_actions', 'unavailable_actions']
const STATES = [
  'PENDING',
  'FUTURE',
  'ACTIVE',
  'BARRED',
  'EXPIRED',
  'REVOKED',
  'SLASHED',
  'WITHDRAWN',
  'GENESIS_REMOVED',
]
const ROLES = ['ISSUER', 'VERIFIER', 'ISSUER_GRANTOR', 'VERIFIER_GRANTOR', 'ECOSYSTEM', 'HOLDER']
const COUNTERS = [
  'accreditations',
  ...ROLE_ORDER.map((r) => `accreditations_${ROLE_FIELD[r]}`),
  'tu',
  'ecosystem_slash_events',
]

const distinct = <T>(xs: T[], n: number): T[] => [...new Set(xs)].slice(0, n)

describe.each(WITH_AC())('AC-QRY-2 $name', (ds) => {
  const wd = worldsOf(ds)
  const { w, d } = wd
  let fx: Fx
  const all = probeHeights(wd, 8)
  const mid = all[Math.floor(all.length / 2)]
  const heights = [...new Set([w.lastHeight, mid, all[1] ?? w.lastHeight])].sort((a, b) => a - b)
  const list = (q = '', h?: number) => getAt(fx, `${P}${q ? `?${q}` : ''}`, h)

  beforeAll(async () => {
    fx = await open(ds, 'aclist')
    await alive(fx, `${P}?limit=1`)
  }, 900_000)
  afterAll(() => close(fx))

  // The list of a filter at a height against the model
  async function check(h: number, f: Filter, extra = ''): Promise<void> {
    const env = await envAt(fx, h)
    const want = expectedList(fx, env, f)
    const body = expectOk(await list([query(f), 'limit=1024', extra].filter(Boolean).join('&'), h))
    expect({ h, f, ids: ids(body.accreditations) }).toEqual({ h, f, ids: ids(want) })
    expect(body.block_height).toBe(String(h))
    expect(Object.hasOwn(body, 'next_cursor')).toBe(false)
  }

  it('L2693 answers { block_height, accreditations } and every entry has the registry fields of M5b', async () => {
    const body = expectOk(await list('limit=1024'))
    expect(Object.keys(body).sort()).toEqual(['accreditations', 'block_height'])
    expect(body.block_height).toBe(String(w.lastHeight))
    for (const a of body.accreditations.slice(0, 40)) shape('Accreditation', a, OPTIONAL)
    expect(body.accreditations.every((a: any) => !Object.hasOwn(a, 'onboarding_eligibility'))).toBe(true)
  })

  it('S23 the default list is the live entries, newest first; include_deleted=true adds the deleted ones', async () => {
    for (const h of heights) {
      await check(h, {})
      await check(h, { include_deleted: true })
    }
  })

  it('every sampled entry of the list carries the M5b fields of the model', async () => {
    for (const h of heights) {
      const env = await envAt(fx, h)
      const body = expectOk(await list('limit=1024&include_deleted=true', h))
      const by = new Map<string, View>(d.views(h).map((v) => [v.id, v]))
      for (const a of body.accreditations) {
        const v = by.get(a.id) as View
        if (!sampleViews(d.views(h), 60).includes(v)) continue
        expectAcLike(fx, env, a, v, null)
      }
    }
  })

  describe('F1 filters against the model', () => {
    it.each(heights)('block %i: corporation_id, vs_id, vid, schema_id, ecosystem_id, validator ids', async (h) => {
      const vs = d.views(h)
      const env = await envAt(fx, h)
      for (const c of distinct(
        vs.map((v) => v.corp),
        6
      ))
        await check(h, { corporation_id: c })
      for (const x of distinct(
        vs.map((v) => v.st.vs_id),
        6
      ))
        await check(h, { vs_id: x })
      for (const x of distinct(vs.map((v) => env.vid.get(v.st.vs_id) as string).filter(Boolean), 4))
        await check(h, { vid: x })
      await check(h, { vid: 'did:example:not-an-identifier' })
      for (const x of distinct(
        vs.map((v) => v.st.schema_id),
        6
      ))
        await check(h, { schema_id: x })
      for (const x of distinct(
        vs.map((v) => d.ecoOfSchema(v.st.schema_id)),
        6
      ))
        await check(h, { ecosystem_id: x })
      for (const x of distinct(
        vs.map((v) => v.st.validator_accreditation_id).filter((x): x is string => x !== null),
        6
      ))
        await check(h, { validator_accreditation_id: x })
      for (const x of distinct(
        vs
          .map((v) => (v.st.validator_accreditation_id ? d.view(v.st.validator_accreditation_id, h)?.corp : undefined))
          .filter((x): x is string => !!x),
        6
      ))
        await check(h, { validator_corporation_id: x })
    })

    it.each(heights)('block %i: role, accreditation_state, onboarding_state, renewal_pending', async (h) => {
      for (const r of ROLES) await check(h, { role: r })
      for (const s of STATES) await check(h, { accreditation_state: s })
      for (const s of ['PENDING', 'VALIDATED']) await check(h, { onboarding_state: s })
      for (const b of [true, false]) await check(h, { renewal_pending: b })
    })

    it.each(heights)('block %i: only_valid, barred, include_deleted with each state', async (h) => {
      await check(h, { only_valid: true })
      for (const b of [true, false]) await check(h, { barred: b })
      await check(h, { barred: true, include_deleted: true })
      for (const s of STATES) await check(h, { accreditation_state: s, include_deleted: true })
    })

    it('L2672 a deleted accreditation_state implies include_deleted=true; a live state with include_deleted adds nothing', async () => {
      const h = w.lastHeight
      for (const s of ['REVOKED', 'SLASHED', 'WITHDRAWN', 'GENESIS_REMOVED']) {
        const withFlag = expectOk(await list(`accreditation_state=${s}&include_deleted=true&limit=1024`, h))
        const without = expectOk(await list(`accreditation_state=${s}&limit=1024`, h))
        expect(ids(without.accreditations)).toEqual(ids(withFlag.accreditations))
        for (const a of without.accreditations) expect(a.accreditation_state).toBe(s)
      }
    })

    it.each(heights)('block %i: when, min_effective_until, max_effective_until, modified_after', async (h) => {
      const vs = d.views(h)
      const times = distinct(
        vs.flatMap((v) => [v.st.effective_from, v.st.effective_until]).filter((x): x is string => x !== null),
        8
      )
      const blockTime = w.timeOf(h)
      for (const t of [...times, blockTime]) {
        await check(h, { when: t })
        await check(h, { min_effective_until: t })
        await check(h, { max_effective_until: t })
      }
      if (times.length >= 2)
        await check(h, { min_effective_until: times[0], max_effective_until: times[times.length - 1] })
      for (const t of distinct(
        w.items.filter((i) => i.entity_type === 'ACCREDITATION' && i.height <= h).map((i) => i.time),
        6
      ))
        await check(h, { modified_after: t })
      await check(h, { when: blockTime, include_deleted: true })
    })

    it('L2688 min_effective_until is inclusive, max_effective_until exclusive, a null effective_until never matches', async () => {
      const h = w.lastHeight
      const withEnd = d.views(h).filter((v) => !v.deleted && v.st.effective_until !== null)
      if (withEnd.length === 0) return
      const t = withEnd[0].st.effective_until as string
      const lo = expectOk(await list(`min_effective_until=${encodeURIComponent(t)}&limit=1024`, h)).accreditations
      expect(lo.map((a: any) => a.id)).toContain(withEnd[0].id)
      const hi = expectOk(await list(`max_effective_until=${encodeURIComponent(t)}&limit=1024`, h)).accreditations
      expect(hi.map((a: any) => a.id)).not.toContain(withEnd[0].id)
      for (const a of [...lo, ...hi]) expect(a.effective_until).not.toBeNull()
    })

    it('L2691 modified_after is strict', async () => {
      const h = w.lastHeight
      const rows = expectOk(await list('limit=1024&include_deleted=true', h)).accreditations
      const m = rows[0].modified
      const got = expectOk(
        await list(`modified_after=${encodeURIComponent(m)}&limit=1024&include_deleted=true`, h)
      ).accreditations
      for (const a of got) expect(a.modified > m || a.modified.length !== m.length).toBe(true)
      expect(ids(got)).not.toContain(rows[0].id)
    })

    it('filters combine with AND', async () => {
      const h = w.lastHeight
      const v = sampleViews(d.views(h), 1)[0]
      await check(h, { corporation_id: v.corp, role: v.st.role, schema_id: v.st.schema_id })
      await check(h, { corporation_id: v.corp, accreditation_state: v.state, include_deleted: true })
      await check(h, { role: v.st.role, only_valid: true, barred: false })
    })
  })

  describe('C20 the Standard List Filters on the counters', () => {
    it.each(heights)('block %i: min_ and max_ of each counter, lower inclusive, upper exclusive', async (h) => {
      const views = d.views(h).filter((v) => !v.deleted)
      for (const name of COUNTERS) {
        const values = [...new Set(views.map((v) => String(d.accCounters(v, h)[name])))]
        if (values.length === 0) continue
        const sorted = [...values].sort((a, b) => (name === 'tu' ? Number(a) - Number(b) : Number(a) - Number(b)))
        const lo = sorted[Math.floor(sorted.length / 2)]
        const hi = sorted[sorted.length - 1]
        await check(h, { min: { [name]: lo } })
        await check(h, { max: { [name]: hi } })
        await check(h, { min: { [name]: lo }, max: { [name]: hi } })
      }
      // a bound above every value is an empty list, a zero lower bound keeps everything
      await check(h, { min: { accreditations: '1000000' } })
      await check(h, { min: { accreditations: '0' } })
      await check(h, { max: { tu: '1000000000.000000000000000000' } })
    })

    it('tu bounds are decimal strings', async () => {
      const h = w.lastHeight
      for (const bad of ['abc', '-1', '1e3']) expectProblem(await list(`min_tu=${bad}`, h), 400)
      expectOk(await list('min_tu=0.000000000000000001', h))
    })

    it.each(COUNTERS.filter((c) => c !== 'tu'))('400 for a non-integer bound on %s', async (name) => {
      for (const bad of ['abc', '-1', '1.5']) expectProblem(await list(`min_${name}=${bad}`), 400)
    })

    it.each([
      'min_participations=1',
      'max_participations=1',
    ])('A10 %s is 400 and not applicable to accreditations', async (q) => {
      const res = await list(q)
      expectProblem(res, 400)
      expect(res.json.detail).toBe(`parameter ${q.split('=')[0]} does not apply to accreditations`)
    })
  })

  describe('F2 the trust parameters are served', () => {
    it.each([
      'q=abc',
      'trusted=true',
      'trust_data=summary',
      'trust_data=full&trust_sections=identity',
    ])('%s', async (q) => {
      expectOk(await list(q))
    })

    it.each([
      'trust_sections=identity',
      'trust_service_types=x',
      'trust_data=summary&trust_service_types=x',
    ])('%s is 400', async (q) => {
      expectProblem(await list(q), 400)
    })

    // L414-415: the Standard List Filters on issued and verified are served; lower bound inclusive, upper exclusive
    it.each(['issued', 'verified'])('min_%s and max_%s are served on the counter', async (f) => {
      const all = expectOk(await list('limit=1024')).accreditations
      for (const n of [0, 1, 2]) {
        const lo = expectOk(await list(`min_${f}=${n}&limit=1024`)).accreditations
        expect(ids(lo)).toEqual(ids(all.filter((a: any) => a[f] >= n)))
        const hi = expectOk(await list(`max_${f}=${n}&limit=1024`)).accreditations
        expect(ids(hi)).toEqual(ids(all.filter((a: any) => a[f] < n)))
      }
    })

    it.each([
      'role=NOPE',
      'role=issuer',
      'accreditation_state=NOPE',
      'accreditation_state=active',
      'onboarding_state=DONE',
      'renewal_pending=yes',
      'renewal_pending=1',
      'only_valid=maybe',
      'barred=2',
      'include_deleted=yes',
      'when=abc',
      'when=2026-13-45T00:00:00Z',
      'min_effective_until=abc',
      'max_effective_until=abc',
      'modified_after=abc',
      'corporation_id=abc',
      'vs_id=-1',
      'schema_id=1.5',
      'ecosystem_id=x',
      'validator_accreditation_id=x',
      'validator_corporation_id=x',
      'for_corporation_id=x',
    ])('400 for %s', async (q) => {
      expectProblem(await list(q), 400)
    })
  })

  describe('AV1-AV4 for_corporation_id on the list', () => {
    it.each(
      heights
    )('block %i: the two fields of sampled entries for their relations, a stranger and an unknown id', async (h) => {
      const env = await envAt(fx, h)
      const sample = sampleViews(d.views(h), 8)
      for (const v of sample) {
        for (const X of corporationsFor(fx, env, v).slice(0, 5)) {
          const body = expectOk(
            await list(`vs_id=${v.st.vs_id}&include_deleted=true&limit=1024&for_corporation_id=${X}`, h)
          )
          const row = body.accreditations.find((a: any) => a.id === v.id)
          expectAcLike(fx, env, row, v, X)
        }
      }
    })

    it('every entry of the list carries both fields with for_corporation_id', async () => {
      const body = expectOk(
        await list(`limit=1024&include_deleted=true&for_corporation_id=${d.corpIds(w.lastHeight)[0]}`)
      )
      for (const a of body.accreditations) {
        expect(Array.isArray(a.available_actions)).toBe(true)
        expect(Array.isArray(a.unavailable_actions)).toBe(true)
      }
    })
  })

  describe('AV28-AV29 onboarding eligibility', () => {
    const APPLICANT_ROLES = ['ISSUER_GRANTOR', 'VERIFIER_GRANTOR', 'ISSUER', 'VERIFIER', 'HOLDER']

    it.each(
      heights
    )('block %i: each returned entry carries onboarding_eligibility, null unless its role is the validator role', async (h) => {
      const env = await envAt(fx, h)
      const vs = d.views(h)
      const applicants = distinct([...vs.map((v) => v.st.vs_id), ...[...env.vid.keys()].slice(0, 3)], 5)
      for (const a of applicants) {
        for (const r of APPLICANT_ROLES) {
          const body = expectOk(
            await list(`applicant_vs_id=${a}&applicant_role=${r}&include_deleted=true&limit=1024`, h)
          )
          expect(body.block_height).toBe(String(h))
          for (const row of body.accreditations) {
            expect(Object.hasOwn(row, 'onboarding_eligibility')).toBe(true)
            const v = vs.find((x) => x.id === row.id) as View
            const want = d.eligibility(env, v, a, r)
            if (want === undefined) continue
            if (want === null) expect(row.onboarding_eligibility).toBeNull()
            else {
              expect({ id: row.id, a, r, e: row.onboarding_eligibility }).toEqual({ id: row.id, a, r, e: want })
              expect(Object.keys(row.onboarding_eligibility).sort()).toEqual(['eligible', 'reasons'])
            }
          }
        }
      }
    })

    it('it does not filter: the ids equal those of the same list without the applicant', async () => {
      const h = w.lastHeight
      const a = d.views(h)[0].st.vs_id
      const plain = expectOk(await list('limit=1024', h))
      const withA = expectOk(await list(`limit=1024&applicant_vs_id=${a}&applicant_role=ISSUER`, h))
      expect(ids(withA.accreditations)).toEqual(ids(plain.accreditations))
    })

    it('the filter role still filters the returned entries', async () => {
      const h = w.lastHeight
      const a = d.views(h)[0].st.vs_id
      const body = expectOk(
        await list(`limit=1024&role=ECOSYSTEM&applicant_vs_id=${a}&applicant_role=ISSUER_GRANTOR`, h)
      )
      for (const row of body.accreditations) expect(row.role).toBe('ECOSYSTEM')
    })

    it('400 with only one of the pair, 404 for an unknown applicant entry, 400 for a role outside the five', async () => {
      const a = d.views(w.lastHeight)[0].st.vs_id
      expectProblem(await list(`applicant_vs_id=${a}`), 400)
      expectProblem(await list('applicant_role=ISSUER'), 400)
      expectProblem(await list('applicant_vs_id=987654321&applicant_role=ISSUER'), 404)
      for (const r of ['ECOSYSTEM', 'NOPE', 'issuer'])
        expectProblem(await list(`applicant_vs_id=${a}&applicant_role=${r}`), 400)
      expectProblem(await list('applicant_vs_id=abc&applicant_role=ISSUER'), 400)
    })

    it('404 when the applicant entry does not yet exist at the requested block', async () => {
      const first = await envAt(fx, w.firstHeight)
      const last = await envAt(fx, w.lastHeight)
      const later = [...last.vid.keys()].find((id) => !first.vid.has(id))
      if (later === undefined) return
      expectProblem(await list(`applicant_vs_id=${later}&applicant_role=ISSUER`, w.firstHeight), 404)
      expectOk(await list(`applicant_vs_id=${later}&applicant_role=ISSUER`, w.lastHeight))
    })
  })

  describe('At-Block-Height', () => {
    it.each(
      probeHeights(wd, 12)
    )('block %i: the unfiltered list with deleted entries is the model of that block', async (h) => {
      const body = expectOk(await list('limit=1024&include_deleted=true', h))
      expect(body.block_height).toBe(String(h))
      const env = await envAt(fx, h)
      expect(ids(body.accreditations)).toEqual(ids(expectedList(fx, env, { include_deleted: true })))
    })

    it('an empty list before the first entry is 200', async () => {
      const first = Math.min(...[...w.ac.values()].map((r) => r.createdHeight))
      if (first <= w.firstHeight) return
      expect(expectOk(await list('', first - 1)).accreditations).toEqual([])
    })

    it('400 above the last block, and for a zero height', async () => {
      expectProblem(await list('', w.lastHeight + 1), 400)
      expectProblem(await list('', 0), 400)
    })
  })

  describe('pagination', () => {
    paginationSuite(() => fx, P, 'accreditations', 'include_deleted=true')
  })
})
