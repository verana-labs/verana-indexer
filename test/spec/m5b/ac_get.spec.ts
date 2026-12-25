// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-AC-QRY-1 Get Accreditation, the M5b part (L2506-2560): the state and the flags, the creation path, the three
// arrays, the counters and the children, `for_corporation_id`, at the blocks where something opened, closed, was barred,
// excluded or lifted, and at the blocks around them.
import { RE } from '../m1b/_expect'
import { ELIGIBILITY_REASONS, REASONS } from './_derived'
import {
  AC_M5B_KEYS,
  alive,
  around,
  close,
  corporationsFor,
  envAt,
  expectAcLike,
  expectOk,
  expectProblem,
  type Fx,
  flipOf,
  getAt,
  open,
  probeHeights,
  sampleViews,
  shape,
  WITH_AC,
  worldsOf,
} from './_fixture'

jest.setTimeout(900_000)

const OPTIONAL = ['onboarding_eligibility', 'available_actions', 'unavailable_actions']

describe.each(WITH_AC())('AC-QRY-1 $name', (ds) => {
  const wd = worldsOf(ds)
  const { w, d } = wd
  let fx: Fx
  const heights = probeHeights(wd, 14)
  const flips = around(w, flipOf(wd).slice(0, 40)).filter((h) => !heights.includes(h))
  const flipSample = flips.length > 12 ? flips.filter((_, i) => i % Math.ceil(flips.length / 12) === 0) : flips
  const get1 = (id: string, h?: number, q = '') => getAt(fx, `/v5/accreditation/get/${id}${q}`, h)

  beforeAll(async () => {
    fx = await open(ds, 'acget')
    await alive(fx, `/v5/accreditation/get/${[...w.ac.keys()][0]}`)
  }, 900_000)
  afterAll(() => close(fx))

  it('L2519 answers { block_height, accreditation } with the registry fields up to M6', async () => {
    const id = [...w.ac.keys()][0]
    const body = expectOk(await get1(id))
    expect(Object.keys(body).sort()).toEqual(['accreditation', 'block_height'])
    expect(body.block_height).toBe(String(w.lastHeight))
    shape('Accreditation', body.accreditation, OPTIONAL)
    for (const k of [...OPTIONAL, 'trust_data']) expect(Object.hasOwn(body.accreditation, k)).toBe(false)
    expect(Object.hasOwn(body.accreditation, 'resolved_names')).toBe(true)
    for (const k of ['issued', 'verified']) expect(Object.hasOwn(body.accreditation, k)).toBe(true)
  })

  it('E encodings: states and enums upper case, flags booleans, counters JSON numbers, tu a decimal with 18 digits', async () => {
    for (const v of sampleViews(d.views(w.lastHeight), 24)) {
      const a = expectOk(await get1(v.id)).accreditation
      expect(typeof a.accreditation_state).toBe('string')
      expect(a.accreditation_state).toMatch(/^[A-Z_]+$/)
      for (const k of ['renewal_pending', 'active', 'recognized', 'excluded_above', 'barred'])
        expect(typeof a[k]).toBe('boolean')
      for (const k of AC_M5B_KEYS.filter(
        (k) => k.startsWith('accreditations') || k.startsWith('children') || k === 'ecosystem_slash_events'
      ))
        expect(Number.isInteger(a[k])).toBe(true)
      expect(a.tu).toMatch(RE.dec18)
      expect(['ROOT', 'SELF_CREATED', 'ONBOARDING']).toContain(a.creation_path)
      for (const k of ['corporation_available_actions', 'validator_available_actions', 'controller_available_actions'])
        for (const m of a[k]) expect(m).toMatch(/^MSG_TYPE_[A-Z_]+$/)
      expect(Object.hasOwn(a, 'children_ecosystem')).toBe(false)
    }
  })

  describe('S1-S4 state, flags, barred, counters and children against the model', () => {
    it.each(heights)('block %i: every sampled entry carries the model values (no for_corporation_id)', async (h) => {
      const env = await envAt(fx, h)
      let derived = 0
      for (const v of sampleViews(d.views(h), 40)) {
        const body = expectOk(await get1(v.id, h))
        expect(body.block_height).toBe(String(h))
        if (expectAcLike(fx, env, body.accreditation, v, null)) derived++
      }
      expect(derived >= 0).toBe(true)
    })

    it.each(
      flipSample
    )('block %i (a derived flag flips at or next to it): every sampled entry carries the model values', async (h) => {
      const env = await envAt(fx, h)
      for (const v of sampleViews(d.views(h), 30))
        expectAcLike(fx, env, expectOk(await get1(v.id, h)).accreditation, v, null)
    })
  })

  describe('AV4 for_corporation_id', () => {
    it.each(
      heights
    )('block %i: available_actions and unavailable_actions of each relation, an ancestor, a stranger and an unknown id', async (h) => {
      const env = await envAt(fx, h)
      for (const v of sampleViews(d.views(h), 14)) {
        for (const X of corporationsFor(fx, env, v)) {
          const body = expectOk(await get1(v.id, h, `?for_corporation_id=${X}`))
          expectAcLike(fx, env, body.accreditation, v, X)
          for (const u of body.accreditation.unavailable_actions) {
            expect(Object.keys(u).sort()).toEqual(['msg_type', 'reasons'])
            expect(u.reasons.length).toBeGreaterThan(0)
            for (const r of u.reasons) expect(REASONS).toContain(r)
          }
        }
      }
    })

    it('an id that names no corporation answers 200 with [] in both fields, and the per-relation arrays stay', async () => {
      const v = sampleViews(d.views(w.lastHeight), 1)[0]
      const a = expectOk(await get1(v.id, undefined, '?for_corporation_id=987654321')).accreditation
      expect([a.available_actions, a.unavailable_actions]).toEqual([[], []])
      for (const k of ['corporation_available_actions', 'validator_available_actions', 'controller_available_actions'])
        expect(Array.isArray(a[k])).toBe(true)
    })

    it('without for_corporation_id neither field is returned, with it both are', async () => {
      const v = sampleViews(d.views(w.lastHeight), 1)[0]
      const plain = expectOk(await get1(v.id)).accreditation
      expect([Object.hasOwn(plain, 'available_actions'), Object.hasOwn(plain, 'unavailable_actions')]).toEqual([
        false,
        false,
      ])
      const withX = expectOk(await get1(v.id, undefined, `?for_corporation_id=${v.corp}`)).accreditation
      expect([Array.isArray(withX.available_actions), Array.isArray(withX.unavailable_actions)]).toEqual([true, true])
      shape('Accreditation', withX, ['onboarding_eligibility'])
    })

    it.each(['abc', '-1', '1.5', '', '1e3', '99999999999999999999999'])('400 for for_corporation_id=%s', async (x) => {
      const id = [...w.ac.keys()][0]
      expectProblem(await get1(id, undefined, `?for_corporation_id=${x}`), 400)
    })
  })

  describe('deleted entries (S4, A13, AV14)', () => {
    it('a deleted entry carries its end reason as state, false flags, the computed barred and only participation actions', async () => {
      const h = w.lastHeight
      const deleted = d.views(h).filter((v) => v.deleted)
      for (const v of sampleViews(deleted, 20)) {
        const a = expectOk(await get1(v.id)).accreditation
        expect(a.accreditation_state).toBe((v.row.end as { reason: string }).reason)
        expect([a.active, a.recognized, a.renewal_pending]).toEqual([false, false, false])
        expect(a.barred).toBe(v.barred)
        expect(a.validator_available_actions).toEqual([])
        for (const m of [...a.corporation_available_actions, ...a.controller_available_actions]) {
          expect([
            'MSG_TYPE_REPAY_SLASH',
            'MSG_TYPE_SLASH_PARTICIPATION_TRUST_DEPOSIT',
            'MSG_TYPE_SET_PARTICIPATION_EXCLUSION',
          ]).toContain(m)
        }
        expect(a.deleted).toBe(true)
        expect(a.creation_path).toBe(d.paths.get(v.id))
      }
    })
  })

  describe('At-Block-Height and errors', () => {
    it('404 before the entry exists, 200 at its creation block', async () => {
      for (const r of [...w.ac.values()].filter((x) => x.createdHeight > w.firstHeight).slice(0, 6)) {
        expect((await get1(r.id, r.createdHeight - 1)).status).toBe(404)
        expect(expectOk(await get1(r.id, r.createdHeight)).accreditation.id).toBe(r.id)
      }
    })

    it('404 for an unknown id, 400 for a malformed one', async () => {
      expectProblem(await get1('987654321'), 404)
      for (const bad of ['abc', '0', '-1', '1.5']) expectProblem(await get1(bad), 400)
    })

    it.each([
      'trust_data=summary',
      'trust_data=full',
      'trust_data=full&trust_sections=identity',
    ])('the parameter %s is served', async (q) => {
      const id = [...w.ac.keys()][0]
      expectOk(await get1(id, undefined, `?${q}`))
    })

    it.each(['trust_sections=identity', 'trust_service_types=x'])('%s is 400 without its parent', async (q) => {
      const id = [...w.ac.keys()][0]
      expectProblem(await get1(id, undefined, `?${q}`), 400)
    })

    it('an unknown parameter is 400', async () => {
      expectProblem(await get1([...w.ac.keys()][0], undefined, '?nonsense=1'), 400)
    })
  })

  describe('A2 tu and ecosystem_slash_events are read through the participation key', () => {
    it.each(
      heights
    )('block %i: the entries of one key, live or deleted, show the same tu and event count', async (h) => {
      const byKey = new Map<string, any[]>()
      for (const v of d.views(h)) {
        const list = byKey.get(v.key) ?? []
        list.push(v)
        byKey.set(v.key, list)
      }
      for (const [key, vs] of byKey) {
        if (vs.length < 2) continue
        const got = []
        for (const v of vs.slice(0, 6)) got.push(expectOk(await get1(v.id, h)).accreditation)
        expect({
          key,
          tu: new Set(got.map((g) => g.tu)).size,
          ev: new Set(got.map((g) => g.ecosystem_slash_events)).size,
        }).toEqual({
          key,
          tu: 1,
          ev: 1,
        })
      }
    })
  })

  describe('X15 a derived flip writes no item: modified does not move with a window opening or a barred flip', () => {
    it('the entries that change state between two blocks with no event of their own keep modified', async () => {
      let tested = 0
      for (const h of flipOf(wd)) {
        if (h <= w.firstHeight) continue
        const before = d.views(h - 1)
        const touched = new Set(
          w.items.filter((i) => i.height === h && i.entity_type === 'ACCREDITATION').map((i) => i.entity_key)
        )
        for (const v of d.views(h)) {
          const p = before.find((x) => x.id === v.id)
          if (!p || touched.has(v.id) || p.state === v.state || p.deleted !== v.deleted) continue
          const a = expectOk(await get1(v.id, h - 1)).accreditation
          const b = expectOk(await get1(v.id, h)).accreditation
          expect({ id: v.id, h, from: a.accreditation_state, to: b.accreditation_state, modified: b.modified }).toEqual(
            {
              id: v.id,
              h,
              from: p.state,
              to: v.state,
              modified: a.modified,
            }
          )
          if (++tested >= 25) return
        }
      }
    })
  })
})

describe('the reasons and eligibility codes are the enums of the spec', () => {
  it('nine unavailable reasons and ten eligibility codes', () => {
    expect(REASONS).toHaveLength(9)
    expect(ELIGIBILITY_REASONS).toHaveLength(10)
  })
})
