// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The counters of ES-QRY-1/-2, CS-QRY-1/-2 and CO-QRY-1/-2 (L399-428 Standard List Filters, L2355, L1747): the fields of
// the objects, the bounds on them (lower inclusive, upper exclusive), and the fields that follow with them
// (`pending_validations`, `active_root_accreditation_id`, `fiat_value`).
import {
  alive,
  around,
  at,
  close,
  expectOk,
  expectProblem,
  type Fx,
  flipOf,
  get,
  getAt,
  open,
  pages,
  pick,
  probeHeights,
  shape,
  spread,
  worldsOf,
} from './_fixture'
import { DATASETS, dec, decOut } from './_recording'

jest.setTimeout(900_000)

const ES = '/v5/ecosystem'
const CS = '/v5/credential-schema'
const CO = '/v5/corporation'

const ROLES = ['ecosystem', 'issuer_grantor', 'issuer', 'verifier_grantor', 'verifier', 'holder']
const ACC = ['accreditations', ...ROLES.map((r) => `accreditations_${r}`)]
const CO_OPTIONAL = [
  'group',
  'open_proposals',
  'versions',
  'trust_deposit',
  'sponsor_corporation_id',
  'accepted_ngf_version',
  'acceptance_deadline',
  'active_version',
]
// L408-418: the Standard List Filters name `participations` and its bounds only, no per-role pair
const BOUNDED = [...ACC, 'participations', 'tu', 'ecosystem_slash_events']

describe.each(DATASETS)('counters $name', (ds) => {
  const wd = worldsOf(ds)
  const { w, d } = wd
  let fx: Fx
  const heights = spread(probeHeights(wd, 12), 8)
  const flips = around(w, flipOf(wd).slice(0, 40))
  const flipSample = flips.length > 8 ? flips.filter((_, i) => i % Math.ceil(flips.length / 8) === 0) : flips
  const all = [...new Set([...heights, ...flipSample])].sort((a, b) => a - b)
  const hs = (h: number) => at(h)
  const rows = (path: string, field: string, h: number, q = '') => pages(fx, path, field, q, hs(h))

  beforeAll(async () => {
    fx = await open(ds, 'counters')
    await alive(fx, `${ES}/list`)
  }, 900_000)
  afterAll(() => close(fx))

  // A bound the model can answer: values below, at and above the ones present, a bound of 0 and a bound over the maximum
  function thresholds(values: bigint[], unit: bigint): bigint[] {
    const set = new Set<bigint>([0n, unit])
    const nz = [...new Set(values.filter((v) => v > 0n))].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0))
    if (nz.length > 0) {
      set.add(nz[0])
      set.add(nz[Math.floor(nz.length / 2)])
      set.add(nz[nz.length - 1])
      set.add(nz[nz.length - 1] + unit)
    }
    return [...set].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0))
  }
  const val = (c: Record<string, any>, k: string): bigint => (k === 'tu' ? dec(c.tu) : BigInt(c[k]))
  const bound = (k: string, t: bigint): string => (k === 'tu' ? decOut(t) : String(t))
  const unitOf = (k: string): bigint => (k === 'tu' ? 10n ** 18n : 1n)

  describe.each([
    ['ES', `${ES}/list`, 'ecosystems', (id: string, h: number) => d.ecoCounters(id, h)],
    ['CS', `${CS}/list`, 'schemas', (id: string, h: number) => d.schemaCounters(id, h)],
  ] as const)('%s list and bounds', (name, path, field, counters) => {
    it('every object carries the counters the model gives at the block, as numbers, with tu a decimal string', async () => {
      for (const h of all) {
        const list = await rows(path, field, h)
        for (const o of list) {
          const want = counters(o.id, h)
          expect({ h, id: o.id, ...pick(o, Object.keys(want)) }).toEqual({ h, id: o.id, ...want })
          for (const k of Object.keys(want)) {
            const t = k === 'tu' || k === 'fiat_value' ? 'string' : 'number'
            expect({ h, id: o.id, k, t: typeof o[k] }).toEqual({ h, id: o.id, k, t })
          }
        }
      }
    })

    it('L408 a lower bound keeps the objects at or above it, an upper bound those strictly below it', async () => {
      for (const h of [heights[0], heights[Math.floor(heights.length / 2)], heights[heights.length - 1]]) {
        const list = await rows(path, field, h)
        const model = list.map((o) => ({ id: o.id, c: counters(o.id, h) }))
        for (const k of BOUNDED) {
          for (const t of thresholds(
            model.map((m) => val(m.c, k)),
            unitOf(k)
          )) {
            const lo = await rows(path, field, h, `min_${k}=${encodeURIComponent(bound(k, t))}`)
            expect({ h, k, t: String(t), op: 'min', ids: lo.map((o) => o.id) }).toEqual({
              h,
              k,
              t: String(t),
              op: 'min',
              ids: model.filter((m) => val(m.c, k) >= t).map((m) => m.id),
            })
            const hi = await rows(path, field, h, `max_${k}=${encodeURIComponent(bound(k, t))}`)
            expect({ h, k, t: String(t), op: 'max', ids: hi.map((o) => o.id) }).toEqual({
              h,
              k,
              t: String(t),
              op: 'max',
              ids: model.filter((m) => val(m.c, k) < t).map((m) => m.id),
            })
          }
        }
      }
    })

    it('L408 min and max together bound a half-open range, [x, x) is empty, and a bound combines with another filter by AND', async () => {
      const h = heights[heights.length - 1]
      const list = await rows(path, field, h)
      const model = list.map((o) => ({ id: o.id, c: counters(o.id, h) }))
      for (const k of ['accreditations', 'participations', 'tu']) {
        const vs = model.map((m) => val(m.c, k))
        const ts = thresholds(vs, unitOf(k))
        const lo = ts[Math.floor(ts.length / 3)]
        const hi = ts[ts.length - 1]
        const got = await rows(path, field, h, `min_${k}=${bound(k, lo)}&max_${k}=${bound(k, hi)}`)
        expect(got.map((o) => o.id)).toEqual(
          model.filter((m) => val(m.c, k) >= lo && val(m.c, k) < hi).map((m) => m.id)
        )
        expect(await rows(path, field, h, `min_${k}=${bound(k, lo)}&max_${k}=${bound(k, lo)}`)).toEqual([])
        const others = ['accreditations', 'participations'].filter((x) => x !== k).map((x) => `min_${x}=0`)
        const two = await rows(path, field, h, [`min_${k}=${bound(k, lo)}`, ...others].join('&'))
        expect(two.map((o) => o.id)).toEqual(model.filter((m) => val(m.c, k) >= lo).map((m) => m.id))
      }
    })

    it('L408 bounds at flip heights follow the counters at that block', async () => {
      for (const h of flipSample.slice(0, 6)) {
        const list = await rows(path, field, h)
        const model = list.map((o) => ({ id: o.id, c: counters(o.id, h) }))
        for (const k of ['accreditations', 'accreditations_issuer', 'participations', 'tu']) {
          const t = bound(k, unitOf(k))
          const got = await rows(path, field, h, `min_${k}=${t}`)
          expect({ h, k, ids: got.map((o) => o.id) }).toEqual({
            h,
            k,
            ids: model.filter((m) => val(m.c, k) >= unitOf(k)).map((m) => m.id),
          })
        }
      }
    })

    it.each([
      ['not a number', 'abc'],
      ['negative', '-1'],
      ['fractional', '1.5'],
      ['empty', ''],
      ['beyond uint64', '18446744073709551616'],
    ])('400 for a counter bound that is %s', async (_, v) => {
      await alive(fx, path)
      for (const k of [
        'min_accreditations',
        'max_accreditations_issuer',
        'min_participations',
        'max_participations_holder',
      ])
        expectProblem(await get(fx.api, `${path}?${k}=${encodeURIComponent(v)}`), 400)
    })

    it.each([
      ['not a decimal', 'abc'],
      ['negative', '-1.000000000000000000'],
      ['empty', ''],
    ])('400 for a tu bound that is %s', async (_, v) => {
      await alive(fx, path)
      for (const k of ['min_tu', 'max_tu'])
        expectProblem(await get(fx.api, `${path}?${k}=${encodeURIComponent(v)}`), 400)
    })

    // L414-415: issued and verified are bounded like the other counters
    it.each(['issued', 'verified'])('the bounds on %s are served: lower inclusive, upper exclusive', async (f) => {
      const h = heights[heights.length - 1]
      const list = await rows(path, field, h)
      for (const n of [0, 1, 2]) {
        const lo = await rows(path, field, h, `min_${f}=${n}`)
        expect(lo.map((o) => o.id)).toEqual(list.filter((o) => o[f] >= n).map((o) => o.id))
        const hi = await rows(path, field, h, `max_${f}=${n}`)
        expect(hi.map((o) => o.id)).toEqual(list.filter((o) => o[f] < n).map((o) => o.id))
      }
    })

    it('the trust parameters: served on the ES list, unknown parameters on the CS list', async () => {
      await alive(fx, path)
      const served = name === 'ES'
      for (const q of [
        'trusted=true',
        'trust_data=summary',
        'trust_data=full&trust_sections=services&trust_service_types=X',
      ]) {
        const res = await get(fx.api, `${path}?${q}`)
        if (served) expectOk(res)
        else expectProblem(res, 400)
      }
      for (const q of ['q=a', 'trust_sections=services', 'trust_service_types=X'])
        expectProblem(await get(fx.api, `${path}?${q}`), 400)
    })
  })

  describe('ES objects', () => {
    it('ES-QRY-1 a Get carries the counters, the slash events and fiat_value, and its shape is that of M5b', async () => {
      for (const h of all) {
        const list = await rows(`${ES}/list`, 'ecosystems', h)
        for (const o of list.length > 4 ? [list[0], list[list.length - 1]] : list) {
          const body = expectOk(await getAt(fx, `${ES}/get/${o.id}`, h))
          shape('Ecosystem', body.ecosystem)
          const want = d.ecoCounters(o.id, h)
          expect({ h, id: o.id, ...pick(body.ecosystem, Object.keys(want)) }).toEqual({ h, id: o.id, ...want })
          expect({ h, id: o.id, ...pick(o, Object.keys(want)) }).toEqual({ h, id: o.id, ...want })
          for (const k of ['issued', 'verified']) expect(Object.hasOwn(body.ecosystem, k)).toBe(true)
        }
      }
    })

    it('fiat_value is tu times the exchange rate of the block, rounded down', async () => {
      for (const h of all) {
        const list = await rows(`${ES}/list`, 'ecosystems', h)
        const peg = w.epochState(h).peg
        for (const o of list)
          expect({ h, id: o.id, f: o.fiat_value }).toEqual({ h, id: o.id, f: decOut((dec(o.tu) * peg) / 10n ** 18n) })
      }
    })

    it('an ecosystem with no entry and no deposit has every counter at 0 and tu "0.000000000000000000"', async () => {
      const h = heights[0]
      for (const o of await rows(`${ES}/list`, 'ecosystems', h)) {
        const want = d.ecoCounters(o.id, h)
        if (BOUNDED.some((k) => (k === 'tu' ? dec(want.tu) !== 0n : BigInt(want[k]) !== 0n))) continue
        for (const k of BOUNDED)
          expect({ id: o.id, k, v: o[k] }).toEqual({ id: o.id, k, v: k === 'tu' ? '0.000000000000000000' : 0 })
        expect(o.fiat_value).toBe('0.000000000000000000')
      }
    })
  })

  describe('CS objects', () => {
    it('CS-QRY-1 a Get carries the counters and the active root, and its shape is that of M5b', async () => {
      for (const h of all) {
        const list = await rows(`${CS}/list`, 'schemas', h)
        for (const o of list.length > 4 ? [list[0], list[list.length - 1]] : list) {
          const body = expectOk(await getAt(fx, `${CS}/get/${o.id}`, h))
          shape('CredentialSchema', body.schema)
          const want = { ...d.schemaCounters(o.id, h), active_root_accreditation_id: d.activeRoot(o.id, h) }
          expect({ h, id: o.id, ...pick(body.schema, Object.keys(want)) }).toEqual({ h, id: o.id, ...want })
          expect({ h, id: o.id, ...pick(o, Object.keys(want)) }).toEqual({ h, id: o.id, ...want })
        }
      }
    })

    it('active_root_accreditation_id is the id of the ACTIVE ecosystem entry of the schema, or null', async () => {
      const seen = new Set<string>()
      for (const h of all) {
        for (const o of await rows(`${CS}/list`, 'schemas', h)) {
          const want = d.activeRoot(o.id, h)
          expect({ h, id: o.id, r: o.active_root_accreditation_id }).toEqual({ h, id: o.id, r: want })
          seen.add(want === null ? 'null' : 'id')
          if (want !== null) {
            const a = expectOk(await getAt(fx, `/v5/accreditation/get/${want}`, h)).accreditation
            expect({ h, id: want, s: a.accreditation_state, r: a.role, c: a.schema_id }).toEqual({
              h,
              id: want,
              s: 'ACTIVE',
              r: 'ECOSYSTEM',
              c: o.id,
            })
          }
        }
      }
      // a dataset with no schema has nothing to see
      expect(seen.size > 0).toBe(d.schemas.size > 0)
    })

    it('a Get of a schema that has no entry yet carries null, never a missing key', async () => {
      for (const h of all) {
        for (const o of await rows(`${CS}/list`, 'schemas', h))
          expect(Object.hasOwn(o, 'active_root_accreditation_id')).toBe(true)
      }
    })
  })

  describe('CO objects', () => {
    it('CO-QRY-1/-2 a corporation carries the fourteen counters and pending_validations, as numbers', async () => {
      for (const h of all) {
        const list = await rows(`${CO}/list`, 'corporations', h)
        for (const o of list) {
          const want = { ...d.corpCounters(o.id, h), pending_validations: d.tasksOf(o.id, h).length }
          expect({ h, id: o.id, ...pick(o, Object.keys(want)) }).toEqual({ h, id: o.id, ...want })
          for (const k of Object.keys(want))
            expect({ h, id: o.id, k, t: typeof o[k] }).toEqual({ h, id: o.id, k, t: 'number' })
        }
        for (const o of list.length > 4 ? [list[0], list[Math.floor(list.length / 2)], list[list.length - 1]] : list) {
          const body = expectOk(await getAt(fx, `${CO}/get/${o.id}`, h))
          shape('Corporation', body.corporation, CO_OPTIONAL)
          const { versions: _v, ...got } = body.corporation
          expect({ h, id: o.id, c: got }).toEqual({ h, id: o.id, c: o })
        }
      }
    })

    it('pending_validations counts the live pending entries whose live validator the corporation owns', async () => {
      for (const h of all) {
        const pend = await rows('/v5/accreditation/list', 'accreditations', h, 'onboarding_state=PENDING')
        for (const o of await rows(`${CO}/list`, 'corporations', h)) {
          const tasks = d.tasksOf(o.id, h)
          expect({ h, id: o.id, n: o.pending_validations }).toEqual({ h, id: o.id, n: tasks.length })
          if (tasks.length > 0) for (const t of tasks) expect(pend.some((p: any) => p.id === t.id)).toBe(true)
        }
      }
    })

    it('no Corporation field named issued, verified, tu or fiat_value is present (they are not counters of a corporation)', async () => {
      const h = heights[heights.length - 1]
      for (const o of await rows(`${CO}/list`, 'corporations', h))
        for (const k of ['issued', 'verified', 'tu', 'fiat_value', 'ecosystem_slash_events'])
          expect({ id: o.id, k, has: Object.hasOwn(o, k) }).toEqual({ id: o.id, k, has: false })
    })

    it('the list has no counter bound: the parameters of the Standard List Filters answer 400', async () => {
      await alive(fx, `${CO}/list`)
      for (const k of [
        'min_accreditations',
        'max_accreditations',
        'min_participations',
        'min_tu',
        'max_pending_validations',
      ])
        expectProblem(await get(fx.api, `${CO}/list?${k}=1`), 400)
    })
  })
})
