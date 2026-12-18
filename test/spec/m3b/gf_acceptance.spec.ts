// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-GF-QRY-3 Get Ecosystem Acceptance (L2185-2209): the row of a corporation for an ecosystem, derived fields,
// At-Block-Height across accept and increase, errors
import { RE } from '../m1b/_expect'
import { expectOk, expectProblem } from '../m1b/_http'
import { alive, close, eachOf, emptyIn, type Fx, getAt, interesting, open, shape, spread, WHOLE_TIME } from './_fixture'
import type { World } from './_model'
import { DATASETS, loadChain, parseNs, rawEvents } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(240_000)

const P = '/v5/governance-framework/acceptance'
const Q = (e: string, c: string) => `${P}?ecosystem_id=${e}&corporation_id=${c}`

// Heights at which the answer for the pair differs from the one before, and the height before
function changePoints(w: World, e: string, c: string): number[] {
  const out = new Set<number>([w.lastHeight])
  let prev = ''
  for (const h of [...new Set(w.changeHeights)].sort((a, b) => a - b)) {
    const j = JSON.stringify(w.acceptanceJson(h, e, c) ?? null)
    if (j !== prev) {
      out.add(h)
      if (h - 1 >= w.firstHeight) out.add(h - 1)
      prev = j
    }
  }
  return [...out].sort((a, b) => a - b)
}

describe.each(DATASETS)('GF-QRY-3 $name', (ds) => {
  const w = worldOf(ds)
  const eachGf = (rows: readonly (readonly any[])[]) =>
    eachOf(rows, emptyIn(ds, ['m0g', 'm2', 'm3a'], 'the recording holds no gf event of this kind'))
  const chains = ds.files.map((f) => loadChain(f))
  const last = w.stateAt(w.lastHeight)
  const pairs = Object.values(last.acc).map((a) => [a.ecosystem_id, a.corporation_id] as const)
  let fx: Fx

  if (pairs.length === 0) {
    if (ds.name === 'm3a') it.skip('the recording holds no acceptance row, so there is nothing to ask', () => undefined)
    else it('the dataset holds an acceptance row', () => expect(pairs.length).toBeGreaterThan(0))
    return
  }

  beforeAll(async () => {
    fx = await open(ds, 'gfacc')
    await alive(fx, Q(pairs[0][0], pairs[0][1]))
  }, 600_000)
  afterAll(() => close(fx))

  describe('L2185-2209 response', () => {
    it('answers { acceptance, block_height } with the registry fields of EcosystemAcceptance', async () => {
      const [e, c] = pairs[0]
      const body = expectOk(await getAt(fx, Q(e, c)))
      expect(Object.keys(body).sort()).toEqual(['acceptance', 'block_height'])
      expect(body.block_height).toBe(String(w.lastHeight))
      shape('EcosystemAcceptance', body.acceptance)
    })

    it('E1-E7 encodings: ids as strings, version a number, accepted a whole-second time, three booleans', async () => {
      for (const [e, c] of pairs) {
        const a = expectOk(await getAt(fx, Q(e, c))).acceptance
        expect([a.ecosystem_id, a.corporation_id]).toEqual([e, c])
        expect(a.ecosystem_id).toMatch(RE.id)
        expect(a.corporation_id).toMatch(RE.id)
        expect(Number.isInteger(a.version)).toBe(true)
        expect(Number.isInteger(a.version_in_force)).toBe(true)
        expect(a.accepted).toMatch(WHOLE_TIME)
        for (const k of ['current', 'in_grace']) expect(typeof a[k]).toBe('boolean')
      }
    })

    it('L2204-2205 current is version = version_in_force; in_grace implies not current', async () => {
      for (const [e, c] of pairs) {
        const a = expectOk(await getAt(fx, Q(e, c))).acceptance
        expect(a.current).toBe(a.version === a.version_in_force)
        if (a.in_grace) expect(a.current).toBe(false)
      }
    })
  })

  describe('At-Block-Height across accept, increase and restart', () => {
    it.each(
      pairs.map(([e, c]) => [e, c])
    )('ecosystem %s corporation %s over its change heights equals the model', async (e, c) => {
      for (const h of changePoints(w, e, c)) {
        const want = w.acceptanceJson(h, e, c)
        const res = await getAt(fx, Q(e, c), h)
        if (!want) expectProblem(res, 404)
        else expect({ h, got: expectOk(res) }).toEqual({ h, got: { acceptance: want, block_height: String(h) } })
      }
    })

    it.each(
      spread(interesting(w), 10).map((h) => [h])
    )('block %i: every pair answers what the model says (404 when no entry)', async (h) => {
      for (const [e, c] of pairs) {
        const want = w.acceptanceJson(h, e, c)
        const res = await getAt(fx, Q(e, c), h)
        if (!want) expectProblem(res, 404)
        else expect(expectOk(res).acceptance).toEqual(want)
      }
    })
  })

  describe('L2181 accept_governance_framework_version replaces the row; the increase makes it stale and opens the grace period', () => {
    const accepts = rawEvents(chains, 'gf', 'accept_governance_framework_version').filter(
      (e) => e.attrs.ecosystem_id !== undefined
    )
    const increases = rawEvents(chains, 'gf', 'increase_active_governance_framework_version').filter(
      (e) => e.attrs.ecosystem_id !== undefined
    )

    eachGf(accepts.map((e) => [e.height, e.attrs.ecosystem_id, e.attrs.corporation_id, e.attrs.version]))(
      'block %i: ecosystem %s, corporation %s accepts version %s (row = event values)',
      async (h, eco, corp, version) => {
        const e = accepts.find(
          (x) => x.height === h && x.attrs.corporation_id === corp && x.attrs.ecosystem_id === eco
        ) as (typeof accepts)[number]
        const a = expectOk(await getAt(fx, Q(eco as string, corp as string), h as number)).acceptance
        expect(a.version).toBe(Number(version))
        expect(a.accepted).toBe(e.attrs.now)
        expect(a.version_in_force).toBe(w.stateAt(h as number).ecos[eco as string].active_version)
        expect(a.current).toBe(Number(version) === a.version_in_force)
        if ((h as number) - 1 >= w.firstHeight) {
          const before = await getAt(fx, Q(eco as string, corp as string), (h as number) - 1)
          if (before.status === 200) expect(before.json.acceptance.accepted).not.toBe(e.attrs.now)
          else expectProblem(before, 404)
        }
      }
    )

    eachGf(increases.map((e) => [e.height, e.attrs.ecosystem_id, e.attrs.version]))(
      'block %i: ecosystem %s is increased to version %s: its stale acceptances are not current and are in grace',
      async (h, eco, version) => {
        const e = increases.find((x) => x.height === h && x.attrs.ecosystem_id === eco) as (typeof increases)[number]
        if ((h as number) - 1 < w.firstHeight) return
        const rows = Object.values(w.stateAt((h as number) - 1).acc).filter((a) => a.ecosystem_id === eco)
        for (const r of rows) {
          const a = expectOk(await getAt(fx, Q(eco as string, r.corporation_id), h as number)).acceptance
          expect(a.version_in_force).toBe(Number(version))
          expect(a.version).toBe(r.version)
          const stale = r.version !== Number(version)
          expect(a.current).toBe(!stale)
          // L2205 the block time is before the deadline of the activation
          expect(a.in_grace).toBe(stale && w.ns(h as number) < parseNs(e.attrs.acceptance_deadline))
        }
      }
    )

    it('a corporation that accepts version 1, then sees version 2 activated, then accepts version 2, goes current -> in grace -> current', async () => {
      const trail = accepts.filter((a) =>
        accepts.some(
          (b) =>
            b.attrs.ecosystem_id === a.attrs.ecosystem_id &&
            b.attrs.corporation_id === a.attrs.corporation_id &&
            b.height > a.height
        )
      )
      for (const first of trail) {
        const second = accepts.find(
          (b) =>
            b.attrs.ecosystem_id === first.attrs.ecosystem_id &&
            b.attrs.corporation_id === first.attrs.corporation_id &&
            b.height > first.height
        ) as (typeof accepts)[number]
        const e = first.attrs.ecosystem_id
        const c = first.attrs.corporation_id
        const mid = second.height - 1
        const a1 = expectOk(await getAt(fx, Q(e, c), first.height)).acceptance
        const a2 = expectOk(await getAt(fx, Q(e, c), mid)).acceptance
        const a3 = expectOk(await getAt(fx, Q(e, c), second.height)).acceptance
        expect([a1.version, a1.accepted]).toEqual([Number(first.attrs.version), first.attrs.now])
        expect([a3.version, a3.accepted, a3.current, a3.in_grace]).toEqual([
          Number(second.attrs.version),
          second.attrs.now,
          true,
          false,
        ])
        expect(a2.version).toBe(Number(first.attrs.version))
        expect(a2.accepted).toBe(first.attrs.now)
        expect(a3.accepted).not.toBe(a1.accepted)
      }
    })
  })

  describe('L2207-2209 errors', () => {
    const [e0, c0] = pairs[0]

    it('404 for a corporation that accepted nothing in the ecosystem, and for its controller', async () => {
      expectOk(await getAt(fx, Q(e0, c0)))
      const eco = last.ecos[e0]
      const controller = w.ownerAt(eco.vs_id, w.lastHeight) as string
      expectProblem(await getAt(fx, Q(e0, controller)), 404)
      const other = Object.keys(last.corps).find((c) => c !== controller && !last.acc[`${e0}/${c}`]) as string
      expectProblem(await getAt(fx, Q(e0, other)), 404)
    })

    it('404 for an unknown ecosystem or corporation, and before the entry exists', async () => {
      expectProblem(await getAt(fx, Q('999999', c0)), 404)
      expectProblem(await getAt(fx, Q(e0, '999999')), 404)
      const h = changePoints(w, e0, c0)[0]
      if (h - 1 >= w.firstHeight) expectProblem(await getAt(fx, Q(e0, c0), h - 1), 404)
    })

    it.each([
      '',
      `ecosystem_id=${e0}`,
      `corporation_id=${c0}`,
      `ecosystem_id=abc&corporation_id=${c0}`,
      `ecosystem_id=${e0}&corporation_id=abc`,
      `ecosystem_id=-1&corporation_id=${c0}`,
      `ecosystem_id=&corporation_id=${c0}`,
      `ecosystem_id=${e0}&corporation_id=1.5`,
      `ecosystem_id=18446744073709551616&corporation_id=${c0}`,
      `ecosystem_id=${e0}&corporation_id=${c0}&bogus=1`,
      `ecosystem_id=${e0}&corporation_id=${c0}&limit=1`,
      `ecosystem_id=${e0}&corporation_id=${c0}&version=1`,
    ])('400 for the query %j', async (q) => {
      expectOk(await getAt(fx, Q(e0, c0)))
      expectProblem(await getAt(fx, q === '' ? P : `${P}?${q}`), 400)
    })

    it('At-Block-Height outside the indexed range is 400', async () => {
      expectProblem(await getAt(fx, Q(e0, c0), w.lastHeight + 1), 400)
      expectProblem(await getAt(fx, Q(e0, c0), w.firstHeight - 1), 400)
    })
  })
})
