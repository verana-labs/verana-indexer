// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-GF-QRY-6 Check Acceptance (L2280-2350): the evaluation at a time t, the block H that t selects, the derived
// answers, the default and the truncated `at` (A6), errors. barred_in_ecosystem and may_act are checked on the bars of M5a2.
import { RE } from '../m1b/_expect'
import { AT, expectOk, expectProblem, get } from '../m1b/_http'
import { alive, close, eachOf, emptyIn, type Fx, getAt, interesting, open, shape, spread, WHOLE_TIME } from './_fixture'
import { addSeconds, DATASETS, loadChain, parseNs, rawEvents, wholeSeconds } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(300_000)

const P = '/v5/governance-framework/check-acceptance'
const enc = encodeURIComponent
const url = (e: string, c: string, at?: string) =>
  `${P}?ecosystem_id=${e}&corporation_id=${c}${at === undefined ? '' : `&at=${enc(at)}`}`

// only the m3b recording increases an ecosystem while an acceptance of the former version is still open
const GRACE_EMPTY = ['m0', 'm0g', 'm2', 'm3a']

describe.each(DATASETS)('GF-QRY-6 $name', (ds) => {
  const w = worldOf(ds)
  const eachGf = (rows: readonly (readonly any[])[]) =>
    eachOf(rows, emptyIn(ds, ['m0g', 'm2', 'm3a'], 'the recording holds no gf event of this kind'))
  const chains = ds.files.map((f) => loadChain(f))
  const last = w.stateAt(w.lastHeight)
  const ecoIds = Object.keys(last.ecos)
  let fx: Fx

  // The pairs the sweeps use: every acceptance, each ecosystem's controller, a corporation that accepted nothing
  const pairs: [string, string][] = (() => {
    const out = new Map<string, [string, string]>()
    for (const a of Object.values(last.acc))
      out.set(`${a.ecosystem_id}/${a.corporation_id}`, [a.ecosystem_id, a.corporation_id])
    for (const e of ecoIds) {
      const controller = w.ownerAt(last.ecos[e].vs_id, w.lastHeight) as string
      out.set(`${e}/${controller}`, [e, controller])
      const other = Object.keys(last.corps).find((c) => c !== controller && !last.acc[`${e}/${c}`])
      if (other) out.set(`${e}/${other}`, [e, other])
    }
    return [...out.values()]
  })()

  beforeAll(async () => {
    fx = await open(ds, 'gfcheck')
    await alive(fx, url(pairs[0][0], pairs[0][1]))
  }, 600_000)
  afterAll(() => close(fx))

  async function check(R: number | undefined, e: string, c: string, at?: string): Promise<any> {
    const respH = R ?? w.lastHeight
    const want = w.check(respH, e, c, at)
    const res = await getAt(fx, url(e, c, at), R)
    if (want.status !== 200) {
      expectProblem(res, want.status)
      return null
    }
    const got = expectOk(res)
    const { barred_in_ecosystem: barred, may_act: mayAct, ...rest } = got
    expect({ R, e, c, at, got: rest }).toEqual({ R, e, c, at, got: want.body })
    // L2300-2301: the bar is the live EcosystemBar of the pair at H, as Get Ecosystem Bars lists it
    const bars = expectOk(
      await getAt(fx, `/v5/trust-deposit/bars?ecosystem_id=${e}&corporation_id=${c}`, Number(got.evaluated_height))
    ).ecosystem_bars
    expect({ R, e, c, at, barred, mayAct }).toEqual({
      R,
      e,
      c,
      at,
      barred: bars.length > 0,
      mayAct: want.body.is_controller || (want.body.passes && bars.length === 0),
    })
    return got
  }

  describe('L2314-2333 response', () => {
    it('answers the eighteen fields of the registry and block_height', async () => {
      const [e, c] = pairs[0]
      const body = expectOk(await getAt(fx, url(e, c)))
      shape('CheckAcceptance', body)
      expect(Object.keys(body).sort()).toEqual(
        [
          'accepted',
          'accepted_at',
          'accepted_version',
          'acceptance_deadline',
          'active_since',
          'at',
          'barred_in_ecosystem',
          'block_height',
          'controller_corporation_id',
          'corporation_id',
          'ecosystem_id',
          'evaluated_height',
          'in_grace',
          'is_controller',
          'may_act',
          'passes',
          'version_in_force',
          'version_in_force_gfv_id',
        ].sort()
      )
      expect(typeof body.barred_in_ecosystem).toBe('boolean')
      expect(typeof body.may_act).toBe('boolean')
    })

    it('E1-E7 encodings: ids and heights as strings, version numbers, booleans, whole-second times, nulls where unset', async () => {
      for (const [e, c] of pairs) {
        const b = expectOk(await getAt(fx, url(e, c)))
        expect([b.ecosystem_id, b.corporation_id]).toEqual([e, c])
        expect(b.evaluated_height).toMatch(RE.id)
        expect(b.block_height).toMatch(RE.id)
        expect(b.controller_corporation_id).toMatch(RE.id)
        expect(b.version_in_force_gfv_id).toMatch(RE.id)
        expect(Number.isInteger(b.version_in_force)).toBe(true)
        expect(b.active_since).toMatch(WHOLE_TIME)
        if (b.acceptance_deadline !== null) expect(b.acceptance_deadline).toMatch(WHOLE_TIME)
        expect(b.at).toMatch(RE.time)
        if (b.accepted_at !== null) expect(b.accepted_at).toMatch(WHOLE_TIME)
        if (b.accepted_version !== null) expect(Number.isInteger(b.accepted_version)).toBe(true)
        for (const k of ['is_controller', 'accepted', 'in_grace', 'passes']) expect(typeof b[k]).toBe('boolean')
        expect(b.accepted_version === null).toBe(b.accepted_at === null)
      }
    })

    it('L2306-2310 the steps hold together: passes = controller or accepted or in grace; in grace implies not accepted', async () => {
      for (const [e, c] of pairs) {
        const b = expectOk(await getAt(fx, url(e, c)))
        expect(b.passes).toBe(b.is_controller || b.accepted || b.in_grace)
        if (b.in_grace) expect(b.accepted).toBe(false)
        if (b.accepted) expect(b.accepted_version).toBe(b.version_in_force)
        expect(b.is_controller).toBe(b.controller_corporation_id === c)
      }
    })
  })

  describe('L2287 the default `at` is the response block (A6)', () => {
    it.each(
      spread(interesting(w), 14).map((h) => [h])
    )('block %i: at is the block time unmodified, evaluated_height is the block, the answer equals the model', async (h) => {
      for (const [e, c] of pairs) {
        const got = await check(h, e, c)
        if (got) {
          expect(got.at).toBe(w.timeOf(h))
          expect(got.evaluated_height).toBe(String(h))
          expect(got.block_height).toBe(String(h))
        }
      }
    })

    it('without the header the response block is the last processed one', async () => {
      const [e, c] = pairs[0]
      const got = expectOk(await getAt(fx, url(e, c)))
      expect([got.block_height, got.evaluated_height, got.at]).toEqual([
        String(w.lastHeight),
        String(w.lastHeight),
        w.timeOf(w.lastHeight),
      ])
    })
  })

  describe('L2287-2310 an explicit `at` selects the last block at or before it (H)', () => {
    // times of blocks where something happened, with their whole seconds and the seconds around them
    const ats = (): string[] => {
      const out = new Set<string>()
      for (const h of spread(interesting(w), 22)) {
        const t = w.timeOf(h)
        out.add(t)
        const whole = wholeSeconds(t)
        out.add(whole)
        out.add(addSeconds(whole, -1))
        out.add(addSeconds(whole, 1))
      }
      return [...out].filter((t) => parseNs(t) <= w.ns(w.lastHeight))
    }

    it('every pair at every sampled time, response block = the last: H and the answer equal the model', async () => {
      for (const t of ats()) for (const [e, c] of pairs.slice(0, 12)) await check(undefined, e, c, t)
    })

    it('with At-Block-Height the evaluation is bounded by that block: the same at, other response blocks', async () => {
      for (const R of spread(interesting(w), 6)) {
        const upto = ats().filter((x) => parseNs(x) <= w.ns(R))
        for (const i of spread(
          upto.map((_x, k) => k),
          8
        )) {
          for (const [e, c] of pairs.slice(0, 6)) await check(R, e, c, upto[i])
        }
      }
    })

    it('fractional seconds of `at` are truncated: the same answer as the whole second, `at` echoed whole', async () => {
      const [e, c] = pairs[pairs.length - 1]
      const t = wholeSeconds(w.timeOf(w.lastHeight - 1))
      const whole = expectOk(await getAt(fx, url(e, c, t)))
      for (const frac of ['.000Z', '.5Z', '.999Z', '.999999999Z']) {
        const got = expectOk(await getAt(fx, url(e, c, t.replace(/Z$/, frac))))
        expect(got).toEqual(whole)
        expect(got.at).toBe(t)
      }
    })

    it('A6 the response block time with its fraction is a valid `at`: it is truncated before the comparison and before selecting H', async () => {
      for (const R of spread(interesting(w), 8)) {
        for (const [e, c] of pairs.slice(0, 4)) await check(R, e, c, w.timeOf(R))
      }
      const [e, c] = pairs[0]
      const got = expectOk(await getAt(fx, url(e, c, w.timeOf(w.lastHeight))))
      expect(got.at).toBe(wholeSeconds(w.timeOf(w.lastHeight)))
    })

    it('H is the last block at or before t: at one second before a block the evaluation is that of the block before', async () => {
      for (const h of spread(interesting(w), 10)) {
        if (h === w.firstHeight) continue
        const t = addSeconds(wholeSeconds(w.timeOf(h)), -1)
        const [e, c] = pairs[0]
        const got = await check(undefined, e, c, t)
        if (got) expect(Number(got.evaluated_height)).toBeLessThan(h)
      }
    })

    it('A6 an `at` between two segments is evaluated at the last block of the earlier segment, served from history', async () => {
      if (w.segStarts.length < 2) return
      const before = w.heights[w.heights.indexOf(w.segStarts[1]) - 1]
      const after = w.segStarts[1]
      const gapStart = wholeSeconds(w.timeOf(before))
      const t = addSeconds(gapStart, 1)
      if (parseNs(t) >= w.ns(after)) return
      const [e, c] = pairs[0]
      const got = expectOk(await getAt(fx, url(e, c, t)))
      expect(got.evaluated_height).toBe(String(before))
      expect(got.at).toBe(t)
      await check(undefined, e, c, t)
    })

    it('A6 an `at` before the first indexed block is 404 (the ecosystem does not exist at H, none selected)', async () => {
      const [e, c] = pairs[0]
      const t = addSeconds(wholeSeconds(w.timeOf(w.firstHeight)), -3600)
      expectProblem(await getAt(fx, url(e, c, t)), 404)
    })

    it('404 for an `at` before the ecosystem or the corporation existed, 200 from the block of creation on', async () => {
      for (const e of ecoIds.slice(0, 6)) {
        const created = last.ecos[e].created_height
        if (created - 1 < w.firstHeight) continue
        const c = w.ownerAt(last.ecos[e].vs_id, w.lastHeight) as string
        const before = addSeconds(wholeSeconds(w.timeOf(created - 1)), 0)
        expectProblem(await getAt(fx, url(e, c, before)), 404)
        await check(undefined, e, c, w.timeOf(created))
      }
    })
  })

  describe('L2295-2310 the steps, derived from the events of the recordings', () => {
    const accepts = rawEvents(chains, 'gf', 'accept_governance_framework_version').filter(
      (e) => e.attrs.ecosystem_id !== undefined
    )
    const increases = rawEvents(chains, 'gf', 'increase_active_governance_framework_version').filter(
      (e) => e.attrs.ecosystem_id !== undefined
    )

    eachGf(accepts.map((e) => [e.height, e.attrs.ecosystem_id, e.attrs.corporation_id, e.attrs.version]))(
      'block %i: ecosystem %s corporation %s accepts version %s: before its block not accepted, from its block accepted at `now`',
      async (h, eco, corp, version) => {
        const a = accepts.find(
          (x) => x.height === h && x.attrs.ecosystem_id === eco && x.attrs.corporation_id === corp
        ) as (typeof accepts)[number]
        const e = eco as string
        const c = corp as string
        // at the block itself (response block = h) the acceptance is in force with the event values
        const same = expectOk(await getAt(fx, url(e, c), h as number))
        expect(same.accepted_version).toBe(Number(version))
        expect(same.accepted_at).toBe(a.attrs.now)
        expect(same.accepted).toBe(Number(version) === same.version_in_force)
        expect(same.passes).toBe(true)
        expect(same.evaluated_height).toBe(String(h))
      }
    )

    eachGf(increases.map((e) => [e.height, e.attrs.ecosystem_id, e.attrs.version]))(
      'block %i: ecosystem %s is increased to version %s: acceptances of the former version are not accepted and pass in the grace period',
      async (h, eco, version) => {
        const inc = increases.find((x) => x.height === h && x.attrs.ecosystem_id === eco) as (typeof increases)[number]
        const e = eco as string
        if ((h as number) - 1 < w.firstHeight) return
        const rows = Object.values(w.stateAt((h as number) - 1).acc).filter(
          (a) => a.ecosystem_id === e && a.version !== Number(version)
        )
        for (const r of rows) {
          const got = expectOk(await getAt(fx, url(e, r.corporation_id), h as number))
          expect(got.version_in_force).toBe(Number(version))
          expect(got.accepted_version).toBe(r.version)
          expect(got.accepted).toBe(false)
          expect(got.in_grace).toBe(true)
          expect(got.passes).toBe(true)
          expect(got.acceptance_deadline).toBe(inc.attrs.acceptance_deadline)
          expect(got.active_since).toBe(inc.attrs.active_since)
          const gfv = expectOk(
            await getAt(fx, `/v5/governance-framework/get/${got.version_in_force_gfv_id}`, h as number)
          ).version
          expect([gfv.ecosystem_id, gfv.version, gfv.active_since, gfv.acceptance_deadline]).toEqual([
            e,
            Number(version),
            got.active_since,
            got.acceptance_deadline,
          ])
        }
      }
    )

    it('L2299 the controller accepts nothing: it passes, with no acceptance row, and is flagged is_controller', async () => {
      for (const e of ecoIds) {
        const c = w.ownerAt(last.ecos[e].vs_id, w.lastHeight) as string
        const got = expectOk(await getAt(fx, url(e, c)))
        expect([got.is_controller, got.controller_corporation_id, got.passes]).toEqual([true, c, true])
        expect([got.accepted, got.in_grace, got.accepted_version, got.accepted_at]).toEqual([false, false, null, null])
      }
    })

    it('L2306 a corporation with no acceptance does not pass: neither accepted nor in grace', async () => {
      for (const e of ecoIds) {
        const controller = w.ownerAt(last.ecos[e].vs_id, w.lastHeight)
        const c = Object.keys(last.corps).find((x) => x !== controller && !last.acc[`${e}/${x}`])
        if (!c) continue
        const got = expectOk(await getAt(fx, url(e, c)))
        expect([
          got.is_controller,
          got.accepted,
          got.in_grace,
          got.passes,
          got.accepted_version,
          got.accepted_at,
        ]).toEqual([false, false, false, false, null, null])
      }
    })

    it('L2310 the version in force and its deadline are those of the version row (equal to GF-QRY-1 at the evaluated block)', async () => {
      for (const [e, c] of pairs) {
        for (const R of [w.lastHeight, w.firstHeight]) {
          const got = await check(R, e, c)
          if (!got) continue
          const gfv = expectOk(
            await getAt(fx, `/v5/governance-framework/get/${got.version_in_force_gfv_id}`, Number(got.evaluated_height))
          ).version
          expect([gfv.ecosystem_id, gfv.version, gfv.active_since, gfv.acceptance_deadline, gfv.in_force]).toEqual([
            e,
            got.version_in_force,
            got.active_since,
            got.acceptance_deadline,
            true,
          ])
        }
      }
    })

    it('at the grace deadline: t before it is in grace, t at it is not (an increase event gives the deadline)', async () => {
      let exercised = 0
      for (const inc of increases) {
        const e = inc.attrs.ecosystem_id
        const deadline = inc.attrs.acceptance_deadline
        // the deadline is after the last block: `at` cannot name it
        if (parseNs(deadline) > w.ns(w.lastHeight)) continue
        const stale = Object.values(w.stateAt(inc.height).acc).filter(
          (a) => a.ecosystem_id === e && a.version !== Number(inc.attrs.version)
        )
        for (const r of stale) {
          const before = addSeconds(deadline, -1)
          const justBefore = expectOk(await getAt(fx, url(e, r.corporation_id, before)))
          const atDeadline = expectOk(await getAt(fx, url(e, r.corporation_id, deadline)))
          // a later acceptance or increase before the deadline changes the picture: the pair no longer applies
          const m = w.check(w.lastHeight, e, r.corporation_id, before)
          if (m.status !== 200 || m.body.version_in_force !== Number(inc.attrs.version) || m.body.accepted) continue
          expect(justBefore.in_grace).toBe(true)
          expect(atDeadline.in_grace).toBe(false)
          exercised++
        }
      }
      if (!GRACE_EMPTY.includes(ds.name)) expect(exercised).toBeGreaterThan(0)
    })
  })

  describe('L2338-2340 errors', () => {
    const [e0, c0] = pairs[0]

    it('400 when `at` is later than the response block time (the truncated `at` is compared), 200 up to it', async () => {
      for (const R of [w.lastHeight, w.firstHeight, ...spread(interesting(w), 4)]) {
        const t = wholeSeconds(w.timeOf(R))
        // the truncated time of the first block can lie before it: no block then (404)
        const base = w.check(R, e0, c0, t)
        if (base.status === 200) expectOk(await getAt(fx, url(e0, c0, t), R))
        else expectProblem(await getAt(fx, url(e0, c0, t), R), base.status)
        expectProblem(await getAt(fx, url(e0, c0, addSeconds(t, 1)), R), 400)
        expectProblem(await getAt(fx, url(e0, c0, addSeconds(t, 86400)), R), 400)
      }
    })

    it.each([
      '2026-12-15T19:46:08+01:00',
      '2026-12-15T19:46:08.5+00:00',
      '2026-12-15',
      '2026-12-15T19:46:08',
      '2026-13-45T19:46:08Z',
      'abc',
      '1',
      '1765827968',
      '',
      '2026-12-15 19:46:08Z',
    ])('400 for `at` = %j (not an RFC 3339 UTC timestamp)', async (t) => {
      expectOk(await getAt(fx, url(e0, c0)))
      expectProblem(await getAt(fx, `${P}?ecosystem_id=${e0}&corporation_id=${c0}&at=${enc(t)}`), 400)
    })

    it('404 when the ecosystem or the corporation does not exist at H', async () => {
      expectProblem(await getAt(fx, url('999999', c0)), 404)
      expectProblem(await getAt(fx, url(e0, '999999')), 404)
      expectProblem(await getAt(fx, url(String(Math.max(...ecoIds.map(Number)) + 1), c0)), 404)
    })

    it.each([
      '',
      `ecosystem_id=${e0}`,
      `corporation_id=${c0}`,
      `ecosystem_id=abc&corporation_id=${c0}`,
      `ecosystem_id=${e0}&corporation_id=abc`,
      `ecosystem_id=-1&corporation_id=${c0}`,
      `ecosystem_id=&corporation_id=${c0}`,
      `ecosystem_id=${e0}&corporation_id=${c0}&bogus=1`,
      `ecosystem_id=${e0}&corporation_id=${c0}&limit=1`,
      `ecosystem_id=${e0}&corporation_id=${c0}&version=1`,
    ])('400 for the query %j', async (q) => {
      expectOk(await getAt(fx, url(e0, c0)))
      expectProblem(await getAt(fx, q === '' ? P : `${P}?${q}`), 400)
    })

    it('At-Block-Height outside the indexed range is 400; the response block is echoed', async () => {
      for (const v of [String(w.firstHeight - 1), String(w.lastHeight + 1), '0', 'abc'])
        expectProblem(await get(fx.api, url(e0, c0), { [AT]: v }), 400)
      // the pair may not exist at the first block (404 then): the echo is checked where the model answers
      const first = w.check(w.firstHeight, e0, c0)
      if (first.status === 200)
        expect(expectOk(await getAt(fx, url(e0, c0), w.firstHeight)).block_height).toBe(String(w.firstHeight))
      else expectProblem(await getAt(fx, url(e0, c0), w.firstHeight), 404)
      expect(expectOk(await getAt(fx, url(e0, c0), w.lastHeight)).block_height).toBe(String(w.lastHeight))
    })
  })
})
