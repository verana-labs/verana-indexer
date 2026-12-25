// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Completions of earlier methods: CO-QRY-1 and CO-QRY-2 `trust_deposit`, `barred`, `excluded` (L1779, L1900-1901),
// Ecosystem `barred_corporations` (L1976), GF-QRY-6 steps 6 and 7 (L2299-2300)
import { expectLike, tdSummary } from './_expected'
import {
  alive,
  at,
  close,
  expectOk,
  expectProblem,
  type Fx,
  get,
  getAt,
  open,
  pages,
  probeHeights,
  shape,
} from './_fixture'
import { ecosAt } from './_parties'
import { WITH_TD, worldOf } from './_worlds'

jest.setTimeout(300_000)

const CO = '/v5/corporation'
const ES = '/v5/ecosystem'
const GF = '/v5/governance-framework/check-acceptance'

describe.each(WITH_TD())('CO-QRY-1 and CO-QRY-2 trust deposit $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  const heights = probeHeights(w, 8)
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'co')
    await alive(fx, `${CO}/list`)
  }, 600_000)
  afterAll(() => close(fx))

  const corpsAt = async (h: number): Promise<any[]> => pages(fx, `${CO}/list`, 'corporations', '', at(h))
  const ids = (rows: any[]) => rows.map((r) => r.id).sort((a, b) => Number(a) - Number(b))

  describe('L1779 trust_deposit', () => {
    it.each(
      heights.map((h) => [h])
    )('at height %i every corporation of the list carries the summary of its deposit or null', async (h) => {
      for (const c of await corpsAt(h)) {
        const want = tdSummary(w, c.id, h)
        expect(Object.hasOwn(c, 'trust_deposit')).toBe(true)
        if (want === null) expect(c.trust_deposit).toBeNull()
        else expectLike(c.trust_deposit, want, `corp ${c.id}@${h}`)
        if (c.trust_deposit) shape('TrustDepositSummary', c.trust_deposit)
      }
    })

    it('Get Corporation answers the same summary, in the registry shape', async () => {
      for (const h of heights) {
        for (const c of (await corpsAt(h)).slice(0, 12)) {
          const body = expectOk(await getAt(fx, `${CO}/get/${c.id}?gf_data=NONE`, h)).corporation
          // L1809: `versions` is omitted with gf_data NONE
          shape('Corporation', body, ['versions'])
          expect(body.trust_deposit).toEqual(c.trust_deposit)
        }
      }
    })

    it('a corporation that has no deposit yet has null, one that has none at an earlier height likewise', async () => {
      const first = [...w.td.values()].sort((a, b) => a.createdHeight - b.createdHeight)[0]
      if (first.createdHeight > w.firstHeight) {
        const body = expectOk(
          await getAt(fx, `${CO}/get/${first.corp}?gf_data=NONE`, first.createdHeight - 1)
        ).corporation
        expect(body.trust_deposit).toBeNull()
      }
      const got = expectOk(await getAt(fx, `${CO}/get/${first.corp}?gf_data=NONE`, first.createdHeight)).corporation
      expect(got.trust_deposit.corporation_id).toBe(first.corp)
    })

    it('the summary carries the peg in force at the response block, whatever the height of the last change', async () => {
      for (const h of heights) {
        for (const c of (await corpsAt(h)).filter((x) => x.trust_deposit).slice(0, 5)) {
          expect(c.trust_deposit.tu_peg_value).toBe(tdSummary(w, c.id, h)?.tu_peg_value)
        }
      }
    })
  })

  describe('L1900-1901 barred and excluded filters', () => {
    const model = (h: number, id: string) => {
      const l = w.tdLedger(id, h)
      return { barred: l !== null && (l.slash > 0n || l.excluded), excluded: l?.excluded === true }
    }

    it.each([
      true,
      false,
    ])('barred=%s filters on trust_deposit.barred; a corporation without a deposit is not barred', async (v) => {
      for (const h of heights) {
        const all = await corpsAt(h)
        const got = await pages(fx, `${CO}/list`, 'corporations', `barred=${v}`, at(h))
        expect(ids(got)).toEqual(ids(all.filter((c) => model(h, c.id).barred === v)))
        for (const c of got) expect(Boolean(c.trust_deposit?.barred)).toBe(v)
      }
    })

    it.each([
      true,
      false,
    ])('excluded=%s filters on trust_deposit.excluded; a corporation without a deposit is not excluded', async (v) => {
      for (const h of heights) {
        const all = await corpsAt(h)
        const got = await pages(fx, `${CO}/list`, 'corporations', `excluded=${v}`, at(h))
        expect(ids(got)).toEqual(ids(all.filter((c) => model(h, c.id).excluded === v)))
        for (const c of got) expect(Boolean(c.trust_deposit?.excluded)).toBe(v)
      }
    })

    it('barred and excluded combine with AND and with the other filters', async () => {
      const all = await corpsAt(last)
      const got = await pages(fx, `${CO}/list`, 'corporations', 'barred=true&excluded=false', at(last))
      expect(ids(got)).toEqual(ids(all.filter((c) => model(last, c.id).barred && !model(last, c.id).excluded)))
      const councils = await pages(fx, `${CO}/list`, 'corporations', 'barred=false&council_member=true', at(last))
      expect(ids(councils)).toEqual(ids(all.filter((c) => c.council_member && !model(last, c.id).barred)))
    })

    it('the filters follow the deposit over the history: a slash bars from its block, a repayment lifts it', async () => {
      // L2864-2885: only a network slash leaves a debt on the TrustDeposit; an ecosystem slash bars in the ecosystem
      const slashes = w.sanctions.filter((s) => s.kind === 'NETWORK_SLASH').slice(0, 4)
      for (const s of slashes) {
        const at1 = await pages(fx, `${CO}/list`, 'corporations', 'barred=true', at(s.height))
        expect(ids(at1)).toContain(s.corp)
        if (s.height - 1 >= w.firstHeight && !model(s.height - 1, s.corp as string).barred) {
          const before = await pages(fx, `${CO}/list`, 'corporations', 'barred=true', at(s.height - 1))
          expect(ids(before)).not.toContain(s.corp)
        }
      }
    })

    it.each(['barred=maybe', 'barred=', 'excluded=2', 'excluded=yes'])('400 for %s', async (query) => {
      expectProblem(await getAt(fx, `${CO}/list?${query}`), 400)
    })
  })
})

describe.each(WITH_TD())('Ecosystem barred_corporations $name', (ds) => {
  const w = worldOf(ds)
  const heights = probeHeights(w, 10)
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'esbar')
    await alive(fx, `${ES}/list`)
  }, 600_000)
  afterAll(() => close(fx))

  it.each(
    heights.map((h) => [h])
  )('at height %i the count is the live bars of the ecosystem, on Get and List', async (h) => {
    const e = await ecosAt(fx, h)
    for (const [id, row] of e.ecos) {
      const want = w.liveBars(h).filter((b) => b.eco === id).length
      expect({ id, n: row.barred_corporations }).toEqual({ id, n: want })
      const one = expectOk(await getAt(fx, `${ES}/get/${id}`, h)).ecosystem
      expect(one.barred_corporations).toBe(want)
      shape('Ecosystem', one, ['versions'])
    }
  })

  it('a cleared bar leaves the count, a bar created again enters it', async () => {
    for (const b of w.bars.filter((x) => x.end !== null && x.end.height <= w.lastHeight).slice(0, 4)) {
      const h = (b.end?.height ?? 0) as number
      const before = expectOk(await getAt(fx, `${ES}/get/${b.eco}`, h - 1)).ecosystem.barred_corporations
      const after = expectOk(await getAt(fx, `${ES}/get/${b.eco}`, h)).ecosystem.barred_corporations
      expect(after).toBe(w.liveBars(h).filter((x) => x.eco === b.eco).length)
      expect(before).toBe(w.liveBars(h - 1).filter((x) => x.eco === b.eco).length)
    }
  })

  it('the count counts bars, not barred participations: a second participation added to a bar does not change it', async () => {
    for (const b of w.bars.filter((x) => x.parts.heights.length > 1).slice(0, 3)) {
      for (const h of b.parts.heights.slice(1)) {
        const a = expectOk(await getAt(fx, `${ES}/get/${b.eco}`, h - 1)).ecosystem.barred_corporations
        const c = expectOk(await getAt(fx, `${ES}/get/${b.eco}`, h)).ecosystem.barred_corporations
        expect(c).toBe(
          a +
            (w.liveBars(h).filter((x) => x.eco === b.eco).length -
              w.liveBars(h - 1).filter((x) => x.eco === b.eco).length)
        )
      }
    }
  })
})

describe.each(WITH_TD())('GF-QRY-6 barred_in_ecosystem and may_act $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'gfbar')
    const e = await ecosAt(fx, last)
    const eco = [...e.ecos.keys()][0]
    await alive(fx, `${GF}?ecosystem_id=${eco}&corporation_id=${e.ecos.get(eco)?.corporation_id}`)
  }, 600_000)
  afterAll(() => close(fx))

  const check = async (eco: string, c: string, h?: number, atTime?: string) =>
    getAt(fx, `${GF}?ecosystem_id=${eco}&corporation_id=${c}${atTime ? `&at=${encodeURIComponent(atTime)}` : ''}`, h)

  // the pairs: every bar ever, each controller and a corporation that was never barred
  async function pairs(h: number): Promise<[string, string][]> {
    const out = new Map<string, [string, string]>()
    for (const b of w.bars) out.set(`${b.eco}/${b.corp}`, [b.eco, b.corp])
    const e = await ecosAt(fx, h)
    for (const [id, row] of e.ecos) {
      out.set(`${id}/${row.corporation_id}`, [id, row.corporation_id])
      const other = [...w.td.keys()].find(
        (c) => c !== row.corporation_id && !w.bars.some((b) => b.eco === id && b.corp === c)
      )
      if (other) out.set(`${id}/${other}`, [id, other])
    }
    return [...out.values()]
  }

  it('the response gains barred_in_ecosystem and may_act and keeps the registry shape', async () => {
    const [eco, c] = (await pairs(last))[0]
    const body = expectOk(await check(eco, c))
    shape('CheckAcceptance', body)
    expect(typeof body.barred_in_ecosystem).toBe('boolean')
    expect(typeof body.may_act).toBe('boolean')
  })

  it('barred_in_ecosystem is a live EcosystemBar of the pair at H, the controller included', async () => {
    for (const h of probeHeights(w, 10)) {
      for (const [eco, c] of await pairs(h)) {
        const e = await ecosAt(fx, h)
        if (!e.ecos.has(eco)) continue
        const res = await check(eco, c, h)
        // a bar of a later block names a corporation that does not exist yet
        if (res.status === 404) continue
        const body = expectOk(res)
        const H = Number(body.evaluated_height)
        expect({ eco, c, h, barred: body.barred_in_ecosystem }).toEqual({
          eco,
          c,
          h,
          barred: w.liveBarOf(eco, c, H) !== undefined,
        })
      }
    }
  })

  it('may_act is is_controller, or passes and not barred_in_ecosystem', async () => {
    for (const h of probeHeights(w, 10)) {
      for (const [eco, c] of await pairs(h)) {
        const e = await ecosAt(fx, h)
        if (!e.ecos.has(eco)) continue
        const res = await check(eco, c, h)
        if (res.status === 404) continue
        const body = expectOk(res)
        expect(body.may_act).toBe(body.is_controller || (body.passes && !body.barred_in_ecosystem))
      }
    }
  })

  it('a barred party that accepted the version in force may not act; the controller still may', async () => {
    for (const b of w.liveBars(last)) {
      const e = await ecosAt(fx, last)
      const body = expectOk(await check(b.eco, b.corp))
      expect(body.barred_in_ecosystem).toBe(true)
      if (!body.is_controller) expect(body.may_act).toBe(false)
      const ctl = e.ecos.get(b.eco)?.corporation_id
      expect(expectOk(await check(b.eco, ctl)).may_act).toBe(true)
    }
  })

  it('at an earlier time the bar of that time counts: before the bar was added the party is not barred', async () => {
    for (const b of w.bars.filter((x) => x.createdHeight > w.firstHeight).slice(0, 5)) {
      const e = await ecosAt(fx, last)
      if (!e.ecos.has(b.eco)) continue
      const before = expectOk(await check(b.eco, b.corp, last, w.timeOf(b.createdHeight - 1)))
      expect(before.barred_in_ecosystem).toBe(w.liveBarOf(b.eco, b.corp, Number(before.evaluated_height)) !== undefined)
      // L2290: fractional seconds of `at` are truncated, so the block of the bar may be after the selected one
      const on = expectOk(await check(b.eco, b.corp, last, w.timeOf(b.createdHeight)))
      expect(on.barred_in_ecosystem).toBe(w.liveBarOf(b.eco, b.corp, Number(on.evaluated_height)) !== undefined)
    }
  })

  it('a cleared bar no longer bars from its block', async () => {
    for (const b of w.bars.filter((x) => x.end !== null && x.end.height <= last).slice(0, 5)) {
      const h = (b.end?.height ?? 0) as number
      const e = await ecosAt(fx, h)
      if (!e.ecos.has(b.eco)) continue
      const after = expectOk(await check(b.eco, b.corp, h))
      expect(after.barred_in_ecosystem).toBe(w.liveBarOf(b.eco, b.corp, h) !== undefined)
    }
  })

  it('400 and 404 are unchanged', async () => {
    expectProblem(await getAt(fx, `${GF}?ecosystem_id=abc&corporation_id=1`), 400)
    expectProblem(await getAt(fx, `${GF}?ecosystem_id=999999&corporation_id=1`), 404)
    expectProblem(await get(fx.api, `${GF}?ecosystem_id=1&corporation_id=1`, at(0)), 400)
  })
})
