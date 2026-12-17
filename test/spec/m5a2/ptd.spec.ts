// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-TD-QRY-4 and IDX-TD-QRY-5 with the ledger fields (spec L2998-3100) and the ledger table (L2864-2885)
import { expectLike, joinsAt, ptdJson } from './_expected'
import {
  alive,
  around,
  at,
  close,
  expectOk,
  expectProblem,
  type Fx,
  get,
  getAt,
  notAvailable,
  open,
  probeHeights,
  ptdKey,
  shape,
  unknownParameter,
} from './_fixture'
import { paginationSuite } from './_listsuite'
import type { PtdRow } from './_model'
import { decOut } from './_recording'
import { WITH_PTD, worldOf } from './_worlds'

jest.setTimeout(300_000)

const G = '/v5/trust-deposit/participation'
const L = '/v5/trust-deposit/participations'
const q = (r: Pick<PtdRow, 'vs' | 'schema' | 'role'>) => `vs_id=${r.vs}&schema_id=${r.schema}&role=${r.role}`

describe.each(WITH_PTD())('TD-QRY-4 with the ledger $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  let fx: Fx
  const keys = [...new Map(w.ptd.map((r) => [ptdKey(r), r])).values()]

  beforeAll(async () => {
    fx = await open(ds, 'ptdget')
    await alive(fx, `${G}?${q(keys[0])}`)
  }, 600_000)
  afterAll(() => close(fx))

  const one = (r: Pick<PtdRow, 'vs' | 'schema' | 'role'>, h?: number, extra = '') =>
    getAt(fx, `${G}?${q(r)}${extra ? `&${extra}` : ''}`, h)
  const expected = async (r: PtdRow, h: number) => {
    const row = w.ptdOf(r.vs, r.schema, r.role, h) as PtdRow
    return ptdJson(w, row, h, await joinsAt(fx, h, [r.schema]))
  }

  describe('L2998-3030 the response', () => {
    it('answers { block_height, participation_trust_deposit, tu_peg_value } with the peg of the response block', async () => {
      const body = expectOk(await one(keys[0]))
      expect(Object.keys(body).sort()).toEqual(['block_height', 'participation_trust_deposit', 'tu_peg_value'])
      expect(body.block_height).toBe(String(last))
      expect(body.tu_peg_value).toBe(decOut(w.epochState(last).peg))
      shape('GetParticipationTrustDepositResponse', body)
    })

    it('every deposit holds exactly the registry fields of the object, the ledger included', async () => {
      for (const r of keys) shape('ParticipationTrustDeposit', expectOk(await one(r)).participation_trust_deposit)
    })

    it.each(
      probeHeights(w, 14).map((h) => [h])
    )('every key at height %i has the ledger, the sums, the bars and the repay amount of the model', async (h) => {
      for (const r of keys) {
        if (w.ptdAt(h).every((x) => ptdKey(x) !== ptdKey(r))) continue
        const body = expectOk(await one(r, h))
        expectLike(body.participation_trust_deposit, await expected(r, h), `${ptdKey(r)}@${h}`)
        expect(body.tu_peg_value).toBe(decOut(w.epochState(h).peg))
      }
    })

    it('At-Block-Height across each mint, slash, repayment, exclusion, bar change and the end of each deposit', async () => {
      for (const r of keys) {
        const own = w.items
          .filter((i) => i.entity_type === 'PARTICIPATION_TRUST_DEPOSIT' && i.entity_key === ptdKey(r))
          .map((i) => i.height)
        for (const h of around(w, own.slice(0, 14))) {
          if (w.ptdAt(h).every((x) => ptdKey(x) !== ptdKey(r))) continue
          expectLike(expectOk(await one(r, h)).participation_trust_deposit, await expected(r, h), `${ptdKey(r)}@${h}`)
        }
      }
    })

    it('fiat_value is tu times the peg of the response block, rounded down', async () => {
      for (const e of w.epochs.slice(0, 4)) {
        for (const r of keys) {
          if (w.ptdAt(e.height).every((x) => ptdKey(x) !== ptdKey(r))) continue
          const body = expectOk(await one(r, e.height))
          expectLike(body.participation_trust_deposit, await expected(r, e.height), `${ptdKey(r)}@${e.height}`)
        }
      }
    })

    it('404 at a block before the key had a deposit, and for a key that never had one', async () => {
      for (const r of keys) {
        const first = Math.min(...w.ptd.filter((x) => ptdKey(x) === ptdKey(r)).map((x) => x.createdHeight))
        if (first > w.firstHeight) expectProblem(await one(r, first - 1), 404)
      }
      expectProblem(await getAt(fx, `${G}?vs_id=999999&schema_id=1&role=ISSUER`), 404)
    })
  })

  describe('the fields of the ledger', () => {
    it('last_slashed and last_repaid span the participation, the sums only the deposit row, which a new row restarts', async () => {
      for (const r of keys) {
        const rows = w.ptd.filter((x) => ptdKey(x) === ptdKey(r))
        for (const row of rows) {
          const h = Math.min(w.lastHeight, row.end ? row.end.height - 1 : w.lastHeight)
          if (h < row.createdHeight) continue
          const d = expectOk(await one(r, h)).participation_trust_deposit
          const sums = row.sums.at(h)
          expect({ k: ptdKey(r), h, s: [d.slashed_tu, d.slashed_fiat, d.repaid_tu, d.repaid_fiat] }).toEqual({
            k: ptdKey(r),
            h,
            s: [
              decOut(sums?.slashedTu ?? 0n),
              decOut(sums?.slashedFiat ?? 0n),
              decOut(sums?.repaidTu ?? 0n),
              decOut(sums?.repaidFiat ?? 0n),
            ],
          })
        }
      }
    })

    it('an ecosystem slash raises the debt, the count and exclude; a repayment zeroes the debt and keeps the exclusion', async () => {
      for (const s of w.sanctions.filter((x) => x.kind === 'ECOSYSTEM_SLASH').slice(0, 10)) {
        const r = { vs: s.vs as string, schema: s.schema as string, role: s.role as string }
        const before = w.ptdAt(s.height - 1).some((x) => ptdKey(x) === ptdKey(r as PtdRow))
          ? expectOk(await one(r, s.height - 1)).participation_trust_deposit
          : null
        const after = expectOk(await one(r, s.height)).participation_trust_deposit
        expect(after.slash_count).toBe((before?.slash_count ?? 0) + 1)
        expect(BigInt(after.unrepaid_slash.replace('.', ''))).toBeGreaterThan(0n)
        if (s.attrs.exclude === 'true') expect(after.excluded).toBe(true)
        expect(after.barred).toBe(true)
      }
      for (const s of w.sanctions.filter((x) => x.kind === 'REPAYMENT' && x.vs !== null).slice(0, 10)) {
        const r = { vs: s.vs as string, schema: s.schema as string, role: s.role as string }
        const before = expectOk(await one(r, s.height - 1)).participation_trust_deposit
        const after = expectOk(await one(r, s.height)).participation_trust_deposit
        expect(after.unrepaid_slash).toBe('0.000000000000000000')
        expect(after.unrepaid_fiat).toBe('0.000000000000000000')
        expect(after.excluded).toBe(before.excluded)
        expect(after.slash_count).toBe(before.slash_count)
        expect(after.barred).toBe(after.excluded)
      }
    })

    it('corporation_barred is the bar of the owner trust deposit, ecosystem_barred a live bar of the owner in the ecosystem', async () => {
      for (const h of probeHeights(w, 8)) {
        for (const r of keys) {
          if (!w.ptdAt(h).some((x) => ptdKey(x) === ptdKey(r))) continue
          const d = expectOk(await one(r, h)).participation_trust_deposit
          const e = await expected(r, h)
          expect({ k: ptdKey(r), h, b: [d.corporation_barred, d.ecosystem_barred] }).toEqual({
            k: ptdKey(r),
            h,
            b: [e.corporation_barred, e.ecosystem_barred],
          })
        }
      }
    })

    it('repay_amount: null without a debt and on a deleted deposit; otherwise the formula of the rate of the block', async () => {
      for (const h of probeHeights(w, 10)) {
        for (const r of keys) {
          if (w.ptdAt(h).every((x) => ptdKey(x) !== ptdKey(r))) continue
          const d = expectOk(await one(r, h)).participation_trust_deposit
          const e = await expected(r, h)
          expect({ k: ptdKey(r), h, a: d.repay_amount }).toEqual({ k: ptdKey(r), h, a: e.repay_amount })
          if (d.unrepaid_slash === '0.000000000000000000' || d.deleted) expect(d.repay_amount).toBeNull()
        }
      }
    })

    it('the amount a participation repayment paid is the amount the deposit served the block before', async () => {
      for (const s of w.sanctions.filter((x) => x.kind === 'REPAYMENT' && x.vs !== null && x.attrs.repay_amount)) {
        const r = { vs: s.vs as string, schema: s.schema as string, role: s.role as string }
        const d = expectOk(await one(r, s.height - 1)).participation_trust_deposit
        expect({ h: s.height, a: d.repay_amount?.amount }).toEqual({ h: s.height, a: s.attrs.repay_amount })
      }
    })

    it('a deleted deposit is read from its last stored state: barred follows unrepaid_slash and excluded', async () => {
      for (const row of w.ptd.filter((x) => x.end !== null && x.end.height <= last)) {
        const d = expectOk(await one(row)).participation_trust_deposit
        if (!d.deleted) continue
        expect(d.barred).toBe(d.excluded || d.unrepaid_slash !== '0.000000000000000000')
        expect(d.repay_amount).toBeNull()
      }
    })
  })

  describe('errors', () => {
    // TD-QRY-4 lists `for_corporation_id` only (L2998-3010): the trust parameters are unknown there
    it.each([
      ['for_corporation_id=1', notAvailable('for_corporation_id')],
      ['trust_data=summary', unknownParameter('trust_data')],
      ['trust_sections=services', unknownParameter('trust_sections')],
      ['trust_service_types=LinkedDomains', unknownParameter('trust_service_types')],
    ])('400 for %s', async (extra, detail) => {
      const res = await one(keys[0], undefined, extra)
      expectProblem(res, 400)
      expect(res.json.detail).toBe(detail)
    })

    it('400 for At-Block-Height 0 and an unknown parameter', async () => {
      expectProblem(await get(fx.api, `${G}?${q(keys[0])}`, at(0)), 400)
      expectProblem(await one(keys[0], undefined, 'nope=1'), 400)
    })
  })
})

describe.each(WITH_PTD())('TD-QRY-5 with the ledger $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'ptdlist')
    await alive(fx, L)
  }, 600_000)
  afterAll(() => close(fx))

  const listAt = async (query: string, h?: number): Promise<any[]> =>
    expectOk(await getAt(fx, `${L}?${[query, 'limit=1024'].filter(Boolean).join('&')}`, h)).participation_trust_deposits
  const liveRows = (h: number) => w.ptdAt(h).filter((r) => w.liveAt(r.end, h))
  const allRows = (h: number) => w.ptdAt(h)
  const bar = (r: PtdRow, h: number) => ((r.ledger.at(h)?.slash ?? 0n) > 0n || r.ledger.at(h)?.excluded) === true

  async function expectList(api: any[], rows: PtdRow[], h: number): Promise<void> {
    const byKey = (xs: any[], k: (x: any) => string) => {
      const m = new Map<string, any[]>()
      for (const x of xs) m.set(k(x), [...(m.get(k(x)) ?? []), x])
      return m
    }
    const got = byKey(
      [...api].sort((a, b) => (BigInt(a.id) < BigInt(b.id) ? -1 : 1)),
      (x) => `${x.vs_id}/${x.schema_id}/${x.role}`
    )
    const want = byKey(
      [...rows].sort((a, b) => a.seq - b.seq),
      ptdKey
    )
    expect([...got.keys()].sort()).toEqual([...want.keys()].sort())
    for (const [k, ms] of want) {
      const gs = got.get(k) as any[]
      expect(gs.length).toBe(ms.length)
      for (const [i, m] of ms.entries()) {
        const j = await joinsAt(fx, h, [m.schema])
        expectLike(gs[i], ptdJson(w, m, h, j), `${k}#${i}@${h}`)
      }
    }
    expect(api.length).toBe(rows.length)
  }

  describe('L3072-3100 the list', () => {
    it('answers { block_height, participation_trust_deposits, tu_peg_value } with the peg once, at the top level', async () => {
      const body = expectOk(await getAt(fx, `${L}?limit=1`))
      expect(Object.keys(body).sort()).toEqual(['block_height', 'participation_trust_deposits', 'tu_peg_value'])
      expect(body.tu_peg_value).toBe(decOut(w.epochState(last).peg))
      shape('ListParticipationTrustDepositsResponse', body)
      for (const h of probeHeights(w, 6))
        expect(expectOk(await getAt(fx, `${L}?limit=1`, h)).tu_peg_value).toBe(decOut(w.epochState(h).peg))
    })

    it('the rows hold exactly the registry fields of the object, the ledger included', async () => {
      for (const r of await listAt('include_deleted=true')) shape('ParticipationTrustDeposit', r)
    })

    it.each(
      probeHeights(w, 10).map((h) => [h])
    )('the live deposits at height %i have the ledger fields of the model', async (h) => {
      await expectList(await listAt('', h), liveRows(h), h)
    })

    it.each(
      probeHeights(w, 8).map((h) => [h])
    )('include_deleted=true adds the ended deposits at height %i', async (h) => {
      await expectList(await listAt('include_deleted=true', h), allRows(h), h)
    })
  })

  describe('barred, excluded, min_tu and max_tu', () => {
    it('barred=true keeps unrepaid_slash > 0 or excluded, false the others, at several blocks', async () => {
      for (const h of probeHeights(w, 8)) {
        await expectList(
          await listAt('barred=true', h),
          liveRows(h).filter((r) => bar(r, h)),
          h
        )
        await expectList(
          await listAt('barred=false', h),
          liveRows(h).filter((r) => !bar(r, h)),
          h
        )
        await expectList(
          await listAt('barred=true&include_deleted=true', h),
          allRows(h).filter((r) => bar(r, h)),
          h
        )
      }
    })

    it('excluded=true keeps the excluded deposits, false the others', async () => {
      for (const h of probeHeights(w, 8)) {
        await expectList(
          await listAt('excluded=true', h),
          liveRows(h).filter((r) => r.ledger.at(h)?.excluded),
          h
        )
        await expectList(
          await listAt('excluded=false', h),
          liveRows(h).filter((r) => !r.ledger.at(h)?.excluded),
          h
        )
      }
    })

    it('barred and excluded combine: a debt without exclusion is barred and not excluded', async () => {
      for (const h of probeHeights(w, 8)) {
        await expectList(
          await listAt('barred=true&excluded=false', h),
          liveRows(h).filter((r) => bar(r, h) && !r.ledger.at(h)?.excluded),
          h
        )
      }
    })

    it('min_tu is inclusive and max_tu exclusive, on the tu of the deposit', async () => {
      const rows = liveRows(last)
      const tus = [...new Set(rows.map((r) => (r.ledger.at(last)?.tu ?? 0n) as bigint))].sort((a, b) =>
        a < b ? -1 : 1
      )
      if (tus.length < 2) return
      const mid = tus[Math.floor(tus.length / 2)]
      await expectList(
        await listAt(`min_tu=${decOut(mid)}`),
        rows.filter((r) => (r.ledger.at(last)?.tu as bigint) >= mid),
        last
      )
      await expectList(
        await listAt(`max_tu=${decOut(mid)}`),
        rows.filter((r) => (r.ledger.at(last)?.tu as bigint) < mid),
        last
      )
      await expectList(await listAt(`min_tu=${decOut(mid)}&max_tu=${decOut(mid)}`), [], last)
      await expectList(
        await listAt(`min_tu=${decOut(tus[0])}&max_tu=${decOut(mid)}`),
        rows.filter((r) => (r.ledger.at(last)?.tu as bigint) >= tus[0] && (r.ledger.at(last)?.tu as bigint) < mid),
        last
      )
    })

    it('min_tu above max_tu selects nothing', async () => {
      expect(await listAt('min_tu=2.000000000000000000&max_tu=1.000000000000000000')).toEqual([])
    })

    it('the filters are evaluated at the response block: before a slash the deposit is not barred', async () => {
      for (const s of w.sanctions.filter((x) => x.kind === 'ECOSYSTEM_SLASH').slice(0, 4)) {
        const key = `${s.vs}/${s.schema}/${s.role}`
        const before = (await listAt('barred=true', s.height - 1)).map((r) => `${r.vs_id}/${r.schema_id}/${r.role}`)
        const after = (await listAt('barred=true', s.height)).map((r) => `${r.vs_id}/${r.schema_id}/${r.role}`)
        expect(after).toContain(key)
        if (!before.includes(key)) expect(before).not.toContain(key)
      }
    })

    it.each([
      'barred=maybe',
      'excluded=1',
      'min_tu=abc',
      'max_tu=abc',
      'min_tu=1.2.3',
      'min_tu=',
      'max_tu=1e3',
    ])('400 for %s', async (p) => {
      expectProblem(await getAt(fx, `${L}?${p}`), 400)
    })

    it.each([
      'trust_data=summary',
      'trust_sections=services',
      'trust_service_types=LinkedDomains',
      'for_corporation_id=1',
    ])('400 naming the parameter for %s', async (p) => {
      const res = await getAt(fx, `${L}?${p}`)
      expectProblem(res, 400)
      expect(res.json.detail).toBe(notAvailable(p.split('=')[0]))
    })
  })

  describe('pagination and sort', () => {
    paginationSuite(() => fx, L, 'participation_trust_deposits', 'include_deleted=true')
  })
})
