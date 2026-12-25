// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-ES-QRY-4 List Ecosystem Participants (spec L2072-2109)
import { barJson, type Ex, expectLike, fiatValue, joinsAt, summary, tdSummary } from './_expected'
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
import { paginationSuite } from './_listsuite'
import type { PtdRow } from './_model'
import { type Ecos, ecosAt } from './_parties'
import { dec, decOut, roleRank } from './_recording'
import { WITH_PTD, worldOf } from './_worlds'

jest.setTimeout(300_000)

const L = '/v5/ecosystem/participants'
const GF = '/v5/governance-framework'

describe.each(WITH_PTD())('ES-QRY-4 $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'part')
    const e = await ecosAt(fx, last)
    await alive(fx, `${L}?ecosystem_id=${[...e.ecos.keys()][0]}`)
  }, 600_000)
  afterAll(() => close(fx))

  const q = (eco: string, extra = '', h?: number) => getAt(fx, `${L}?ecosystem_id=${eco}${extra ? `&${extra}` : ''}`, h)
  const list = async (eco: string, extra = '', h?: number): Promise<any[]> =>
    expectOk(await q(eco, `limit=1024${extra ? `&${extra}` : ''}`, h)).participants

  // the live entries and deposits of an ecosystem at a height, with the corporation that owns each
  function holdersOf(e: Ecos, eco: string, h: number): { corp: string; schema: string; role: string }[] {
    const out: { corp: string; schema: string; role: string }[] = []
    for (const r of w.liveAc(h)) {
      const st = w.stateOf(r, h)
      if (e.schemaEco.get(st.schema_id) === eco)
        out.push({ corp: w.ownerOf(st.vs_id) as string, schema: st.schema_id, role: st.role })
    }
    for (const r of w.livePtd(h)) {
      if (e.schemaEco.get(r.schema) === eco)
        out.push({ corp: w.ownerOf(r.vs) as string, schema: r.schema, role: r.role })
    }
    return out
  }
  const partiesOf = (e: Ecos, eco: string, h: number): string[] => {
    const controller = e.ecos.get(eco)?.corporation_id
    return [...new Set(holdersOf(e, eco, h).map((x) => x.corp))]
      .filter((c) => c !== controller)
      .sort((a, b) => Number(a) - Number(b))
  }

  async function corporation(c: string, h: number): Promise<any> {
    const k = `corp${c}@${h}`
    if (!fx.cache.has(k))
      fx.cache.set(k, expectOk(await getAt(fx, `/v5/corporation/get/${c}?gf_data=NONE`, h)).corporation)
    return fx.cache.get(k)
  }
  async function acceptance(eco: string, c: string, h: number): Promise<any | null> {
    const res = await getAt(fx, `${GF}/acceptance?ecosystem_id=${eco}&corporation_id=${c}`, h)
    return res.status === 404 ? null : expectOk(res).acceptance
  }

  const byKey = (a: PtdRow, b: PtdRow) =>
    Number(a.schema) - Number(b.schema) || Number(a.vs) - Number(b.vs) || roleRank(a.role) - roleRank(b.role)

  async function expectedRow(e: Ecos, eco: string, c: string, h: number): Promise<Ex> {
    const rows = w
      .livePtd(h)
      .filter((r) => w.ownerOf(r.vs) === c && e.schemaEco.get(r.schema) === eco)
      .sort(byKey)
    const j = await joinsAt(
      fx,
      h,
      rows.map((r) => r.schema)
    )
    const peg = w.epochState(h).peg
    const tu = rows.reduce((s, r) => s + (r.ledger.at(h) as { tu: bigint }).tu, 0n)
    const co = await corporation(c, h)
    const bar = w.liveBarOf(eco, c, h)
    return {
      corporation_id: c,
      vs_id: co.vs_id,
      vid: co.vid,
      participations: rows.map((r) => summary(w, r, h, j)),
      tu: decOut(tu),
      fiat_value: decOut(fiatValue(tu, peg)),
      trust_deposit: tdSummary(w, c, h),
      ecosystem_bar: bar
        ? barJson(
            w,
            bar,
            h,
            await joinsAt(
              fx,
              h,
              (bar.parts.at(h) ?? []).map((p) => p.schema)
            )
          )
        : null,
      acceptance: await acceptance(eco, c, h),
    }
  }

  // roles that tie on (schema, vs) may come in either order; the id of the bar row is not modelled
  const norm = (r: any): any => ({
    ...r,
    ecosystem_bar: r.ecosystem_bar ? { ...r.ecosystem_bar, id: undefined } : r.ecosystem_bar,
    participations: [...r.participations].sort(
      (a: any, b: any) =>
        Number(a.schema_id) - Number(b.schema_id) ||
        Number(a.vs_id) - Number(b.vs_id) ||
        roleRank(a.role) - roleRank(b.role)
    ),
  })
  const sameOrder = (got: any[]): void => {
    for (let i = 1; i < got.length; i++) {
      const a = got[i - 1]
      const b = got[i]
      expect(Number(a.schema_id) - Number(b.schema_id) || Number(a.vs_id) - Number(b.vs_id)).toBeLessThanOrEqual(0)
    }
  }

  // ecosystems that have a party at the height
  async function active(h: number): Promise<{ e: Ecos; eco: string; parties: string[] }[]> {
    const e = await ecosAt(fx, h)
    return [...e.ecos.keys()]
      .map((eco) => ({ e, eco, parties: partiesOf(e, eco, h) }))
      .filter((x) => x.parties.length > 0)
  }
  const heights = probeHeights(w, 8)

  describe('L2072-2109 the response', () => {
    it('answers { participants, block_height } in this order, one object per party, in the registry shape', async () => {
      for (const { eco } of await active(last)) {
        const body = expectOk(await q(eco))
        expect(Object.keys(body)).toEqual(['participants', 'block_height'])
        expect(body.block_height).toBe(String(last))
        for (const p of body.participants) {
          shape('EcosystemParticipant', p, ['trust_data'])
          for (const x of p.participations) shape('ParticipationSummary', x)
          if (p.trust_deposit) shape('TrustDepositSummary', p.trust_deposit)
        }
      }
    })

    it.each(heights.map((h) => [h]))('at height %i the parties and every field are the model ones', async (h) => {
      for (const { e, eco, parties } of await active(h)) {
        const got = await list(eco, '', h)
        expect(got.map((p) => p.corporation_id)).toEqual([...parties].reverse())
        for (const p of got)
          expectLike(norm(p), norm(await expectedRow(e, eco, p.corporation_id, h)), `${eco}/${p.corporation_id}@${h}`)
      }
    })

    it('the controller of the ecosystem is not a party; a party holds a live entry or a live deposit under a schema', async () => {
      for (const { e, eco } of await active(last)) {
        const controller = e.ecos.get(eco)?.corporation_id
        expect((await list(eco)).map((p) => p.corporation_id)).not.toContain(controller)
      }
    })

    it('participations are ordered by schema_id, then vs_id, then role, and only those of the ecosystem', async () => {
      for (const { e, eco } of await active(last)) {
        for (const p of await list(eco)) {
          for (const x of p.participations) expect(e.schemaEco.get(x.schema_id)).toBe(eco)
          sameOrder(p.participations)
        }
      }
    })

    it('tu is the sum of the tu of participations and fiat_value is tu x the peg rounded down', async () => {
      const peg = w.epochState(last).peg
      for (const { eco } of await active(last)) {
        for (const p of await list(eco)) {
          const tu = p.participations.reduce((s: bigint, x: any) => s + dec(x.tu), 0n)
          expect(p.tu).toBe(decOut(tu))
          expect(p.fiat_value).toBe(decOut(fiatValue(tu, peg)))
        }
      }
    })

    it('trust_deposit is the summary of the corporation deposit, null without one; ecosystem_bar the live bar, null otherwise', async () => {
      for (const h of heights) {
        for (const { eco } of await active(h)) {
          for (const p of await list(eco, '', h)) {
            const want = tdSummary(w, p.corporation_id, h)
            if (want === null) expect(p.trust_deposit).toBeNull()
            else expectLike(p.trust_deposit, want, `td ${p.corporation_id}@${h}`)
            expect(p.ecosystem_bar === null).toBe(w.liveBarOf(eco, p.corporation_id, h) === undefined)
          }
        }
      }
    })

    it('the bar of a party is the one of Get Ecosystem Bar, with the participations as keys', async () => {
      for (const b of w.liveBars(last)) {
        const parts = await list(b.eco)
        const p = parts.find((x) => x.corporation_id === b.corp)
        if (!p) continue
        const one = expectOk(
          await getAt(fx, `/v5/trust-deposit/bar?ecosystem_id=${b.eco}&corporation_id=${b.corp}`)
        ).ecosystem_bar
        expect(p.ecosystem_bar).toEqual(one)
      }
    })

    it('acceptance is the one of Get Ecosystem Acceptance, null when the party accepted no version', async () => {
      for (const { eco } of await active(last)) {
        for (const p of await list(eco)) expect(p.acceptance).toEqual(await acceptance(eco, p.corporation_id, last))
      }
    })

    it('vs_id and vid are the own entry of the corporation and its identifier', async () => {
      for (const { eco } of await active(last)) {
        for (const p of await list(eco)) {
          const c = await corporation(p.corporation_id, last)
          expect({ vs: p.vs_id, vid: p.vid }).toEqual({ vs: c.vs_id, vid: c.vid })
        }
      }
    })

    it('a party with a barred participation shows it: barred and unrepaid_slash say why', async () => {
      let seen = 0
      for (const { eco } of await active(last)) {
        for (const p of await list(eco)) {
          for (const x of p.participations) {
            expect(x.barred).toBe(x.excluded || dec(x.unrepaid_slash) > 0n)
            if (x.barred) seen++
          }
        }
      }
      if (w.ptd.some((r) => (r.ledger.last.slash > 0n || r.ledger.last.excluded) && w.liveAt(r.end, last))) {
        expect(seen).toBeGreaterThan(0)
      }
    })

    it('no trust data and no later field is served', async () => {
      for (const { eco } of await active(last)) {
        for (const p of await list(eco)) {
          expect(Object.hasOwn(p, 'trust_data')).toBe(false)
          expect(Object.keys(p).sort()).toEqual(
            [
              'acceptance',
              'corporation_id',
              'ecosystem_bar',
              'fiat_value',
              'participations',
              'tu',
              'trust_deposit',
              'vid',
              'vs_id',
            ].sort()
          )
        }
      }
    })
  })

  describe('filters', () => {
    const roles = ['ISSUER', 'VERIFIER', 'ISSUER_GRANTOR', 'VERIFIER_GRANTOR', 'ECOSYSTEM', 'HOLDER']

    it('schema_id keeps the parties with a live entry or deposit under it, the participations stay whole', async () => {
      for (const { e, eco } of await active(last)) {
        const all = await list(eco)
        const controller = e.ecos.get(eco)?.corporation_id
        for (const s of [...e.schemaEco].filter(([, v]) => v === eco).map(([k]) => k)) {
          const want = new Set(
            holdersOf(e, eco, last)
              .filter((x) => x.schema === s && x.corp !== controller)
              .map((x) => x.corp)
          )
          const got = await list(eco, `schema_id=${s}`)
          expect(got.map((p) => p.corporation_id).sort()).toEqual([...want].sort())
          for (const p of got) expect(p).toEqual(all.find((x) => x.corporation_id === p.corporation_id))
        }
      }
    })

    it.each(roles)('role=%s keeps the parties with a live entry or deposit of that role', async (role) => {
      for (const { e, eco } of await active(last)) {
        const controller = e.ecos.get(eco)?.corporation_id
        const want = new Set(
          holdersOf(e, eco, last)
            .filter((x) => x.role === role && x.corp !== controller)
            .map((x) => x.corp)
        )
        expect((await list(eco, `role=${role}`)).map((p) => p.corporation_id).sort()).toEqual([...want].sort())
      }
    })

    it('role with schema_id: under that schema only', async () => {
      for (const { e, eco } of await active(last)) {
        const controller = e.ecos.get(eco)?.corporation_id
        for (const h of holdersOf(e, eco, last).slice(0, 6)) {
          const want = new Set(
            holdersOf(e, eco, last)
              .filter((x) => x.schema === h.schema && x.role === h.role && x.corp !== controller)
              .map((x) => x.corp)
          )
          expect((await list(eco, `schema_id=${h.schema}&role=${h.role}`)).map((p) => p.corporation_id).sort()).toEqual(
            [...want].sort()
          )
        }
      }
    })

    it.each([
      true,
      false,
    ])('barred=%s keeps the parties with (without) a live EcosystemBar in the ecosystem', async (v) => {
      for (const h of heights) {
        for (const { e, eco, parties } of await active(h)) {
          const want = parties.filter((c) => (w.liveBarOf(eco, c, h) !== undefined) === v)
          const got = await list(eco, `barred=${v}`, h)
          expect(got.map((p) => p.corporation_id).sort((a, b) => Number(a) - Number(b))).toEqual(want)
          void e
        }
      }
    })

    it.each([
      true,
      false,
    ])('excluded=%s keeps the parties with (without) an excluded participation in participations', async (v) => {
      for (const h of heights) {
        for (const { e, eco, parties } of await active(h)) {
          const want: string[] = []
          for (const c of parties) {
            const ex = w
              .livePtd(h)
              .some(
                (r) => w.ownerOf(r.vs) === c && e.schemaEco.get(r.schema) === eco && (r.ledger.at(h) as any).excluded
              )
            if (ex === v) want.push(c)
          }
          const got = await list(eco, `excluded=${v}`, h)
          expect(got.map((p) => p.corporation_id).sort((a, b) => Number(a) - Number(b))).toEqual(want)
        }
      }
    })

    it.each([
      true,
      false,
    ])('acceptance_pending=%s keeps the parties that have not (have) accepted the version in force', async (v) => {
      for (const { eco, parties } of await active(last)) {
        const want: string[] = []
        for (const c of parties) {
          const a = await acceptance(eco, c, last)
          if ((a === null || a.current !== true) === v) want.push(c)
        }
        expect(
          (await list(eco, `acceptance_pending=${v}`))
            .map((p) => p.corporation_id)
            .sort((a, b) => Number(a) - Number(b))
        ).toEqual(want)
      }
    })

    it('the parties of the pending mode of List Acceptances are the acceptance_pending=true ones', async () => {
      for (const { eco } of await active(last)) {
        const rows = await pages(
          fx,
          `${GF}/acceptances`,
          'acceptances',
          `kind=ECOSYSTEM&ecosystem_id=${eco}&pending=true`
        )
        expect((await list(eco, 'acceptance_pending=true')).map((p) => p.corporation_id).sort()).toEqual(
          rows.map((r: any) => r.corporation_id).sort()
        )
      }
    })

    it('filters combine with AND', async () => {
      for (const { eco, parties } of await active(last)) {
        const both = await list(eco, 'barred=true&excluded=true')
        const a = new Set((await list(eco, 'barred=true')).map((p) => p.corporation_id))
        const b = new Set((await list(eco, 'excluded=true')).map((p) => p.corporation_id))
        expect(both.map((p) => p.corporation_id).sort()).toEqual([...a].filter((x) => b.has(x)).sort())
        expect(parties.length).toBeGreaterThan(0)
      }
    })

    it('a filter that matches no party gives an empty list with 200', async () => {
      const { eco } = (await active(last))[0]
      expect(await list(eco, 'schema_id=999999')).toEqual([])
    })

    it.each([
      'trust_data=summary',
      'trust_data=full&trust_sections=services&trust_service_types=LinkedDomains',
    ])('%s is served', async (extra) => {
      const { eco } = (await active(last))[0]
      const res = expectOk(await q(eco, extra))
      for (const p of res.participants) expect(Object.hasOwn(p, 'trust_data')).toBe(true)
    })

    it.each([
      'trust_sections=services',
      'trust_service_types=LinkedDomains',
    ])('%s is 400 without its parent', async (extra) => {
      const { eco } = (await active(last))[0]
      expectProblem(await q(eco, extra), 400)
    })
  })

  describe('errors', () => {
    it.each([
      '',
      'ecosystem_id=abc',
      'ecosystem_id=-1',
      'ecosystem_id=0',
      'ecosystem_id=1&role=NOPE',
      'ecosystem_id=1&role=issuer',
      'ecosystem_id=1&barred=maybe',
      'ecosystem_id=1&excluded=2',
      'ecosystem_id=1&acceptance_pending=x',
      'ecosystem_id=1&schema_id=abc',
      'ecosystem_id=1&nonsense=1',
    ])('400 for %s', async (query) => {
      expectProblem(await getAt(fx, `${L}${query ? `?${query}` : ''}`), 400)
    })

    it('404 when no ecosystem has that id at the response block', async () => {
      expectProblem(await q('999999'), 404)
    })

    it('400 for At-Block-Height 0 and above the last block', async () => {
      const { eco } = (await active(last))[0]
      expectProblem(await get(fx.api, `${L}?ecosystem_id=${eco}`, at(0)), 400)
      expectProblem(await get(fx.api, `${L}?ecosystem_id=${eco}`, at(last + 1)), 400)
    })
  })

  describe('pagination and sort', () => {
    let eco = ''
    beforeAll(async () => {
      const a = await active(last)
      eco = a.sort((x, y) => y.parties.length - x.parties.length)[0].eco
    })
    paginationSuite(
      () => fx,
      L,
      'participants',
      () => `ecosystem_id=${eco}`,
      'corporation_id'
    )
  })
})
