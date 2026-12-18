// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// issued and verified on VS, ES, CS and AC with their range filters (spec L376-428, L1456-1461, L2530-2543) and
// the exchange_id of TD-QRY-12 (L3299-3360)
import {
  at,
  close,
  enc,
  expectOk,
  expectProblem,
  type Fx,
  get,
  getAt,
  open,
  pages,
  probeHeights,
  shape,
  vsAt,
} from './_fixture'
import { DATASETS } from './_recording'

jest.setTimeout(600_000)

type Pair = [number, number]
const zero: Pair = [0, 0]

describe.each(DATASETS)('issued and verified $name', (ds) => {
  let fx: Fx
  let heights: number[]
  beforeAll(async () => {
    fx = await open(ds, 'cp')
    heights = probeHeights(fx, 14)
  }, 600_000)
  afterAll(() => close(fx))

  // schema counters add up to the ecosystem of the schema
  const ecoCounts = (h: number): Map<string, Pair> => {
    const out = new Map<string, Pair>()
    for (const [schema, v] of fx.m.counts(h).schema) {
      const eco = fx.schemas.get(schema)?.ecosystem_id
      if (!eco) continue
      const p = out.get(eco) ?? [0, 0]
      out.set(eco, [p[0] + v[0], p[1] + v[1]])
    }
    return out
  }
  const accsAt = async (h: number): Promise<any[]> => {
    const out: any[] = []
    for (let id = 1; id < 5000; id++) {
      const res = await get(fx.api, `/v5/accreditation/get/${id}`, at(h))
      if (res.status !== 200) break
      out.push(res.json.accreditation)
    }
    return out
  }

  describe('the counters on the objects (L376-428)', () => {
    it('VS: issued counts the issuance records whose issuer entry it is, verified the presentation records of its verifier entry, at every probe height', async () => {
      for (const h of heights) {
        const want = fx.m.counts(h).vs
        for (const [id, v] of await vsAt(fx, h)) {
          const [i, ve] = want.get(id) ?? zero
          expect({ h, id, issued: v.issued, verified: v.verified }).toEqual({ h, id, issued: i, verified: ve })
        }
      }
    })

    it('VS get answers the same numbers as the list and keeps its registry fields', async () => {
      const h = fx.m.lastHeight
      for (const [id, v] of [...(await vsAt(fx, h))].slice(0, 25)) {
        const one = expectOk(await getAt(fx, `/v5/verifiable-service/get/${id}`, h)).verifiable_service
        expect([one.issued, one.verified]).toEqual([v.issued, v.verified])
        expect(typeof one.issued).toBe('number')
        shape('VerifiableService', one)
      }
    })

    it('ES: issued and verified add up the records of its schemas, at every probe height', async () => {
      for (const h of heights) {
        const want = ecoCounts(h)
        const rows = await pages(fx, '/v5/ecosystem/list', 'ecosystems', '', at(h))
        for (const e of rows) {
          const [i, ve] = want.get(e.id) ?? zero
          expect({ h, id: e.id, issued: e.issued, verified: e.verified }).toEqual({
            h,
            id: e.id,
            issued: i,
            verified: ve,
          })
        }
      }
    })

    it('ES get answers the counters of the list', async () => {
      const h = fx.m.lastHeight
      const want = ecoCounts(h)
      for (const [id, [i, ve]] of [...want].slice(0, 20)) {
        const e = expectOk(await getAt(fx, `/v5/ecosystem/get/${id}`, h)).ecosystem
        expect([e.issued, e.verified]).toEqual([i, ve])
      }
    })

    // The accreditation, participation, tu and slash counters of the Ecosystem object are M5b
    it.failing('ES get has every registry field of the M6 object', async () => {
      const h = fx.m.lastHeight
      const rows = await pages(fx, '/v5/ecosystem/list', 'ecosystems', '', at(h))
      for (const { id } of rows.slice(0, 20))
        shape('Ecosystem', expectOk(await getAt(fx, `/v5/ecosystem/get/${id}`, h)).ecosystem)
    })

    it('CS: issued and verified count the records of the schema, at every probe height', async () => {
      for (const h of heights) {
        const want = fx.m.counts(h).schema
        const rows = await pages(fx, '/v5/credential-schema/list', 'schemas', '', at(h))
        for (const s of rows) {
          const [i, ve] = want.get(s.id) ?? zero
          expect({ h, id: s.id, issued: s.issued, verified: s.verified }).toEqual({
            h,
            id: s.id,
            issued: i,
            verified: ve,
          })
        }
      }
    })

    it('CS get answers the counters of the list', async () => {
      const h = fx.m.lastHeight
      for (const [id, [i, ve]] of [...fx.m.counts(h).schema].slice(0, 20)) {
        const s = expectOk(await getAt(fx, `/v5/credential-schema/get/${id}`, h)).schema
        expect([s.issued, s.verified]).toEqual([i, ve])
      }
    })

    it('AC: issued counts the issuance records whose issuer_accreditation_id is the entry, verified the presentation records of its verifier_accreditation_id; a presentation never adds to issued', async () => {
      for (const h of [heights[Math.floor(heights.length / 2)], fx.m.lastHeight]) {
        const want = fx.m.counts(h).acc
        for (const a of await accsAt(h)) {
          const [i, ve] = want.get(a.id) ?? zero
          expect({ h, id: a.id, issued: a.issued, verified: a.verified }).toEqual({
            h,
            id: a.id,
            issued: i,
            verified: ve,
          })
        }
      }
    })

    it('the counters are JSON numbers, 0 for an entity no record touches', async () => {
      const h = fx.m.lastHeight
      for (const v of (await vsAt(fx, h)).values()) {
        expect(Number.isInteger(v.issued)).toBe(true)
        expect(Number.isInteger(v.verified)).toBe(true)
      }
      const rows = await pages(fx, '/v5/credential-schema/list', 'schemas', '', at(h))
      for (const s of rows) {
        expect(Number.isInteger(s.issued) && s.issued >= 0).toBe(true)
        expect(Number.isInteger(s.verified) && s.verified >= 0).toBe(true)
      }
    })

    it('a record changes the counters from its block on and not before', async () => {
      for (const r of fx.m.recs.slice(0, 40)) {
        const before = r.height - 1
        if (before < fx.m.firstHeight) continue
        const was = fx.m.counts(before).schema.get(r.schema) ?? zero
        const now = fx.m.counts(r.height).schema.get(r.schema) ?? zero
        const a = expectOk(await getAt(fx, `/v5/credential-schema/get/${r.schema}`, before)).schema
        const b = expectOk(await getAt(fx, `/v5/credential-schema/get/${r.schema}`, r.height)).schema
        expect([a.issued, a.verified, b.issued, b.verified]).toEqual([was[0], was[1], now[0], now[1]])
      }
    })
  })

  describe('range filters on the counters (lower bound inclusive, upper bound exclusive)', () => {
    const cases: { name: string; path: string; field: string; value: (h: number) => Promise<Map<string, Pair>> }[] = [
      { name: 'ES', path: '/v5/ecosystem/list', field: 'ecosystems', value: async (h) => ecoCounts(h) },
      { name: 'CS', path: '/v5/credential-schema/list', field: 'schemas', value: async (h) => fx.m.counts(h).schema },
      { name: 'AC', path: '/v5/accreditation/list', field: 'accreditations', value: async (h) => fx.m.counts(h).acc },
    ]
    const all = async (c: (typeof cases)[number], q = ''): Promise<any[]> =>
      pages(fx, c.path, c.field, q, at(fx.m.lastHeight))

    for (const c of cases) {
      // The accreditation list is M5b: the AC cases fail until it lands
      const it = c.name === 'AC' ? globalThis.it.failing : globalThis.it
      describe(c.name, () => {
        it.each([
          ['min_issued', (v: number, t: number) => v >= t],
          ['max_issued', (v: number, t: number) => v < t],
          ['min_verified', (v: number, t: number) => v >= t],
          ['max_verified', (v: number, t: number) => v < t],
        ] as const)('%s keeps the rows whose counter is in range', async (name, keep) => {
          const base = await all(c)
          const counter = (name.endsWith('issued') ? 'issued' : 'verified') as 'issued' | 'verified'
          const values = [...new Set(base.map((r) => r[counter]))].sort((a, b) => a - b)
          const thresholds = new Set<number>([0, 1, ...values, (values[values.length - 1] ?? 0) + 1])
          for (const t of thresholds) {
            const got = await all(c, `${name}=${t}`)
            expect(got.map((r) => r.id).sort()).toEqual(
              base
                .filter((r) => keep(r[counter], t))
                .map((r) => r.id)
                .sort()
            )
          }
        })

        it('min and max together bound a window, an empty window is an empty list', async () => {
          const base = await all(c)
          const values = [...new Set(base.map((r) => r.issued))].sort((a, b) => a - b)
          if (values.length < 2) return
          const lo = values[0]
          const hi = values[values.length - 1]
          const got = await all(c, `min_issued=${lo}&max_issued=${hi}`)
          expect(got.map((r) => r.id).sort()).toEqual(
            base
              .filter((r) => r.issued >= lo && r.issued < hi)
              .map((r) => r.id)
              .sort()
          )
          expect(await all(c, `min_issued=${hi}&max_issued=${hi}`)).toEqual([])
        })

        it('the filters hold at a past block: the counters of that block decide', async () => {
          for (const h of heights.slice(1, -1)) {
            const rows = await pages(fx, c.path, c.field, '', at(h))
            const t = Math.max(1, ...rows.map((r) => r.issued))
            const got = await pages(fx, c.path, c.field, `min_issued=${t}`, at(h))
            expect(got.map((r) => r.id).sort()).toEqual(
              rows
                .filter((r) => r.issued >= t)
                .map((r) => r.id)
                .sort()
            )
          }
        })

        it.each([
          'min_issued=x',
          'max_issued=-1',
          'min_verified=1.5',
          'max_verified=',
          'min_issued=abc',
          'max_verified=1e3',
          'min_issued=01a',
        ])('400 for %s', async (q) => {
          expectProblem(await getAt(fx, `${c.path}?${q}`), 400)
        })
      })
    }
  })

  describe('TD-QRY-12 exchange_id (L3329-3360)', () => {
    const mints = async (q = '', h?: number): Promise<any[]> =>
      pages(fx, '/v5/trust-deposit/mints', 'mints', q, h === undefined ? {} : at(h))

    it('the field is present on every mint: null for an onboarding mint, the id of the closing record for an exchange mint', async () => {
      const rows = await mints()
      const byTx = new Map<string, Set<string | null>>()
      for (const r of fx.m.recs) {
        const k = `${r.txHash.toUpperCase()}|${r.msgIndex}`
        byTx.set(k, (byTx.get(k) ?? new Set()).add(r.exchange_id === null ? null : r.exchange_id.toLowerCase()))
      }
      for (const m of rows) {
        expect(Object.hasOwn(m, 'exchange_id')).toBe(true)
        const ids = byTx.get(`${String(m.tx_hash).toUpperCase()}|${m.msg_index}`)
        if (m.msg === 'MsgValidateOnboarding' || !ids) {
          expect(m.exchange_id).toBeNull()
          continue
        }
        expect(ids.has(m.exchange_id === null ? null : String(m.exchange_id).toLowerCase())).toBe(true)
      }
    })

    it('the mints of an exchange batch are as many as the mint events of the records of that message', async () => {
      const rows = await mints()
      const want = new Map<string, number>()
      for (const r of fx.m.recs) {
        const n = [...r.batch, ...r.trailing].filter((e) => e.type === 'mint_trust_units' && e.module === 'td').length
        const k = `${r.txHash.toUpperCase()}|${r.msgIndex}`
        want.set(k, (want.get(k) ?? 0) + n)
      }
      const got = new Map<string, number>()
      for (const m of rows) {
        if (m.msg === 'MsgValidateOnboarding') continue
        const k = `${String(m.tx_hash).toUpperCase()}|${m.msg_index}`
        got.set(k, (got.get(k) ?? 0) + 1)
      }
      for (const [k, n] of want) if (n > 0) expect({ k, n: got.get(k) ?? 0 }).toEqual({ k, n })
    })

    it('the filter keeps the mints of one exchange id, in any letter case, and nothing for an unknown id', async () => {
      const ids = [
        ...new Set(fx.m.recs.filter((r) => r.exchange_id !== null).map((r) => (r.exchange_id as string).toLowerCase())),
      ]
      const all = await mints()
      for (const id of ids.slice(0, 20)) {
        const want = all.filter((m) => m.exchange_id !== null && String(m.exchange_id).toLowerCase() === id)
        for (const form of [id, id.toUpperCase()]) {
          const got = await mints(`exchange_id=${enc(form)}`)
          expect(got.map((m) => m.id).sort()).toEqual(want.map((m) => m.id).sort())
        }
      }
      expect(await mints(`exchange_id=${enc('00000000-0000-4000-8000-000000000000')}`)).toEqual([])
    })

    it('the filter combines with the other mint filters and with At-Block-Height', async () => {
      const h = heights[Math.floor(heights.length / 2)]
      const all = await mints('', h)
      const ids = [...new Set(all.map((m) => m.exchange_id).filter((x) => x !== null))]
      for (const id of ids.slice(0, 5)) {
        const got = await mints(`exchange_id=${enc(id)}`, h)
        expect(got.map((m) => m.id).sort()).toEqual(
          all
            .filter((m) => m.exchange_id === id)
            .map((m) => m.id)
            .sort()
        )
        const later = await mints(`exchange_id=${enc(id)}`)
        for (const m of got) expect(later.map((x) => x.id)).toContain(m.id)
      }
    })
  })
})
