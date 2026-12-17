// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-TD-QRY-5 List Participation Trust Deposits (spec L3072-3100)
import { expectLike, joinsAt, ptdJson } from './_expected'
import {
  alive,
  close,
  expectOk,
  expectProblem,
  type Fx,
  getAt,
  notAvailable,
  open,
  probeHeights,
  ptdKey,
  shape,
  vsAt,
} from './_fixture'
import { paginationSuite } from './_listsuite'
import type { PtdRow } from './_model'
import { WITH_PTD, worldOf } from './_worlds'

jest.setTimeout(300_000)

const L = '/v5/trust-deposit/participations'

describe.each(WITH_PTD())('TD-QRY-5 $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'tdlist')
    await alive(fx, L)
  }, 600_000)
  afterAll(() => close(fx))

  const listAt = async (query: string, h?: number): Promise<any[]> =>
    expectOk(await getAt(fx, `${L}?${[query, 'limit=1024'].filter(Boolean).join('&')}`, h)).participation_trust_deposits
  const liveRows = (h: number) => w.ptdAt(h).filter((r) => w.liveAt(r.end, h))
  const allRows = (h: number) => w.ptdAt(h)
  const eco = async (h: number, r: PtdRow) => (await joinsAt(fx, h, [r.schema])).eco(r.schema)

  // The rows against the model rows: rows of one key pair by creation order, then each in full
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
    it('answers { participation_trust_deposits, block_height } with the response block and no tu_peg_value', async () => {
      const body = expectOk(await getAt(fx, `${L}?limit=1`))
      expect(Object.keys(body).sort()).toEqual(['block_height', 'participation_trust_deposits'])
      expect(body.block_height).toBe(String(last))
      shape('ListParticipationTrustDepositsResponse', body)
      expect(expectOk(await getAt(fx, `${L}?limit=1`, w.firstHeight)).block_height).toBe(String(w.firstHeight))
    })

    it('the rows hold exactly the registry fields of the object', async () => {
      for (const r of await listAt('include_deleted=true')) shape('ParticipationTrustDeposit', r)
    })

    it.each(probeHeights(w, 10).map((h) => [h]))('the live deposits at height %i have the model fields', async (h) => {
      await expectList(await listAt('', h), liveRows(h), h)
    })

    it.each(
      probeHeights(w, 10).map((h) => [h])
    )('include_deleted=true adds the ended deposits at height %i', async (h) => {
      await expectList(await listAt('include_deleted=true', h), allRows(h), h)
    })

    it('row ids rise with creation; a deleted row keeps its id and a new row never reuses one', async () => {
      const rows = await listAt('include_deleted=true&sort=id')
      const ids = rows.map((r) => BigInt(r.id))
      expect(new Set(ids.map(String)).size).toBe(ids.length)
      for (let i = 1; i < ids.length; i++) expect(ids[i] > ids[i - 1]).toBe(true)
      const byKey = new Map<string, any[]>()
      for (const r of rows)
        byKey.set(`${r.vs_id}/${r.schema_id}/${r.role}`, [
          ...(byKey.get(`${r.vs_id}/${r.schema_id}/${r.role}`) ?? []),
          r,
        ])
      for (const list of byKey.values()) {
        expect(list.filter((r) => !r.deleted).length).toBeLessThanOrEqual(1)
        for (let i = 1; i < list.length; i++) expect(list[i - 1].deleted).toBe(true)
      }
    })

    it('a deposit is listed from its creation block: before it, nothing; the default excludes deleted rows', async () => {
      for (const h of probeHeights(w, 6)) {
        const rows = await listAt('', h)
        expect(rows.every((r) => r.deleted === false)).toBe(true)
        expect(rows.length).toBe(liveRows(h).length)
      }
    })
  })

  describe('filters', () => {
    const now = liveRows(last)
    const vs = [...new Set(w.ptd.map((r) => r.vs))].slice(0, 4)
    const schemas = [...new Set(w.ptd.map((r) => r.schema))].slice(0, 4)

    it.each([
      'ISSUER',
      'VERIFIER',
      'ISSUER_GRANTOR',
      'VERIFIER_GRANTOR',
      'ECOSYSTEM',
      'HOLDER',
    ])('role=%s', async (role) => {
      await expectList(
        await listAt(`role=${role}`),
        now.filter((r) => r.role === role),
        last
      )
      await expectList(
        await listAt(`role=${role}&include_deleted=true`),
        allRows(last).filter((r) => r.role === role),
        last
      )
    })

    it('vs_id, schema_id and corporation_id keep the deposits of that entry, schema and owner', async () => {
      for (const v of vs)
        await expectList(
          await listAt(`vs_id=${v}`),
          now.filter((r) => r.vs === v),
          last
        )
      for (const s of schemas)
        await expectList(
          await listAt(`schema_id=${s}`),
          now.filter((r) => r.schema === s),
          last
        )
      const corps = [...new Set(w.ptd.map((r) => w.ownerOf(r.vs)))].filter(Boolean).slice(0, 4) as string[]
      for (const c of corps)
        await expectList(
          await listAt(`corporation_id=${c}`),
          now.filter((r) => w.ownerOf(r.vs) === c),
          last
        )
    })

    it('ecosystem_id keeps the deposits under the schemas of the ecosystem', async () => {
      const ecos = new Map<string, string>()
      for (const r of w.ptd) ecos.set(r.schema, await eco(last, r))
      for (const e of new Set(ecos.values()))
        await expectList(
          await listAt(`ecosystem_id=${e}`),
          now.filter((r) => ecos.get(r.schema) === e),
          last
        )
    })

    it('vid keeps the deposits of the entry that holds the identifier now; a former identifier selects nothing', async () => {
      const entries = await vsAt(fx, last)
      for (const v of vs) {
        const vid = entries.get(v)?.vid
        if (!vid) continue
        await expectList(
          await listAt(`vid=${encodeURIComponent(vid)}`),
          now.filter((r) => r.vs === v),
          last
        )
        for (const f of entries.get(v).former_vids ?? [])
          expect(await listAt(`vid=${encodeURIComponent(f.vid)}`)).toEqual([])
      }
      expect(await listAt(`vid=${encodeURIComponent('did:example:none')}`)).toEqual([])
    })

    it('has_accreditations=true keeps the deposits with an entry, false those with none', async () => {
      for (const h of probeHeights(w, 6)) {
        await expectList(
          await listAt('has_accreditations=true', h),
          liveRows(h).filter((r) => (r.ids.at(h) ?? []).length > 0),
          h
        )
        await expectList(
          await listAt('has_accreditations=false', h),
          liveRows(h).filter((r) => (r.ids.at(h) ?? []).length === 0),
          h
        )
      }
      await expectList(
        await listAt('has_accreditations=false&include_deleted=true'),
        allRows(last).filter((r) => (r.ids.at(last) ?? []).length === 0),
        last
      )
    })

    it('filters combine with AND, evaluated at the response block', async () => {
      for (const h of probeHeights(w, 5)) {
        const rows = liveRows(h)
        for (const r of rows.slice(0, 3)) {
          await expectList(
            await listAt(`vs_id=${r.vs}&schema_id=${r.schema}&role=${r.role}`, h),
            rows.filter((x) => ptdKey(x) === ptdKey(r)),
            h
          )
        }
      }
      expect(await listAt('vs_id=999999')).toEqual([])
    })
  })

  describe('parameters', () => {
    it.each([
      'barred=true',
      'excluded=false',
      'min_tu=1',
      'max_tu=1',
      'trust_data=summary',
      'trust_sections=services',
      'trust_service_types=LinkedDomains',
      'for_corporation_id=1',
    ])('400 naming the parameter for %s', async (p) => {
      const res = await getAt(fx, `${L}?${p}`)
      expectProblem(res, 400)
      expect(res.json.detail).toBe(notAvailable(p.split('=')[0]))
    })

    it.each([
      'role=BOGUS',
      'role=issuer',
      'role=1',
      'vs_id=abc',
      'vs_id=0',
      'schema_id=abc',
      'schema_id=-1',
      'corporation_id=abc',
      'ecosystem_id=x',
      'has_accreditations=maybe',
      'include_deleted=maybe',
      'vid=',
    ])('400 for %s', async (p) => {
      expectProblem(await getAt(fx, `${L}?${p}`), 400)
    })
  })

  describe('pagination and sort', () => {
    paginationSuite(() => fx, L, 'participation_trust_deposits', 'include_deleted=true')
  })
})
