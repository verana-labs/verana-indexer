// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-AC-QRY-5 Pending Flat (L2831-2854): the open validation tasks of a corporation, grouped by ecosystem and schema.
import type { View } from './_derived'
import {
  alive,
  close,
  envAt,
  expectAcLike,
  expectOk,
  expectProblem,
  type Fx,
  getAt,
  open,
  pages,
  probeHeights,
  shape,
  spread,
  WITH_AC,
  worldsOf,
} from './_fixture'

jest.setTimeout(900_000)

const P = '/v5/accreditation/pending/flat'

describe.each(WITH_AC())('AC-QRY-5 $name', (ds) => {
  const wd = worldsOf(ds)
  const { w, d } = wd
  let fx: Fx
  const heights = spread(probeHeights(wd, 14), 10)
  const pend = (corp: string, extra = '', h?: number) =>
    getAt(fx, `${P}?corporation_id=${corp}${extra ? `&${extra}` : ''}`, h)

  beforeAll(async () => {
    fx = await open(ds, 'acpend')
    await alive(fx, `${P}?corporation_id=${d.corpIds(w.lastHeight)[0]}`)
  }, 900_000)
  afterAll(() => close(fx))

  // The ecosystems, schemas and entries the model gives a corporation at a block
  async function expected(
    h: number,
    corp: string
  ): Promise<{ id: string; vs_id: string; vid: string | null; pending_tasks: number; schemas: any[] }[]> {
    const env = await envAt(fx, h)
    const eco = await pages(fx, '/v5/ecosystem/list', 'ecosystems', '', { 'At-Block-Height': String(h) })
    const vsOf = new Map<string, string>(eco.map((e: any) => [e.id, e.vs_id]))
    const tasks = d.tasksOf(corp, h)
    const byEco = new Map<string, Map<string, View[]>>()
    for (const t of tasks) {
      const e = d.ecoOfSchema(t.st.schema_id)
      const m = byEco.get(e) ?? new Map<string, View[]>()
      m.set(t.st.schema_id, [...(m.get(t.st.schema_id) ?? []), t])
      byEco.set(e, m)
    }
    return [...byEco.keys()]
      .sort((a, b) => Number(a) - Number(b))
      .map((e) => {
        const schemas = [...(byEco.get(e) as Map<string, View[]>).entries()].sort((a, b) => Number(a[0]) - Number(b[0]))
        return {
          id: e,
          vs_id: vsOf.get(e) as string,
          vid: env.vid.get(vsOf.get(e) as string) ?? null,
          pending_tasks: schemas.reduce((n, [, vs]) => n + vs.length, 0),
          schemas: schemas.map(([sid, vs]) => ({
            id: sid,
            title: d.schemas.get(sid)?.title,
            description: d.schemas.get(sid)?.description,
            pending_tasks: vs.length,
            ids: vs.map((v) => v.id).sort((a, b) => Number(a) - Number(b)),
          })),
        }
      })
  }

  const compact = (ecos: any[]) =>
    ecos.map((e) => ({
      id: e.id,
      vs_id: e.vs_id,
      vid: e.vid,
      pending_tasks: e.pending_tasks,
      schemas: e.schemas.map((s: any) => ({
        id: s.id,
        title: s.title,
        description: s.description,
        pending_tasks: s.pending_tasks,
        ids: s.pending_accreditations ? s.pending_accreditations.map((a: any) => a.id) : s.ids,
      })),
    }))

  it('L2842 answers { block_height, ecosystems } and the objects hold the registry fields', async () => {
    const corp = d.corpIds(w.lastHeight)[0]
    const body = expectOk(await pend(corp))
    expect(Object.keys(body).sort()).toEqual(['block_height', 'ecosystems'])
    expect(body.block_height).toBe(String(w.lastHeight))
    shape('PendingFlatResponse', body)
    for (const e of body.ecosystems) {
      shape('EcosystemPending', e)
      for (const s of e.schemas) {
        shape('CredentialSchemaPending', s)
        for (const a of s.pending_accreditations)
          shape('Accreditation', a, ['onboarding_eligibility', 'available_actions', 'unavailable_actions'])
      }
    }
  })

  it.each(
    heights
  )('block %i: every corporation gets the ecosystems, schemas and entries of the model, ordered by id', async (h) => {
    const corps = d.corpIds(h)
    for (const c of corps) {
      const body = expectOk(await pend(c, '', h))
      expect(body.block_height).toBe(String(h))
      expect({ c, h, e: compact(body.ecosystems) }).toEqual({ c, h, e: compact(await expected(h, c)) })
      // pending_tasks of an ecosystem is the sum over its schemas, a schema appears only with a task
      for (const e of body.ecosystems) {
        expect(e.pending_tasks).toBe(e.schemas.reduce((n: number, s: any) => n + s.pending_tasks, 0))
        for (const s of e.schemas) {
          expect(s.pending_tasks).toBeGreaterThan(0)
          expect(s.pending_accreditations.length).toBe(s.pending_tasks)
          const ids = s.pending_accreditations.map((a: any) => BigInt(a.id))
          expect([...ids].sort((a, b) => (a < b ? -1 : 1))).toEqual(ids)
        }
      }
    }
  })

  it.each(
    heights
  )('block %i: each pending entry is the Accreditation of Get Accreditation at that block, M5b fields included', async (h) => {
    const env = await envAt(fx, h)
    for (const c of d.corpIds(h)) {
      const body = expectOk(await pend(c, `for_corporation_id=${c}`, h))
      for (const e of body.ecosystems)
        for (const s of e.schemas)
          for (const a of s.pending_accreditations) {
            const one = expectOk(
              await getAt(fx, `/v5/accreditation/get/${a.id}?for_corporation_id=${c}`, h)
            ).accreditation
            expect(a).toEqual(one)
            expectAcLike(fx, env, a, d.view(a.id, h) as View, c)
          }
    }
  })

  it('X6 a renewal past its effective_until is no task, nor is an entry whose validator is deleted', async () => {
    for (const h of heights) {
      const views = d.views(h)
      const by = new Map(views.map((v) => [v.id, v]))
      for (const v of views) {
        if (v.deleted || v.st.onboarding_state !== 'PENDING' || v.st.validator_accreditation_id === null) continue
        const W = by.get(v.st.validator_accreditation_id)
        if (!W) continue
        const listed = d.tasksOf(W.corp, h).some((t) => t.id === v.id)
        const task = !W.deleted && v.state !== 'EXPIRED'
        expect({ id: v.id, h, listed }).toEqual({ id: v.id, h, listed: task })
        if (v.state === 'EXPIRED' || W.deleted) {
          const body = expectOk(await pend(W.corp, '', h))
          const flat = body.ecosystems.flatMap((e: any) =>
            e.schemas.flatMap((s: any) => s.pending_accreditations.map((a: any) => a.id))
          )
          expect(flat.includes(v.id)).toBe(task)
        }
      }
    }
  })

  it('X8 an existing corporation with no task answers 200 with ecosystems []', async () => {
    const h = w.lastHeight
    const none = d.corpIds(h).find((c) => d.tasksOf(c, h).length === 0)
    if (none === undefined) return
    const body = expectOk(await pend(none))
    expect(body.ecosystems).toEqual([])
    expect(body.block_height).toBe(String(h))
  })

  describe('F20 limit, min_id and max_id bound the ecosystems', () => {
    it('limit caps the ecosystems, not the entries; the next page starts at the last ecosystem id + 1', async () => {
      const h = w.lastHeight
      for (const c of d.corpIds(h)) {
        const want = await expected(h, c)
        if (want.length < 2) continue
        const got: any[] = []
        let min = ''
        for (let guard = 0; guard < 50; guard++) {
          const page = expectOk(await pend(c, `limit=1${min ? `&min_id=${min}` : ''}`)).ecosystems
          expect(page.length).toBeLessThanOrEqual(1)
          got.push(...page)
          if (page.length < 1) break
          min = String(BigInt(page[page.length - 1].id) + 1n)
        }
        expect(compact(got)).toEqual(compact(want))
      }
    })

    it('min_id is inclusive and max_id exclusive on the ecosystem id', async () => {
      const h = w.lastHeight
      for (const c of d.corpIds(h)) {
        const want = await expected(h, c)
        if (want.length < 2) continue
        const mid = want[1].id
        expect(ids(expectOk(await pend(c, `min_id=${mid}`)).ecosystems)).toEqual(
          want.filter((e) => BigInt(e.id) >= BigInt(mid)).map((e) => e.id)
        )
        expect(ids(expectOk(await pend(c, `max_id=${mid}`)).ecosystems)).toEqual(
          want.filter((e) => BigInt(e.id) < BigInt(mid)).map((e) => e.id)
        )
        return
      }
    })

    it.each([
      'limit=0',
      'limit=1025',
      'limit=abc',
      'limit=-1',
      'limit=1.5',
      'min_id=abc',
      'max_id=-1',
    ])('400 for %s', async (q) => {
      expectProblem(await pend(d.corpIds(w.lastHeight)[0], q), 400)
    })

    it('the default limit is 64 and 1024 the largest', async () => {
      const c = d.corpIds(w.lastHeight)[0]
      expect(expectOk(await pend(c, 'limit=1024')).ecosystems.length).toBeLessThanOrEqual(1024)
      expect(expectOk(await pend(c)).ecosystems.length).toBeLessThanOrEqual(64)
    })
  })

  describe('errors', () => {
    it('400 when corporation_id is missing or malformed', async () => {
      expectProblem(await getAt(fx, P), 400)
      for (const bad of ['abc', '-1', '1.5', '']) expectProblem(await getAt(fx, `${P}?corporation_id=${bad}`), 400)
    })

    it('404 when no corporation with that id exists at the requested block', async () => {
      expectProblem(await pend('987654321'), 404)
      const created = [...d.corpIds(w.lastHeight)].find((c) => !d.corpExists(c, w.firstHeight))
      if (created !== undefined) {
        expectProblem(await pend(created, '', w.firstHeight), 404)
        expectOk(await pend(created, '', w.lastHeight))
      }
    })

    it('400 above the last block, 400 for an unknown parameter', async () => {
      const c = d.corpIds(w.lastHeight)[0]
      expectProblem(await pend(c, '', w.lastHeight + 1), 400)
      expectProblem(await pend(c, 'nonsense=1'), 400)
    })

    it.each(['trust_data=summary', 'trust_data=full'])('trust_data is served: %s', async (q) => {
      expectOk(await pend(d.corpIds(w.lastHeight)[0], q))
    })

    it.each(['trust_sections=services', 'trust_service_types=X'])('%s is an unknown parameter', async (q) => {
      expectProblem(await pend(d.corpIds(w.lastHeight)[0], `trust_data=summary&${q}`), 400)
    })

    it.each(['abc', '-1', '1.5'])('400 for for_corporation_id=%s', async (x) => {
      expectProblem(await pend(d.corpIds(w.lastHeight)[0], `for_corporation_id=${x}`), 400)
    })
  })
})

const ids = (rows: any[]): string[] => rows.map((r) => r.id)
