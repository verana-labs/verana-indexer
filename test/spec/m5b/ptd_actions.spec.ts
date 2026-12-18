// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-TD-QRY-4 and IDX-TD-QRY-5 participation actions (L3000, L3074, L535-547): `for_corporation_id` adds
// available_actions and unavailable_actions to each deposit, for the owner and the controller of the participation.
import { REASONS } from './_derived'
import {
  alive,
  close,
  envAt,
  expectOk,
  expectProblem,
  type Fx,
  getAt,
  notAvailable,
  open,
  probeHeights,
  shape,
  spread,
  WITH_PTD,
  worldsOf,
} from './_fixture'

jest.setTimeout(900_000)

const G = '/v5/trust-deposit/participation'
const L = '/v5/trust-deposit/participations'

describe.each(WITH_PTD())('participation actions $name', (ds) => {
  const wd = worldsOf(ds)
  const { w, d } = wd
  let fx: Fx
  const heights = spread(probeHeights(wd, 10), 8)
  const keyOf = (r: { vs: string; schema: string; role: string }) =>
    `vs_id=${r.vs}&schema_id=${r.schema}&role=${r.role}`

  beforeAll(async () => {
    fx = await open(ds, 'ptdact')
    await alive(fx, L)
  }, 900_000)
  afterAll(() => close(fx))

  async function corporationsOf(h: number, vs: string, schema: string): Promise<string[]> {
    const env = await envAt(fx, h)
    const O = w.ownerOf(vs) as string
    const C = env.controller.get(d.ecoOfSchema(schema)) as string
    const out = new Set<string>([O, C])
    const stranger = d.corpIds(h).find((c) => !out.has(c))
    if (stranger) out.add(stranger)
    out.add('987654321')
    return [...out]
  }

  it.each(
    heights
  )('TD-QRY-4 block %i: the owner, the controller, a stranger and an unknown id get the model actions', async (h) => {
    const env = await envAt(fx, h)
    const rows = w.ptdAt(h)
    const keys = [...new Map(rows.map((r) => [`${r.vs}/${r.schema}/${r.role}`, r])).values()].slice(0, 24)
    for (const r of keys) {
      for (const X of await corporationsOf(h, r.vs, r.schema)) {
        const body = expectOk(await getAt(fx, `${G}?${keyOf(r)}&for_corporation_id=${X}`, h))
        const got = body.participation_trust_deposit
        const want = d.ptdActions(env, r.vs, r.schema, r.role, X)
        expect({ k: keyOf(r), h, X, a: got.available_actions, u: got.unavailable_actions }).toEqual({
          k: keyOf(r),
          h,
          X,
          a: want.available_actions,
          u: want.unavailable_actions,
        })
        shape('ParticipationTrustDeposit', got)
      }
    }
  })

  it.each(
    heights
  )('TD-QRY-5 block %i: every deposit of the list carries both fields for the corporation, deleted rows included', async (h) => {
    const env = await envAt(fx, h)
    const rows = w.ptdAt(h)
    for (const X of distinctOwners(h).slice(0, 4)) {
      const body = expectOk(await getAt(fx, `${L}?limit=1024&include_deleted=true&for_corporation_id=${X}`, h))
      expect(body.participation_trust_deposits.length).toBe(rows.length)
      for (const got of body.participation_trust_deposits) {
        const want = d.ptdActions(env, got.vs_id, got.schema_id, got.role, X)
        expect({
          k: `${got.vs_id}/${got.schema_id}/${got.role}`,
          X,
          a: got.available_actions,
          u: got.unavailable_actions,
        }).toEqual({
          k: `${got.vs_id}/${got.schema_id}/${got.role}`,
          X,
          a: want.available_actions,
          u: want.unavailable_actions,
        })
      }
    }
  })

  function distinctOwners(h: number): string[] {
    return [...new Set(w.ptdAt(h).map((r) => w.ownerOf(r.vs) as string))]
  }

  it('AV19 the predicates read the live deposit of the participation whatever row is returned', async () => {
    // a key that has a deleted row and a live row of a later generation, or a deleted row alone
    const byKey = new Map<string, any[]>()
    for (const r of w.ptd) {
      const k = `${r.vs}/${r.schema}/${r.role}`
      byKey.set(k, [...(byKey.get(k) ?? []), r])
    }
    const h = w.lastHeight
    const env = await envAt(fx, h)
    for (const [, rows] of byKey) {
      if (rows.length < 2 && rows[0].end === null) continue
      const r = rows[0]
      const X = w.ownerOf(r.vs) as string
      const body = expectOk(
        await getAt(
          fx,
          `${L}?limit=1024&include_deleted=true&vs_id=${r.vs}&schema_id=${r.schema}&role=${r.role}&for_corporation_id=${X}`,
          h
        )
      )
      const want = d.ptdActions(env, r.vs, r.schema, r.role, X)
      for (const got of body.participation_trust_deposits) {
        expect([got.available_actions, got.unavailable_actions]).toEqual([
          want.available_actions,
          want.unavailable_actions,
        ])
      }
    }
  })

  it('AV19 a participation with no entry has actions too', async () => {
    const h = w.lastHeight
    const env = await envAt(fx, h)
    const entryless = w.livePtd(h).filter((r) => (r.ids.at(h) ?? []).length === 0)
    for (const r of entryless.slice(0, 6)) {
      const X = env.controller.get(d.ecoOfSchema(r.schema)) as string
      const got = expectOk(await getAt(fx, `${G}?${keyOf(r)}&for_corporation_id=${X}`)).participation_trust_deposit
      expect(got.available_actions).toContain('MSG_TYPE_SET_PARTICIPATION_EXCLUSION')
    }
  })

  it('the codes of unavailable_actions are the enums of the spec, in table order, each action once', async () => {
    const h = w.lastHeight
    const r = w.livePtd(h)[0]
    if (!r) return
    for (const X of await corporationsOf(h, r.vs, r.schema)) {
      const got = expectOk(await getAt(fx, `${G}?${keyOf(r)}&for_corporation_id=${X}`)).participation_trust_deposit
      const names = got.unavailable_actions.map((u: any) => u.msg_type)
      expect(new Set(names).size).toBe(names.length)
      for (const u of got.unavailable_actions) {
        const idx = u.reasons.map((c: string) => REASONS.indexOf(c))
        expect(idx.every((i: number) => i >= 0)).toBe(true)
        expect([...idx].sort((a, b) => a - b)).toEqual(idx)
      }
    }
  })

  it('without for_corporation_id neither field is returned, in the object and in the list', async () => {
    const r = w.ptd[0]
    const one = expectOk(await getAt(fx, `${G}?${keyOf(r)}`)).participation_trust_deposit
    expect([Object.hasOwn(one, 'available_actions'), Object.hasOwn(one, 'unavailable_actions')]).toEqual([false, false])
    for (const row of expectOk(await getAt(fx, `${L}?limit=64`)).participation_trust_deposits)
      expect([Object.hasOwn(row, 'available_actions'), Object.hasOwn(row, 'unavailable_actions')]).toEqual([
        false,
        false,
      ])
  })

  it('an id that names no corporation is not an error: [] in both fields', async () => {
    const r = w.ptd[0]
    const got = expectOk(await getAt(fx, `${G}?${keyOf(r)}&for_corporation_id=987654321`)).participation_trust_deposit
    expect([got.available_actions, got.unavailable_actions]).toEqual([[], []])
  })

  it.each(['abc', '-1', '1.5', ''])('400 for for_corporation_id=%s on both methods', async (x) => {
    const r = w.ptd[0]
    expectProblem(await getAt(fx, `${G}?${keyOf(r)}&for_corporation_id=${x}`), 400)
    expectProblem(await getAt(fx, `${L}?for_corporation_id=${x}`), 400)
  })

  it.each([
    'trust_data=summary',
    'trust_sections=identity',
  ])('the held parameter %s stays 400 "not available"', async (q) => {
    const res = await getAt(fx, `${L}?${q}`)
    expectProblem(res, 400)
    expect(res.json.detail).toBe(notAvailable(q.split('=')[0]))
  })
})
