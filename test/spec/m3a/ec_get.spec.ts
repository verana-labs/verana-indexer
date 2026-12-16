// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-ES-QRY-1 Get Ecosystem (L1953-2010)
import '../m1b/_env'
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import {
  close,
  type Fx,
  getAt,
  INCREASED,
  LAST,
  notAvailable,
  openFull,
  openGenesis,
  SEG1_LAST,
  shape,
  versionHeights,
  withoutA3,
} from './_fixture'
import { ecosystemJson } from './_model'

jest.setTimeout(240_000)

let fx: Fx
let gx: Fx

beforeAll(async () => {
  fx = await openFull('ec_get')
  gx = await openGenesis('ec_get_g')
})
afterAll(async () => {
  await close(fx)
  await close(gx)
})

const byId = (id: string | number, h?: number, f: Fx = fx) => getAt(f, `/v5/ecosystem/get/${id}`, h)

describe('ES-QRY-1 response shape (L1957-1983, A2)', () => {
  it('answers {ecosystem, block_height} with the registry fields of M3a and no field of a later milestone', async () => {
    const body = expectOk(await byId(1))
    expect(Object.keys(body).sort()).toEqual(['block_height', 'ecosystem'])
    expect(body.block_height).toBe(String(LAST))
    shape('Ecosystem', body.ecosystem)
  })

  it.each([
    'acceptances',
    'acceptances_current',
    'barred_corporations',
    'accreditations',
    'participations',
    'tu',
    'issued',
    'verified',
    'ecosystem_slash_events',
    'fiat_value',
    'participant_corporations',
    'versions',
    'resolved_names',
    'trust_data',
  ])('A2 omits %s (a later milestone), it is not null', async (field) => {
    const body = expectOk(await byId(2))
    expect(Object.hasOwn(body.ecosystem, field)).toBe(false)
  })

  it('encodes ids as strings, counters and active_version as numbers, times as UTC with Z (Q36, Q37)', async () => {
    const e = expectOk(await byId(1)).ecosystem
    expect(typeof e.id).toBe('string')
    expect(typeof e.vs_id).toBe('string')
    expect(typeof e.corporation_id).toBe('string')
    expect(typeof e.active_version).toBe('number')
    expect(typeof e.active_schemas).toBe('number')
    expect(typeof e.archived_schemas).toBe('number')
    expect(e.created).toMatch(/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$/)
    expect(e.modified).toMatch(/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{3}|\.\d{6}|\.\d{9})?Z$/)
  })

  it('ecosystem_vs_history rows carry the seven fields of the identifier history, oldest first (L1127-1139)', async () => {
    const rows = expectOk(await byId(1)).ecosystem.ecosystem_vs_history
    expect(rows.length).toBe(2)
    for (const r of rows) {
      expect(Object.keys(r).sort()).toEqual(
        ['ecosystem_id', 'from', 'from_height', 'until', 'until_height', 'transition_until', 'vs_id'].sort()
      )
    }
    expect(rows.map((r: any) => r.vs_id)).toEqual(['13', '14'])
  })
})

describe('ES-QRY-1 the fields of the recording at the heights where an ecosystem changes (E1-E16)', () => {
  // the recording has 19 ecosystems
  const ids = Array.from({ length: 19 }, (_, i) => String(i + 1))

  it.each(
    ids
  )('ecosystem %s equals the model at every height where it changes, and 404 before it exists', async (id) => {
    const w = fx.w
    const heights = versionHeights(w.ecos.get(id))
    for (const h of heights) {
      const res = await byId(id, h)
      if (!w.ecoAt(id, h)) {
        expectProblem(res, 404)
        continue
      }
      const body = expectOk(res)
      expect(body.block_height).toBe(String(h))
      const inc = INCREASED.includes(id)
      expect({ h, e: withoutA3(body.ecosystem, inc) }).toEqual({ h, e: withoutA3(ecosystemJson(w, id, h), inc) })
      if (inc) expect(typeof body.ecosystem.modified).toBe('string')
    }
  })
})

describe('ES-QRY-1 the sources of the stored fields', () => {
  it('E3: create_ecosystem sets vs_id and language from the message, archived false, version 1, no deadline (height 76)', async () => {
    const e = expectOk(await byId(1, 76)).ecosystem
    expect(e).toMatchObject({
      id: '1',
      vs_id: '13',
      language: 'en',
      archived: false,
      active_version: 1,
      acceptance_deadline: null,
      created: '2026-12-15T19:31:41Z',
      archived_at: null,
    })
  })

  it('E3: an ecosystem created through a council or group proposal has the same fields (height 187, ecosystem 5)', async () => {
    const e = expectOk(await byId(5, 187)).ecosystem
    expect(e).toMatchObject({ id: '5', vs_id: '87', language: 'en', archived: false, active_version: 1 })
  })

  it('E10: the creation deposit is the deposit attribute in the native denom, a zero kept as "0"', async () => {
    expect(expectOk(await byId(1, 76)).ecosystem.deposit).toEqual({ denom: 'uvna', amount: '0' })
    expect(expectOk(await byId(19)).ecosystem.deposit).toEqual({ denom: 'uvna', amount: '0' })
  })

  it('E10: the deposit of an ecosystem seeded from genesis is null', async () => {
    expect(expectOk(await byId(1, 919, gx)).ecosystem.deposit).toBeNull()
  })

  it('E4: update_ecosystem moves vs_id at 90 and opens a history row, the window ends at transition_until', async () => {
    expect(expectOk(await byId(1, 89)).ecosystem.vs_id).toBe('13')
    const e = expectOk(await byId(1, 90)).ecosystem
    expect(e.vs_id).toBe('14')
    expect(e.ecosystem_vs_history).toEqual([
      {
        ecosystem_id: '1',
        vs_id: '13',
        from: '2026-12-15T19:31:41Z',
        from_height: '76',
        until: '2026-12-15T19:31:55Z',
        until_height: '90',
        transition_until: '2027-06-13T19:31:55Z',
      },
      {
        ecosystem_id: '1',
        vs_id: '14',
        from: '2026-12-15T19:31:55Z',
        from_height: '90',
        until: null,
        until_height: null,
        transition_until: null,
      },
    ])
  })

  it('E4: At-Block-Height before the move shows the entry before it and one open row', async () => {
    const e = expectOk(await byId(1, 89)).ecosystem
    expect(e.ecosystem_vs_history.length).toBe(1)
    expect(e.ecosystem_vs_history[0]).toMatchObject({
      vs_id: '13',
      until: null,
      until_height: null,
      transition_until: null,
    })
  })

  it('E5, E6: archive_ecosystem sets archived and archived_at with the block time, the unarchive clears archived_at', async () => {
    const a = expectOk(await byId(1, 92)).ecosystem
    expect(a.archived).toBe(true)
    expect(a.archived_at).toBe(fx.w.timeOf(92))
    const b = expectOk(await byId(1, 93)).ecosystem
    expect(b.archived).toBe(true)
    const c = expectOk(await byId(1, 94)).ecosystem
    expect(c.archived).toBe(false)
    expect(c.archived_at).toBeNull()
  })

  it('E8: the second segment alone seeds the ecosystems of its genesis, created and vs_id as exported', async () => {
    for (const e of gx.w.chains[0].appState.ec.ecosystems) {
      const got = expectOk(await byId(e.id, 919, gx)).ecosystem
      expect(got).toMatchObject({
        id: e.id,
        vs_id: e.vs_id,
        created: e.created,
        archived: e.archived,
        language: e.language,
      })
      expect(got.active_version).toBe(e.active_version)
      expect(got.acceptance_deadline).toBe(e.acceptance_deadline ?? null)
    }
  })

  it('A20: the single history row of a genesis ecosystem starts at created and at the initial height', async () => {
    const e = expectOk(await byId(2, 919, gx)).ecosystem
    expect(e.ecosystem_vs_history).toEqual([
      {
        ecosystem_id: '2',
        vs_id: '83',
        from: e.created,
        from_height: '919',
        until: null,
        until_height: null,
        transition_until: null,
      },
    ])
  })
})

describe('ES-QRY-1 the derived fields', () => {
  it('E2, E13: corporation_id is the owner of vs_id and vid its current identifier at the response block', async () => {
    for (const id of ['1', '2', '5', '14', '19']) {
      const e = expectOk(await byId(id)).ecosystem
      expect(e.corporation_id).toBe(fx.w.ownerOf(e.vs_id))
      expect(e.vid).toBe(fx.w.vidAt(e.vs_id, LAST))
    }
  })

  it('E12: modified is the block time of the latest ECOSYSTEM item at or before the response block', async () => {
    expect(expectOk(await byId(2, 141)).ecosystem.modified).toBe(fx.w.timeOf(141))
    expect(expectOk(await byId(1, 92)).ecosystem.modified).toBe(fx.w.timeOf(92))
    expect(expectOk(await byId(1, 91)).ecosystem.modified).toBe(fx.w.timeOf(90))
  })

  it('E16: active_schemas and archived_schemas count the schemas of the ecosystem not archived and archived', async () => {
    // schema 17 is archived at 262, schema 25 at 824
    for (const [sid, h] of [
      ['17', 262],
      ['25', 824],
    ] as const) {
      const eid = (fx.w.schemaAt(sid, LAST) as any).ecosystem_id
      for (const hh of [h - 1, h]) {
        const e = expectOk(await byId(eid, hh)).ecosystem
        const want = ecosystemJson(fx.w, eid, hh)
        expect([e.active_schemas, e.archived_schemas]).toEqual([want.active_schemas, want.archived_schemas])
      }
      expect(ecosystemJson(fx.w, eid, h).archived_schemas).toBe(ecosystemJson(fx.w, eid, h - 1).archived_schemas + 1)
    }
  })

  it('E16: an ecosystem with no schema has both counts at 0', async () => {
    const id = fx.w
      .ecoIds()
      .find((i) => ecosystemJson(fx.w, i, LAST).active_schemas + ecosystemJson(fx.w, i, LAST).archived_schemas === 0)
    expect(id).toBeDefined()
    const e = expectOk(await byId(id as string)).ecosystem
    expect([e.active_schemas, e.archived_schemas]).toEqual([0, 0])
  })
})

describe('ES-QRY-1 M3b obligation (ruling A3)', () => {
  // The gf increase handler lands in M3b. Until then active_version and acceptance_deadline of the ecosystems a gf
  // increase touched are served as stored: the first segment never sets them, and a restart seeds the exported values,
  // so only the last block agrees. This test holds the spec value at the height of every increase of the first segment;
  // it fails now and passes once M3b lands, at which point `it.failing` becomes `it` and `withoutA3`/`m3aItems` go.
  it.failing('L1990: active_version and acceptance_deadline follow increase_active_governance_framework_version', async () => {
    let checked = 0
    for (const id of INCREASED) {
      const inc = fx.w.increases.get(id) as { height: number; version: number; acceptance_deadline: string }[]
      for (const step of inc.filter((i) => i.height <= SEG1_LAST)) {
        const e = expectOk(await byId(id, step.height)).ecosystem
        expect({ id, h: step.height, v: [e.active_version, e.acceptance_deadline] }).toEqual({
          id,
          h: step.height,
          v: [step.version, step.acceptance_deadline],
        })
        checked++
      }
    }
    expect(checked).toBeGreaterThan(0)
  })
})

describe('ES-QRY-1 errors and parameters (Q6, Q7, Q38, L813-823)', () => {
  it('404 for an id no ecosystem has, as RFC 9457', async () => {
    expectOk(await byId(1))
    expectProblem(await byId(999), 404)
  })

  it('404 before the ecosystem exists: At-Block-Height 75 for ecosystem 1', async () => {
    expectOk(await byId(1, 76))
    expectProblem(await byId(1, 75), 404)
  })

  it.each(['0', 'abc', '-1', '1.5', '1e3', '18446744073709551616'])('400 for the path id %s', async (id) => {
    expectProblem(await byId(id), 400)
  })

  it('400 for an unknown query parameter', async () => {
    expectProblem(await get(fx.api, '/v5/ecosystem/get/1?nope=1'), 400)
  })

  it.each([
    'gf_data=NONE',
    'preferred_language=en',
    'trust_data=summary',
    'trust_sections=identity',
    'trust_service_types=x',
  ])('A11: %s is a parameter of a later milestone, 400 "not available in this version"', async (q) => {
    const res = await get(fx.api, `/v5/ecosystem/get/1?${q}`)
    expectProblem(res, 400)
    expect(res.json.detail).toMatch(notAvailable(q.split('=')[0]))
  })

  it('400 for At-Block-Height above the last processed block and for 0', async () => {
    expectProblem(await byId(1, LAST + 1), 400)
    expectProblem(await get(fx.api, '/v5/ecosystem/get/1', at(0)), 400)
  })

  it('At-Block-Height across the segments: 918 and 919 both answer', async () => {
    expect(expectOk(await byId(2, 918)).block_height).toBe('918')
    expect(expectOk(await byId(2, 919)).block_height).toBe('919')
  })

  it('the second segment alone answers 400 for a height before its initial height', async () => {
    expectProblem(await byId(1, 918, gx), 400)
  })

  it('Q35: nothing is proxied to the node', async () => {
    fx.node.paths.length = 0
    expectOk(await byId(1))
    expect(fx.node.paths.filter((p) => /^\/(ec|cs|xr)\//.test(p))).toEqual([])
  })
})
