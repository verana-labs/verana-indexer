// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The derived fields across the genesis of a restart (L5473-5493, A5 of the plan): counters, flags and `children` at the
// initial height and after it, entries that the export no longer holds (GENESIS_REMOVED: one less in the counters and in
// `children`), the `creation_path` of seeded entries (HOLDER and VERIFIER_GRANTOR included), entries due at genesis, and
// restarts that bring more barred participations.
import {
  alive,
  close,
  envAt,
  expectAcLike,
  expectOk,
  type Fx,
  getAt,
  openFiles,
  pages,
  pick,
  sampleViews,
  worldsOfFiles,
} from './_fixture'
import { DATASETS, M5B_SYNTHETIC, SYNTHETIC } from './_recording'

jest.setTimeout(900_000)

interface Case {
  name: string
  files: string[]
}

const CASES: Case[] = [
  ...DATASETS.map((d) => ({ name: d.name, files: d.files })),
  ...SYNTHETIC.map((s) => ({ name: `synthetic ${s.name}`, files: s.files })),
  ...M5B_SYNTHETIC.map((s) => ({ name: `m5b synthetic ${s.name}`, files: s.files })),
].filter((c) => {
  const w = worldsOfFiles(c.name, c.files).w
  return w.ac.size > 0 && w.restart.length > 0
})

describe.each(CASES)('restart $name', (c) => {
  const key = c.name
  const wd = worldsOfFiles(key, c.files)
  const { w, d } = wd
  const slug = c.name.replace(/\W+/g, '_')
  let fx: Fx

  // The first blocks of every segment after the first, the block before, and the last block
  const heights = [
    ...new Set(
      w.restart
        .flatMap((r) => [r.height - 1, r.height, r.height + 1, r.height + 2])
        .concat(w.lastHeight)
        .filter((h) => h >= w.firstHeight && h <= w.lastHeight)
    ),
  ].sort((a, b) => a - b)

  beforeAll(async () => {
    fx = await openFiles(slug, c.files, 'rs', key)
    await alive(fx, '/v5/accreditation/list')
  }, 900_000)
  afterAll(() => close(fx))

  it('the entries of the restart blocks carry the state, flags, counters and children the model gives', async () => {
    for (const h of heights) {
      const env = await envAt(fx, h)
      for (const v of sampleViews(d.views(h), 24)) {
        const res = await getAt(fx, `/v5/accreditation/get/${v.id}`, h)
        if (res.status === 404) continue
        expectAcLike(fx, env, expectOk(res).accreditation, v, null)
      }
    }
  })

  it('A5 an entry of the genesis carries the creation path its parent and the modes of its schema give', async () => {
    for (const r of w.restart) {
      const ids = [...r.ac.added, ...r.ac.different, ...r.ac.kept]
      const seeded = d.views(r.height).filter((v) => ids.includes(v.id) || v.row.genesis)
      for (const v of sampleViews(seeded, 40)) {
        const a = expectOk(await getAt(fx, `/v5/accreditation/get/${v.id}`, r.height)).accreditation
        expect({ id: v.id, role: a.role, path: a.creation_path }).toEqual({
          id: v.id,
          role: v.st.role,
          path: v.creation_path,
        })
      }
    }
  })

  it('an entry the export leaves out ends GENESIS_REMOVED at the initial height: not counted, not a child', async () => {
    for (const r of w.restart) {
      for (const id of r.ac.removed.slice(0, 20)) {
        const before = d.view(id, r.height - 1)
        const after = d.view(id, r.height)
        if (!before || !after) continue
        expect({ id, state: after.state, active: after.active, barred: after.barred }).toEqual({
          id,
          state: 'GENESIS_REMOVED',
          active: false,
          barred: after.barred,
        })
        const env = await envAt(fx, r.height)
        const got = expectOk(await getAt(fx, `/v5/accreditation/get/${id}`, r.height)).accreditation
        expect(got.accreditation_state).toBe('GENESIS_REMOVED')
        expectAcLike(fx, env, got, after, null)
        // the entry no longer counts in its schema, its ecosystem and its corporation at that block
        if (before.active) {
          const eco = d.ecoOfSchema(after.st.schema_id)
          for (const h of [r.height - 1, r.height]) {
            const e = (await pages(fx, '/v5/ecosystem/list', 'ecosystems', '', { 'At-Block-Height': String(h) })).find(
              (x) => x.id === eco
            )
            const want = d.ecoCounters(eco, h)
            expect({ h, eco, ...pick(e, Object.keys(want)) }).toEqual({ h, eco, ...want })
          }
        }
      }
    }
  })

  it('the lists of the restart blocks carry the counters of the model for each ecosystem, schema and corporation', async () => {
    for (const h of heights.slice(0, 12)) {
      const hd = { 'At-Block-Height': String(h) }
      for (const e of await pages(fx, '/v5/ecosystem/list', 'ecosystems', '', hd)) {
        const want = d.ecoCounters(e.id, h)
        expect({ h, id: e.id, ...pick(e, Object.keys(want)) }).toEqual({ h, id: e.id, ...want })
      }
      for (const s of await pages(fx, '/v5/credential-schema/list', 'schemas', '', hd)) {
        const want = { ...d.schemaCounters(s.id, h), active_root_accreditation_id: d.activeRoot(s.id, h) }
        expect({ h, id: s.id, ...pick(s, Object.keys(want)) }).toEqual({ h, id: s.id, ...want })
      }
      for (const o of await pages(fx, '/v5/corporation/list', 'corporations', '', hd)) {
        const want = { ...d.corpCounters(o.id, h), pending_validations: d.tasksOf(o.id, h).length }
        expect({ h, id: o.id, ...pick(o, Object.keys(want)) }).toEqual({ h, id: o.id, ...want })
      }
    }
  })

  it('the flags of a seeded entry come from the seeded bars and exclusions: barred and excluded_above equal the model', async () => {
    for (const r of w.restart) {
      const env = await envAt(fx, r.height)
      const bar = d.views(r.height).filter((v) => v.barred || v.excluded_above)
      for (const v of sampleViews(bar, 20)) {
        const a = expectOk(await getAt(fx, `/v5/accreditation/get/${v.id}`, r.height)).accreditation
        expect({ id: v.id, barred: a.barred, excluded_above: a.excluded_above }).toEqual({
          id: v.id,
          barred: v.barred,
          excluded_above: v.excluded_above,
        })
        expectAcLike(fx, env, a, v, null)
      }
    }
  })
})
