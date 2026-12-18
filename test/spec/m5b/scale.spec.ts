// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of genesis files and responses
// The scale target of M5b: one corporation with 10,000 accreditation entries, excluded by one block and lifted by the
// next, through the applier. The recording is built here from the m5a2 recording: its second-segment genesis gets the
// entries (and the participation deposits that bar them), and two real exclusion blocks are renumbered behind it.
// Flags and counters are checked after each block; the timings are written to the log and never asserted.
import { mkdtempSync, rmSync } from 'node:fs'
import os from 'node:os'
import path from 'node:path'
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
import { type Built, build, HOLDERS, SOURCE, TARGET } from './_scale'

jest.setTimeout(3_600_000)

const sh = (n: number): string => (Math.round(n) / 1000).toFixed(1)

const maybe = SOURCE ? describe : describe.skip

maybe('scale: 10,000 entries under one corporation, excluded and lifted', () => {
  let dir = ''
  let built: Built
  let fx: Fx
  const log: Record<string, number> = {}

  beforeAll(async () => {
    dir = mkdtempSync(path.join(os.tmpdir(), 'idx5-scale-'))
    let t = Date.now()
    built = build(dir)
    log.build_ms = Date.now() - t
    t = Date.now()
    worldsOfFiles('scale', [built.file])
    log.model_ms = Date.now() - t
    t = Date.now()
    fx = await openFiles('scale', [built.file], 'scale', 'scale')
    log.apply_ms = Date.now() - t
    await alive(fx, '/v5/accreditation/list?limit=1')
  }, 3_600_000)

  afterAll(async () => {
    process.stdout.write(
      `scale timings (s): ${JSON.stringify(Object.fromEntries(Object.entries(log).map(([k, v]) => [k, sh(v)])))}\n`
    )
    await close(fx)
    if (dir) rmSync(dir, { recursive: true, force: true })
  })

  const time = async <T>(name: string, f: () => Promise<T>): Promise<T> => {
    const t = Date.now()
    try {
      return await f()
    } finally {
      log[name] = Date.now() - t
    }
  }

  it('the genesis holds at least the target number of entries under the corporation', () => {
    const { d } = worldsOfFiles('scale', [built.file])
    const mine = d.views(built.heights[0]).filter((v) => v.corp === built.corp && !v.deleted)
    expect(mine.length).toBeGreaterThanOrEqual(TARGET)
    expect(built.entries).toBeGreaterThanOrEqual(TARGET)
  })

  describe.each([
    ['after the genesis block', 0],
    ['after the block that excludes the corporation', 1],
    ['after the block that lifts it', 2],
  ] as const)('%s', (_, i) => {
    const flagKeys = ['accreditation_state', 'renewal_pending', 'active', 'recognized', 'excluded_above', 'barred']

    it('every entry of the corporation carries the flags of the model, in pages of the list', async () => {
      const h = built.heights[i]
      const { d } = worldsOfFiles('scale', [built.file])
      const want = new Map(d.views(h).map((v) => [v.id, v]))
      const got = await time(`list_corp_h${i}_ms`, () =>
        pages(fx, '/v5/accreditation/list', 'accreditations', `corporation_id=${built.corp}`, {
          'At-Block-Height': String(h),
        })
      )
      expect(got.length).toBe([...want.values()].filter((v) => v.corp === built.corp && !v.deleted).length)
      for (const a of got) {
        const v = want.get(a.id)
        expect(v).toBeDefined()
        expect({ id: a.id, ...pick(a, flagKeys) }).toEqual({
          id: a.id,
          accreditation_state: v?.state,
          renewal_pending: v?.renewal_pending,
          active: v?.active,
          recognized: v?.recognized,
          excluded_above: v?.excluded_above,
          barred: v?.barred,
        })
      }
    })

    it('barred=true keeps exactly the barred entries, and the entries below them carry excluded_above', async () => {
      const h = built.heights[i]
      const { d } = worldsOfFiles('scale', [built.file])
      const views = d.views(h)
      const barred = await time(`barred_h${i}_ms`, () =>
        pages(fx, '/v5/accreditation/list', 'accreditations', `barred=true&corporation_id=${built.corp}`, {
          'At-Block-Height': String(h),
        })
      )
      expect(barred.map((a) => a.id)).toEqual(
        views
          .filter((v) => v.corp === built.corp && v.barred && !v.deleted)
          .map((v) => v.id)
          .sort((a, b) => Number(b) - Number(a))
      )
      if (i === 1) expect(barred.length).toBeGreaterThanOrEqual(TARGET)
      else expect(barred.length).toBeLessThan(TARGET)
      const below = await pages(
        fx,
        '/v5/accreditation/list',
        'accreditations',
        `validator_corporation_id=${built.corp}`,
        {
          'At-Block-Height': String(h),
        }
      )
      expect(below.length).toBeGreaterThanOrEqual(HOLDERS)
      for (const a of below) {
        const v = views.find((x) => x.id === a.id)
        expect({ id: a.id, ex: a.excluded_above }).toEqual({ id: a.id, ex: v?.excluded_above })
        if (a.role === 'HOLDER' && a.corporation_id === built.holderCorp)
          expect({ id: a.id, ex: a.excluded_above }).toEqual({ id: a.id, ex: i === 1 })
      }
    })

    it('the counters of the ecosystems, schemas and corporations follow the flags: a barred entry counts, a lifted one counts again', async () => {
      const h = built.heights[i]
      const { d } = worldsOfFiles('scale', [built.file])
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
    })

    it('a sample of entries of the corporation, its roots and the holders below carry the full M5b fields of the model', async () => {
      const h = built.heights[i]
      const { d } = worldsOfFiles('scale', [built.file])
      const env = await envAt(fx, h)
      const views = d.views(h)
      const sample = [
        ...sampleViews(
          views.filter((v) => v.corp === built.corp),
          20
        ),
        ...sampleViews(
          views.filter((v) => v.corp === built.holderCorp),
          12
        ),
        ...sampleViews(
          views.filter((v) => v.st.role === 'ECOSYSTEM'),
          8
        ),
      ]
      await time(`get_sample_h${i}_ms`, async () => {
        for (const v of sample) {
          const a = expectOk(await getAt(fx, `/v5/accreditation/get/${v.id}`, h)).accreditation
          expectAcLike(fx, env, a, v, null)
        }
      })
    })
  })

  it('the block that excludes the corporation flips the flags and nothing else: children and tu are those of the genesis', async () => {
    const { d } = worldsOfFiles('scale', [built.file])
    const ids = sampleViews(
      d.views(built.heights[0]).filter((v) => v.corp === built.corp),
      16
    ).map((v) => v.id)
    const roots = d
      .views(built.heights[0])
      .filter((v) => v.st.role === 'ECOSYSTEM')
      .map((v) => v.id)
    const read = async (h: number, id: string) =>
      pick(expectOk(await getAt(fx, `/v5/accreditation/get/${id}`, h)).accreditation, [
        'tu',
        'children',
        'children_issuer',
        'children_issuer_grantor',
        'children_verifier',
        'children_verifier_grantor',
        'children_holder',
        'ecosystem_slash_events',
      ])
    for (const id of [...ids, ...roots.slice(0, 6)]) {
      const a = await read(built.heights[0], id)
      expect({ id, h: 'excluded', ...(await read(built.heights[1], id)) }).toEqual({ id, h: 'excluded', ...a })
      expect({ id, h: 'lifted', ...(await read(built.heights[2], id)) }).toEqual({ id, h: 'lifted', ...a })
    }
  })

  it('the lift restores every flag of the genesis block', async () => {
    const { d } = worldsOfFiles('scale', [built.file])
    const [h0, , h2] = built.heights
    const before = d.views(h0).filter((v) => v.corp === built.corp)
    const after = new Map(d.views(h2).map((v) => [v.id, v]))
    for (const v of sampleViews(before, 30)) {
      const w = after.get(v.id)
      expect({ id: v.id, barred: w?.barred, ex: w?.excluded_above, active: w?.active }).toEqual({
        id: v.id,
        barred: v.barred,
        ex: v.excluded_above,
        active: v.active,
      })
    }
    const q = `barred=true&corporation_id=${built.corp}`
    const now = await pages(fx, '/v5/accreditation/list', 'accreditations', q, { 'At-Block-Height': String(h2) })
    const then = await pages(fx, '/v5/accreditation/list', 'accreditations', q, { 'At-Block-Height': String(h0) })
    expect(now.map((a) => a.id)).toEqual(then.map((a) => a.id))
  })
})
