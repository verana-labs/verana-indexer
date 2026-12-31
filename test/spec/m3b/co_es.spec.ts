// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The governance framework fields of Corporation and Ecosystem that M3b serves: CO-QRY-1/-2, ES-QRY-1/-2 (gf_data,
// preferred_language, ngf_pending, active_version, acceptance_deadline, accepted_ngf_version, acceptances, versions)
// and the gf vocabulary of CO-QRY-3 and ES-QRY-3 (L1780, L1803, L1892, L1902, L1974-2024, L2053)
import { expectOk, expectProblem } from '../m1b/_http'
import { alive, close, type Fx, getAt, interesting, open, pages, spread } from './_fixture'
import { DATASETS } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(300_000)

const GET_C = (id: string) => `/v5/corporation/get/${id}`
const LIST_C = '/v5/corporation/list'
const GET_E = (id: string) => `/v5/ecosystem/get/${id}`
const LIST_E = '/v5/ecosystem/list'
const MODES = ['NONE', 'ACTIVE_ONLY', 'ALL'] as const

describe.each(DATASETS)('Corporation and Ecosystem gf fields $name', (ds) => {
  const w = worldOf(ds)
  const last = w.stateAt(w.lastHeight)
  const corpIds = Object.keys(last.corps).sort((a, b) => Number(a) - Number(b))
  const ecoIds = Object.keys(last.ecos).sort((a, b) => Number(a) - Number(b))
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'coes')
    await alive(fx, `${GET_C(corpIds[0])}?gf_data=ALL`)
    await alive(fx, `${GET_E(ecoIds[0])}?gf_data=ALL`)
  }, 600_000)
  afterAll(() => close(fx))

  const heights = () => spread(interesting(w), 8)
  const corpGf = (b: any) => ({
    active_version: b.active_version,
    acceptance_deadline: b.acceptance_deadline,
    accepted_ngf_version: b.accepted_ngf_version,
    ngf_pending: b.ngf_pending,
    ngf_in_grace: b.ngf_in_grace,
  })

  describe('CO-QRY-1 Get Corporation', () => {
    it.each(
      heights().map((h) => [h])
    )('block %i: active_version, acceptance_deadline, accepted_ngf_version, ngf_pending, ngf_in_grace equal the model for every corporation', async (h) => {
      for (const id of corpIds) {
        if (!w.corpExists(id, h)) continue
        const body = expectOk(await getAt(fx, `${GET_C(id)}?gf_data=NONE`, h))
        expect(body.block_height).toBe(String(h))
        expect(corpGf(body.corporation)).toEqual(w.corpFields(h, id))
      }
    })

    it('L1803 gf_data NONE omits versions, ACTIVE_ONLY (the default) returns the active version, ALL every version in version order', async () => {
      for (const id of corpIds) {
        const none = expectOk(await getAt(fx, `${GET_C(id)}?gf_data=NONE`)).corporation
        expect(Object.hasOwn(none, 'versions')).toBe(false)
        const dflt = expectOk(await getAt(fx, GET_C(id))).corporation
        const active = expectOk(await getAt(fx, `${GET_C(id)}?gf_data=ACTIVE_ONLY`)).corporation
        expect(dflt.versions).toEqual(w.versionsData(w.lastHeight, { corporation: id }, 'ACTIVE_ONLY'))
        expect(active.versions).toEqual(dflt.versions)
        expect(dflt.versions).toHaveLength(1)
        expect(dflt.versions[0].version).toBe(dflt.active_version)
        expect(dflt.versions[0].in_force).toBe(true)
        const all = expectOk(await getAt(fx, `${GET_C(id)}?gf_data=ALL`)).corporation
        expect(all.versions).toEqual(w.versionsData(w.lastHeight, { corporation: id }, 'ALL'))
        const nums = all.versions.map((v: any) => v.version)
        expect([...nums].sort((a: number, b: number) => a - b)).toEqual(nums)
      }
    })

    it.each(
      heights().map((h) => [h])
    )('block %i: versions of every mode equal the serializer of GF-QRY-1 at that block', async (h) => {
      for (const id of corpIds.slice(0, 25)) {
        if (!w.corpExists(id, h)) continue
        for (const mode of MODES) {
          const c = expectOk(await getAt(fx, `${GET_C(id)}?gf_data=${mode}`, h)).corporation
          expect(c.versions).toEqual(w.versionsData(h, { corporation: id }, mode))
          for (const v of c.versions ?? []) {
            const one = expectOk(await getAt(fx, `/v5/governance-framework/get/${v.id}`, h)).version
            expect(v).toEqual(one)
          }
        }
      }
    })

    it('L1805 preferred_language returns one document per version: this language, else the corporation language, else the earliest', async () => {
      for (const id of corpIds.slice(0, 30)) {
        for (const mode of ['ACTIVE_ONLY', 'ALL'] as const) {
          for (const pref of ['en', 'FR', 'xx']) {
            const c = expectOk(await getAt(fx, `${GET_C(id)}?gf_data=${mode}&preferred_language=${pref}`)).corporation
            expect(c.versions).toEqual(w.versionsData(w.lastHeight, { corporation: id }, mode, pref))
            for (const v of c.versions) expect(v.documents).toHaveLength(1)
          }
        }
      }
    })

    it('preferred_language is accepted with gf_data NONE (no versions, no 400)', async () => {
      const c = expectOk(await getAt(fx, `${GET_C(corpIds[0])}?gf_data=NONE&preferred_language=en`)).corporation
      expect(Object.hasOwn(c, 'versions')).toBe(false)
    })

    it.each(['all', 'none', 'ACTIVE', '1', '', 'ACTIVE_ONLY,ALL'])('400 for gf_data=%j', async (v) => {
      expectOk(await getAt(fx, `${GET_C(corpIds[0])}?gf_data=ALL`))
      expectProblem(await getAt(fx, `${GET_C(corpIds[0])}?gf_data=${v}`), 400)
    })

    it('the corporation fields come from the events: create_corporation, the corporation-subject increase, the network accept', async () => {
      for (const i of w.items.filter((x) => x.entity_type === 'CORPORATION' && x.event?.module === 'gf')) {
        const after = expectOk(await getAt(fx, `${GET_C(i.entity_key)}?gf_data=NONE`, i.height)).corporation
        for (const [k, v] of Object.entries(i.changes)) if (k !== 'modified') expect(after[k]).toEqual(v)
      }
      for (const id of corpIds) {
        const c = w.stateAt(w.lastHeight).corps[id]
        if (c.created_height === w.firstHeight) continue
        const born = expectOk(await getAt(fx, `${GET_C(id)}?gf_data=ALL`, c.created_height)).corporation
        expect([born.active_version, born.acceptance_deadline]).toEqual([1, null])
        expect(born.versions).toHaveLength(1)
        expect(born.versions[0].active_since).toBe(born.versions[0].created)
      }
    })
  })

  describe('CO-QRY-2 List Corporations', () => {
    it('the default gf_data is NONE: no versions; ALL and ACTIVE_ONLY add them to every corporation', async () => {
      const none = await pages(fx.api, LIST_C, 'corporations')
      expect(none.map((c) => c.id).sort((a, b) => Number(a) - Number(b))).toEqual(corpIds)
      for (const c of none) expect(Object.hasOwn(c, 'versions')).toBe(false)
      for (const mode of ['ACTIVE_ONLY', 'ALL'] as const) {
        const rows = await pages(fx.api, LIST_C, 'corporations', `gf_data=${mode}`)
        for (const c of rows) expect(c.versions).toEqual(w.versionsData(w.lastHeight, { corporation: c.id }, mode))
      }
    })

    it('preferred_language is accepted and applies to the listed versions', async () => {
      const rows = await pages(fx.api, LIST_C, 'corporations', 'gf_data=ALL&preferred_language=FR')
      for (const c of rows) expect(c.versions).toEqual(w.versionsData(w.lastHeight, { corporation: c.id }, 'ALL', 'FR'))
    })

    it.each(
      heights().map((h) => [h])
    )('block %i: ngf_pending=true lists the corporations that have not accepted the NGF in force, false the others', async (h) => {
      const existing = corpIds.filter((id) => w.corpExists(id, h))
      const pending = existing.filter((id) => w.corpFields(h, id).ngf_pending)
      const rowsT = await pages(fx.api, LIST_C, 'corporations', 'ngf_pending=true', { 'At-Block-Height': String(h) })
      const rowsF = await pages(fx.api, LIST_C, 'corporations', 'ngf_pending=false', { 'At-Block-Height': String(h) })
      expect(rowsT.map((c) => c.id).sort((a, b) => Number(a) - Number(b))).toEqual(pending)
      expect(rowsF.map((c) => c.id).sort((a, b) => Number(a) - Number(b))).toEqual(
        existing.filter((id) => !pending.includes(id))
      )
      for (const c of rowsT) expect(c.ngf_pending).toBe(true)
      for (const c of rowsF) expect(c.ngf_pending).toBe(false)
      const all = await pages(fx.api, LIST_C, 'corporations', '', { 'At-Block-Height': String(h) })
      for (const c of all) expect(corpGf(c)).toEqual(w.corpFields(h, c.id))
    })

    it.each(['yes', '1', 'TRUE', ''])('400 for ngf_pending=%j', async (v) => {
      expectOk(await getAt(fx, `${LIST_C}?ngf_pending=true`))
      expectProblem(await getAt(fx, `${LIST_C}?ngf_pending=${v}`), 400)
    })
  })

  describe('ES-QRY-1 Get Ecosystem', () => {
    it.each(
      heights().map((h) => [h])
    )('block %i: active_version, acceptance_deadline, acceptances and acceptances_current equal the model for every ecosystem', async (h) => {
      for (const id of ecoIds) {
        const e = w.ecoExists(id, h)
        if (!e) {
          expectProblem(await getAt(fx, `${GET_E(id)}?gf_data=NONE`, h), 404)
          continue
        }
        const got = expectOk(await getAt(fx, `${GET_E(id)}?gf_data=NONE`, h)).ecosystem
        expect([got.active_version, got.acceptance_deadline]).toEqual([e.active_version, e.deadline])
        expect([got.acceptances, got.acceptances_current]).toEqual([
          w.ecoCounts(h, id).acceptances,
          w.ecoCounts(h, id).acceptances_current,
        ])
      }
    })

    it('L1974-1981 acceptances counts the rows of the ecosystem, acceptances_current those at the active version; an increase makes rows stale', async () => {
      for (const i of w.items.filter(
        (x) => x.entity_type === 'ECOSYSTEM' && x.event?.type === 'increase_active_governance_framework_version'
      )) {
        if (i.height - 1 < w.firstHeight) continue
        const before = expectOk(await getAt(fx, `${GET_E(i.entity_key)}?gf_data=NONE`, i.height - 1)).ecosystem
        const after = expectOk(await getAt(fx, `${GET_E(i.entity_key)}?gf_data=NONE`, i.height)).ecosystem
        expect(after.acceptances).toBe(before.acceptances)
        expect(after.acceptances_current).toBeLessThanOrEqual(after.acceptances)
        expect(after.active_version).toBe(i.changes.active_version)
        expect(after.acceptance_deadline).toBe(i.changes.acceptance_deadline)
      }
    })

    it('L2002 gf_data NONE omits versions, ACTIVE_ONLY (the default) returns the active version, ALL every version in version order', async () => {
      for (const id of ecoIds) {
        const none = expectOk(await getAt(fx, `${GET_E(id)}?gf_data=NONE`)).ecosystem
        expect(Object.hasOwn(none, 'versions')).toBe(false)
        const dflt = expectOk(await getAt(fx, GET_E(id))).ecosystem
        expect(dflt.versions).toEqual(w.versionsData(w.lastHeight, { ecosystem: id }, 'ACTIVE_ONLY'))
        expect(dflt.versions).toHaveLength(1)
        const all = expectOk(await getAt(fx, `${GET_E(id)}?gf_data=ALL`)).ecosystem
        expect(all.versions).toEqual(w.versionsData(w.lastHeight, { ecosystem: id }, 'ALL'))
      }
    })

    it.each(
      heights().map((h) => [h])
    )('block %i: versions of every mode, with and without preferred_language, equal the serializer of GF-QRY-1', async (h) => {
      for (const id of ecoIds) {
        if (!w.ecoExists(id, h)) continue
        for (const mode of MODES) {
          for (const pref of [undefined, 'en', 'FR']) {
            const q = `gf_data=${mode}${pref ? `&preferred_language=${pref}` : ''}`
            const got = expectOk(await getAt(fx, `${GET_E(id)}?${q}`, h)).ecosystem
            expect(got.versions).toEqual(w.versionsData(h, { ecosystem: id }, mode, pref))
          }
        }
      }
    })

    it.each(['all', '1', '', 'NONE,ALL'])('400 for gf_data=%j', async (v) => {
      expectOk(await getAt(fx, `${GET_E(ecoIds[0])}?gf_data=ALL`))
      expectProblem(await getAt(fx, `${GET_E(ecoIds[0])}?gf_data=${v}`), 400)
    })
  })

  describe('ES-QRY-2 List Ecosystems', () => {
    it('the default gf_data is NONE; ACTIVE_ONLY and ALL add versions; preferred_language applies', async () => {
      const none = await pages(fx.api, LIST_E, 'ecosystems')
      expect(none.map((e) => e.id).sort((a, b) => Number(a) - Number(b))).toEqual(ecoIds)
      for (const e of none) {
        expect(Object.hasOwn(e, 'versions')).toBe(false)
        expect([e.active_version, e.acceptance_deadline]).toEqual([
          last.ecos[e.id].active_version,
          last.ecos[e.id].deadline,
        ])
        expect([e.acceptances, e.acceptances_current]).toEqual([
          w.ecoCounts(w.lastHeight, e.id).acceptances,
          w.ecoCounts(w.lastHeight, e.id).acceptances_current,
        ])
      }
      for (const mode of ['ACTIVE_ONLY', 'ALL'] as const) {
        for (const pref of [undefined, 'FR']) {
          const rows = await pages(
            fx.api,
            LIST_E,
            'ecosystems',
            `gf_data=${mode}${pref ? `&preferred_language=${pref}` : ''}`
          )
          for (const e of rows)
            expect(e.versions).toEqual(w.versionsData(w.lastHeight, { ecosystem: e.id }, mode, pref))
        }
      }
    })
  })

  describe('CO-QRY-3 and ES-QRY-3 the gf items of the histories', () => {
    const key = (i: any) =>
      `${i.entity_type}/${i.entity_key}@${i.height}:${i.event?.type ?? (i.origin === 'GENESIS' ? 'GENESIS' : '')}`
    const owner = (gfvId: string) => w.stateAt(w.lastHeight).gfv[gfvId]

    it('CO-QRY-3 entity_types of the three gf types: the corporation versions, documents and acceptances, seeded and by event', async () => {
      const kinds = 'GOVERNANCE_FRAMEWORK_VERSION,GOVERNANCE_FRAMEWORK_DOCUMENT,ECOSYSTEM_ACCEPTANCE'
      for (const id of corpIds.slice(0, 25)) {
        const want = w.items
          .filter((i) => {
            if (i.entity_type === 'GOVERNANCE_FRAMEWORK_VERSION') return owner(i.entity_key)?.corporation_id === id
            if (i.entity_type === 'GOVERNANCE_FRAMEWORK_DOCUMENT')
              return owner(w.stateAt(w.lastHeight).gfd[i.entity_key].gfv_id)?.corporation_id === id
            if (i.entity_type === 'ECOSYSTEM_ACCEPTANCE') return i.entity_key.endsWith(`/${id}`)
            return false
          })
          .map(key)
          .sort()
        const got = (await pages(fx.api, `/v5/corporation/history/${id}`, 'activity', `entity_types=${kinds}`))
          .map(key)
          .sort()
        expect({ id, got }).toEqual({ id, got: want })
      }
    })

    it('ES-QRY-3 entity_types GOVERNANCE_FRAMEWORK_VERSION and DOCUMENT: the ecosystem versions and documents, seeded and by event', async () => {
      const kinds = 'GOVERNANCE_FRAMEWORK_VERSION,GOVERNANCE_FRAMEWORK_DOCUMENT'
      for (const id of ecoIds) {
        const want = w.items
          .filter((i) => {
            if (i.entity_type === 'GOVERNANCE_FRAMEWORK_VERSION') return owner(i.entity_key)?.ecosystem_id === id
            if (i.entity_type === 'GOVERNANCE_FRAMEWORK_DOCUMENT')
              return owner(w.stateAt(w.lastHeight).gfd[i.entity_key].gfv_id)?.ecosystem_id === id
            return false
          })
          .map(key)
          .sort()
        const got = (await pages(fx.api, `/v5/ecosystem/history/${id}`, 'activity', `entity_types=${kinds}`))
          .map(key)
          .sort()
        expect({ id, got }).toEqual({ id, got: want })
      }
    })

    it('ES-QRY-3 does not list acceptances: ECOSYSTEM_ACCEPTANCE is not a type of its vocabulary (400)', async () => {
      expectProblem(await getAt(fx, `/v5/ecosystem/history/${ecoIds[0]}?entity_types=ECOSYSTEM_ACCEPTANCE`), 400)
    })

    it('the ECOSYSTEM and CORPORATION items of an increase carry active_version and acceptance_deadline in their changes', async () => {
      for (const i of w.items.filter(
        (x) =>
          x.event?.type === 'increase_active_governance_framework_version' &&
          (x.entity_type === 'ECOSYSTEM' || x.entity_type === 'CORPORATION')
      )) {
        const path = `/v5/${i.entity_type === 'ECOSYSTEM' ? 'ecosystem' : 'corporation'}/history/${i.entity_key}`
        const rows = (await pages(fx.api, path, 'activity', '', { 'At-Block-Height': String(i.height) })).filter(
          (x) => x.height === String(i.height) && x.event?.type === i.event?.type && x.entity_type === i.entity_type
        )
        expect(rows).toHaveLength(1)
        expect(rows[0].changes.active_version).toBe(i.changes.active_version)
        expect(rows[0].changes.acceptance_deadline).toBe(i.changes.acceptance_deadline)
      }
    })
  })
})
