// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// What this version completes of earlier entities: VS roles and has_accreditations, VS-QRY-2 schema_id and ecosystem_id,
// CS root_accreditation_ids, ES participant_corporations and participant_corporation_id (spec L1453, L1581-1583, L1980, L2024, L2381, L2434)

import { loadSchemas, worldsOfFiles } from '../m5b/_fixture'
import { joinsAt } from './_expected'
import { alive, at, close, expectOk, expectProblem, type Fx, getAt, open, pages, probeHeights, shape } from './_fixture'
import { ecosAt, holders, holdersOf, partiesOf } from './_parties'
import { DATASETS, roleRank } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(600_000)

describe.each(DATASETS)('completions $name', (ds) => {
  const w = worldOf(ds)
  let fx: Fx
  const heights = probeHeights(w, 8)

  beforeAll(async () => {
    fx = await open(ds, 'comp')
    await loadSchemas({ api: fx.api, d: worldsOfFiles(ds.name, ds.files).d })
    await alive(fx, '/v5/verifiable-service/list')
  }, 600_000)
  afterAll(() => close(fx))

  const vsList = async (q: string, h?: number): Promise<any[]> =>
    expectOk(await getAt(fx, `/v5/verifiable-service/list?${[q, 'limit=1024'].filter(Boolean).join('&')}`, h))
      .verifiable_services
  const ids = (xs: any[]) => xs.map((x) => x.id).sort((a, b) => Number(a) - Number(b))
  const num = (xs: string[]) => [...new Set(xs)].sort((a, b) => Number(a) - Number(b))

  describe('VS-QRY-1 and VS-QRY-2 roles (L1453)', () => {
    const rolesOf = async (vs: string, h: number) => {
      const out: any[] = []
      for (const r of w.livePtd(h).filter((x) => x.vs === vs)) {
        out.push({
          schema_id: r.schema,
          ecosystem_id: (await joinsAt(fx, h, [r.schema])).eco(r.schema),
          role: r.role,
          accreditation_ids: r.ids.at(h),
        })
      }
      return out.sort((a, b) => Number(a.schema_id) - Number(b.schema_id) || roleRank(a.role) - roleRank(b.role))
    }

    it.each(
      heights.map((h) => [h])
    )('every listed entry at height %i has one role item per live deposit', async (h) => {
      for (const v of await vsList('', h)) {
        expect({ id: v.id, roles: v.roles }).toEqual({ id: v.id, roles: await rolesOf(v.id, h) })
        for (const r of v.roles)
          expect(Object.keys(r).sort()).toEqual(['accreditation_ids', 'ecosystem_id', 'role', 'schema_id'])
      }
    })

    it('the get agrees with the list, and the entry holds exactly the registry fields', async () => {
      for (const v of (await vsList('')).slice(0, 12)) {
        const got = expectOk(await getAt(fx, `/v5/verifiable-service/get/${v.id}`)).verifiable_service
        expect(got.roles).toEqual(v.roles)
        shape('VerifiableService', got, ['fee_allowance'])
      }
    })

    it('an ended or emptied deposit leaves roles; roles are ordered by schema_id then role in enum order', async () => {
      for (const h of heights) {
        for (const v of await vsList('', h)) {
          const keys = v.roles.map((r: any) => [Number(r.schema_id), roleRank(r.role)])
          for (let i = 1; i < keys.length; i++)
            expect(keys[i][0] > keys[i - 1][0] || (keys[i][0] === keys[i - 1][0] && keys[i][1] > keys[i - 1][1])).toBe(
              true
            )
        }
      }
    })
  })

  describe('VS-QRY-2 has_accreditations (L1583)', () => {
    it.each(
      heights.map((h) => [h])
    )('true keeps the entries with a live accreditation at height %i, false the others', async (h) => {
      const withAc = new Set(w.liveAc(h).map((r) => w.stateOf(r, h).vs_id))
      const all = await vsList('', h)
      expect(ids(await vsList('has_accreditations=true', h))).toEqual(ids(all.filter((v) => withAc.has(v.id))))
      expect(ids(await vsList('has_accreditations=false', h))).toEqual(ids(all.filter((v) => !withAc.has(v.id))))
    })

    it('an entry whose only accreditations are due or deleted is false', async () => {
      const last = w.lastHeight
      const live = new Set(w.liveAc(last).map((r) => w.stateOf(r, last).vs_id))
      const gone = [...w.ac.values()].filter((r) => !w.liveAt(r.end, last)).map((r) => w.stateOf(r, last).vs_id)
      const falseIds = new Set(ids(await vsList('has_accreditations=false')))
      for (const vs of gone) if (!live.has(vs)) expect(falseIds.has(vs)).toBe(true)
    })
  })

  describe('VS-QRY-2 schema_id and ecosystem_id (L1581-1582)', () => {
    it.each(
      heights.map((h) => [h])
    )('schema_id keeps the entries with a live deposit or a live accreditation under it, at height %i', async (h) => {
      const e = await ecosAt(fx, h)
      for (const s of e.schemaEco.keys()) {
        const want = num(holders(fx, h, s).map((x) => x.vs))
        expect(ids(await vsList(`schema_id=${s}`, h))).toEqual(want)
      }
    })

    it.each(
      heights.map((h) => [h])
    )('ecosystem_id keeps the entries holding something under a schema of the ecosystem, or the ecosystem entry, at height %i', async (h) => {
      const e = await ecosAt(fx, h)
      for (const [id, row] of e.ecos) {
        const own = holders(fx, h)
          .filter((x) => e.schemaEco.get(x.schema) === id)
          .map((x) => x.vs)
        expect(ids(await vsList(`ecosystem_id=${id}`, h))).toEqual(num([...own, row.vs_id]))
      }
    })

    it('the filters combine with AND, and has_accreditations narrows them', async () => {
      const h = w.lastHeight
      const e = await ecosAt(fx, h)
      for (const s of [...e.schemaEco.keys()].slice(0, 6)) {
        const withAc = new Set(w.liveAc(h).map((r) => w.stateOf(r, h).vs_id))
        const base = num(holders(fx, h, s).map((x) => x.vs))
        expect(ids(await vsList(`schema_id=${s}&has_accreditations=true`, h))).toEqual(
          base.filter((v) => withAc.has(v))
        )
        expect(ids(await vsList(`schema_id=${s}&has_accreditations=false`, h))).toEqual(
          base.filter((v) => !withAc.has(v))
        )
      }
    })

    it('a schema or ecosystem that does not exist selects nothing', async () => {
      expect(await vsList('schema_id=999999')).toEqual([])
      expect(await vsList('ecosystem_id=999999')).toEqual([])
    })

    it.each([
      'schema_id=0',
      'schema_id=abc',
      'schema_id=-1',
      'schema_id=',
      'has_accreditations=maybe',
    ])('400 for %s', async (q) => {
      expectProblem(await getAt(fx, `/v5/verifiable-service/list?${q}`), 400)
    })

    it.each([
      'q=abc',
      'trusted=true',
      'trust_data=summary',
      'trust_data=full&trust_sections=services&trust_service_types=LinkedDomains',
    ])('a trust parameter is served: %s', async (q) => {
      expectOk(await getAt(fx, `/v5/verifiable-service/list?${q}`))
    })

    it.each([
      'trust_sections=services',
      'trust_service_types=LinkedDomains',
    ])('400 for %s without its parent', async (q) => {
      expectProblem(await getAt(fx, `/v5/verifiable-service/list?${q}`), 400)
    })
  })

  describe('CS-QRY-1 and CS-QRY-2 root_accreditation_ids (L2381)', () => {
    it.each(
      heights.map((h) => [h])
    )('every schema at height %i lists its root accreditations in the order they were added', async (h) => {
      for (const s of await pages(fx, '/v5/credential-schema/list', 'schemas', '', at(h))) {
        expect({ id: s.id, r: s.root_accreditation_ids }).toEqual({ id: s.id, r: w.rootsOf(s.id, h) })
      }
    })

    it('the get agrees with the list and holds exactly the registry fields', async () => {
      for (const s of (await pages(fx, '/v5/credential-schema/list', 'schemas')).slice(0, 15)) {
        const got = expectOk(await getAt(fx, `/v5/credential-schema/get/${s.id}`)).schema
        expect(got.root_accreditation_ids).toEqual(w.rootsOf(s.id, w.lastHeight))
        shape('CredentialSchema', got)
        for (const id of got.root_accreditation_ids) expect(id).toMatch(/^[1-9][0-9]*$/)
      }
    })

    it('a root is listed from its creation, stays from D to its sweep, and leaves on revoke or sweep', async () => {
      for (const [s, tl] of w.roots) {
        for (const h of tl.heights.filter((x) => x >= w.firstHeight && x <= w.lastHeight)) {
          const got = expectOk(await getAt(fx, `/v5/credential-schema/get/${s}`, h))
          expect(got.schema.root_accreditation_ids).toEqual(w.rootsOf(s, h))
        }
      }
    })

    it.each([
      'accreditations',
      'accreditations_issuer',
      'participations',
      'tu',
      'ecosystem_slash_events',
    ])('%s of every schema is the value of the model', async (f) => {
      const { d } = worldsOfFiles(ds.name, ds.files)
      const schemas = await pages(fx, '/v5/credential-schema/list', 'schemas')
      expect(schemas.map((x) => x.id).sort()).toEqual([...d.schemas.keys()].sort())
      for (const s of schemas)
        expect({ id: s.id, [f]: s[f] }).toEqual({ id: s.id, [f]: d.schemaCounters(s.id, w.lastHeight)[f] })
    })

    it('active_root_accreditation_id of every schema is the value of the model', async () => {
      const { d } = worldsOfFiles(ds.name, ds.files)
      const schemas = await pages(fx, '/v5/credential-schema/list', 'schemas')
      expect(schemas.map((x) => x.id).sort()).toEqual([...d.schemas.keys()].sort())
      for (const s of schemas)
        expect({ id: s.id, root: s.active_root_accreditation_id }).toEqual({
          id: s.id,
          root: d.activeRoot(s.id, w.lastHeight),
        })
    })
  })

  describe('ES-QRY-1 and ES-QRY-2 participant_corporations and the participant filter (L1980, L2024, L2434)', () => {
    it.each(
      heights.map((h) => [h])
    )('every ecosystem at height %i counts the corporations holding a live accreditation or deposit under its schemas', async (h) => {
      const e = await ecosAt(fx, h)
      for (const [id, row] of e.ecos) {
        expect({ id, n: row.participant_corporations }).toEqual({ id, n: partiesOf(fx, e, id, h).length })
        expect(typeof row.participant_corporations).toBe('number')
      }
    })

    it('the get agrees with the list and holds exactly the registry fields', async () => {
      const e = await ecosAt(fx, w.lastHeight)
      for (const [id, row] of [...e.ecos].slice(0, 12)) {
        const got = expectOk(await getAt(fx, `/v5/ecosystem/get/${id}`)).ecosystem
        expect(got.participant_corporations).toBe(row.participant_corporations)
        shape('Ecosystem', got)
      }
    })

    it.each(
      heights.map((h) => [h])
    )('participant_corporation_id keeps the ecosystems the corporation takes part in at height %i; control alone is no match', async (h) => {
      const e = await ecosAt(fx, h)
      const corps = new Set<string>([...e.ecos.values()].map((r) => r.corporation_id))
      for (const x of holders(fx, h)) corps.add(x.corporation)
      for (const c of [...corps].slice(0, 12)) {
        const want = [...e.ecos.keys()].filter((id) => holdersOf(fx, e, id, h).includes(c))
        const got = expectOk(
          await getAt(fx, `/v5/ecosystem/list?participant_corporation_id=${c}&limit=1024`, h)
        ).ecosystems
        expect(ids(got)).toEqual(want.sort((a, b) => Number(a) - Number(b)))
      }
    })

    it('participant_corporation_id on the schema list keeps the schemas the corporation holds something under', async () => {
      const h = w.lastHeight
      for (const c of new Set(holders(fx, h).map((x) => x.corporation))) {
        const want = num(
          holders(fx, h)
            .filter((x) => x.corporation === c)
            .map((x) => x.schema)
        )
        const got = expectOk(
          await getAt(fx, `/v5/credential-schema/list?participant_corporation_id=${c}&limit=1024`)
        ).schemas
        expect(ids(got)).toEqual(want)
      }
    })

    it.each([
      'participant_corporation_id=0',
      'participant_corporation_id=abc',
      'participant_corporation_id=',
    ])('400 for %s on both lists', async (q) => {
      expectProblem(await getAt(fx, `/v5/ecosystem/list?${q}`), 400)
      expectProblem(await getAt(fx, `/v5/credential-schema/list?${q}`), 400)
    })

    it('a corporation that takes part nowhere selects no ecosystem', async () => {
      expect(expectOk(await getAt(fx, '/v5/ecosystem/list?participant_corporation_id=999999')).ecosystems).toEqual([])
    })
  })

  describe('GF-QRY-4 pending for every kind (L2211-2257)', () => {
    const L = '/v5/governance-framework/acceptances'
    const rows = async (q: string, h?: number): Promise<any[]> =>
      expectOk(await getAt(fx, `${L}?${q}&limit=1024`, h)).acceptances
    const sorted = (xs: any[]) => [...xs].sort((a, b) => Number(a.id) - Number(b.id))

    it.each(
      heights.map((h) => [h])
    )('ECOSYSTEM: the parties other than the controller whose accepted version is not the one in force, at height %i', async (h) => {
      const e = await ecosAt(fx, h)
      for (const [id, eco] of e.ecos) {
        const parties = partiesOf(fx, e, id, h).filter((c) => c !== eco.corporation_id)
        const accepted = new Map<string, any>(
          (await rows(`kind=ECOSYSTEM&ecosystem_id=${id}`, h)).map((r) => [r.corporation_id, r])
        )
        const want = parties.filter((c) => {
          const r = accepted.get(c)
          return !(r && r.version !== null && r.version === r.version_in_force)
        })
        const got = await rows(`kind=ECOSYSTEM&ecosystem_id=${id}&pending=true`, h)
        expect(got.map((r) => r.id)).toEqual(
          sorted(got)
            .map((r) => r.id)
            .reverse()
        )
        expect(sorted(got).map((r) => r.id)).toEqual(want)
        for (const r of got) {
          shape('Acceptance', r)
          expect([r.kind, r.ecosystem_id, r.corporation_id, r.delegate, r.current]).toEqual([
            'ECOSYSTEM',
            id,
            r.id,
            null,
            false,
          ])
          expect(typeof r.in_grace).toBe('boolean')
          const a = accepted.get(r.id)
          expect(r.version).toBe(a ? a.version : null)
          if (!a) expect(r.accepted).toBeNull()
          expect(r.version_in_force).toBe(a ? a.version_in_force : r.version_in_force)
          expect([r.height, r.tx_hash, r.activity_id]).toEqual([null, null, null])
        }
      }
    })

    it.each(
      heights.map((h) => [h])
    )('NETWORK: the corporations that have not accepted the network version in force, at height %i', async (h) => {
      const corps = await pages(fx, '/v5/corporation/list', 'corporations', 'ngf_pending=true', at(h))
      const got = await rows('kind=NETWORK&pending=true', h)
      expect(sorted(got).map((r) => r.id)).toEqual(
        corps.map((c: any) => c.id).sort((a: string, b: string) => Number(a) - Number(b))
      )
      for (const r of got) {
        shape('Acceptance', r)
        expect([r.kind, r.corporation_id, r.ecosystem_id, r.delegate, r.current]).toEqual([
          'NETWORK',
          r.id,
          null,
          null,
          false,
        ])
      }
    })

    it('pending=false is the current state for ECOSYSTEM and NETWORK, as it is for CORPORATION', async () => {
      const e = await ecosAt(fx, w.lastHeight)
      for (const id of [...e.ecos.keys()].slice(0, 5))
        expect(await rows(`kind=ECOSYSTEM&ecosystem_id=${id}&pending=false`)).toEqual(
          await rows(`kind=ECOSYSTEM&ecosystem_id=${id}`)
        )
      expect(await rows('kind=NETWORK&pending=false')).toEqual(await rows('kind=NETWORK'))
    })

    it('a corporation holds a row only while it is a party: the parties with an acceptance of the version in force are excluded', async () => {
      const e = await ecosAt(fx, w.lastHeight)
      for (const id of [...e.ecos.keys()].slice(0, 8)) {
        const cur = await rows(`kind=ECOSYSTEM&ecosystem_id=${id}`)
        const pend = new Set((await rows(`kind=ECOSYSTEM&ecosystem_id=${id}&pending=true`)).map((r) => r.id))
        for (const r of cur.filter((x) => x.version !== null && x.version === x.version_in_force))
          expect(pend.has(r.corporation_id)).toBe(false)
      }
    })

    it.each([
      'kind=ECOSYSTEM&pending=true',
      'kind=ECOSYSTEM&corporation_id=1&pending=true',
      'kind=ECOSYSTEM&ecosystem_id=1&pending=true&history=true',
      'kind=ECOSYSTEM&ecosystem_id=1&pending=true&version=1',
      'kind=NETWORK&pending=true&history=true',
      'kind=NETWORK&pending=true&version=1',
      'kind=NETWORK&pending=maybe',
      'kind=ECOSYSTEM&ecosystem_id=1&pending=maybe',
    ])('400 for %s', async (q) => {
      expectProblem(await getAt(fx, `${L}?${q}`), 400)
    })

    it('the parameter pending is no longer refused as not available', async () => {
      const res = await getAt(fx, `${L}?kind=NETWORK&pending=true`)
      expect(res.status).toBe(200)
    })
  })
})
