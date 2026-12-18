import path from 'node:path'
import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
import { loadRoutes } from '../../src/api/framework/registry'
import { createApiServer } from '../../src/api/server'
import { loadRegistry } from '../../src/core/registry'
import { type ApiFixture, openApiFixture, testConfig } from '../db/api/harness'
import { M2_DIR, M5A1_DIR, M5A2_DIR, M6_DIR } from '../helper/recordings'
import { expectRegistryShape } from '../helper/registry_shape'

jest.setTimeout(600000)

// biome-ignore lint/suspicious/noExplicitAny: tests read the bodies freely
type Json = any

const SNAPSHOT = '/v5/indexer/snapshot'
const PAGE = 'limit=1024'
const ARRAYS = ['verifiable_services', 'corporations', 'ecosystems', 'credential_schemas', 'accreditations'] as const
const SUMMARY_KEYS = [
  'vs_id',
  'schema_id',
  'role',
  'corporation_id',
  'ecosystem_id',
  'tu',
  'fiat_cost',
  'fiat_value',
  'unrepaid_slash',
  'unrepaid_fiat',
  'slash_count',
  'excluded',
  'barred',
  'accreditation_ids',
  'deleted',
  'deleted_at',
  'deleted_height',
  'swept_height',
  'end_reason',
  'deleted_tx_hash',
]

let fx: ApiFixture
let proxied: { base: string; close: () => Promise<void> }
let heights: number[]
let entries: string[]
const nodeCalls: { route: string; height: number }[] = []
let nodeAnswer: (route: string) => unknown = () => null

const call = async (base: string, p: string, height?: number): Promise<{ status: number; json: Json }> => {
  const res = await fetch(`${base}${p}`, height === undefined ? {} : { headers: { 'at-block-height': String(height) } })
  return { status: res.status, json: await res.json() }
}
const get = (p: string, height?: number) => call(fx.base, p, height)
const ok = async (p: string, height?: number): Promise<Json> => {
  const r = await get(p, height)
  expect([p, height, r.status]).toEqual([p, height, 200])
  return r.json
}
const ascending = (xs: string[]): string[] => [...new Set(xs)].sort((a, b) => Number(BigInt(a) - BigInt(b)))
const asId = (x: Json): string => String(x.id)

// The links of an entry at a block, read through the list methods
async function reference(vs: string, height: number, includeDeleted: boolean): Promise<Json> {
  const deleted = includeDeleted ? '&include_deleted=true' : ''
  const service = (await ok(`/v5/verifiable-service/get/${vs}`, height)).verifiable_service
  const ecosystems = (await ok(`/v5/ecosystem/list?vs_id=${vs}&${PAGE}`, height)).ecosystems
  const own = (await ok(`/v5/accreditation/list?vs_id=${vs}&include_deleted=true&${PAGE}`, height)).accreditations
  const hops = (
    await Promise.all(
      own.map(
        async (a: Json) =>
          (
            await ok(`/v5/accreditation/list?validator_accreditation_id=${a.id}&include_deleted=true&${PAGE}`, height)
          ).accreditations
      )
    )
  ).flat()
  const accreditations = [...own, ...hops].filter((a: Json) => includeDeleted || a.deleted === false)
  const schemas = (
    await Promise.all(
      ecosystems.map(
        async (e: Json) => (await ok(`/v5/credential-schema/list?ecosystem_id=${e.id}&${PAGE}`, height)).schemas
      )
    )
  ).flat()
  const participations = (await ok(`/v5/trust-deposit/participations?vs_id=${vs}${deleted}&${PAGE}`, height))
    .participation_trust_deposits
  return {
    service,
    corporation: service.corporation_id,
    ecosystems: ascending(ecosystems.map(asId)),
    schemas: ascending(schemas.map(asId)),
    accreditations: ascending(accreditations.map(asId)),
    participations,
  }
}

const summaryOf = (p: Json): string => JSON.stringify(SUMMARY_KEYS.map((k) => p[k]))

// m6 links every array, m2 rotates identifiers, m5a1 deletes accreditations and participations, m5a2 holds several roles
// on one entry and schema
const SETS: [string, string, 'links' | 'rotations' | 'deleted' | 'roles'][] = [
  ['m6', M6_DIR, 'links'],
  ['m2', M2_DIR, 'rotations'],
  ['m5a1', M5A1_DIR, 'deleted'],
  ['m5a2', M5A2_DIR, 'roles'],
]

describe.each(SETS)('Get Indexer Snapshot over the %s recording', (_name, dir, feature) => {
  const linksAll = feature !== 'rotations'
  beforeAll(async () => {
    const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))
    fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
    const proxy = {
      client: {
        earliestProxyHeight: async () => 1,
        get: async (route: string, height: number) => {
          nodeCalls.push({ route, height })
          return nodeAnswer(route)
        },
      },
      node: { nodeInfo: async () => null, nodeLatestHeight: async () => null },
    }
    const api = createApiServer({ db: fx.t.db, routes: await loadRoutes(), proxy, config: testConfig() })
    proxied = { base: `http://127.0.0.1:${await api.listen(0, '127.0.0.1')}`, close: () => api.close() }
    const rows = (await fx.t.db('blocks').orderBy('height').select('height')) as { height: string }[]
    const all = rows.map((r) => Number(r.height))
    heights = [...new Set([all[all.length - 1], all[Math.floor(all.length / 2)], all[Math.floor(all.length / 5)]])]
    entries = (await ok(`/v5/verifiable-service/list?${PAGE}`)).verifiable_services.map(asId)
  })

  afterAll(async () => {
    await proxied?.close()
    await fx?.close()
  })

  test('the arrays and the embedded objects are the links and the Get objects at the block', async () => {
    expect(entries.length).toBeGreaterThan(5)
    let absent = 0
    let linked = {
      ecosystems: 0,
      schemas: 0,
      accreditations: 0,
      participations: 0,
      deleted: 0,
      deletedAccreditations: 0,
    }
    for (const height of heights) {
      for (const vs of entries) {
        const exists = (await get(`/v5/verifiable-service/get/${vs}`, height)).status === 200
        if (!exists) {
          expect((await get(`${SNAPSHOT}?vs_id=${vs}`, height)).status).toBe(404)
          absent++
          continue
        }
        for (const includeDeleted of [false, true]) {
          const want = await reference(vs, height, includeDeleted)
          const body = await ok(`${SNAPSHOT}?vs_id=${vs}${includeDeleted ? '&include_deleted=true' : ''}`, height)
          expectRegistryShape('IndexerSnapshot', body, { milestone: 'M7', closed: true })
          expect(body.block_height).toBe(String(height))
          expect(body.vid).toBeNull()
          expect(body.matches).toEqual([])
          expect(body.vs_ids).toEqual([vs])
          expect(body.verifiable_services).toEqual([want.service])
          expect(body.corporations.map(asId)).toEqual([want.corporation])
          expect(body.ecosystems.map(asId)).toEqual(want.ecosystems)
          expect(body.credential_schemas.map(asId)).toEqual(want.schemas)
          expect(body.accreditations.map(asId)).toEqual(want.accreditations)
          expect(body.participations.map(summaryOf).sort()).toEqual(want.participations.map(summaryOf).sort())
          for (const p of body.participations) expect(Object.keys(p).sort()).toEqual([...SUMMARY_KEYS].sort())
          expect(body.count).toEqual({
            verifiable_services: 1,
            corporations: 1,
            ecosystems: want.ecosystems.length,
            credential_schemas: want.schemas.length,
            accreditations: want.accreditations.length,
            participations: want.participations.length,
          })
          // the embedded objects are what the Get methods return, with their default framework data
          const objects: Record<string, string> = {
            corporations: `/v5/corporation/get/${want.corporation}`,
          }
          for (const c of body.corporations) {
            expect(c).toEqual((await ok(objects.corporations, height)).corporation)
          }
          for (const e of body.ecosystems) expect(e).toEqual((await ok(`/v5/ecosystem/get/${e.id}`, height)).ecosystem)
          for (const s of body.credential_schemas)
            expect(s).toEqual((await ok(`/v5/credential-schema/get/${s.id}`, height)).schema)
          for (const a of body.accreditations)
            expect(a).toEqual((await ok(`/v5/accreditation/get/${a.id}`, height)).accreditation)
          for (const field of ARRAYS)
            for (const x of body[field]) {
              expect(x).not.toHaveProperty('trust_data')
              expect(x).not.toHaveProperty('resolved_names')
            }
          for (const p of body.participations) if (!includeDeleted) expect(p.deleted).toBe(false)
          linked = {
            ecosystems: linked.ecosystems + want.ecosystems.length,
            schemas: linked.schemas + want.schemas.length,
            accreditations: linked.accreditations + want.accreditations.length,
            participations: linked.participations + want.participations.length,
            deleted: linked.deleted + body.participations.filter((p: Json) => p.deleted).length,
            deletedAccreditations:
              linked.deletedAccreditations + body.accreditations.filter((a: Json) => a.deleted).length,
          }
        }
      }
    }
    // an entry before its creation is 404, and the recording exercises every array
    expect(absent).toBeGreaterThan(0)
    if (feature === 'deleted') {
      expect(linked.deleted).toBeGreaterThan(0)
      expect(linked.deletedAccreditations).toBeGreaterThan(0)
    }
    if (linksAll) {
      expect(linked.ecosystems).toBeGreaterThan(0)
      expect(linked.schemas).toBeGreaterThan(0)
      expect(linked.accreditations).toBeGreaterThan(0)
      expect(linked.participations).toBeGreaterThan(0)
    }
  })

  test('the arrays are in ascending id order and the participations by entry, schema and role number', async () => {
    const roles = ['ISSUER', 'VERIFIER', 'ISSUER_GRANTOR', 'VERIFIER_GRANTOR', 'ECOSYSTEM', 'HOLDER']
    let seen = 0
    let shared = 0
    for (const vs of entries) {
      const body = await ok(`${SNAPSHOT}?vs_id=${vs}&include_deleted=true`)
      for (const field of ARRAYS) {
        const ids = body[field].map(asId)
        expect(ids).toEqual(ascending(ids))
      }
      const keys = body.participations.map((p: Json) => [Number(p.vs_id), Number(p.schema_id), roles.indexOf(p.role)])
      const sorted = [...keys].sort((a, b) => a[0] - b[0] || a[1] - b[1] || a[2] - b[2])
      expect(keys).toEqual(sorted)
      seen += keys.length
      shared += keys.filter(
        (k: number[], i: number) => i > 0 && k[0] === keys[i - 1][0] && k[1] === keys[i - 1][1]
      ).length
    }
    if (linksAll) expect(seen).toBeGreaterThan(0)
    if (feature === 'roles') expect(shared).toBeGreaterThan(0)
  })

  test('the participations of one entry and schema come in role number order, not in text order', async () => {
    if (feature !== 'roles') return
    const roles = ['ISSUER', 'VERIFIER', 'ISSUER_GRANTOR', 'VERIFIER_GRANTOR', 'ECOSYSTEM', 'HOLDER']
    const table = 'participation_trust_deposit_v'
    const base = await fx.t.db(table).where({ deleted: false }).whereNull('valid_to').first()
    expect(base).toBeDefined()
    const top = Number((await fx.t.db(table).max('entry_id as m').first())?.m)
    const added = roles.map((role, i) => ({ ...base, entry_id: top + 1 + i, role, accreditation_ids: [] }))
    await fx.t.db(table).insert(added)
    try {
      const body = await ok(`${SNAPSHOT}?vs_id=${base.vs_id}`)
      const ours = body.participations
        .filter((p: Json) => String(p.schema_id) === String(base.schema_id))
        .map((p: Json) => roles.indexOf(p.role))
      expect(ours.length).toBeGreaterThanOrEqual(roles.length)
      for (let r = 0; r < roles.length; r++) expect(ours).toContain(r)
      expect(ours).toEqual([...ours].sort((a: number, b: number) => a - b))
    } finally {
      await fx.t
        .db(table)
        .whereIn(
          'entry_id',
          added.map((a) => a.entry_id)
        )
        .delete()
    }
  })

  test('a vid snapshot lists the CURRENT and FORMER matches and snapshots each entry they name', async () => {
    const vids = new Set<string>()
    for (const vs of entries) {
      const v = (await ok(`/v5/verifiable-service/get/${vs}`)).verifiable_service
      vids.add(v.vid)
      for (const f of v.former_vids) vids.add(f.vid)
    }
    let former = 0
    for (const vid of vids) {
      for (const height of heights) {
        const r = await get(`/v5/verifiable-service/get?vid=${encodeURIComponent(vid)}`, height)
        const snap = await get(`${SNAPSHOT}?vid=${encodeURIComponent(vid)}`, height)
        if (r.status === 404) {
          expect([vid, height, snap.status]).toEqual([vid, height, 404])
          continue
        }
        expect(snap.status).toBe(200)
        const current = r.json.verifiable_service ? [r.json.verifiable_service.id] : []
        const formerIds = r.json.former_holders.map((m: Json) => m.vs_id)
        former += formerIds.length
        expect(snap.json.vid).toBe(vid)
        expect(snap.json.matches.filter((m: Json) => m.match === 'CURRENT').map((m: Json) => m.vs_id)).toEqual(current)
        expect(
          snap.json.matches
            .filter((m: Json) => m.match === 'FORMER')
            .map((m: Json) => m.vs_id)
            .sort()
        ).toEqual([...formerIds].sort())
        expect(snap.json.matches.filter((m: Json) => m.match === 'FORMER')).toEqual(
          expect.arrayContaining(r.json.former_holders)
        )
        for (const m of snap.json.matches) expectRegistryShape('VidMatch', m, { milestone: 'M7', closed: true })
        expect(snap.json.vs_ids).toEqual(ascending([...current, ...formerIds]))
        expect(snap.json.verifiable_services.map(asId)).toEqual(snap.json.vs_ids)
      }
    }
    expect(vids.size).toBeGreaterThan(0)
    if (feature === 'rotations') expect(former).toBeGreaterThan(0)
  })

  test('404 for an absent entry and an unmatched identifier', async () => {
    expect((await get(`${SNAPSHOT}?vs_id=999999999`)).status).toBe(404)
    expect((await get(`${SNAPSHOT}?vs_id=18446744073709551615`)).status).toBe(404)
    expect((await get(`${SNAPSHOT}?vid=${encodeURIComponent('did:example:never-held')}`)).status).toBe(404)
  })

  test('400 unless exactly one of vs_id and vid is given, or a parameter is malformed or unknown', async () => {
    const vs = entries[0]
    const bad = [
      '',
      'include_deleted=true',
      `vs_id=${vs}&vid=did%3Aexample%3Ax`,
      'vs_id=x',
      'vs_id=01',
      'vs_id=-1',
      'vs_id=0',
      'vs_id=18446744073709551616',
      `vs_id=${vs}&include_deleted=maybe`,
      `vs_id=${vs}&include_deleted=1`,
      `vs_id=${vs}&limit=1`,
      `vs_id=${vs}&sort=-id`,
      `vs_id=${vs}&min_id=1`,
      `vs_id=${vs}&cursor=abc`,
      `vs_id=${vs}&foo=1`,
      `vs_id=${vs}&vs_id=${vs}`,
      `vs_id=${vs}&trusted=true`,
      `vs_id=${vs}&trust_data=summary`,
      'vid=',
    ]
    for (const q of bad) {
      const r = await get(`${SNAPSHOT}?${q}`)
      expect([q, r.status]).toEqual([q, 400])
    }
    for (const h of ['0', '99999999', 'x']) {
      const r = await call(fx.base, `${SNAPSHOT}?vs_id=${vs}`, h as unknown as number)
      expect([h, r.status]).toEqual([h, 400])
    }
  })

  test('include_deleted false is the default', async () => {
    for (const vs of entries.slice(0, 6)) {
      expect(await ok(`${SNAPSHOT}?vs_id=${vs}`)).toEqual(await ok(`${SNAPSHOT}?vs_id=${vs}&include_deleted=false`))
    }
  })

  test('the budget of each embedded entry is the node answer at the response block, null on failure', async () => {
    const withTypes = (
      await Promise.all(entries.map(async (v) => (await ok(`/v5/verifiable-service/get/${v}`)).verifiable_service))
    ).find((v: Json) => v.msg_types.length > 0)
    if (feature === 'deleted' || feature === 'roles') return
    expect(withTypes).toBeDefined()
    const budget = { period_start: '2026-12-15T00:00:00Z', spent: [{ denom: 'uvna', amount: '3' }] }
    nodeCalls.length = 0
    nodeAnswer = () => ({ budget })
    const tip = Math.max(...heights)
    const snap = await call(proxied.base, `${SNAPSHOT}?vs_id=${withTypes.id}`, tip)
    expect(snap.status).toBe(200)
    expect(snap.json.verifiable_services[0].budget).toEqual(budget)
    expect(nodeCalls.filter((c) => c.route.startsWith('/vs/'))).toEqual([
      { route: `/vs/v1/get?id=${withTypes.id}`, height: tip },
    ])
    nodeAnswer = () => null
    const failed = await call(proxied.base, `${SNAPSHOT}?vs_id=${withTypes.id}`, tip)
    expect(failed.status).toBe(200)
    expect(failed.json.verifiable_services[0].budget).toBeNull()
  })
})
