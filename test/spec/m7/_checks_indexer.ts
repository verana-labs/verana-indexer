// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// INDEXER-QRY-4 Get Indexer Snapshot, as a suite over one dataset
import { expect, it } from '@jest/globals'
import { expectRegistryShape } from '../../helper/registry_shape'
import { readVsOracle, type VsOracle } from '../../helper/vs_oracle'
import {
  at,
  enc,
  expectOk,
  expectProblem,
  type Fx,
  get,
  getAt,
  interestingHeights,
  pick,
  RE,
  shape,
  spread,
} from './_fixture'
import { type Links, linksAt } from './_links'
import { renderNs } from './_recording'

const asStr = (xs: number[]): string[] => xs.map(String)

// The DID lookup of the reference: one match per identifier history row that matches at the block
export function lookup(vo: VsOracle, vid: string, height: number): any[] {
  const time = vo.blockTimes.get(height) as bigint
  const out: any[] = []
  for (const r of vo.rows) {
    if (r.vid !== vid || r.acquiredHeight > height) continue
    const open = r.replacedHeight === null || r.replacedHeight > height
    if (!open && !(r.replacedHeight !== null && r.transitionUntil !== null && time < r.transitionUntil)) continue
    const current = vo.rows.find(
      (x) => x.vsId === r.vsId && x.acquiredHeight <= height && (x.replacedHeight === null || x.replacedHeight > height)
    )
    out.push({
      vs_id: String(r.vsId),
      corporation_id: String(vo.entries.get(r.vsId)?.corporationId),
      vid,
      current_vid: current?.vid ?? null,
      match: open ? 'CURRENT' : 'FORMER',
      acquired_height: String(r.acquiredHeight),
      replaced_height: r.replacedHeight === null ? null : String(r.replacedHeight),
    })
  }
  return out
}

const matchKey = (m: any): string => `${m.vs_id}/${m.acquired_height}/${m.match}`

// The object a Get method returns for the same entity at the same block
async function getObject(fx: Fx, path: string, key: string, height: number): Promise<any> {
  return expectOk(await getAt(fx, path, height))[key]
}

const GETTERS = {
  verifiable_services: (id: string) => ({ path: `/v5/verifiable-service/get/${id}`, key: 'verifiable_service' }),
  corporations: (id: string) => ({ path: `/v5/corporation/get/${id}`, key: 'corporation' }),
  ecosystems: (id: string) => ({ path: `/v5/ecosystem/get/${id}`, key: 'ecosystem' }),
  credential_schemas: (id: string) => ({ path: `/v5/credential-schema/get/${id}`, key: 'schema' }),
  accreditations: (id: string) => ({ path: `/v5/accreditation/get/${id}`, key: 'accreditation' }),
} as const

const PARTICIPATION_KEYS = [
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

// Checks every array of a snapshot against the links and the Get methods; `deep` limits the Get calls
export async function expectSnapshot(
  fx: Fx,
  body: any,
  links: Links,
  height: number,
  includeDeleted: boolean,
  deep = 12
): Promise<void> {
  expect(body.block_height).toBe(String(height))
  expect(body.vs_ids).toEqual(asStr(links.vsIds))
  const ids = {
    verifiable_services: asStr(links.vsIds),
    corporations: asStr(links.corporations),
    ecosystems: asStr(links.ecosystems),
    credential_schemas: asStr(links.schemas),
    accreditations: asStr(links.accreditations),
  }
  for (const [field, want] of Object.entries(ids)) {
    expect(body[field].map((x: any) => x.id)).toEqual(want)
    const getter = GETTERS[field as keyof typeof GETTERS]
    for (const id of spread(want, deep)) {
      const { path, key } = getter(id)
      const expected = await getObject(fx, path, key, height)
      expect(body[field].find((x: any) => x.id === id)).toEqual(expected)
    }
    for (const x of body[field]) {
      expect(x).not.toHaveProperty('trust_data')
      expect(x).not.toHaveProperty('resolved_names')
    }
  }
  expect(body.participations.length).toBe(links.participations.length)
  body.participations.forEach((p: any, i: number) => {
    const want = links.participations[i]
    expect([p.vs_id, p.schema_id, p.role]).toEqual([String(want.vs), String(want.schema), want.role])
    expect(p.deleted).toBe(want.deleted !== null && want.deleted <= height)
    expect(Object.keys(p).sort()).toEqual([...PARTICIPATION_KEYS].sort())
    expectRegistryShape('ParticipationSummary', p, { milestone: 'M7', closed: true })
    if (!includeDeleted) expect(p.deleted).toBe(false)
  })
  const liveIdx: number[] = body.participations
    .map((_: any, idx: number) => idx)
    .filter((idx: number) => !body.participations[idx].deleted)
  for (const i of spread(liveIdx, deep)) {
    const p = body.participations[i]
    const res = await getAt(
      fx,
      `/v5/trust-deposit/participation?vs_id=${p.vs_id}&schema_id=${p.schema_id}&role=${p.role}`,
      height
    )
    const full = expectOk(res).participation_trust_deposit
    for (const k of PARTICIPATION_KEYS) expect(p[k]).toEqual(full[k])
  }
  expect(body.count).toEqual({
    verifiable_services: links.vsIds.length,
    corporations: links.corporations.length,
    ecosystems: links.ecosystems.length,
    credential_schemas: links.schemas.length,
    accreditations: links.accreditations.length,
    participations: links.participations.length,
  })
  // Every array by ascending id, the participations by vs_id, schema_id, role number and row
  for (const field of Object.keys(ids)) {
    const xs = body[field].map((x: any) => BigInt(x.id))
    expect([...xs].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0))).toEqual(xs)
  }
}

// Entries worth a snapshot: the richest links, a spread, and the first entry
export function chooseEntries(fx: Fx, height: number, n = 6): number[] {
  const o = fx.o
  const ids = o
    .vsIds()
    .filter((v) => o.exists(`VERIFIABLE_SERVICE:${v}`, height))
    .sort((a, b) => a - b)
  const size = (v: number): number => {
    const l = linksAt(o, [v], height, true)
    return l.accreditations.length + l.participations.length + l.ecosystems.length * 10 + l.schemas.length
  }
  const rich = [...ids].sort((a, b) => size(b) - size(a) || a - b).slice(0, Math.ceil(n / 2))
  return [...new Set([...rich, ...spread(ids, Math.floor(n / 2) + 1)])].slice(0, n + 2)
}

export function indexerSnapshotSuite(fx: () => Fx): void {
  let vo: VsOracle
  const loaded = async (): Promise<VsOracle> => {
    vo ??= await readVsOracle(fx().ds.files)
    return vo
  }

  it('the arrays of a snapshot by vs_id equal the links of the entry and the Get objects at the block (N3 N7)', async () => {
    const o = fx().o
    for (const h of spread(interestingHeights(o, 8), 3)) {
      for (const vs of chooseEntries(fx(), h, 4)) {
        for (const includeDeleted of [false, true]) {
          const links = linksAt(o, [vs], h, includeDeleted)
          const res = await getAt(
            fx(),
            `/v5/indexer/snapshot?vs_id=${vs}${includeDeleted ? '&include_deleted=true' : ''}`,
            h
          )
          const body = expectOk(res)
          shape('IndexerSnapshot', body)
          expect(body.vid).toBeNull()
          expect(body.matches).toEqual([])
          await expectSnapshot(fx(), body, links, h, includeDeleted, 6)
        }
      }
    }
  })

  it('include_deleted false is the default and leaves out the deleted accreditations and participations (N4)', async () => {
    const o = fx().o
    for (const vs of chooseEntries(fx(), o.lastHeight, 8)) {
      const plain = expectOk(await getAt(fx(), `/v5/indexer/snapshot?vs_id=${vs}`))
      const off = expectOk(await getAt(fx(), `/v5/indexer/snapshot?vs_id=${vs}&include_deleted=false`))
      const on = expectOk(await getAt(fx(), `/v5/indexer/snapshot?vs_id=${vs}&include_deleted=true`))
      expect(off).toEqual(plain)
      for (const p of plain.participations) expect(p.deleted).toBe(false)
      expect(on.count.accreditations).toBeGreaterThanOrEqual(plain.count.accreditations)
      expect(on.count.participations).toBeGreaterThanOrEqual(plain.count.participations)
      // entries, corporations, ecosystems and schemas are never deleted: the same with the flag on or off
      for (const f of ['verifiable_services', 'corporations', 'ecosystems', 'credential_schemas'])
        expect(on[f]).toEqual(plain[f])
    }
  })

  it('a snapshot at a past block shows the links of that block, and 404 before the entry exists (N5 N9)', async () => {
    const o = fx().o
    const late = o.vsIds().find((v) => (o.created.get(`VERIFIABLE_SERVICE:${v}`) as number) > o.initialHeight)
    if (late !== undefined) {
      const created = o.created.get(`VERIFIABLE_SERVICE:${late}`) as number
      expectProblem(await getAt(fx(), `/v5/indexer/snapshot?vs_id=${late}`, created - 1), 404)
      const body = expectOk(await getAt(fx(), `/v5/indexer/snapshot?vs_id=${late}`, created))
      await expectSnapshot(fx(), body, linksAt(o, [late], created, false), created, false, 4)
    }
    expectProblem(await getAt(fx(), '/v5/indexer/snapshot?vs_id=999999999'), 404)
  })

  it('the snapshot of an identifier lists the CURRENT and FORMER matches and snapshots every entry they name (N2 N3)', async () => {
    const o = fx().o
    const v = await loaded()
    const vids = [...new Set(v.rows.map((r) => r.vid))]
    // the identifiers that were rotated away, which have a FORMER row, come first
    const rotated = [...new Set(v.rows.filter((r) => r.replacedHeight !== null).map((r) => r.vid))]
    const chosen = [...new Set([...rotated.slice(0, 3), ...pick(vids, 3)])]
    for (const vid of chosen) {
      for (const h of spread(interestingHeights(o, 8), 3)) {
        const want = lookup(v, vid, h)
        const res = await getAt(fx(), `/v5/indexer/snapshot?vid=${enc(vid)}`, h)
        if (want.length === 0) {
          expectProblem(res, 404)
          continue
        }
        const body = expectOk(res)
        shape('IndexerSnapshot', body)
        expect(body.vid).toBe(vid)
        const got = [...body.matches].sort((a: any, b: any) => (matchKey(a) < matchKey(b) ? -1 : 1))
        const sorted = [...want].sort((a, b) => (matchKey(a) < matchKey(b) ? -1 : 1))
        expect(got.length).toBe(sorted.length)
        got.forEach((m: any, i: number) => {
          for (const [k, val] of Object.entries(sorted[i])) expect(m[k]).toEqual(val)
          expectRegistryShape('VidMatch', m, { milestone: 'M7', closed: true })
          expect(m.acquired_at).toMatch(RE.time)
          if (m.replaced_height === null) {
            expect(m.replaced_at).toBeNull()
          } else {
            expect(m.replaced_at).toMatch(RE.time)
            expect(m.transition_until).toMatch(RE.time)
          }
        })
        const ids = [...new Set(want.map((m) => Number(m.vs_id)))]
        await expectSnapshot(fx(), body, linksAt(o, ids, h, false), h, false, 4)
        expect(body.vs_ids).toEqual(asStr([...ids].sort((a, b) => a - b)))
      }
    }
  })

  it('an identifier that matches no entry at the block is 404, not an empty snapshot (A16 v)', async () => {
    expectProblem(await getAt(fx(), `/v5/indexer/snapshot?vid=${enc('did:example:never-held')}`), 404)
    const v = await loaded()
    const initial = fx().o.segStarts[0]
    // an identifier acquired after the initial height matches nothing the block before; one seeded at the initial
    // height is part of the view there (L302)
    for (const r of v.rows.filter((x) => x.acquiredHeight > initial).slice(0, 3)) {
      if (lookup(v, r.vid, r.acquiredHeight - 1).length === 0) {
        expectProblem(await getAt(fx(), `/v5/indexer/snapshot?vid=${enc(r.vid)}`, r.acquiredHeight - 1), 404)
      }
    }
    const seeded = v.rows.find((x) => x.acquiredHeight <= initial)
    if (seeded) expectOk(await getAt(fx(), `/v5/indexer/snapshot?vid=${enc(seeded.vid)}`, initial))
  })

  it('400 unless exactly one of vs_id and vid is given, or a parameter is malformed (L5149 L819)', async () => {
    const bad = [
      '',
      'include_deleted=true',
      'vs_id=1&vid=did%3Aexample%3Ax',
      'vs_id=x',
      'vs_id=01',
      'vs_id=-1',
      'vs_id=1.5',
      'vs_id=0',
      'vs_id=18446744073709551616',
      'vs_id=1&include_deleted=maybe',
      'vs_id=1&limit=1',
      'vs_id=1&sort=-id',
      'vs_id=1&min_id=1',
      'vs_id=1&max_id=1',
      'vs_id=1&cursor=abc',
      'vs_id=1&foo=1',
      'vid=',
    ]
    for (const q of bad) expectProblem(await getAt(fx(), `/v5/indexer/snapshot?${q}`), 400)
  })

  it('the trust parameters are refused and the response carries no trust field (resolver hold)', async () => {
    for (const q of ['trusted=true', 'q=a', 'trust_data=summary']) {
      expectProblem(await getAt(fx(), `/v5/indexer/snapshot?vs_id=1&${q}`), 400)
    }
    const body = expectOk(
      await getAt(fx(), `/v5/indexer/snapshot?vs_id=${chooseEntries(fx(), fx().o.lastHeight, 1)[0]}`)
    )
    expect(body).not.toHaveProperty('trust_data')
    for (const key of ['verifiable_services', 'corporations', 'ecosystems', 'credential_schemas', 'accreditations']) {
      for (const x of body[key]) expect(x).not.toHaveProperty('resolved_names')
    }
  })

  it('the budget of each embedded entry is the node answer at the evaluation height, null on a failure (N8)', async () => {
    const o = fx().o
    const node = fx().node
    // an entry without message types has no budget and is not asked (L1454)
    const live = chooseEntries(fx(), o.lastHeight, 8)
    const withTypes: number[] = []
    for (const id of live) {
      const got = expectOk(await getAt(fx(), `/v5/verifiable-service/get/${id}`, o.lastHeight)).verifiable_service
      if (got.msg_types.length > 0) withTypes.push(id)
    }
    node.budgets.clear()
    node.vsRequests.length = 0
    const none = live.find((id) => !withTypes.includes(id))
    if (none !== undefined) {
      const body = expectOk(await getAt(fx(), `/v5/indexer/snapshot?vs_id=${none}`, o.lastHeight))
      expect(body.verifiable_services[0].budget).toBeNull()
      expect(node.vsRequests.some((r) => r.id === String(none))).toBe(false)
    }
    if (withTypes.length === 0) return
    for (const id of withTypes) {
      node.budgets.set(String(id), {
        vs_id: String(id),
        spend_limit: [{ denom: 'uvna', amount: '1000' }],
        remaining_spend: [{ denom: 'uvna', amount: '10' }],
        expiration: null,
      })
    }
    const body = expectOk(await getAt(fx(), `/v5/indexer/snapshot?vs_id=${withTypes[0]}`, o.lastHeight))
    expect(body.verifiable_services[0].budget).not.toBeNull()
    expect(node.vsRequests.some((r) => r.id === String(withTypes[0]) && r.height === String(o.lastHeight))).toBe(true)
    node.vsMode = 'error'
    try {
      const failed = expectOk(await getAt(fx(), `/v5/indexer/snapshot?vs_id=${withTypes[0]}`, o.lastHeight))
      expect(failed.verifiable_services.every((x: any) => x.budget === null)).toBe(true)
    } finally {
      node.vsMode = 'ok'
      node.budgets.clear()
    }
  })

  it('At-Block-Height outside the indexed range is 400 and the response block is named', async () => {
    const o = fx().o
    const vs = chooseEntries(fx(), o.lastHeight, 1)[0]
    for (const v of ['0', String(o.lastHeight + 1), 'x', '01', '+5']) {
      expectProblem(await get(fx().api, `/v5/indexer/snapshot?vs_id=${vs}`, at(v)), 400)
    }
    expect(renderNs(o.timeAt(o.lastHeight))).toMatch(RE.time)
  })
}
