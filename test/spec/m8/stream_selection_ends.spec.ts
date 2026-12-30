// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// The SQL selections with ended keys and unlisted VTJSC records (spec L5826, L6087, L6873, L7247)
import knexFactory, { type Knex } from 'knex'
import { readApiState } from '../../../src/api/framework/state'
import { BlockData, listChanges, subscribedOf } from '../../../src/api/verifiable-trust/changes'
import { sqlPorts } from '../../../src/api/verifiable-trust/sql_ports'
import type { Selector } from '../../../src/api/verifiable-trust/types'
import { getConfigForEnv } from '../../../src/knexfile'
import type { UnlistedOutcome } from '../../../src/resolver/material/evaluate'
import { resolverCredentials } from '../../../src/trqp/credential_trust'
import { vtViewOf } from '../../helper/m8_stream'
import { worldDbName } from '../../helper/world_seed'
import { type KeyUseSpec, type Snapshot, type State, startWorldApi, type VtjscRecordSpec } from './_contract'
import { at, get, PRESENTED } from './_http'
import { baseline, clone, cr, DID, ev, point, snapshot, T, timeline, vtj, withNonEcsProbe, withProbe } from './_world'

jest.setTimeout(600_000)

type Api = Awaited<ReturnType<typeof startWorldApi>>

// every credential states the schema its record named at the fetch: a later change of a record changes no evaluation
function world(): State {
  const s = withNonEcsProbe(withProbe(baseline()))
  for (const c of s.evaluations.flatMap((e) => e.credentials)) {
    c.vtjscSchemaId = /(\d+)\.json$/.exec(c.vtjscUrl ?? '')?.[1] ?? null
  }
  return s
}

const key = (did: string, over: Partial<KeyUseSpec> = {}): KeyUseSpec => ({
  verificationMethod: `${did}#k1`,
  key: `${did}#k1`,
  ...over,
})

const vpOf = (s: State, did: string, n: string) => {
  const found = ev(s, did).presentations.find((p) => p.endpoint.endsWith(`/vp/${n}.json`))
  if (!found) throw new Error(`no presentation ${n} of ${did}`)
  return found
}
// the presentation of `n` (A, schema 4) and of `p` (C, schema 3)
const vpN = (s: State) => vpOf(s, DID.a, '4')
const vpP = (s: State) => vpOf(s, DID.c, '3')

const passing = { code: null, rule: null, unknown: false }
const fixed = (schemaId: string | null): UnlistedOutcome => ({
  schemaId,
  ecosystemId: schemaId === null ? null : '1',
  ecsKind: null,
  public: true,
  schema: passing,
  conformance: passing,
  vtjscSigner: passing,
  vtjscKeys: [],
})

async function open(tag: string, snapshots: Snapshot[], head: number) {
  const api = await startWorldApi(timeline(snapshots, { head }), tag)
  const base = getConfigForEnv('test')
  const db: Knex = knexFactory({
    ...base,
    connection: { ...(base.connection as object), database: worldDbName(tag) },
    pool: { min: 0, max: 4 },
  })
  return { api, db }
}

// the vsIds the database names, and the ones a direct evaluation of the state gives
const bySql = async (db: Knex, h: number, schema: string): Promise<string[]> =>
  (await (await sqlPorts(db).viewAt(h)).sel.presentingEntries([schema])).map((p) => p.vsId)
const byEvaluation = async (s: State, h: number, schema: string): Promise<string[]> =>
  (await vtViewOf(point(s, { height: h })).sel.presentingEntries([schema])).map((p) => p.vsId)

const presented = async (api: Api, h: number, schema: string): Promise<string[]> => {
  const res = await get(api, `${PRESENTED}?schemaIds=${schema}&credentialTrusted=false`, at(h))
  expect(res.status).toBe(200)
  return res.json.items.map((i: any) => i.vsId)
}
// The states of the fixed world, each in force from its block
const FIXED: [number, (s: State) => void][] = [
  [
    100,
    (s) => {
      vpN(s).proofKeys = [key(DID.a, { expires: T(105) })]
      vpP(s).proofKeys = [key(DID.c, { revoked: T(107) })]
    },
  ],
  // two Linked VPs carry `n`: the latest end counts
  [
    110,
    (s) => {
      ev(s, DID.a).presentations.push({
        ...clone(vpN(s)),
        serviceId: `${DID.a}#vpr-schemas-4b-vtc-vp`,
        endpoint: 'https://a.test/vp/4b.json',
        proofKeys: [key(DID.a, { expires: T(113) })],
      })
    },
  ],
  // and none when one of them has no end
  [
    116,
    (s) => {
      ev(s, DID.a).presentations[ev(s, DID.a).presentations.length - 1].proofKeys = [key(DID.a)]
    },
  ],
  // the record of schema 4 is listed by no `vtjscs` until block 134: the stored schema governs
  [
    120,
    (s) => {
      vtj(s, '4').listedFrom = { '1': 134 }
      cr(s, 'n').vtjscSchemaId = '4'
      cr(s, 'n').unlisted = fixed('4')
    },
  ],
  [
    122,
    (s) => {
      Object.assign(vtj(s, '4'), { vprRef: vtj(s, '1').vprRef, digestSri: vtj(s, '1').digestSri })
    },
  ],
  [124, (s) => void Object.assign(vtj(s, '4'), { resolves: false, vprRef: null })],
  [
    126,
    (s) => {
      s.vtjsc = s.vtjsc.filter((r) => r.url !== 'https://ecs.test/vtjsc/4.json')
    },
  ],
  // a stored null never falls back to the own schema or to the record
  [
    128,
    (s) => {
      s.vtjsc.push({ ...clone(baselineRecord()), listedFrom: { '1': 134 } })
      cr(s, 'n').unlisted = fixed(null)
    },
  ],
  [134, (s) => void Object.assign(cr(s, 'n'), { unlisted: fixed('4') })],
  // listed from 134: the record is followed, also when its copy names no schema
  [136, (s) => void Object.assign(vtj(s, '4'), { resolves: false, vprRef: null })],
  [
    137,
    (s) =>
      void Object.assign(vtj(s, '4'), {
        ...clone(baselineRecord()),
        listedFrom: { '1': 134 },
        digestSri: 'sha384-other',
      }),
  ],
  [139, (s) => void Object.assign(vtj(s, '4'), { digestSri: vtj(world(), '4').digestSri })],
]
function baselineRecord(): VtjscRecordSpec {
  return vtj(world(), '4')
}
const HEAD = 142

// the blocks at which A (entry 2) presents a credential of schema 4
const presentsFour = (h: number): boolean =>
  h < 105 || (h >= 110 && h < 113) || (h >= 116 && h < 128) || (h >= 134 && h < 136) || h >= 139

const states = new Map<number, State>()
const stateAt = (h: number): State => states.get([...states.keys()].filter((k) => k <= h).pop() as number) as State

describe('the SQL selections at the block before, at and after each change', () => {
  let api: Api
  let db: Knex

  beforeAll(async () => {
    const s = world()
    const snaps = FIXED.map(([h, mut]) => {
      mut(s)
      states.set(h, clone(s))
      return snapshot(h, clone(s))
    })
    ;({ api, db } = await open('selection_ends', snaps, HEAD))
  })
  afterAll(async () => {
    await db?.destroy()
    await api?.close()
  })

  const HEIGHTS = [
    104, 105, 106, 110, 112, 113, 115, 116, 119, 120, 121, 122, 123, 124, 125, 126, 127, 128, 133, 134, 135, 136, 137,
    138, 139, 140,
  ]

  it('presenters of schema 4: database, direct evaluation and List Presented agree', async () => {
    for (const h of HEIGHTS) {
      const want = presentsFour(h) ? ['2'] : []
      expect({ h, sql: await bySql(db, h, '4') }).toEqual({ h, sql: want })
      expect({ h, evaluated: await byEvaluation(stateAt(h), h, '4') }).toEqual({ h, evaluated: want })
      expect({ h, presented: await presented(api, h, '4') }).toEqual({ h, presented: want })
    }
  })

  it('List Presented items carry the digest and the own result of each credential', async () => {
    const res = await get(api, `${PRESENTED}?schemaIds=4&credentialTrusted=false`, at(104))
    expect(res.json.items[0].credentials[0]).toMatchObject({
      digestSri: expect.stringMatching(/^sha384-/),
      ownFailure: null,
      ownEnds: expect.any(Array),
      ownNamed: true,
    })
  })

  it('a key end by `revoked`: C presents schema 3 until the block of the end', async () => {
    for (const [h, want] of [
      [106, ['4']],
      [107, []],
      [108, []],
    ] as const) {
      expect({ h, sql: await bySql(db, h, '3') }).toEqual({ h, sql: want })
      expect({ h, presented: await presented(api, h, '3') }).toEqual({ h, presented: want })
    }
  })

  it('TRQP: a credential whose Linked VP key ended no longer passes', async () => {
    const state = await readApiState(db)
    for (const [h, want] of [
      [104, [{ schemaId: '4' }]],
      [105, []],
    ] as const) {
      const timeNs = (await sqlPorts(db).viewAt(h)).time
      const passing = await resolverCredentials(db, state).passing({ height: h, timeNs }, DID.a, '2', ['4'])
      expect({ h, passing }).toEqual({ h, passing: want })
    }
  })

  it('List Changes and Subscribe `schemaIds` select at B or B-1', async () => {
    const heights = Array.from({ length: HEAD - 99 }, (_, i) => 100 + i)
    await db('resolver_envelope').insert(
      heights.map((h) => ({ height: String(h), vs_id: '2', did: DID.a, channels: '{"identifiers":true}' }))
    )
    const selector: Selector = { schemaIds: ['4'] }
    const channels = subscribedOf(['identifiers'], [])
    const want = heights.filter((h) => presentsFour(h) || presentsFour(h - 1))
    const ports = sqlPorts(db)
    const evaluated: number[] = []
    for (const h of heights) {
      if ((await new BlockData(ports, h).changes(selector, channels)).length > 0) evaluated.push(h)
    }
    expect(evaluated).toEqual(want)
    const listed = (await listChanges(
      ports,
      { fromBlock: 100, ...selector, channels: ['identifiers'], includeDepositChanges: [], limit: 1000 },
      HEAD
    )) as { blocks: { block: string }[] }
    expect(listed.blocks.map((b) => Number(b.block))).toEqual(want)
    await db('resolver_envelope').delete()
  })
})

// Random worlds: the database selection equals the direct evaluation, at every block
const rng = (seed: number) => () => {
  seed = (seed + 0x6d2b79f5) | 0
  let t = Math.imul(seed ^ (seed >>> 15), 1 | seed)
  t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296
}

function randomState(next: () => number, h: number): State {
  const s = world()
  const pick = <V>(list: readonly V[]): V => list[Math.floor(next() * list.length)]
  const near = (): string => T(h + pick([-2, -1, 0, 1, 2, 3]))
  const targets = [
    { key: 'n', did: DID.a, n: '4', schema: '4' },
    { key: 'p', did: DID.c, n: '3', schema: '3' },
    { key: 'sc-a', did: DID.a, n: '1', schema: '1' },
  ]
  for (const t of targets) {
    const c = cr(s, t.key)
    const vps = [vpOf(s, t.did, t.n)]
    if (next() < 0.4) {
      const extra = {
        ...clone(vps[0]),
        serviceId: `${t.did}#vpr-schemas-${t.n}b-vtc-vp`,
        endpoint: `${vps[0].endpoint}b`,
      }
      ev(s, t.did).presentations.push(extra)
      vps.push(extra)
    }
    for (const vp of vps) {
      vp.signatureValid = next() < 0.85
      const end = next()
      vp.proofKeys = [key(t.did, end < 0.4 ? { expires: near() } : end < 0.55 ? { revoked: near() } : {})]
    }
    c.vtjscSchemaId = pick([t.schema, t.schema, t.schema, '2', null])
    c.unlisted = next() < 0.45 ? fixed(pick([t.schema, t.schema, null])) : null
    const record = vtj(s, t.schema)
    record.listedFrom = pick<Record<string, number>>([{}, { '1': h - 1 }, { '1': h }, { '1': h + 1 }, { '9': h - 1 }])
    const named = pick([t.schema, t.schema, t.schema, '2'])
    Object.assign(record, { vprRef: vtj(world(), named).vprRef, digestSri: vtj(world(), named).digestSri })
    if (next() < 0.1) record.digestSri = 'sha384-other'
    if (next() < 0.1) Object.assign(record, { resolves: false, vprRef: null })
    if (next() < 0.08) s.vtjsc = s.vtjsc.filter((r) => r !== record)
  }
  return s
}

describe('random worlds with ended keys and unlisted records', () => {
  const FIRST = 100
  const LAST = 219
  const next = rng(20261229)
  const drawn = new Map<number, State>()
  let api: Api
  let db: Knex

  beforeAll(async () => {
    for (let h = FIRST; h <= LAST; h++) drawn.set(h, randomState(next, h))
    ;({ api, db } = await open(
      'selection_random',
      [...drawn].map(([h, s]) => snapshot(h, s)),
      LAST
    ))
  })
  afterAll(async () => {
    await db?.destroy()
    await api?.close()
  })

  it('the database names the entries the direct evaluation finds', async () => {
    let found = 0
    let none = 0
    for (const [h, s] of drawn) {
      for (const schema of ['1', '3', '4']) {
        const want = await byEvaluation(s, h, schema)
        expect({ h, schema, sql: await bySql(db, h, schema) }).toEqual({ h, schema, sql: want })
        if (want.length > 0) found++
        else none++
      }
    }
    expect(found).toBeGreaterThan(40)
    expect(none).toBeGreaterThan(40)
  })
})
