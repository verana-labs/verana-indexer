// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// IDX-VT-EVAL-12 / IDX-VT-QRY-1: `evidence.vtjscs` lists a record from the block stored for its ecosystem, the block of
// its first copy that met the condition at its fetch, while a copy is in force (spec L5970, L6086)
import type { Api } from '../m1b/_harness'
import { type State, startWorldApi } from './_contract'
import { at, get, PRESENTED, post, RESOLVE } from './_http'
import { baseline, DID, HEAD, mkService, sch, single, snapshot, svc, T, timeline, VPR, vtj } from './_world'

jest.setTimeout(120_000)

const STRANGER = 'did:web:stranger.test'
const ECS2 = 'did:web:ecs2.test'
const failedProof = { ok: false, error: 'VTJSC_SIGNATURE_INVALID', verificationMethod: null, key: null }
const url = (id: string): string => `https://ecs.test/vtjsc/${id}.json`

// record 1: a failed proof first, a good one at 70 (its listing block), a failed one again at 80
// record 2: signed by a DID that never identified the ecosystem's entry when it was fetched, and does from 90
// record 3: a good copy until it names a schema of no ecosystem of the entry at 80
// record 4: signed by the entry's DID, which is a former identifier from 80
function world(height: number): State {
  const s = baseline()
  const one = vtj(s, '1')
  if (height < 70 || height >= 80) Object.assign(one.proof, failedProof)
  one.listedFrom = height >= 70 ? { '1': 70 } : {}
  const two = vtj(s, '2')
  two.signerDid = STRANGER
  two.listedFrom = {}
  if (height >= 80) vtj(s, '3').vprRef = `vpr:verana:${VPR}:cs:99`
  svc(s, '1').vids =
    height >= 90
      ? [
          { vid: DID.ecs, acquiredHeight: 10, replacedHeight: 80, transitionUntil: T(95) },
          { vid: ECS2, acquiredHeight: 80, replacedHeight: 90, transitionUntil: null },
          { vid: STRANGER, acquiredHeight: 90, replacedHeight: null, transitionUntil: null },
        ]
      : [
          { vid: DID.ecs, acquiredHeight: 10, replacedHeight: 80, transitionUntil: T(95) },
          { vid: ECS2, acquiredHeight: 80, replacedHeight: null, transitionUntil: null },
        ]
  return s
}

// the record of schema 1 names schema 4 now, though its credentials were read under schema 1
function renamed(): State {
  const s = baseline()
  vtj(s, '1').vprRef = `vpr:verana:${VPR}:cs:4`
  vtj(s, '1').digestSri = sch(s, '4').jsonSchemaDigestSri
  for (const e of s.evaluations) for (const c of e.credentials) if (c.vtjscUrl === url('1')) c.vtjscSchemaId = '1'
  return s
}

let api: Api
let moved: Api
beforeAll(async () => {
  moved = await startWorldApi(single(renamed()), 'vtjscs_renamed')
  api = await startWorldApi(
    timeline(
      [
        snapshot(60, world(60)),
        snapshot(70, world(70)),
        snapshot(80, world(80)),
        snapshot(90, world(90)),
        snapshot(HEAD, world(90)),
      ],
      {
        head: HEAD,
      }
    ),
    'vtjscs_listing'
  )
})
afterAll(async () => {
  await api?.close()
  await moved?.close()
})

const listed = async (height: number): Promise<any[]> =>
  (await post(api, RESOLVE, { did: DID.ecs, evidence: true }, at(height))).json.evidence.vtjscs

describe('evidence.vtjscs', () => {
  it('lists a record only from a copy whose proof verified, signed by an identifier of the entry', async () => {
    expect((await listed(60)).map((r) => r.url)).toEqual([url('3'), url('4')])
  })

  it('lists a record from the block of its first qualifying copy', async () => {
    expect((await listed(70)).map((r) => r.url)).toEqual([url('1'), url('3'), url('4')])
  })

  it('keeps a listed record while a copy of it is in force, with the failure of its proof', async () => {
    const records = await listed(80)
    const one = records.find((r) => r.url === url('1'))
    expect(one).toMatchObject({ schemaId: '1', proofFailure: 'VTJSC_SIGNATURE_INVALID', verificationMethods: null })
  })

  it('drops a record whose copy in force names no schema of the ecosystem', async () => {
    expect((await listed(80)).map((r) => r.url)).toEqual([url('1'), url('4')])
  })

  it('does not list a record whose issuer became an identifier after its fetch: the condition is read at the fetch block', async () => {
    expect((await listed(90)).map((r) => r.url)).not.toContain(url('2'))
  })

  it('accepts an issuer that is a former identifier of the entry', async () => {
    const four = (await listed(80)).find((r) => r.url === url('4'))
    expect(four).toMatchObject({ issuer: DID.ecs, proofFailure: null })
  })
})

// The records follow the ecosystems the DID identifies at the block, as the `ecosystems` section selects them
describe('evidence.vtjscs of a DID that is not the current identifier of its entry', () => {
  const NEW = 'did:web:ecs8.test'
  const urls = (r: any): string[] => r.json.evidence.vtjscs.map((x: any) => x.url)
  const ecosystems = (r: any): string[] => r.json.ecosystems.map((e: any) => `${e.id}:${e.match}`)
  const ask = (a: Api, did: string, extra: Record<string, unknown> = {}) =>
    post(a, RESOLVE, { did, evidence: true, ecosystems: { includeArchived: true }, ...extra }, at(HEAD))

  // ecosystem 1 moves from entry 1 to a new entry 8 at block 80
  const moved = (window: number): State => {
    const s = baseline()
    s.services.push(mkService('8', '1', NEW))
    s.ecosystems[0].vsId = '8'
    s.ecosystems[0].vsHistory = [
      { vsId: '1', fromHeight: 5, untilHeight: 80, transitionUntil: T(window) },
      { vsId: '8', fromHeight: 80, untilHeight: null, transitionUntil: null },
    ]
    return s
  }

  it('lists the records of an ecosystem the DID identifies as the former entry, within the window of the move', async () => {
    const world = await startWorldApi(single(moved(200)), 'vtjscs_move_open')
    try {
      const former = await ask(world, DID.ecs)
      expect(ecosystems(former)).toEqual(['1:FORMER'])
      const current = await ask(world, NEW)
      expect(ecosystems(current)).toEqual(['1:CURRENT'])
      expect(urls(former)).toEqual(urls(current))
      expect(urls(former)).toHaveLength(4)
    } finally {
      await world.close()
    }
  })

  it('lists none once the window of the move is over', async () => {
    const world = await startWorldApi(single(moved(90)), 'vtjscs_move_closed')
    try {
      const former = await ask(world, DID.ecs)
      expect(ecosystems(former)).toEqual([])
      expect(urls(former)).toEqual([])
    } finally {
      await world.close()
    }
  })

  // entry 1 rotated the DID away at 80, its window runs to T(200)
  const rotated = (window: number, taken: boolean): State => {
    const s = baseline()
    svc(s, '1').vids = [
      { vid: DID.ecs, acquiredHeight: 10, replacedHeight: 80, transitionUntil: T(window) },
      { vid: 'did:web:ecs2.test', acquiredHeight: 80, replacedHeight: null, transitionUntil: null },
    ]
    if (taken)
      s.services.push({
        ...mkService('9', '3', DID.ecs),
        vids: [{ vid: DID.ecs, acquiredHeight: 85, replacedHeight: null, transitionUntil: null }],
      })
    return s
  }

  it('follows the ecosystems of the DID, not of the entry evaluated, when the DID is current for another entry', async () => {
    const world = await startWorldApi(single(rotated(200, true)), 'vtjscs_taken')
    try {
      const out = await ask(world, DID.ecs)
      expect(out.json.vsId).toBe('9')
      expect(ecosystems(out)).toEqual(['1:FORMER'])
      expect(urls(out)).toHaveLength(4)
      expect(urls(await ask(world, DID.ecs, { vsId: '1' }))).toEqual(urls(out))
    } finally {
      await world.close()
    }
  })

  it('is empty for a DID that matches no entry, whatever its last entry holds', async () => {
    const world = await startWorldApi(single(rotated(90, false)), 'vtjscs_no_match')
    try {
      const out = await ask(world, DID.ecs)
      expect(out.json.match).toBeNull()
      expect(ecosystems(out)).toEqual([])
      expect(urls(out)).toEqual([])
    } finally {
      await world.close()
    }
  })
})

// L5960, L5970: the schemas a credential is listed under follow the schema its record names for it, which is the one
// stored with the credential
describe('List Presented Credentials follows the schema stored with the credential', () => {
  const listedIds = async (schemaIds: string): Promise<string[]> =>
    (await get(moved, `${PRESENTED}?schemaIds=${schemaIds}&credentialTrusted=false`)).json.items.map((i: any) => i.vsId)

  it('a record that now names another schema lists its credentials under neither', async () => {
    expect(await listedIds('1')).toEqual([])
    expect(await listedIds('4')).toEqual([])
  })

  it('a credential of a record that still names its schema is listed', async () => {
    expect(await listedIds('2')).toEqual(['2', '4'])
  })
})
