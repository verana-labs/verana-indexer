// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// IDX-VT-EVAL-12 / IDX-VT-QRY-1: `evidence.vtjscs` lists a record from the block stored for its ecosystem, the block of
// its first copy that met the condition at its fetch, while a copy is in force (spec L5970, L6086)
import type { Api } from '../m1b/_harness'
import { type State, startWorldApi } from './_contract'
import { at, get, PRESENTED, post, RESOLVE } from './_http'
import { baseline, DID, HEAD, sch, single, snapshot, svc, T, timeline, VPR, vtj } from './_world'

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
    expect(one).toMatchObject({ schemaId: '1', proofFailure: 'VTJSC_SIGNATURE_INVALID', verificationMethod: null })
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
