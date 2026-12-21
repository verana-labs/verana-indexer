// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// IDX-VT-EVAL-12 / IDX-VT-QRY-1: `evidence.vtjscs` lists a record from its first qualifying copy (spec L6084)
import type { Api } from '../m1b/_harness'
import { type State, startWorldApi } from './_contract'
import { at, post, RESOLVE } from './_http'
import { baseline, DID, HEAD, snapshot, svc, T, timeline, VPR, vtj } from './_world'

jest.setTimeout(120_000)

const STRANGER = 'did:web:stranger.test'
const ECS2 = 'did:web:ecs2.test'
const failedProof = { ok: false, error: 'VTJSC_SIGNATURE_INVALID', verificationMethod: null, key: null }
const url = (id: string): string => `https://ecs.test/vtjsc/${id}.json`

// record 1: a failed proof first, a good one at 70, a failed one again at 80
// record 2: signed by a DID that never identified the ecosystem's entry
// record 3: a good copy until it names a schema of no ecosystem of the entry at 80
// record 4: signed by the entry's DID, which is a former identifier from 80
function world(height: number): State {
  const s = baseline()
  const one = vtj(s, '1')
  if (height < 70 || height >= 80) Object.assign(one.proof, failedProof)
  vtj(s, '2').signerDid = STRANGER
  if (height >= 80) vtj(s, '3').vprRef = `vpr:verana:${VPR}:cs:99`
  svc(s, '1').vids = [
    { vid: DID.ecs, acquiredHeight: 10, replacedHeight: 80, transitionUntil: T(95) },
    { vid: ECS2, acquiredHeight: 80, replacedHeight: null, transitionUntil: null },
  ]
  return s
}

let api: Api
beforeAll(async () => {
  api = await startWorldApi(
    timeline([snapshot(60, world(60)), snapshot(70, world(70)), snapshot(80, world(80)), snapshot(HEAD, world(80))], {
      head: HEAD,
    }),
    'vtjscs_listing'
  )
})
afterAll(async () => {
  await api?.close()
})

const listed = async (height: number): Promise<any[]> =>
  (await post(api, RESOLVE, { did: DID.ecs, evidence: true }, at(height))).json.evidence.vtjscs

describe('evidence.vtjscs', () => {
  it('lists a record only from a copy whose proof verified, signed by an identifier of the entry', async () => {
    expect((await listed(60)).map((r) => r.url)).toEqual([url('3'), url('4')])
  })

  it('lists a record from its first qualifying copy', async () => {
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

  it('accepts an issuer that is a former identifier of the entry', async () => {
    const four = (await listed(80)).find((r) => r.url === url('4'))
    expect(four).toMatchObject({ issuer: DID.ecs, proofFailure: null })
  })
})
