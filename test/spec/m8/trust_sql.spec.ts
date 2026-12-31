// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// IDX-VT-TRUST-1 the evaluator over the stored state, with no DID Document or credential material fetched
import { overrideOpenResolver } from '../../helper/trust_open'
import type { Api } from '../m1b/_harness'
import { startWorldApi } from './_contract'
import { conforms } from './_expect'
import { get } from './_http'
import { HEAD, listWorld, snapshot, timeline } from './_world'

jest.setTimeout(120_000)

const VS = '/v5/verifiable-service'
let api: Api

beforeAll(async () => {
  const s = listWorld()
  s.evaluations = []
  api = await startWorldApi(timeline([snapshot(HEAD, s)], { firstHeight: HEAD, head: HEAD }), 'trust_sql')
  overrideOpenResolver(null)
})
afterAll(async () => {
  await api?.close()
})

describe('evaluator over SQL', () => {
  it('an entry with no fetched material is untrusted, with the DID Document not fetched and no names', async () => {
    const res = await get(api, `${VS}/get/2?trust_data=full`)
    expect(res.status).toBe(200)
    const body = res.json.verifiable_service
    conforms('response', 'TrustData', body.trust_data)
    expect(body.trust_data).toMatchObject({ vsId: '2', trusted: false, expiresAtTime: null })
    expect(body.trust_data.failure.code).toBe('DID_DOCUMENT_NOT_FETCHED')
    expect(body.resolved_names).toEqual({
      service_name: null,
      controller_name: null,
      controller_kind: null,
      trusted: null,
    })
  })

  it('trusted=true keeps nothing and trusted=false keeps every entry', async () => {
    const all = await get(api, `${VS}/list`)
    const yes = await get(api, `${VS}/list?trusted=true`)
    const no = await get(api, `${VS}/list?trusted=false`)
    expect(yes.json.verifiable_services).toEqual([])
    expect(no.json.verifiable_services.map((r: any) => r.id)).toEqual(
      all.json.verifiable_services.map((r: any) => r.id)
    )
  })

  it('q reads the current vid when no name is known', async () => {
    const res = await get(api, `${VS}/list?q=a.test`)
    expect(res.json.verifiable_services.map((r: any) => r.vid)).toEqual(['did:web:a.test'])
  })
})
