// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// The schema conformance check over the real routes and the tables: the json_schema and the credential as stored
import type { Api } from '../m1b/_harness'
import { startWorldApi } from './_contract'
import { badClaims, goodClaims, setClaims, useEcs } from './_ecs'
import { conforms } from './_expect'
import { post, RESOLVE } from './_http'
import { DID, HEAD, resultOf, snapshot, timeline, withProbe } from './_world'

jest.setTimeout(120_000)

let good: Api
let bad: Api

const world = (claims: Record<string, unknown>) => {
  const s = withProbe()
  useEcs(s, '3', 'PERSONA')
  setClaims(s, 'p', claims)
  return timeline([snapshot(60, s)], { head: HEAD })
}

beforeAll(async () => {
  good = await startWorldApi(world(goodClaims('PERSONA')), 'conformance_good')
  bad = await startWorldApi(world(badClaims('PERSONA')), 'conformance_bad')
})
afterAll(async () => {
  await good?.close()
  await bad?.close()
})

describe('Resolve reads the stored json_schema and the stored credential', () => {
  it('a conforming credential passes', async () => {
    const res = await post(good, RESOLVE, { did: DID.c })
    expect(res.status).toBe(200)
    conforms('response', undefined, res.json)
    expect(resultOf(res.json, 'p')).toMatchObject({ trusted: true, failure: null, ecsKind: 'PERSONA' })
  })

  it('a credential that does not conform fails CREDENTIAL_NOT_CONFORMANT, still classified', async () => {
    const res = await post(bad, RESOLVE, { did: DID.c })
    expect(res.status).toBe(200)
    conforms('response', undefined, res.json)
    expect(resultOf(res.json, 'p')).toMatchObject({
      trusted: false,
      failure: { rule: 'TR-3', code: 'CREDENTIAL_NOT_CONFORMANT' },
      schemaId: '3',
      ecsKind: 'PERSONA',
    })
  })
})
