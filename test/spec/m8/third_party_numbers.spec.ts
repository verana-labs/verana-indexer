import knexFactory, { type Knex } from 'knex'
import { getConfigForEnv } from '../../../src/knexfile'
import { worldDbName } from '../../helper/world_seed'
import type { Api } from '../m1b/_harness'
import { startWorldApi } from './_contract'
import { get, PRESENTED, post, RESOLVE } from './_http'
import { baseline, DID, single } from './_world'

jest.setTimeout(120_000)

const BIG = '12345678901234567890'
const TAG = 'third_party_numbers'

let api: Api
let db: Knex
beforeAll(async () => {
  api = await startWorldApi(single(baseline()), TAG)
  const base = getConfigForEnv('test')
  db = knexFactory({ ...base, connection: { ...(base.connection as object), database: worldDbName(TAG) } })
  await db('did_credential')
    .where({ did: DID.a, credential_id: 'https://creds.test/sc-a.json' })
    .update({ claims: db.raw('?::jsonb', [`{"name":"Alpha Service","n":${BIG}}`]) })
  await db('did_evaluation_v')
    .where({ did: DID.a })
    .update({ services: db.raw('?::jsonb', ['[{"id":"did:web:a.test#s","type":"X","serviceEndpoint":{"n":1e30}}]']) })
})
afterAll(async () => {
  await db?.destroy()
  await api?.close()
})

const plain = (text: string, ...numbers: string[]): void => {
  for (const n of numbers) expect(text).toContain(`"n":${n}`)
}

describe('numbers of third-party JSON over HTTP', () => {
  it('Resolve writes the claims and the services with plain JSON numbers', async () => {
    const res = await post(api, RESOLVE, { did: DID.a, credentialClaims: true, services: true })
    expect(res.status).toBe(200)
    plain(res.text, '12345678901234567000', '1e+30')
  })

  it('List Presented Credentials writes the claims', async () => {
    const res = await get(api, `${PRESENTED}?schemaIds=1&credentialClaims=true`)
    expect(res.status).toBe(200)
    plain(res.text, '12345678901234567000')
  })

  it('trust_data of another list carries the identity and the services', async () => {
    const path = '/v5/verifiable-service'
    for (const url of [`${path}/get/2`, `${path}/list`]) {
      const res = await get(api, `${url}?trust_data=summary&trust_sections=identity,services`)
      expect({ url, status: res.status }).toEqual({ url, status: 200 })
      plain(res.text, '12345678901234567000', '1e+30')
    }
  })
})
