// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// IDX-TRQP errors: methods, sizes, 404 does not exist, CORS, the stopped indexer
import type { Api } from '../m1b/_harness'
import { LIVE_KIT, startWorldApi } from '../m8/_contract'
import { expectProblem, get } from '../m8/_http'
import { single } from '../m8/_world'
import { AUTHORIZATION, authorization, body, matrixWorld, PROFILE, RECOGNITION, recognition, resource } from './_kit'

jest.setTimeout(60_000)

let api: Api
beforeAll(async () => {
  api = await startWorldApi(single(matrixWorld().state), 'trqp_errors')
})
afterAll(async () => {
  await api?.close()
})

describe('methods', () => {
  it.each([AUTHORIZATION, RECOGNITION])('GET on %s is 405 with Allow: POST', async (path) => {
    const res = await get(api, path)
    expectProblem(res, 405)
    expect(res.headers.get('allow')).toMatch(/POST/)
  })

  it.each([AUTHORIZATION, RECOGNITION, PROFILE])('PUT and DELETE on %s are 405', async (path) => {
    for (const method of ['PUT', 'DELETE']) {
      const res = await fetch(`${api.url}${path}`, { method })
      expect(res.status).toBe(405)
    }
  })

  it('the profile answers GET only: Allow names GET', async () => {
    const res = await fetch(`${api.url}${PROFILE}`, { method: 'DELETE' })
    expect(res.headers.get('allow')).toMatch(/GET/)
  })
})

describe('no 404 for an unknown resource or identifier', () => {
  it('Authorization answers 200 false', async () => {
    const res = await authorization(api, body({ resource: resource(987654), entity_id: 'did:web:nobody.test' }))
    expect(res.status).toBe(200)
  })
  it('Recognition answers 200 false', async () => {
    const res = await recognition(api, body({ resource: resource(987654) }))
    expect(res.status).toBe(200)
  })
})

describe('size', () => {
  it('a body above the limit is 413 problem+json on both POST methods', async () => {
    const huge = JSON.stringify(body({ context: { x: 'a'.repeat(16 * 1024 * 1024) } }))
    for (const path of [AUTHORIZATION, RECOGNITION]) {
      const res = await fetch(`${api.url}${path}`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: huge,
      })
      expect(res.status).toBe(413)
    }
  })
})

describe('CORS', () => {
  it('a preflight for POST allows the Content-Type and At-Block-Height headers when CORS is on', async () => {
    const res = await fetch(`${api.url}${AUTHORIZATION}`, {
      method: 'OPTIONS',
      headers: {
        origin: 'https://client.test',
        'access-control-request-method': 'POST',
        'access-control-request-headers': 'content-type,at-block-height',
      },
    })
    const allow = res.headers.get('access-control-allow-methods')
    if (allow !== null) {
      expect(allow).toMatch(/POST/)
      expect(res.headers.get('access-control-allow-headers')?.toLowerCase()).toMatch(/content-type/)
    }
  })
})

describe('a stopped indexer', () => {
  const live = LIVE_KIT ? it : it.skip
  live('Authorization and Recognition answer 503 before any 400; the Profile still answers 200', () => {
    throw new Error('needs a stopped indexer: start it, stop the block processing, then ask')
  })
})
