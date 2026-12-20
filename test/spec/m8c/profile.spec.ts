// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// IDX-TRQP-QRY-3 Profile: the descriptor file of the implemented spec version, byte for byte
import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import type { Api } from '../m1b/_harness'
import { startWorldApi } from '../m8/_contract'
import { PINNED, readSchemaFile } from '../m8/_schemas'
import { single } from '../m8/_world'
import { matrixWorld, PROFILE } from './_kit'

jest.setTimeout(60_000)

let api: Api
beforeAll(async () => {
  api = await startWorldApi(single(matrixWorld().state), 'trqp_profile')
})
afterAll(async () => {
  await api?.close()
})

const bytes = async (
  headers: Record<string, string> = {}
): Promise<{ status: number; type: string | null; data: Buffer }> => {
  const res = await fetch(`${api.url}${PROFILE}`, { headers })
  return { status: res.status, type: res.headers.get('content-type'), data: Buffer.from(await res.arrayBuffer()) }
}

describe('the descriptor', () => {
  it('is 200 application/json and byte-identical to the profile file of the spec version', async () => {
    const res = await bytes()
    expect(res.status).toBe(200)
    expect(res.type).toMatch(/^application\/json/)
    expect(res.data.equals(readSchemaFile('trqp/profile.json'))).toBe(true)
    expect(createHash('sha256').update(res.data).digest('hex')).toBe(PINNED['trqp/profile.json'])
  })

  it('does not depend on the block: no At-Block-Height, an invalid one, an old one, all the same bytes', async () => {
    const plain = await bytes()
    for (const h of ['abc', '0', '1', '999999999'])
      expect((await bytes({ 'At-Block-Height': h })).data.equals(plain.data)).toBe(true)
  })

  it('carries the values of the profile table of the spec', async () => {
    const p = JSON.parse((await bytes()).data.toString('utf8'))
    expect(p).toMatchObject({
      profile_version: 'verana-trqp/spec-v5',
      trqp_version: '2.0',
      active_states: ['ACTIVE'],
      endpoints: {
        authorization: '/v5/trqp/v2/authorization',
        recognition: '/v5/trqp/v2/recognition',
        profile: '/v5/trqp/v2/profile',
      },
      discovery: { did_document_service_type: 'TRQPEndpoint', did_document_service_endpoint_base_path: '/v5/trqp/v2/' },
    })
    expect(p.actions.authorization).toEqual(['issue', 'verify', 'grant_issue', 'grant_verify', 'govern'])
  })

  it('is a GET with no parameters: POST is 405 with Allow GET', async () => {
    const res = await fetch(`${api.url}${PROFILE}`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: '{}',
    })
    expect(res.status).toBe(405)
    expect(res.headers.get('allow')).toMatch(/GET/)
  })
})
