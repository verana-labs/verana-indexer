// biome-ignore-all lint/suspicious/noExplicitAny: tests read the body freely
import path from 'node:path'
import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { createApiServer } from '../../../../src/api/server'
import { loadRegistry } from '../../../../src/core/registry'
import { M5B_DIR } from '../../../helper/recordings'
import { type ApiFixture, openApiFixture, testConfig } from '../harness'

jest.setTimeout(900000)

type Any = any

let fx: ApiFixture
let base = ''
let closeApi: () => Promise<void> = async () => undefined

beforeAll(async () => {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(M5B_DIR, f))
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
  const proxy = {
    client: {
      earliestProxyHeight: async () => 1,
      get: async (route: string) => {
        const m = /by_denom\?denom=(.+)$/.exec(route)
        return m ? { balance: { denom: m[1], amount: '1000000000' } } : null
      },
      answer: async () => ({ kind: 'unavailable' }),
    },
    node: { nodeInfo: async () => null, nodeLatestHeight: async () => null },
  }
  const api = createApiServer({ db: fx.t.db, routes: await loadRoutes(), proxy, config: testConfig() })
  base = `http://127.0.0.1:${await api.listen(0, '127.0.0.1')}`
  closeApi = () => api.close()
}, 900000)
afterAll(async () => {
  await closeApi()
  await fx?.close()
})

const check = async (q: string, height?: string): Promise<{ status: number; json: Any }> => {
  const headers: Record<string, string> = height === undefined ? {} : { 'at-block-height': height }
  const res = await fetch(`${base}/v5/verifiable-service/check?${q}`, { headers })
  return { status: res.status, json: await res.json() }
}
const VALIDATE = 'MSG_TYPE_VALIDATE_ONBOARDING'
const ISS = 'MSG_TYPE_RECORD_CREDENTIAL_ISSUANCE'

const reasons = async (q: string): Promise<string[]> => (await check(q)).json.reasons

describe('Validate Onboarding', () => {
  test('a pending entry of the validator is offered the action', async () => {
    // the block of the renewal request of entry 7, inside its window
    const entry = await fx.t.db('accreditation_v').where('entry_id', '7').whereNull('valid_to').first()
    const open = await fx.t.db('blocks').where('time_ns', '>=', entry.modified).min('height as h').first()
    const r = await check(`vs_id=10&msg_type=${VALIDATE}&id=7`, String(open?.h))
    expect(r.status).toBe(200)
    expect(r.json.reasons).toEqual(['VS_ACCOUNT_NOT_AUTHORIZED'])
    expect(r.json.transaction_required).toBe(true)
    expect(r.json.fees).toBeNull()
  })

  test('a renewal whose window has ended is WRONG_STATE', async () => {
    expect(await reasons(`vs_id=10&msg_type=${VALIDATE}&id=7`)).toEqual(['WRONG_STATE', 'VS_ACCOUNT_NOT_AUTHORIZED'])
  })

  test('an entry that is already validated is WRONG_STATE', async () => {
    expect(await reasons(`vs_id=10&msg_type=${VALIDATE}&id=9`)).toEqual(['WRONG_STATE', 'VS_ACCOUNT_NOT_AUTHORIZED'])
  })

  test('a deleted entry is 404 and the entry of another validator is 400', async () => {
    expect((await check(`vs_id=10&msg_type=${VALIDATE}&id=4`)).status).toBe(404)
    expect((await check(`vs_id=12&msg_type=${VALIDATE}&id=7`)).status).toBe(400)
  })
})

describe('Trigger Resolver', () => {
  const trigger = (vs: number, id?: number) =>
    reasons(`vs_id=${vs}&msg_type=MSG_TYPE_TRIGGER_RESOLVER${id === undefined ? '' : `&id=${id}`}`)

  test('without an id nothing is required of the entries', async () => {
    expect(await trigger(10)).toEqual(['VS_ACCOUNT_NOT_AUTHORIZED'])
  })

  test('an active entry of the service, or of a service below it, serves', async () => {
    expect(await trigger(10, 6)).not.toContain('NO_ACCREDITATION')
    // the entry 9 of service 14 is validated by the entry 6 of service 10
    expect(await trigger(10, 9)).not.toContain('NO_ACCREDITATION')
  })

  test('a pending entry, an entry elsewhere, or an unrelated service is NO_ACCREDITATION', async () => {
    expect(await trigger(10, 7)).toContain('NO_ACCREDITATION')
    expect(await trigger(12, 9)).toContain('NO_ACCREDITATION')
    expect(await trigger(12, 6)).toContain('NO_ACCREDITATION')
  })
})

describe('the corporation checks of the ecosystem', () => {
  test('a corporation barred in the ecosystem is BARRED_IN_ECOSYSTEM', async () => {
    const r = await reasons(`vs_id=83&msg_type=${ISS}&schema_id=13&issuer_vs_id=83`)
    expect(r).toContain('BARRED_IN_ECOSYSTEM')
    expect(r).not.toContain('EGF_REQUIRED')
  })

  test('a corporation that never accepted the framework is EGF_REQUIRED, before the checks that follow', async () => {
    const r = await reasons(`vs_id=11&msg_type=${ISS}&schema_id=1&issuer_vs_id=11`)
    expect(r).toEqual(['EGF_REQUIRED', 'NO_ACCREDITATION', 'VS_ACCOUNT_NOT_AUTHORIZED'])
  })

  test('the controller of the ecosystem is exempt from the framework and the bars', async () => {
    const r = await reasons(`vs_id=4&msg_type=${ISS}&schema_id=1&issuer_vs_id=4`)
    expect(r).not.toContain('EGF_REQUIRED')
    expect(r).not.toContain('BARRED_IN_ECOSYSTEM')
  })
})
