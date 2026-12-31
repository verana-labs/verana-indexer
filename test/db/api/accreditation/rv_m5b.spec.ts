import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { createApiServer } from '../../../../src/api/server'
import { loadRegistry } from '../../../../src/core/registry'
import { entryActionFieldsAt } from '../../../../src/modules/ac/derived'
import { M5B_DIR } from '../../../helper/recordings'
import { type ApiFixture, openApiFixture, testConfig } from '../harness'

jest.setTimeout(900000)

let fx: ApiFixture
let base = ''
let closeApi: () => Promise<void> = async () => undefined
let last = 0
let _nodeCalls = 0

beforeAll(async () => {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(M5B_DIR, f))
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
  last = Number((await fx.t.db('indexer_state').first('processed_height')).processed_height)
  const proxy = {
    client: {
      earliestProxyHeight: async () => 1,
      get: async () => null,
      answer: async () => {
        _nodeCalls++
        return { kind: 'unavailable' }
      },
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

const get = async (p: string): Promise<{ status: number }> => ({ status: (await fetch(`${base}${p}`)).status })

describe('RV: AC-QRY-4 refuses a wrong reference form whatever the node does (spec L2821)', () => {
  test.each([
    ['no issuer reference', 'schema_id=3&verification=false'],
    ['two issuer references', 'schema_id=3&verification=false&issuer_accreditation_id=1&issuer_vs_id=2'],
    [
      'a verifier reference without verification',
      'schema_id=3&verification=false&issuer_accreditation_id=1&verifier_vs_id=2',
    ],
    [
      'two verifier references',
      'schema_id=3&verification=true&issuer_accreditation_id=1&verifier_accreditation_id=2&verifier_vs_id=3',
    ],
  ])('%s is 400 with the node unreachable', async (_, q) => {
    _nodeCalls = 0
    expect((await get(`/v5/accreditation/beneficiaries?${q}`)).status).toBe(400)
  })
})

describe('RV: a state filter at the head and Get agree for an entry with no shadow row (the fallback claim of U1)', () => {
  test('an entry the shadow lacks is listed under its state', async () => {
    const db = fx.t.db
    const live = (await db('accreditation_shadow').where('live', true).first('entry_id', 'shadow_state')) as {
      entry_id: string
      shadow_state: string
    }
    const got = await fx.get(`/v5/accreditation/get/${live.entry_id}`)
    expect(got.json.accreditation.accreditation_state).toBe(live.shadow_state)
    await db('accreditation_shadow').where('entry_id', live.entry_id).delete()
    const after = await fx.get(`/v5/accreditation/get/${live.entry_id}`)
    expect(after.json.accreditation.accreditation_state).toBe(live.shadow_state)
    const list = await fx.get(`/v5/accreditation/list?accreditation_state=${live.shadow_state}&limit=1024`)
    expect(list.json.accreditations.map((a: { id: string }) => a.id)).toContain(live.entry_id)
  })
})

describe('RV: the action reads are batched (comment of u3_reads.ts: "no read per entry")', () => {
  test('a page of entries costs a number of statements that does not grow with the number of corporations on it', async () => {
    const db = fx.t.db
    const ids = (
      (await db('accreditation_v').where('valid_to', null).where('deleted', false).select('entry_id')) as {
        entry_id: string
      }[]
    ).map((r) => Number(r.entry_id))
    const owners = new Set(
      (
        (await db('accreditation_v as a')
          .join('verifiable_service_v as s', 's.entry_id', 'a.vs_id')
          .where('a.valid_to', null)
          .where('s.valid_to', null)
          .select('s.corporation_id')) as {
          corporation_id: string
        }[]
      ).map((r) => r.corporation_id)
    )
    const time = BigInt((await db('blocks').where('height', String(last)).first('time_ns')).time_ns)
    let statements = 0
    const count = (): void => void statements++
    db.on('query', count)
    await entryActionFieldsAt(db, ids, { height: last, timeNs: time })
    db.removeListener('query', count)
    process.stdout.write(
      `RV actions: ${ids.length} entries, ${owners.size} owner corporations, ${statements} statements\n`
    )
    expect(owners.size).toBeGreaterThan(6)
    expect(statements).toBeLessThan(60)
  })
})
