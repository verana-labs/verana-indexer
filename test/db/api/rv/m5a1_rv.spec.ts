import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { loadRegistry } from '../../../../src/core/registry'
import { M0_DIR } from '../../../helper/recordings'
import { type ApiFixture, openApiFixture } from '../harness'

let fx: ApiFixture

beforeAll(async () => {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(M0_DIR, f))
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
}, 600000)
afterAll(async () => {
  await fx?.close()
})

describe('RV proofs', () => {
  test('RV-1: a verifiable service modified follows its latest activity item, trigger_resolver included', async () => {
    const triggers = await fx.t
      .db('activity_items')
      .where({ entity_type: 'VERIFIABLE_SERVICE', event_type: 'trigger_resolver' })
    expect(triggers.length).toBeGreaterThan(0)
    for (const it of triggers) {
      const last = await fx.t
        .db('activity_items')
        .where({ entity_type: 'VERIFIABLE_SERVICE', entity_key: it.entity_key })
        .orderBy('id', 'desc')
        .first()
      const got = await fx.get(`/v5/verifiable-service/get/${it.entity_key}`)
      const modified = Date.parse(got.json.verifiable_service.modified)
      expect(modified).toBeGreaterThanOrEqual(Math.floor(Number(last.time_ns) / 1e6))
    }
  })

  test('RV-2: AC-QRY-3 lists no trust parameters, so they are unknown parameters', async () => {
    const res = await fx.get('/v5/accreditation/history/1?trust_data=summary')
    expect(res.status).toBe(400)
    expect(res.json.detail).toMatch(/unknown/i)
  })
})
