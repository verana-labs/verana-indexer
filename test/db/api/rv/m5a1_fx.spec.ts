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

describe('FX proofs', () => {
  test('M-1 a trigger_resolver item has no changes and the service modified is the time of that item', async () => {
    const items = await fx.t
      .db('activity_items')
      .where({ entity_type: 'VERIFIABLE_SERVICE', event_type: 'trigger_resolver' })
    expect(items.length).toBeGreaterThan(0)
    for (const item of items) {
      expect(item.changes).toEqual({})
      const row = await fx.t
        .db('verifiable_service_v')
        .where({ entry_id: item.entity_key })
        .whereNull('valid_to')
        .first()
      expect(BigInt(row.modified)).toBeGreaterThanOrEqual(BigInt(item.time_ns))
    }
  })

  test('L-5 a participation key above 2^53 is named exactly in the 404', async () => {
    const res = await fx.get(
      '/v5/trust-deposit/participation?vs_id=9007199254740993&schema_id=9007199254740995&role=ISSUER'
    )
    expect(res.status).toBe(404)
    expect(res.json.detail).toContain('9007199254740993/9007199254740995/ISSUER')
  })
})
