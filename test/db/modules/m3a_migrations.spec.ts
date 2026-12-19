import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { applyMigrations, openEmptyDb } from '../core/harness'

let t: Awaited<ReturnType<typeof openEmptyDb>>

beforeEach(async () => {
  t = await openEmptyDb()
})
afterEach(async () => {
  await t.close()
})

describe('M3a migrations', () => {
  test('the indexes of the list methods and the expiry source are there', async () => {
    await applyMigrations(t.db)
    const { rows } = await t.db.raw('SELECT indexname FROM pg_indexes WHERE schemaname = current_schema()')
    const names = new Set((rows as { indexname: string }[]).map((r) => r.indexname))
    for (const index of [
      'ecosystem_v_vs_idx',
      'ecosystem_v_archived_idx',
      'ecosystem_v_modified_idx',
      'ecosystem_vs_history_ecosystem_idx',
      'ecosystem_vs_history_vs_idx',
      'ecosystem_vs_history_open_idx',
      'credential_schema_v_ecosystem_idx',
      'credential_schema_v_archived_idx',
      'credential_schema_v_digest_idx',
      'credential_schema_v_ecs_kind_idx',
      'credential_schema_v_verifier_ids_idx',
      'credential_schema_v_modified_idx',
      'exchange_rate_v_pair_idx',
      'exchange_rate_v_state_idx',
      'exchange_rate_v_due_idx',
      'exchange_rate_authorization_v_xr_idx',
      'exchange_rate_authorization_v_feeder_idx',
      'exchange_rate_authorization_v_expiration_idx',
      'exchange_rate_authorization_keys_live_idx',
    ])
      expect({ index, has: names.has(index) }).toEqual({ index, has: true })
  })
})
