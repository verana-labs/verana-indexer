import path from 'node:path'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import { listMigrationFiles, MIGRATION_NAME } from '../../../src/common/utils/migrations'
import { openEmptyDb } from '../core/harness'

const dir = path.join(process.cwd(), 'src', 'migrations')
const files = listMigrationFiles(dir, '.ts')
  .filter((f) => f.startsWith('m3a_'))
  .map((f) => f.slice(0, -3))

let t: Awaited<ReturnType<typeof openEmptyDb>>

beforeEach(async () => {
  t = await openEmptyDb()
})
afterEach(async () => {
  await t.close()
})

const load = (name: string): Promise<{ up(k: Knex): Promise<void>; down(k: Knex): Promise<void> }> =>
  import(path.join(dir, name))

const tables = async (): Promise<string[]> => {
  const { rows } = await t.db.raw(
    'SELECT tablename FROM pg_tables WHERE schemaname = current_schema() ORDER BY tablename'
  )
  return (rows as { tablename: string }[]).map((r) => r.tablename)
}

describe('M3a migrations', () => {
  test('there is one migration per module and every name is valid', () => {
    expect(files).toEqual(
      expect.arrayContaining(['m3a_cs_001_credential_schemas', 'm3a_ec_001_ecosystems', 'm3a_xr_001_exchange_rates'])
    )
    for (const name of files) expect(MIGRATION_NAME.test(name)).toBe(true)
  })

  test('up creates tables, down removes exactly them, and up again works', async () => {
    const before = await tables()
    expect(before).toEqual([])
    for (const name of files) await (await load(name)).up(t.db)
    const created = await tables()
    expect(created).toEqual(
      expect.arrayContaining([
        'credential_schema_json',
        'credential_schema_v',
        'ecosystem_v',
        'ecosystem_vs_history',
        'exchange_rate_authorization_keys',
        'exchange_rate_authorization_v',
        'exchange_rate_v',
      ])
    )
    for (const name of [...files].reverse()) await (await load(name)).down(t.db)
    expect(await tables()).toEqual(before)
    for (const name of files) await (await load(name)).up(t.db)
    expect(await tables()).toEqual(created)
  })

  test('each migration rolls back alone', async () => {
    for (const name of files) {
      const before = await tables()
      const migration = await load(name)
      await migration.up(t.db)
      expect(await tables()).not.toEqual(before)
      await migration.down(t.db)
      expect(await tables()).toEqual(before)
    }
  })

  test('the indexes of the list methods and the expiry source are there', async () => {
    for (const name of files) await (await load(name)).up(t.db)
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
