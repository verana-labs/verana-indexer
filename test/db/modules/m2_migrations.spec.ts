import path from 'node:path'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import { listMigrationFiles, MIGRATION_NAME } from '../../../src/common/utils/migrations'
import { openEmptyDb } from '../core/harness'

const dir = path.join(process.cwd(), 'src', 'migrations')
const files = listMigrationFiles(dir, '.ts')
  .filter((f) => f.startsWith('m2_'))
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

describe('M2 migrations', () => {
  test('there is one migration per module and every name is valid', () => {
    expect(files).toEqual(
      expect.arrayContaining([
        'm2_co_001_corporations',
        'm2_core_001_policy_map',
        'm2_group_001_groups',
        'm2_poa_001_validators',
        'm2_vs_001_verifiable_services',
      ])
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
        'corporation_v',
        'governance_framework_document_v',
        'governance_framework_version_v',
        'group_members',
        'group_proposal_v',
        'group_state_v',
        'group_votes',
        'poa_settings',
        'policy_map',
        'validator_keys',
        'validator_seat_keys',
        'validator_seat_v',
        'verifiable_service_v',
        'vid_history',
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
})
