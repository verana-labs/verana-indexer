import { Buffer } from 'node:buffer'
import path from 'node:path'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import { listMigrationFiles, MIGRATION_NAME } from '../../src/common/utils/migrations'
import { loadRegistry } from '../../src/core/registry'
import { createEntityTables, tableNames } from '../../src/core/store/entity_table'
import { applyMigrations, openEmptyDb } from './core/harness'

const dir = path.join(process.cwd(), 'src', 'migrations')
const BASELINE = 'v5_core_001_baseline'
const RESOLVER = 'v5_core_002_resolver'
const PARTIES = 'v5_core_003_ecosystem_parties'
const CORPORATION_TU = 'v5_core_004_corporation_tu'

const TABLES = [
  'accreditation_ancestors',
  'accreditation_shadow',
  'accreditation_v',
  'activity_items',
  'blocks',
  'corporation_v',
  'credential_schema_json',
  'credential_schema_v',
  'delegate_authorization_keys',
  'delegate_authorization_v',
  'digest_keys',
  'digest_v',
  'ecosystem_acceptance_keys',
  'ecosystem_acceptance_v',
  'ecosystem_bar_keys',
  'ecosystem_bar_v',
  'ecosystem_v',
  'ecosystem_vs_history',
  'entity_metric_changes',
  'entity_metric_current',
  'epoch_payout_v',
  'epoch_v',
  'event_skips',
  'exchange_rate_authorization_keys',
  'exchange_rate_authorization_v',
  'exchange_rate_v',
  'exchange_record_v',
  'fee_grant_keys',
  'fee_grant_v',
  'fee_payment',
  'feegrant_slot',
  'governance_framework_document_v',
  'governance_framework_version_v',
  'group_members',
  'group_proposal_messages',
  'group_proposal_v',
  'group_state_v',
  'group_votes',
  'indexer_state',
  'module_params_ac_keys',
  'module_params_ac_v',
  'module_params_cs_keys',
  'module_params_cs_v',
  'module_params_ds_keys',
  'module_params_ds_v',
  'module_params_gf_keys',
  'module_params_gf_v',
  'module_params_td_keys',
  'module_params_td_v',
  'module_params_vs_keys',
  'module_params_vs_v',
  'module_params_xr_keys',
  'module_params_xr_v',
  'network_governance_keys',
  'network_governance_v',
  'participation_metric_keys',
  'participation_trust_deposit_keys',
  'participation_trust_deposit_v',
  'poa_settings',
  'policy_map',
  'resolver_work',
  'segments',
  'sponsor_failure_v',
  'sponsorship_keys',
  'sponsorship_v',
  'stats_row',
  'td_epoch_state',
  'td_mint',
  'td_sanction',
  'trust_deposit_v',
  'tx_exec',
  'txs',
  'validator_keys',
  'validator_payout',
  'validator_seat_keys',
  'validator_seat_v',
  'verifiable_service_v',
  'vid_history',
]

let t: Awaited<ReturnType<typeof openEmptyDb>>

beforeEach(async () => {
  t = await openEmptyDb()
})
afterEach(async () => {
  await t.close()
})

const tables = async (db: Knex = t.db): Promise<string[]> => {
  const { rows } = await db.raw(
    'SELECT tablename FROM pg_tables WHERE schemaname = current_schema() ORDER BY tablename'
  )
  return (rows as { tablename: string }[]).map((r) => r.tablename)
}

const shape = async (): Promise<unknown> => {
  const columns = await t.db.raw(
    `SELECT table_name, column_name, data_type, is_nullable, column_default, is_generated FROM information_schema.columns
     WHERE table_schema = current_schema() ORDER BY 1, ordinal_position`
  )
  const indexes = await t.db.raw(
    'SELECT tablename, indexname, indexdef FROM pg_indexes WHERE schemaname = current_schema() ORDER BY 1, 2'
  )
  const constraints = await t.db.raw(
    `SELECT conrelid::regclass::text AS tbl, conname, pg_get_constraintdef(oid) AS def FROM pg_constraint
     WHERE connamespace = current_schema()::regnamespace ORDER BY 1, 2`
  )
  return { columns: columns.rows, indexes: indexes.rows, constraints: constraints.rows }
}

describe('the v5 baseline migration', () => {
  test('the baseline, the resolver, the party count and the corporation tu migrations are the migrations and their names are valid', () => {
    expect(listMigrationFiles(dir, '.ts')).toEqual([
      `${BASELINE}.ts`,
      `${RESOLVER}.ts`,
      `${PARTIES}.ts`,
      `${CORPORATION_TU}.ts`,
    ])
    for (const name of [BASELINE, RESOLVER, PARTIES, CORPORATION_TU]) expect(MIGRATION_NAME.test(name)).toBe(true)
  })

  test('the corporation tu migration adds its table and down removes it', async () => {
    const tu = await import(path.join(dir, CORPORATION_TU))
    await applyMigrations(t.db)
    expect(await tables()).toContain('corporation_tu')
    await tu.down(t.db)
    expect(await tables()).not.toContain('corporation_tu')
    await tu.up(t.db)
    expect(await tables()).toContain('corporation_tu')
  })

  test('the party count migration adds its table and down removes it', async () => {
    const parties = await import(path.join(dir, PARTIES))
    await applyMigrations(t.db)
    expect(await tables()).toContain('ecosystem_party_count')
    await parties.down(t.db)
    expect(await tables()).not.toContain('ecosystem_party_count')
    await parties.up(t.db)
    expect(await tables()).toContain('ecosystem_party_count')
  })

  test('the resolver migration adds its tables and down removes exactly them', async () => {
    const baseline = await import(path.join(dir, BASELINE))
    const resolver = await import(path.join(dir, RESOLVER))
    await baseline.up(t.db)
    const before = await tables()
    await resolver.up(t.db)
    const added = (await tables()).filter((name) => !before.includes(name))
    expect(added).toEqual([
      'did_credential',
      'did_evaluation_v',
      'did_linked_vp',
      'ecs_whitelist_version',
      'resolver_artifact',
      'resolver_blob',
      'resolver_digest_did',
      'resolver_envelope',
      'resolver_envelope_corp',
      'resolver_issuer_did',
      'resolver_presented_vtjsc',
      'resolver_vtjsc_did',
      'vtjsc_record_v',
    ])
    await resolver.down(t.db)
    expect(await tables()).toEqual(before)
    await resolver.up(t.db)
    expect(await tables()).toEqual([...before, ...added].sort())
  })

  test('a fetch is a blob or an error, never both and never neither', async () => {
    await applyMigrations(t.db)
    await t.db('resolver_blob').insert({ sha256: 'aa', bytes: Buffer.from('x'), size: 1 })
    const row = { url: 'https://a/', kind: 'DID_DOCUMENT', fetched_height: '1' }
    await t.db('resolver_artifact').insert({ ...row, blob_sha256: 'aa' })
    await t.db('resolver_artifact').insert({ ...row, fetched_height: '2', error: 'TIMEOUT' })
    await expect(t.db('resolver_artifact').insert({ ...row, fetched_height: '3' })).rejects.toThrow()
    await expect(
      t.db('resolver_artifact').insert({ ...row, fetched_height: '4', blob_sha256: 'aa', error: 'TIMEOUT' })
    ).rejects.toThrow()
    await expect(t.db('resolver_artifact').insert({ ...row, blob_sha256: 'aa' })).rejects.toThrow()
  })

  test('up creates every table, down removes exactly them, and up again restores the shape', async () => {
    const migration = await import(path.join(dir, BASELINE))
    expect(await tables()).toEqual([])
    await migration.up(t.db)
    expect(await tables()).toEqual(TABLES)
    const upShape = await shape()
    await migration.down(t.db)
    expect(await tables()).toEqual([])
    await migration.up(t.db)
    expect(await shape()).toEqual(upShape)
  })

  test('the state row exists with the partition step', async () => {
    await applyMigrations(t.db)
    const rows = await t.db('indexer_state').select()
    expect(rows).toHaveLength(1)
    expect(rows[0]).toMatchObject({ id: 1, partition_step: '1000000', history_complete: false })
  })

  test('PARTITION_STEP sets the step and a bad one is refused', async () => {
    const before = process.env.PARTITION_STEP
    try {
      process.env.PARTITION_STEP = '500'
      await applyMigrations(t.db)
      expect((await t.db('indexer_state').first('partition_step')).partition_step).toBe('500')
      await (await import(path.join(dir, BASELINE))).down(t.db)
      process.env.PARTITION_STEP = '0'
      await expect(applyMigrations(t.db)).rejects.toThrow(/invalid PARTITION_STEP/)
    } finally {
      if (before === undefined) delete process.env.PARTITION_STEP
      else process.env.PARTITION_STEP = before
    }
  })

  test('the tables of every entity def are the ones the store lays out', async () => {
    await applyMigrations(t.db)
    const reference = await openEmptyDb()
    try {
      const registry = await loadRegistry()
      const defs = [...registry.entities.values()].flat()
      expect(defs.length).toBeGreaterThan(20)
      const columns = async (db: Knex, table: string): Promise<unknown[]> =>
        (
          await db.raw(
            `SELECT column_name, data_type, is_nullable, column_default FROM information_schema.columns
             WHERE table_schema = current_schema() AND table_name = ? AND column_name <> 'language_key'
             ORDER BY ordinal_position`,
            [table]
          )
        ).rows
      const indexes = async (db: Knex, table: string): Promise<unknown[]> =>
        (
          await db.raw(
            `SELECT indexname, replace(indexdef, current_schema() || '.', '') AS indexdef FROM pg_indexes
             WHERE schemaname = current_schema() AND tablename = ? ORDER BY 1`,
            [table]
          )
        ).rows
      for (const def of defs) {
        await createEntityTables(reference.db, def)
        const names = tableNames(def)
        const wanted = [names.versions, ...((await tables(reference.db)).includes(names.keys) ? [names.keys] : [])]
        for (const table of wanted) {
          expect({ table, columns: await columns(t.db, table) }).toEqual({
            table,
            columns: await columns(reference.db, table),
          })
          // the store's own indexes are all there; the baseline may add more
          const have = new Map(
            ((await indexes(t.db, table)) as { indexname: string; indexdef: string }[]).map((r) => [
              r.indexname,
              r.indexdef,
            ])
          )
          for (const r of (await indexes(reference.db, table)) as { indexname: string; indexdef: string }[])
            expect({ table, index: r.indexname, def: have.get(r.indexname) }).toEqual({
              table,
              index: r.indexname,
              def: r.indexdef,
            })
        }
      }
    } finally {
      await reference.close()
    }
  })
})
