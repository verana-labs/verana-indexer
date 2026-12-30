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
const CREATION_FEES = 'v5_core_006_creation_fees_and_params'
const R5_PIN = 'v5_core_005_r5_pin'
const OWN_RESULTS = 'v5_core_007_own_results'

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
  test('the baseline, the resolver, the party count, the corporation tu, the pin, the creation fee and the own result migrations are the migrations and their names are valid', () => {
    expect(listMigrationFiles(dir, '.ts')).toEqual([
      `${BASELINE}.ts`,
      `${RESOLVER}.ts`,
      `${PARTIES}.ts`,
      `${CORPORATION_TU}.ts`,
      `${R5_PIN}.ts`,
      `${CREATION_FEES}.ts`,
      `${OWN_RESULTS}.ts`,
    ])
    for (const name of [BASELINE, RESOLVER, PARTIES, CORPORATION_TU, R5_PIN, CREATION_FEES, OWN_RESULTS])
      expect(MIGRATION_NAME.test(name)).toBe(true)
  })

  const checks = async (table: string): Promise<string[]> =>
    (
      await t.db.raw(
        "SELECT pg_get_constraintdef(oid) AS def FROM pg_constraint WHERE conrelid = ?::regclass AND contype = 'c' ORDER BY 1",
        [table]
      )
    ).rows.map((r: { def: string }) => r.def)

  test('the pin migration drops the transition pairing of closed rows and keeps the closing pairing', async () => {
    await applyMigrations(t.db)
    expect(await checks('vid_history')).toEqual(['CHECK (((replaced_at IS NULL) = (replaced_height IS NULL)))'])
    expect(await checks('ecosystem_vs_history')).toEqual(['CHECK (((until_at IS NULL) = (until_height IS NULL)))'])
    const row = { vs_id: '1', vid: 'did:web:x', acquired_at: '1', acquired_height: '1' }
    // closed with no window: no transition end
    await t.db('vid_history').insert({ ...row, replaced_at: '5', replaced_height: '5' })
    await t.db('ecosystem_vs_history').insert({
      ecosystem_id: '1',
      vs_id: '1',
      from_at: '1',
      from_height: '1',
      until_at: '5',
      until_height: '5',
    })
    // the closing columns still go together
    await expect(t.db('vid_history').insert({ ...row, replaced_at: '5' })).rejects.toThrow()
    await expect(
      t
        .db('ecosystem_vs_history')
        .insert({ ecosystem_id: '2', vs_id: '1', from_at: '1', from_height: '1', until_height: '5' })
    ).rejects.toThrow()
  })

  test('the pin migration adds its columns and down restores the shape before it', async () => {
    const pin = await import(path.join(dir, R5_PIN))
    await applyMigrations(t.db)
    const after = await shape()
    const later = await import(path.join(dir, OWN_RESULTS))
    await later.down(t.db)
    await pin.down(t.db)
    const names = async (table: string): Promise<string[]> =>
      (
        await t.db.raw(
          'SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = ?',
          [table]
        )
      ).rows.map((r: { column_name: string }) => r.column_name)
    expect(await names('vtjsc_record_v')).not.toContain('listed_from')
    expect(await names('did_credential')).not.toEqual(expect.arrayContaining(['vtjsc_schema_id', 'unlisted']))
    expect(await names('ecs_whitelist_version')).not.toContain('entries')
    expect(await names('resolver_presented_vtjsc')).not.toContain('schema_id')
    expect(await names('resolver_conformance')).toEqual([])
    expect((await checks('vid_history'))[0]).toContain('transition_until')
    await pin.up(t.db)
    await later.up(t.db)
    expect(await shape()).toEqual(after)
    expect(await names('vtjsc_record_v')).toContain('listed_from')
    expect(await names('did_credential')).toEqual(expect.arrayContaining(['vtjsc_schema_id', 'unlisted']))
    expect(await names('ecs_whitelist_version')).toContain('entries')
    expect(await names('resolver_presented_vtjsc')).toContain('schema_id')
    expect(await names('resolver_conformance')).toEqual(['identity_sha256', 'json_schema_sha256', 'ok'])
  })

  test('a URL is presented under more than one schema, and once under each', async () => {
    await applyMigrations(t.db)
    const row = { url: 'https://v/', did: 'did:web:a', eval_from: '1' }
    await t.db('resolver_presented_vtjsc').insert([
      { ...row, schema_id: null },
      { ...row, schema_id: '7' },
      { ...row, schema_id: '8' },
    ])
    await expect(t.db('resolver_presented_vtjsc').insert({ ...row, schema_id: '7' })).rejects.toThrow()
    await expect(t.db('resolver_presented_vtjsc').insert({ ...row, schema_id: null })).rejects.toThrow()
  })

  test('the own result migration reads an earlier row as a listed record with no end', async () => {
    const later = await import(path.join(dir, OWN_RESULTS))
    await applyMigrations(t.db)
    await later.down(t.db)
    const row = { url: 'https://v/', did: 'did:web:a', eval_from: '1', schema_id: '7' }
    await t.db('resolver_presented_vtjsc').insert(row)
    await later.up(t.db)
    expect(await t.db('resolver_presented_vtjsc').first('unlisted', 'unlisted_schema_id', 'keys_end_ns')).toEqual({
      unlisted: false,
      unlisted_schema_id: null,
      keys_end_ns: null,
    })
    await t.db('resolver_presented_vtjsc').insert({ ...row, unlisted: true, unlisted_schema_id: null })
    await later.down(t.db)
    expect(await t.db('resolver_presented_vtjsc').select('url')).toHaveLength(1)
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

  test('the creation fee migration runs up on an empty database and down restores the shape before it', async () => {
    const fees = await import(path.join(dir, CREATION_FEES))
    for (const name of [BASELINE, RESOLVER, PARTIES, CORPORATION_TU, R5_PIN])
      await (await import(path.join(dir, name))).up(t.db)
    const before = await shape()
    const tablesBefore = await tables()
    await fees.up(t.db)
    expect((await tables()).filter((name) => !tablesBefore.includes(name))).toEqual(
      ['co', 'de', 'di', 'ec'].flatMap((m) => [`module_params_${m}_keys`, `module_params_${m}_v`])
    )
    const after = await shape()
    await fees.down(t.db)
    const sorted = (value: unknown): unknown => {
      const s = value as { columns: unknown[] }
      return { ...s, columns: s.columns.map((c) => JSON.stringify(c)).sort() }
    }
    expect(sorted(await shape())).toEqual(sorted(before))
    await fees.up(t.db)
    expect(sorted(await shape())).toEqual(sorted(after))
  })

  test('the creation fee migration leaves a corporation without an identifier and holds the new columns', async () => {
    await applyMigrations(t.db)
    const { rows } = await t.db.raw(
      `SELECT table_name, column_name, data_type, is_nullable FROM information_schema.columns
       WHERE table_schema = current_schema()
         AND column_name IN ('vs_id', 'creation_fee', 'deposit', 'reserved_vid', 'anchor_rate', 'anchor_epoch')
         AND table_name IN ('corporation_v', 'ecosystem_v', 'governance_framework_document_v', 'credential_schema_v',
           'digest_v', 'verifiable_service_v', 'exchange_rate_v')
       ORDER BY 1, 2`
    )
    expect(rows.map((r: Record<string, string>) => Object.values(r).join(' '))).toEqual([
      'corporation_v creation_fee jsonb YES',
      'corporation_v vs_id bigint YES',
      'credential_schema_v creation_fee jsonb YES',
      'digest_v creation_fee jsonb YES',
      'digest_v vs_id bigint NO',
      'ecosystem_v creation_fee jsonb YES',
      'ecosystem_v vs_id bigint NO',
      'exchange_rate_v anchor_epoch numeric YES',
      'exchange_rate_v anchor_rate numeric YES',
      'governance_framework_document_v creation_fee jsonb YES',
      'verifiable_service_v reserved_vid text YES',
    ])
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
      'resolver_did_mismatch',
      'resolver_digest_did',
      'resolver_envelope',
      'resolver_envelope_corp',
      'resolver_issuer_did',
      'resolver_presentation_drop',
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

  test('the times that reach year 9999 are stored wide, in the entity tables and in their copies', async () => {
    await applyMigrations(t.db)
    const wide = [
      ['digest_v', 'expires'],
      ['accreditation_v', 'effective_until'],
      ['delegate_authorization_v', 'expiration'],
      ['governance_framework_version_v', 'acceptance_deadline'],
      ['accreditation_shadow', 'effective_from'],
      ['accreditation_shadow', 'effective_until'],
      ['feegrant_slot', 'expires_at'],
      ['exchange_record_v', 'presentation_valid_until'],
      ['vid_history', 'transition_until'],
      ['ecosystem_vs_history', 'transition_until'],
    ]
    for (const [table, column] of wide) {
      const row = await t
        .db('information_schema.columns')
        .whereRaw('table_schema = current_schema()')
        .where({ table_name: table, column_name: column })
        .first('data_type', 'numeric_precision', 'numeric_scale')
      expect({ table, column, row }).toEqual({
        table,
        column,
        row: { data_type: 'numeric', numeric_precision: 21, numeric_scale: 0 },
      })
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
            `SELECT column_name, data_type, numeric_precision, numeric_scale, is_nullable, column_default FROM information_schema.columns
             WHERE table_schema = current_schema() AND table_name = ? AND column_name <> 'language_key'
             ORDER BY column_name`,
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
