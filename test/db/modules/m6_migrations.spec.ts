import path from 'node:path'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import { listMigrationFiles, MIGRATION_NAME } from '../../../src/common/utils/migrations'
import { openEmptyDb } from '../core/harness'

const dir = path.join(process.cwd(), 'src', 'migrations')
const all = listMigrationFiles(dir, '.ts').map((f) => f.slice(0, -3))
const files = all.filter((f) => f.startsWith('m6_'))
const before = all.filter((f) => f < 'm6_')

let t: Awaited<ReturnType<typeof openEmptyDb>>

beforeEach(async () => {
  t = await openEmptyDb()
})
afterEach(async () => {
  await t.close()
})

const load = (name: string): Promise<{ up(k: Knex): Promise<void>; down(k: Knex): Promise<void> }> =>
  import(path.join(dir, name))

const upTo = async (names: string[]): Promise<void> => {
  for (const name of names) await (await load(name)).up(t.db)
}

const tables = async (): Promise<string[]> => {
  const { rows } = await t.db.raw(
    'SELECT tablename FROM pg_tables WHERE schemaname = current_schema() ORDER BY tablename'
  )
  return (rows as { tablename: string }[]).map((r) => r.tablename)
}

const shape = async (): Promise<{ columns: unknown[]; indexes: unknown[]; constraints: unknown[] }> => {
  const columns = await t.db.raw(
    `SELECT table_name, column_name, data_type, is_nullable FROM information_schema.columns
     WHERE table_schema = current_schema() ORDER BY 1, 2`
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

const indexDefs = async (table: string): Promise<Record<string, string>> => {
  const { rows } = await t.db.raw(
    'SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = current_schema() AND tablename = ?',
    [table]
  )
  return Object.fromEntries((rows as { indexname: string; indexdef: string }[]).map((r) => [r.indexname, r.indexdef]))
}

describe('M6 migrations', () => {
  test('one di, one ex and one ds migration, with valid names', () => {
    expect(files).toEqual(['m6_di_001_digests', 'm6_ds_001_payouts', 'm6_ex_001_exchange_records'])
    for (const name of files) expect(MIGRATION_NAME.test(name)).toBe(true)
  })

  test('up adds the digest, exchange record and payout tables, down removes exactly them, and up again restores the shape', async () => {
    await upTo(before)
    const base = await tables()
    const baseShape = await shape()
    await upTo(files)
    const created = await tables()
    expect(created.filter((n) => !base.includes(n))).toEqual([
      'digest_keys',
      'digest_v',
      'epoch_payout_v',
      'exchange_record_v',
      'validator_payout',
    ])
    const upShape = await shape()
    for (const name of [...files].reverse()) await (await load(name)).down(t.db)
    expect(await tables()).toEqual(base)
    expect(await shape()).toEqual(baseShape)
    await upTo(files)
    expect(await shape()).toEqual(upShape)
  })

  test('the digest lists have their indexes, the live and due ones partial', async () => {
    await upTo([...before, ...files])
    const defs = await indexDefs('digest_v')
    for (const name of [
      'vs',
      'schema',
      'source',
      'revoked',
      'created',
      'live_vs',
      'live',
      'digest',
      'expiry',
      'anchoring',
      'due',
      'deleted',
    ])
      expect(Object.keys(defs)).toContain(`digest_v_${name}_idx`)
    for (const name of ['live_vs', 'live', 'due', 'deleted', 'digest', 'expiry'])
      expect(defs[`digest_v_${name}_idx`]).toContain('WHERE')
    expect(defs.digest_v_due_idx).toContain('expires, entry_id')
    const keys = await indexDefs('digest_keys')
    expect(Object.keys(keys).sort()).toEqual(['digest_keys_key_idx', 'digest_keys_live_idx', 'digest_keys_pkey'])
    expect(keys.digest_keys_live_idx).toContain('UNIQUE')
  })

  test('the exchange record lists have their indexes, the exchange id lower-cased', async () => {
    await upTo([...before, ...files])
    const defs = await indexDefs('exchange_record_v')
    for (const name of [
      'exchange',
      'kind',
      'tx',
      'schema',
      'ecosystem',
      'payer',
      'corporation',
      'issuer_acc',
      'verifier_acc',
      'vua_acc',
      'issuer_entry',
      'verifier_entry',
      'party_vs',
      'party_corporation',
      'time',
      'credential_digest',
      'presentation_digest',
      'digest_entry',
    ])
      expect(Object.keys(defs)).toContain(`exchange_record_v_${name}_idx`)
    expect(defs.exchange_record_v_exchange_idx).toContain('lower(exchange_id)')
    expect(defs.exchange_record_v_party_vs_idx).toContain('gin')
    expect(defs.exchange_record_v_party_corporation_idx).toContain('gin')
    expect(defs.exchange_record_v_credential_digest_idx).toContain('credential_digest, schema_id, payer_vs_id')
    const items = await indexDefs('activity_items')
    expect(items.activity_items_exchange_lower_idx).toContain('lower(exchange_id)')
    expect(items.activity_items_exchange_lower_idx).toContain('WHERE')
  })

  test('the payout tables have the indexes of their filters', async () => {
    await upTo([...before, ...files])
    expect(Object.keys(await indexDefs('validator_payout')).sort()).toEqual([
      'validator_payout_epoch_idx',
      'validator_payout_height_idx',
      'validator_payout_pkey',
      'validator_payout_validator_idx',
    ])
    expect(Object.keys(await indexDefs('epoch_payout_v')).sort()).toEqual([
      'epoch_payout_v_cur_idx',
      'epoch_payout_v_from_idx',
      'epoch_payout_v_pkey',
    ])
  })

  const digest = (over: Record<string, unknown> = {}) => ({
    entry_id: 1,
    valid_from: 5,
    digest: 'AA==',
    vs_id: 7,
    created: 1,
    source: 'STORE_DIGEST',
    created_height: 5,
    ...over,
  })

  test('an ended digest names EXPIRED or GENESIS_REMOVED and a source is one of the three', async () => {
    await upTo([...before, ...files])
    for (const [i, reason] of ['EXPIRED', 'GENESIS_REMOVED'].entries())
      await t.db('digest_v').insert(digest({ entry_id: i + 1, deleted: true, deleted_at: 9, end_reason: reason }))
    await expect(
      t.db('digest_v').insert(digest({ entry_id: 3, deleted: true, end_reason: 'REVOKED' }))
    ).rejects.toThrow(/end_reason/)
    await expect(t.db('digest_v').insert(digest({ entry_id: 4, source: 'MANUAL' }))).rejects.toThrow(/source/)
  })

  test('an exchange record is an issuance or a presentation, and several may share an exchange id', async () => {
    await upTo([...before, ...files])
    const row = (over: Record<string, unknown>) => ({
      entry_id: 1,
      valid_from: 5,
      kind: 'ISSUANCE',
      exchange_id: 'b488e30f-b009-4797-9e43-63b42b8a8e84',
      tx_hash: 'AB',
      height: 5,
      time_ns: 1,
      msg_index: 0,
      schema_id: 1,
      signer: 'verana1x',
      ecosystem_id: 1,
      payer_vs_id: 7,
      corporation_id: 4,
      issuer_entry_id: 7,
      party_vs_ids: '{7}',
      party_corporation_ids: '{4}',
      stored_digest: false,
      ...over,
    })
    await t.db('exchange_record_v').insert(row({}))
    await t.db('exchange_record_v').insert(row({ entry_id: 2, kind: 'PRESENTATION' }))
    await expect(t.db('exchange_record_v').insert(row({ entry_id: 3, kind: 'REVOCATION' }))).rejects.toThrow(/kind/)
    expect(
      await t
        .db('exchange_record_v')
        .whereRaw('lower(exchange_id) = ?', ['b488e30f-b009-4797-9e43-63b42b8a8e84'])
        .count('* as n')
    ).toEqual([{ n: '2' }])
  })
})
